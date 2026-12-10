"""Which storage calls run on trader_service's event loop (G94, BUG-68).

trader_service has one event loop: IB's messages, every RPC and every order
decision run on it. A DuckDB transaction made on that thread
(``DuckDBConnection.execute_atomic``) blocks it for as long as it takes to get
the file - and the file is shared: another process holding it (the nightly
backup, a sweep child writing its result, a CLI command, an open shell) makes
the call sleep and retry for up to 55-110 s. For that long no fill is
processed, no exit is placed, no RPC is answered. The store's own docstring
says to keep contention off the loop; the suite had "runs off the loop" tests
for the portfolio summary, the provenance lookup and the submission audit, and
none for these.

What this file records, with the real stores on a real DuckDB file, the real
Trader and the real RPC handler, is the thread of every DuckDB transaction
made during an operation:

* an exit, on either path, and a protective order, make NONE on the loop
  thread - pinned, and it must stay so;
* every other operation below does. Each one's calls are an allow-list that
  only shrinks: a new one fails, and so does an entry that is no longer true.
  "None" is the strict xfail naming BUG-68;
* and, deterministically: with nobody else holding the file, nothing sleeps
  on the loop thread - the store waits for a held file by sleeping, so a
  sleep there is the loop standing still.

The other store on the placement path is the SQLite sidecar - the intent /
reservation journal and the lifecycle tracker's durable record - which is
shared with strategy_service and waits up to five seconds for its lock. Every
transaction on it is handed to a worker thread today, during every placement
below. That is pinned as well: a call that loses its worker thread is the
opposite of the allow-list shrinking.

And one statement about the CURE. Taking the gate's history read off the loop
means a worker thread and a deadline, and what is done when the deadline
expires is where the cure can go wrong: on a virtual clock, an opening order
is never at the broker before the history read made for it has answered,
however long that takes (``tests/invariants/test_unreadable_order_history.py``
says the same for a read that fails).
"""
import asyncio

import pytest

from order_lock_harness import (LONG, SHORT, UNHELD, SidecarRecorder, SleepRecorder, StorageRecorder,
                                book_trader, close_trader, named, placements_over, run_on_virtual_clock,
                                storage_trader)
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.data.universe import UniverseAccessor
from trader.messaging.clientserver import RPCServer, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import TradeProposal

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}

# <the storage method that opens the transaction> < <the component that calls it>
ORDER_HISTORY = 'EventStore.query_since < RiskGate'             # the order rate, and the day's turnover
PROPOSAL_STORE = 'ProposalStore.__init__ < TraderServiceApi'    # built per request, before the order is classified


def _trader(tmp_path):
    trader = storage_trader(tmp_path, BOOK)
    trader.universe_accessor = UniverseAccessor(trader.duckdb_path, 'Universes')
    trader.client.get_open_orders = lambda: asyncio.sleep(0, result=[])
    trader.client.get_executions = lambda: asyncio.sleep(0, result=[])
    return trader


def _approved_proposal(trader, symbol, action, quantity, conid):
    store = ProposalStore(trader.duckdb_path)
    proposal = TradeProposal(symbol, action, quantity=quantity, metadata={'con_id': conid})
    proposal_id = store.add(proposal)
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return proposal_id, proposal.execution.to_dict()


# --------------------------------------------------------------------------- the operations
#
# Each takes the trader, does whatever it needs BEFORE anything is recorded, and
# returns the call to observe.

def _exit_direct(trader):
    return lambda: TraderServiceApi(trader).place_order_simple(LONG, 'SELL', None, 60, None, market_order=True)


def _exit_approve_path(trader):
    return lambda: trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'})


def _protective_stop(trader):
    return lambda: TraderServiceApi(trader).place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)


def _open_direct(trader):
    return lambda: TraderServiceApi(trader).place_order_simple(UNHELD, 'BUY', None, 40, None, market_order=True)


def _open_approve_path(trader):
    return lambda: trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})


def _through_zero_direct(trader):
    return lambda: TraderServiceApi(trader).place_order_simple(LONG, 'SELL', None, 130, None, market_order=True)


def _through_zero_approve_path(trader):
    return lambda: trader.place_expressive_order(SHORT, 'BUY', 55, {'order_type': 'MARKET'})


def _open_under_a_turnover_cap(trader):
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0
    return lambda: trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})


def _exit_with_a_proposal_id(trader):
    """What the auto-executor sends for every close while approval is required."""
    proposal_id, spec = _approved_proposal(trader, 'AUDIT', 'SELL', 60, LONG.conId)
    trader.require_proposal_approval = True
    return lambda: TraderServiceApi(trader).place_expressive_order(
        LONG, 'SELL', 60, spec, client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)


def _open_with_a_proposal_id(trader):
    proposal_id, spec = _approved_proposal(trader, 'OPEN', 'BUY', 40, UNHELD.conId)
    trader.require_proposal_approval = True
    return lambda: TraderServiceApi(trader).place_expressive_order(
        UNHELD, 'BUY', 40, spec, client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)


def _reconcile(trader):
    """With an EXECUTED proposal and a sleeve group, so that every one of its reads is made."""
    store = ProposalStore(trader.duckdb_path)
    executed = store.add(TradeProposal('AUDIT', 'BUY', quantity=100, metadata={'con_id': LONG.conId}))
    assert store.try_transition(executed, 'PENDING', 'APPROVED')
    assert store.try_transition(executed, 'APPROVED', 'EXECUTED', order_ids=[77])
    groups = PositionGroupStore(trader.duckdb_path)
    groups.create_group('sleeve_paper')
    groups.add_member('sleeve_paper', 'SHRT')
    return lambda: TraderServiceApi(trader).reconcile_with_broker()


def _get_universes(trader):
    """Through the RPC server's own dispatcher: a synchronous @rpcmethod is run inline, on the loop."""
    async def dispatched():
        replies = []

        class _Socket:
            async def send_multipart(self, frames):
                replies.append(unpack(frames[-1]))

        server = RPCServer[TraderServiceApi](instance=TraderServiceApi(trader), zmq_rpc_server_port=1)
        server.socket = _Socket()
        try:
            await server._handle_request(
                b'client', {'method': 'get_universes', 'args': [], 'kwargs': {}, 'req_id': 'u'})
        finally:
            server.socket = None
            server.ctx.term()
        reply, = replies
        assert reply['error'] is False, reply
        return reply['result']

    return dispatched


#: operation -> the DuckDB calls it makes on the event-loop thread TODAY. Only shrinks.
ON_THE_LOOP = {
    _exit_direct: set(),
    _exit_approve_path: set(),
    _protective_stop: set(),
    _open_direct: {ORDER_HISTORY},
    _open_approve_path: {ORDER_HISTORY},
    _through_zero_direct: {ORDER_HISTORY},                  # the opening half is gated
    _through_zero_approve_path: {ORDER_HISTORY},
    _open_under_a_turnover_cap: {ORDER_HISTORY},
    _exit_with_a_proposal_id: {PROPOSAL_STORE},
    _open_with_a_proposal_id: {PROPOSAL_STORE, ORDER_HISTORY},
    _reconcile: {
        'ProposalStore.__init__ < Trader',
        'ProposalStore.query < Trader',
        'PositionGroupStore.__init__ < Trader',
        'PositionGroupStore.list_groups < Trader',
        'PositionGroupStore.get_members < Trader',
        'EventStore.__init__ < Trader',
        'EventStore.query_by_order_ids < Trader',
    },
    _get_universes: {'UniverseAccessor.list_universes_count < TraderServiceApi'},
}

_OPERATIONS = [pytest.param(operation, id=operation.__name__.strip('_').replace('_', ' '))
               for operation in ON_THE_LOOP]
_BLOCKING_TODAY = [pytest.param(operation, id=operation.__name__.strip('_').replace('_', ' '))
                   for operation, calls in ON_THE_LOOP.items() if calls]
_CLEAN_TODAY = [pytest.param(operation, id=operation.__name__.strip('_').replace('_', ' '))
                for operation, calls in ON_THE_LOOP.items() if not calls]


async def _observe(tmp_path, monkeypatch, operation):
    """(storage calls on the loop thread, sleeps on the loop thread, storage calls off it)."""
    trader = _trader(tmp_path)
    try:
        call = operation(trader)
        storage = StorageRecorder().install(monkeypatch)
        sleeps = SleepRecorder().install(monkeypatch)
        result = await call()
        if hasattr(result, 'is_success'):
            assert result.is_success(), result.error
        return set(storage.on_watched_thread()), sleeps.on_watched_thread(), storage.off_watched_thread()
    finally:
        close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _OPERATIONS)
async def test_no_storage_call_reaches_the_event_loop_that_is_not_on_the_list(tmp_path, monkeypatch, operation):
    on_loop, _sleeps, _off_loop = await _observe(tmp_path, monkeypatch, operation)
    new = on_loop - ON_THE_LOOP[operation]
    assert not new, (
        f'a DuckDB transaction now runs on the trader\'s event-loop thread during this operation: '
        f'{sorted(new)}. While another process holds the file it stops the whole service')
    gone = ON_THE_LOOP[operation] - on_loop
    assert not gone, (
        f'no longer made on the loop thread - remove from ON_THE_LOOP (the list only shrinks): {sorted(gone)}')


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _CLEAN_TODAY)
async def test_an_exit_makes_no_storage_call_on_the_event_loop(tmp_path, monkeypatch, operation):
    on_loop, _sleeps, off_loop = await _observe(tmp_path, monkeypatch, operation)
    assert on_loop == set()
    assert off_loop, 'no storage call was recorded at all: the recorder is not seeing this path'


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _OPERATIONS)
async def test_with_nobody_else_holding_the_file_nothing_sleeps_on_the_event_loop(tmp_path, monkeypatch, operation):
    _on_loop, sleeps, _off_loop = await _observe(tmp_path, monkeypatch, operation)
    assert sleeps == [], f'the event-loop thread was put to sleep during this operation: {sleeps}'


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-68: blocking DuckDB reads on trader_service\'s event loop - the risk gate\'s order-rate and '
    'turnover history inside the account order lock (risk_gate.py:306, 446, 453), the ProposalStore '
    'constructor (trader_service_api.py:535), reconcile\'s reads (trading_runtime.py:4945-4971) and '
    'get_universes (trader_service_api.py:86-88). Measured: another process holding the file 2.5 s -> '
    'the gate\'s evaluate, and the loop, stalled 2.6-2.7 s'))
@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _BLOCKING_TODAY)
async def test_no_storage_call_runs_on_the_event_loop_at_all(tmp_path, monkeypatch, operation):
    on_loop, _sleeps, _off_loop = await _observe(tmp_path, monkeypatch, operation)
    assert on_loop == set()


# --------------------------------------------------------------------------- the SQLite sidecar

_PLACEMENTS = [pytest.param(operation, id=operation.__name__.strip('_').replace('_', ' '))
               for operation in ON_THE_LOOP if operation not in (_reconcile, _get_universes)]


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _PLACEMENTS)
async def test_no_sidecar_transaction_runs_on_the_event_loop_while_an_order_is_placed(
        tmp_path, monkeypatch, operation):
    """The claim of the intent, the reservations read, the reservation of the
    broker's order id, the submission audit, the intent's row read back and
    its final status: all of them, for an exit and for an open."""
    trader = _trader(tmp_path)
    try:
        call = operation(trader)
        sidecar = SidecarRecorder().install(monkeypatch)
        result = await call()
        assert result.is_success(), result.error
        on_loop, off_loop = sidecar.on_watched_thread(), sidecar.off_watched_thread()
    finally:
        close_trader(trader)
    assert not on_loop, (
        f'a transaction on the SQLite sidecar now runs on the trader\'s event-loop thread: {sorted(set(on_loop))}. '
        'The sidecar is shared with strategy_service: behind another writer the call waits up to five seconds, '
        'and for that long no fill is processed and no other order is placed')
    assert len(off_loop) >= 5, f'the recorder is not seeing the journal on this path: {off_loop}'


# --------------------------------------------------------------------------- the cure, and what it must not do

READ_TAKES_S = 3600.0        # longer than any deadline a history read could be given


class _SlowHistory:
    """The gate's order history, whose ``slow``-th read takes ``READ_TAKES_S``
    on the loop's clock - on whichever thread it is made - and then answers."""

    def __init__(self, inner, loop, slow):
        self.inner, self.loop, self.slow = inner, loop, slow
        self.reads = 0
        self.answered_at = None

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.reads != self.slow:
            return self.inner.query_since(since, event_type)
        self.loop.takes(READ_TAKES_S)
        answer = self.inner.query_since(since, event_type)
        self.answered_at = self.loop.time()
        return answer


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('slow', [1, 2, 3], ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
def test_an_opening_order_is_never_at_the_broker_before_its_order_history_has_answered(path, slow):
    """Today the read blocks the loop, so nothing can overtake it. Once it is
    made in a worker thread under a deadline, a deadline that expires must not
    be read as "no history": the rate limit and the turnover cap would switch
    themselves off for exactly as long as the trading database is held. A cure
    that raises nothing - ``asyncio.wait`` with a timeout, and an approval when
    the task is not done - passes every test that fails the read with an
    exception; it does not pass this one.

    Stated without the deadline's length or its answer: whatever was sent, was
    sent after the history had been read. A refusal sends nothing and passes.
    """
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three reads are made
            history = _SlowHistory(trader.risk_gate.event_store, loop, slow)
            trader.risk_gate.event_store = history
            if path == 'direct path':
                opening = TraderServiceApi(trader).place_order_simple(UNHELD, 'BUY', None, 40, None, market_order=True)
            else:
                opening = trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})
            await named('open', opening)
            await asyncio.sleep(READ_TAKES_S)       # a read that was left behind in a worker answers
            await placements_over()
            assert history.answered_at is not None, (
                f'the gate made {history.reads} history read(s): the slow one was never made, nothing is shown')
            early = [when for _action, _quantity, conid, when in trader.sent
                     if conid == UNHELD.conId and when < history.answered_at]
            assert not early, (
                f'an opening order reached the broker at {early[0]:g} s; the order history it depends on '
                f'answered at {history.answered_at:g} s')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('slow', [1, 2, 3], ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
def test_the_open_that_follows_a_placed_open_is_never_at_the_broker_before_its_order_history_has_answered(
        path, slow):
    """The same statement for a Trader whose gate has answered before.

    In the test above the slow read is among the first of the gate's life: a
    deadline that expires there has nothing to answer from, so a cure that
    refuses then passes it. Once an open has been placed there is something -
    the history read for THAT order, or the approval it was given - and a
    deadline answered from it sends the next open on a count that is one
    order out of date, for as long as the trading database is held.
    """
    async def main(loop):
        trader = book_trader(BOOK)

        def open_(quantity):
            if path == 'direct path':
                return TraderServiceApi(trader).place_order_simple(
                    UNHELD, 'BUY', None, quantity, None, market_order=True)
            return trader.place_expressive_order(UNHELD, 'BUY', quantity, {'order_type': 'MARKET'})

        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three reads are made
            placed = await named('first open', open_(40))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            assert at_the_broker == 1
            # the same gate, the same store: the read that is slow is one made for the NEXT open
            history = _SlowHistory(trader.risk_gate.event_store, loop, slow)
            trader.risk_gate.event_store = history
            await named('next open', open_(25))
            await asyncio.sleep(READ_TAKES_S)       # a read that was left behind in a worker answers
            await placements_over()
            assert history.answered_at is not None, (
                f'the gate made {history.reads} history read(s) for the next open: the slow one was never made, '
                'nothing is shown')
            early = [when for _action, _quantity, _conid, when in trader.sent[at_the_broker:]
                     if when < history.answered_at]
            assert not early, (
                f'the next opening order reached the broker at {early[0]:g} s; the order history it depends on '
                f'answered at {history.answered_at:g} s')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
def test_an_exit_does_not_wait_for_a_slow_order_history(path):
    """The control for the test above, and the other half of the cure: the
    history is an opening-policy input, so a reduction is at the broker at
    once, however long the history would take."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0
            history = _SlowHistory(trader.risk_gate.event_store, loop, 1)
            trader.risk_gate.event_store = history
            if path == 'direct path':
                closing = TraderServiceApi(trader).place_order_simple(SHORT, 'BUY', None, 40, None, market_order=True)
            else:
                closing = trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'})
            closed = await named('exit', closing)
            assert closed.is_success(), closed.error
            assert trader.sent == [('BUY', 40.0, SHORT.conId, 0.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
