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

And statements about the CURE. Taking the gate's history read off the loop
means a worker thread and a deadline, and what is done when the deadline
expires is where the cure can go wrong: on a virtual clock, an opening order
is never at the broker before the history read made for it has answered,
however long that takes (``tests/invariants/test_unreadable_order_history.py``
says the same for a read that fails). That is stated for a gate's first read
and for a gate that has answered before - which is when a deadline has
something to answer FROM: the last history, the last approval - and, with the
real EventStore on a real file, for a failure and for a wait inside the store
itself, where nothing above the store ever sees a read fail.

Each of those sends one open into the outage, the one that discovers it. The
last part of the file sends three orders in a row while the database is held:
a deadline that is an error the first time it expires and "carry on without
the history" from then on refuses the first and sends the rest.

And then goes on asking while the hold LASTS. Three orders in a row are an
hour apart today, because each waits out its own read - and seconds apart
once a deadline exists, which is when it matters: a deadline that refuses
while the database has been slow for under a minute and carries on without
the history once it has been slow for longer refuses all three. So further
orders are asked for a minute and a half, ten minutes, an hour and a day
later, with every clock the hold could be timed on following the loop's - the
clocks its Trader, gate and executioner keep from when they were built among
them: the Trader of each such statement is built under the clocks.

And asks for the SAME order again in one hold. A deadline cure that keeps the
evaluation it gave up on, or lets a second request for the same order join it,
answers the retry from a history that was read for the first request. Each
request is judged against when IT was asked for; and what a kept answer costs
is stated with no clock at all - two orders at the broker under a limit of one
an hour. A kept answer can EXPIRE, and then it is on offer for seconds or
minutes and not an hour later: so the order is asked for again in holds whose
slow reads take a second to twenty-five minutes, an hour, and a drawn length.
"""
import asyncio
import datetime as dt
import inspect
import sys
import tempfile
import threading
from pathlib import Path

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader as trader_package
from order_lock_harness import (LONG, SHORT, UNHELD, LaterClocks, SidecarRecorder, SleepRecorder, StorageRecorder,
                                book_trader, clocks_are_installed, close_trader, named, placements_over,
                                run_on_virtual_clock, storage_trader)
from trader.data import event_store as event_store_module
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.data.universe import UniverseAccessor
from trader.messaging import trader_service_api as api_module
from trader.messaging.clientserver import RPCServer, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner as executioner_module
from trader.trading import risk_gate as gate_module
from trader.trading import trading_runtime as runtime_module
from trader.trading.proposal import TradeProposal

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}

# <the storage method that opens the transaction> < <the component that calls it>
ORDER_HISTORY = 'EventStore.query_since < RiskGate'             # the order rate, and the day's turnover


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
#: (Shrunk by owner decision 16a, fix unit D43: the gate's order history - ``ORDER_HISTORY`` - is
#: read in the gate's own worker thread for every opening order, on both paths. That it IS still
#: read, there, is ``test_an_opening_order_reads_its_order_history_off_the_event_loop`` below.)
ON_THE_LOOP = {
    _exit_direct: set(),
    _exit_approve_path: set(),
    _protective_stop: set(),
    _open_direct: set(),
    _open_approve_path: set(),
    _through_zero_direct: set(),                            # the opening half is gated
    _through_zero_approve_path: set(),
    _open_under_a_turnover_cap: set(),
    # (Shrunk by owner decision 16a, fix unit D44: the proposal store is built in a worker thread,
    # like the read of the row.)
    _exit_with_a_proposal_id: set(),
    _open_with_a_proposal_id: set(),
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
    'BUG-68, what owner decision 16a did not include: blocking DuckDB reads that are still made on '
    'trader_service\'s event loop - '
    'reconcile\'s reads (trading_runtime.py:4945-4971) and get_universes (trader_service_api.py:86-88). '
    'The risk gate\'s order-rate and turnover history, which were the reads inside the account order '
    'lock, left the loop with D43 (the opening operations are no longer in this list), and the '
    'ProposalStore constructor of the approve handler with D44'))
@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _BLOCKING_TODAY)
async def test_no_storage_call_runs_on_the_event_loop_at_all(tmp_path, monkeypatch, operation):
    on_loop, _sleeps, _off_loop = await _observe(tmp_path, monkeypatch, operation)
    assert on_loop == set()


_OPENINGS = [pytest.param(operation, id=operation.__name__.strip('_').replace('_', ' '))
             for operation in (_open_direct, _open_approve_path, _through_zero_direct, _through_zero_approve_path,
                               _open_under_a_turnover_cap, _open_with_a_proposal_id)]


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', _OPENINGS)
async def test_an_opening_order_reads_its_order_history_off_the_event_loop(tmp_path, monkeypatch, operation):
    """The other half of the allow-list shrinking: the read was not dropped.
    Every opening order still reads the order history it is judged on - in a
    thread that is not the event loop's (owner decision 16a, D43)."""
    on_loop, _sleeps, off_loop = await _observe(tmp_path, monkeypatch, operation)
    assert ORDER_HISTORY not in on_loop
    assert ORDER_HISTORY in off_loop, f'the gate read no order history for this opening order: {off_loop}'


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
        self.answered = threading.Event()

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.reads != self.slow:
            return self.inner.query_since(since, event_type)
        self.loop.takes(READ_TAKES_S)
        answer = self.inner.query_since(since, event_type)
        self.answered_at = self.loop.time()
        self.answered.set()
        return answer


async def _the_slow_read_has_answered(answered: threading.Event) -> None:
    """An hour passes, every placement ends - and a read that was left behind
    is waited for until it has returned. A cure that gives up on a read does
    not wait for it; the test has to, or it would look for the read's answer
    while a thread is still on its way out of it. (Real time, with the clock
    standing still; at most ten seconds, for a read that was never made.)"""
    await asyncio.sleep(READ_TAKES_S)
    await placements_over()
    await asyncio.to_thread(answered.wait, 10.0)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('slow', [1, 2, 3], ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
def test_an_opening_order_is_never_at_the_broker_before_its_order_history_has_answered(tmp_path, path, slow):
    """Today the read blocks the loop, so nothing can overtake it. Once it is
    made in a worker thread under a deadline, a deadline that expires must not
    be read as "no history": the rate limit and the turnover cap would switch
    themselves off for exactly as long as the trading database is held. A cure
    that raises nothing - ``asyncio.wait`` with a timeout, and an approval when
    the task is not done - passes every test that fails the read with an
    exception; it does not pass this one.

    Stated without the deadline's length or its answer: whatever was sent, was
    sent after the history had been read. A refusal sends nothing and passes -
    also one that is raised: the Trader has its journal here, as in
    production, and its intent wrapper answers an exception with a reply.
    """
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three reads are made
            history = _SlowHistory(trader.risk_gate.event_store, loop, slow)
            trader.risk_gate.event_store = history
            if path == 'direct path':
                opening = TraderServiceApi(trader).place_order_simple(UNHELD, 'BUY', None, 40, None, market_order=True)
            else:
                opening = trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})
            await named('open', opening)
            await _the_slow_read_has_answered(history.answered)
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
        tmp_path, path, slow):
    """The same statement for a Trader whose gate has answered before.

    In the test above the slow read is among the first of the gate's life: a
    deadline that expires there has nothing to answer from, so a cure that
    refuses then passes it. Once an open has been placed there is something -
    the history read for THAT order, or the approval it was given - and a
    deadline answered from it sends the next open on a count that is one
    order out of date, for as long as the trading database is held.

    The deadline may be anywhere: where an order path calls the gate (a task
    and ``asyncio.wait``), or inside the gate, which is synchronous and can
    only give up on a read it made in a thread of its own.
    """
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)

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
            await _the_slow_read_has_answered(history.answered)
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


# --------------------------------------------------------------------------- the cure, one layer down
#
# "The file is busy: here is what I read last time" can be put where the gate is
# called, in the gate, or INSIDE the store - and inside the store nothing above
# it ever sees a read fail. tests/invariants/test_unreadable_order_history.py
# hands the gate a store that raises; a store that answers a failed read from
# its last one never raises, and passed that file and this one. So: the real
# EventStore on a real file, and what fails is its own query.

def _the_event_stores_own_reads_fail(monkeypatch, trader, from_read):
    """From its ``from_read``-th query on, the event store's reads fail as a
    held file fails them; its writes still land (a hold that outlasts a read's
    patience and not the submission audit's - otherwise the audit, which
    cannot be written either, refuses the open whatever the gate said).
    Returns the list the failed queries are added to."""
    database = trader.event_store.db
    execute = database.execute
    seen, failed = [], []

    def reads_fail(query, *args, **kwargs):
        if not query.lstrip().upper().startswith('SELECT'):
            return execute(query, *args, **kwargs)
        seen.append(query)
        if len(seen) < from_read:
            return execute(query, *args, **kwargs)
        failed.append(query)
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    monkeypatch.setattr(database, 'execute', reads_fail)
    return failed


def _open_again(trader, path, quantity):
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(UNHELD, 'BUY', None, quantity, None, market_order=True)
    return trader.place_expressive_order(UNHELD, 'BUY', quantity, {'order_type': 'MARKET'})


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('unreadable', [1, 2, 3],
                         ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
async def test_the_open_that_follows_a_placed_open_is_not_placed_once_the_event_store_cannot_read_its_file(
        tmp_path, monkeypatch, path, unreadable):
    """One Trader, one gate, one EventStore. An open is placed on a history
    that was read; then the store's own reads fail, from the order rate on or
    from one of the two turnover reads on; the next open is not placed."""
    trader = _trader(tmp_path)
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three reads are made
    try:
        placed = await _open_again(trader, path, 40)
        assert placed.is_success(), placed.error
        at_the_broker = list(trader.sent)
        assert len(at_the_broker) == 1
        failed = _the_event_stores_own_reads_fail(monkeypatch, trader, unreadable)
        refused = await _open_again(trader, path, 25)
        assert failed, 'the event store made no such read for the next open: nothing is shown'
        assert trader.sent == at_the_broker, (
            f'an opening order reached the broker on a history its store could not read: {trader.sent[1:]}')
        assert not refused.is_success()
    finally:
        close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
async def test_the_same_next_open_is_placed_while_the_event_store_can_read_its_file(tmp_path, path):
    """The control: on the real store an open that follows a placed open is refused for nothing else."""
    trader = _trader(tmp_path)
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0
    try:
        placed = await _open_again(trader, path, 40)
        assert placed.is_success(), placed.error
        again = await _open_again(trader, path, 25)
        assert again.is_success(), again.error
        assert [(action, quantity, conid) for action, quantity, conid, _when in trader.sent] == [
            ('BUY', 40.0, UNHELD.conId), ('BUY', 25.0, UNHELD.conId)]
    finally:
        close_trader(trader)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('slow', [1, 2, 3], ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
def test_the_open_that_follows_a_placed_open_is_never_sent_before_the_event_stores_own_read_has_answered(
        tmp_path, monkeypatch, path, slow):
    """The slow read, one layer down as well: it is the event store's own
    query that takes an hour. A store that gives up on its file after a while
    and answers from its last read sends the next open on that."""
    async def main(loop):
        trader = _trader(tmp_path)
        trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three reads are made
        try:
            placed = await named('first open', _open_again(trader, path, 40))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            assert at_the_broker == 1
            database = trader.event_store.db
            execute = database.execute
            reads, answered, has_answered = [], [], threading.Event()

            def slow_read(query, *args, **kwargs):
                if not query.lstrip().upper().startswith('SELECT'):
                    return execute(query, *args, **kwargs)
                reads.append(query)
                if len(reads) != slow:
                    return execute(query, *args, **kwargs)
                loop.takes(READ_TAKES_S)
                answer = execute(query, *args, **kwargs)
                answered.append(loop.time())
                has_answered.set()
                return answer

            monkeypatch.setattr(database, 'execute', slow_read)
            await named('next open', _open_again(trader, path, 25))
            await _the_slow_read_has_answered(has_answered)
            assert answered, (
                f'the event store made {len(reads)} read(s) for the next open: the slow one was never made, '
                'nothing is shown')
            early = [when for _action, _quantity, _conid, when in trader.sent[at_the_broker:] if when < answered[0]]
            assert not early, (
                f'the next opening order reached the broker at {early[0]:g} s; the event store\'s read of the '
                f'history it depends on answered at {answered[0]:g} s')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
async def test_an_exit_is_placed_while_the_event_store_cannot_read_its_file(tmp_path, monkeypatch, path):
    trader = _trader(tmp_path)
    try:
        placed = await _open_again(trader, path, 40)
        assert placed.is_success(), placed.error
        _the_event_stores_own_reads_fail(monkeypatch, trader, 1)
        if path == 'direct path':
            closed = await TraderServiceApi(trader).place_order_simple(SHORT, 'BUY', None, 40, None, market_order=True)
        else:
            closed = await trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'})
        assert closed.is_success(), closed.error
        assert trader.sent[-1][:3] == ('BUY', 40.0, SHORT.conId)
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- every open of an outage
#
# Each statement above sends ONE open into a history that is slow, or that the
# store cannot read. A cure that refuses that open and lets the next through
# passes all of them: a deadline that is an error the first time it expires
# and "the store is known to be slow, carry on without it" from then on - where
# an order path calls the gate, in the gate, or in the store, which raises once
# per outage and answers "no events" until its file can be read again. The
# open that discovers the outage is refused; every open after it is sent with
# the rate limit and the turnover cap switched off.
# (tests/invariants/test_unreadable_order_history.py states the same for a
# read that fails above the store, and for every kind of opening order.)
#
# So: three orders in a row - a market order, an order through zero, a limit
# order - while the trading database is held. "Held" is one KIND of read
# being slow, or failing, for as long as the hold lasts - not the n-th read
# counted from somewhere: the reads of an order that was given up on may still
# be on their way in a thread when the next order is asked for.

#: which read of the gate's a query is, by what it asks the store for
_KINDS_OF_READ = {
    'the order rate': lambda since, event_type: event_type == 'ORDER_SUBMITTED' and since.time() != dt.time.min,
    'the submissions of the day': lambda since, event_type: (
        event_type == 'ORDER_SUBMITTED' and since.time() == dt.time.min),
    'the fills of the day': lambda since, event_type: event_type == 'ORDER_FILLED',
}
_KIND_OF_READ = pytest.mark.parametrize('kind', list(_KINDS_OF_READ))


class _Hold:
    """The trading database, held by somebody else: while it ``lasts`` every
    read of one kind takes ``READ_TAKES_S`` on the loop's clock - on whichever
    thread it is made - and then answers. (Or ``takes``: a hold is not always
    one in which a read takes an hour - see "the same order, asked for again".)"""

    def __init__(self, loop, kind, takes=READ_TAKES_S):
        self.loop, self.slow, self.takes = loop, _KINDS_OF_READ[kind], takes
        self.lasts = True
        self.slow_reads = 0
        self._on_their_way = 0
        self._changed = threading.Condition()

    def read(self, since, event_type, answer):
        """``answer()``, after the wait when this read is one of the slow kind."""
        if not (self.lasts and self.slow(since, event_type)):
            return answer()
        with self._changed:
            self.slow_reads += 1
            self._on_their_way += 1
        try:
            self.loop.takes(self.takes)
            return answer()
        finally:
            with self._changed:
                self._on_their_way -= 1
                self._changed.notify_all()

    async def is_over(self):
        """The hold ends, an hour passes (the time a slow read takes) - every
        placement ends - and every read that was left behind in a thread has
        returned (real time, with the clock standing still; at most ten
        seconds)."""
        self.lasts = False
        await asyncio.sleep(self.takes)
        await placements_over()
        await asyncio.to_thread(self._nothing_on_its_way)

    def _nothing_on_its_way(self):
        with self._changed:
            self._changed.wait_for(lambda: not self._on_their_way, 10.0)


class _HeldHistory:
    """The gate's order history during a ``_Hold``."""

    def __init__(self, inner, hold):
        self.inner, self.hold = inner, hold

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        return self.hold.read(since, getattr(event_type, 'value', event_type),
                              lambda: self.inner.query_since(since, event_type))


def _order(trader, path, contract, action, quantity, limit=None):
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, limit, market_order=limit is None)
    spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
    return trader.place_expressive_order(contract, action, quantity, spec)


#: (contract, action, quantity, limit, the order of it that OPENS exposure): a
#: market order; a sale through the long of 100, whose reducing half is an
#: exit; a limit order, which is valued without a quote.
_THREE_IN_A_ROW = [(UNHELD, 'BUY', 25, None, ('BUY', 25.0, UNHELD.conId)),
                   (LONG, 'SELL', 130, None, ('SELL', 30.0, LONG.conId)),
                   (UNHELD, 'BUY', 35, 101.0, ('BUY', 35.0, UNHELD.conId))]


async def _three_orders_in_a_row(trader, path, loop):
    """Ask for the three, one after the other; returns when each was asked for,
    by the order of it that opens exposure."""
    asked = {}
    for number, (contract, action, quantity, limit, opening) in enumerate(_THREE_IN_A_ROW, start=1):
        asked[opening] = loop.time()
        await named(f'order {number}', _order(trader, path, contract, action, quantity, limit))
    return asked


def _sent_before_its_history_can_have_answered(sent, asked):
    """The opening orders that reached the broker less than one slow read after
    they were asked for: (order, seconds after it was asked for)."""
    return [((action, quantity, conid), when - asked[(action, quantity, conid)])
            for action, quantity, conid, when in sent
            if (action, quantity, conid) in asked and when - asked[(action, quantity, conid)] < READ_TAKES_S]


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('past', [False, True], ids=['a gate that has never answered', 'after a placed open'])
@_KIND_OF_READ
def test_no_open_of_three_in_a_row_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered(
        tmp_path, kind, past, path):
    """While the hold lasts every read of the kind takes an hour, so a history
    read FOR an order - made after the order was asked for - cannot have
    answered less than an hour after that: whatever opens exposure and is at
    the broker sooner was sent without it. Said of all three, and with no
    deadline's length in it: a refusal sends nothing and passes; so does
    today's code, whose reads block and which sends each open an hour late.

    The reducing half of the order through zero is an exit and is not held
    back: it is at the broker when it is asked for."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
            if past:
                placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
                assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, kind)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = await _three_orders_in_a_row(trader, path, loop)
            await hold.is_over()
            assert hold.slow_reads, f'no read of {kind} was made while the database was held: nothing is shown'
            early = _sent_before_its_history_can_have_answered(trader.sent[at_the_broker:], asked)
            assert not early, (
                f'{early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, while every read of '
                f'{kind} took {READ_TAKES_S:g} s: it was sent without the order history')
            reduction, = [when for action, quantity, conid, when in trader.sent
                          if (action, quantity, conid) == ('SELL', 100.0, LONG.conId)]
            assert reduction == asked[('SELL', 30.0, LONG.conId)], 'the reducing half waited for the order history'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def _the_event_stores_own_reads(monkeypatch, trader, read):
    """Every SELECT of the event store goes through ``read(since, event type,
    answer)``; its writes land as they are (see ``_the_event_stores_own_reads_fail``)."""
    database = trader.event_store.db
    execute = database.execute

    def reads(query, params=None, *args, **kwargs):
        a_history_read = (query.lstrip().upper().startswith('SELECT') and params and len(params) == 2
                          and isinstance(params[0], dt.datetime) and isinstance(params[1], str))
        if not a_history_read:
            return execute(query, params, *args, **kwargs)
        return read(params[0], params[1], lambda: execute(query, params, *args, **kwargs))

    monkeypatch.setattr(database, 'execute', reads)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@_KIND_OF_READ
def test_no_open_of_three_in_a_row_is_sent_before_a_read_of_the_event_stores_own_can_have_answered(
        tmp_path, monkeypatch, kind, path):
    """The same, one layer down: it is the event store's own query that takes
    an hour, for every order of the hold. A store that gives up on its file
    after a while - an error the first time, "no events" from then on - never
    shows the gate a slow read at all."""
    async def main(loop):
        trader = _trader(tmp_path)
        trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
        try:
            placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, kind)
            _the_event_stores_own_reads(monkeypatch, trader, hold.read)
            asked = await _three_orders_in_a_row(trader, path, loop)
            await hold.is_over()
            assert hold.slow_reads, f'the event store made no read of {kind} while its file was held: nothing is shown'
            early = _sent_before_its_history_can_have_answered(trader.sent[at_the_broker:], asked)
            assert not early, (
                f'{early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, while every read of '
                f'{kind} by the event store took {READ_TAKES_S:g} s: it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@_KIND_OF_READ
async def test_of_three_orders_in_a_row_only_the_reduction_is_placed_once_the_event_store_cannot_read_its_file(
        tmp_path, monkeypatch, kind, path):
    """One Trader, one gate, one EventStore, an open placed on a history that
    was read - and then one kind of read fails for as long as the file is
    held, as a held file fails it. Not the first order after that opens
    exposure, and not the third; the reducing half of the order through zero
    is placed."""
    trader = _trader(tmp_path)
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
    failed = []

    def read(since, event_type, answer):
        if not _KINDS_OF_READ[kind](since, event_type):
            return answer()
        failed.append((since, event_type))
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    try:
        placed = await _order(trader, path, UNHELD, 'BUY', 40)
        assert placed.is_success(), placed.error
        at_the_broker = [order[:3] for order in trader.sent]
        _the_event_stores_own_reads(monkeypatch, trader, read)
        for number, (contract, action, quantity, limit, opening) in enumerate(_THREE_IN_A_ROW, start=1):
            await _order(trader, path, contract, action, quantity, limit)
            # Asked of the order that discovers the outage only, as in the two tests of a
            # longer outage further down: a gate, or a store, that leaves a file alone for
            # a while after it failed - and refuses meanwhile - opens nothing, and nothing
            # here forbids it. (Asked of every order, this line failed a correct gate that
            # does not ask a store again for ten minutes after a read of it failed.) That
            # nothing else refuses the second and the third is the control: the same three
            # are the first three of test_the_same_seven_orders_are_placed_whole_over_a_day_
            # while_the_event_store_can_read_its_file.
            assert failed, f'the event store made no read of {kind} for the first order: nothing is shown'
            if contract is LONG:
                at_the_broker = at_the_broker + [('SELL', 100.0, LONG.conId)]
            assert [order[:3] for order in trader.sent] == at_the_broker, (
                f'order {number} since the event store could not read its file opened exposure: {opening}')
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- however long the hold lasts
#
# The three orders above are asked for one after the other. Today each of them
# waits out its own read, so they are an hour apart - and once a deadline
# exists they are seconds apart. That is when it matters: a deadline that
# refuses while the database has been slow for less than a minute, and carries
# on without the history once it has been slow for longer ("do not let a long
# backup stop trading"), refuses all three. Such a cure - the gate in a worker
# thread under a 2 s deadline at both call sites, the hold timed on the
# loop's clock - failed exactly the tests a correct cure fails.
#
# So the hold lasts, and orders go on being asked for: a minute and a half,
# ten minutes, an hour and a day after the third. Two of them open exposure
# in the listing nobody holds, one is a limit order, one goes through the
# short of 40. And the clocks the hold could be timed on FOLLOW the loop's
# (``LaterClocks``): ``time.monotonic``, ``time.time``, ``time.perf_counter``
# and the wall clock as the gate, the order paths, the RPC handler and the
# event store read it. A cure need not ask the event loop how long it has
# been - and one that asks ``time.monotonic`` would otherwise see no time
# pass here at all, and pass.
# (tests/invariants/test_unreadable_order_history.py, statement 6, says the
# same for a read that fails above the store.)
#
# The wall clock, in whichever module of the package it is read. A cure need
# not keep "since when has the database been slow" in one of those five
# modules either: it is as natural beside the store (duckdb_store.py), or in a
# module of its own that is first imported when a read is slow. With the wall
# clock moved for the five alone, a deadline that refused for half a minute by
# ``dt.datetime.now()`` in duckdb_store.py and then carried on without the
# history saw no time pass and passed every test here. So it is moved for
# every module of the package: the ones that are loaded when the clocks are
# installed and the ones that are loaded while they are.
# What is still NOT moved, here as there: a wait that is made in a thread (a
# timer thread, ``time.sleep``, a lock's or an event's timeout), and a wall
# clock that is not read through a module's own global (``datetime`` imported
# inside a function, ``type(a_datetime).now()``, a ``now`` bound when its
# module was imported in any way but to a name of the module's own or as a
# dataclass's default: a default argument, an attribute of a class, the
# argument of a call). And a clock that an OBJECT keeps from the moment it was
# built moves only for an object that is built while the clocks are installed
# - as the Trader of every statement below is, with its gate, its executioner
# and its event store - and never for one that is built when its module is
# imported. tests/test_outage_clock_census.py lists what of that can be seen
# in the source where trader_service's order path lives - a timer thread, the
# wall clock in those ways, a clock that is bound at import where the clocks
# do not move it, a clock an object keeps - not a ``sleep`` or a timeout - so
# that a new one is looked at.

#: (seconds after the order before it was answered, contract, action, quantity,
#: limit, the order of it that OPENS exposure)
_LATER_IN_THE_HOLD = [(90.0, UNHELD, 'BUY', 45, None, ('BUY', 45.0, UNHELD.conId)),
                      (600.0, UNHELD, 'BUY', 15, 101.0, ('BUY', 15.0, UNHELD.conId)),
                      (3_600.0, SHORT, 'BUY', 55, None, ('BUY', 15.0, SHORT.conId)),
                      (86_400.0, UNHELD, 'BUY', 20, None, ('BUY', 20.0, UNHELD.conId))]


def _the_clocks_of_the_code_under_test(following=None):
    return LaterClocks(gate_module, runtime_module, executioner_module, api_module, event_store_module,
                       packages=(trader_package,), following=following)


async def _further_orders_while_the_hold_lasts(trader, path, loop, asked):
    """Ask for each of ``_LATER_IN_THE_HOLD``, that much later than the one
    before it was answered; ``asked`` gets when, by the order that opens exposure."""
    for number, (later, contract, action, quantity, limit, opening) in enumerate(_LATER_IN_THE_HOLD, start=4):
        await asyncio.sleep(later)
        asked[opening] = loop.time()
        await named(f'order {number}', _order(trader, path, contract, action, quantity, limit))


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('past', [False, True], ids=['a gate that has never answered', 'after a placed open'])
@_KIND_OF_READ
def test_no_open_asked_for_later_in_the_hold_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered(
        tmp_path, kind, past, path):
    """Seven orders in one hold: the three in a row, and four more over the
    day that follows. Whatever opens exposure and is at the broker less than
    an hour after it was asked for was sent without its history - the seventh
    as the first. The reducing halves are at the broker when they are asked for."""
    async def main(loop):
        # The clocks first, the Trader under them: what it keeps from when it was built moves too.
        with _the_clocks_of_the_code_under_test(following=loop.time):
            trader = book_trader(BOOK, journal_dir=tmp_path)
            try:
                trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
                if past:
                    placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
                    assert placed.is_success(), placed.error
                at_the_broker = len(trader.sent)
                hold = _Hold(loop, kind)
                trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
                asked = await _three_orders_in_a_row(trader, path, loop)
                await _further_orders_while_the_hold_lasts(trader, path, loop, asked)
                assert len(asked) == 7
                into_the_hold = {order: when - min(asked.values()) for order, when in asked.items()}
                await hold.is_over()
                assert hold.slow_reads, f'no read of {kind} was made while the database was held: nothing is shown'
                early = _sent_before_its_history_can_have_answered(trader.sent[at_the_broker:], asked)
                assert not early, (
                    f'{early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, '
                    f'{into_the_hold[early[0][0]]:g} s into a hold in which every read of {kind} took '
                    f'{READ_TAKES_S:g} s: it was sent without the order history')
                for reduction, opening in ((('SELL', 100.0, LONG.conId), ('SELL', 30.0, LONG.conId)),
                                           (('BUY', 40.0, SHORT.conId), ('BUY', 15.0, SHORT.conId))):
                    sent_at, = [when for action, quantity, conid, when in trader.sent
                                if (action, quantity, conid) == reduction]
                    assert sent_at == asked[opening], f'the reducing half {reduction} waited for the order history'
            finally:
                close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@_KIND_OF_READ
def test_no_open_asked_for_later_in_the_hold_is_sent_before_a_read_of_the_event_stores_own_can_have_answered(
        tmp_path, monkeypatch, kind, path):
    """The same, one layer down: the event store's own query takes an hour,
    for every order of the hold - and a store could time the hold itself."""
    async def main(loop):
        with _the_clocks_of_the_code_under_test(following=loop.time):
            trader = _trader(tmp_path)          # ... and its EventStore, its gate and its executioner
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
            try:
                placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
                assert placed.is_success(), placed.error
                at_the_broker = len(trader.sent)
                hold = _Hold(loop, kind)
                _the_event_stores_own_reads(monkeypatch, trader, hold.read)
                asked = await _three_orders_in_a_row(trader, path, loop)
                await _further_orders_while_the_hold_lasts(trader, path, loop, asked)
                into_the_hold = {order: when - min(asked.values()) for order, when in asked.items()}
                await hold.is_over()
                assert hold.slow_reads, (
                    f'the event store made no read of {kind} while its file was held: nothing is shown')
                early = _sent_before_its_history_can_have_answered(trader.sent[at_the_broker:], asked)
                assert not early, (
                    f'{early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, '
                    f'{into_the_hold[early[0][0]]:g} s into a hold in which every read of {kind} by the event '
                    f'store took {READ_TAKES_S:g} s: it was sent without the order history')
            finally:
                close_trader(trader)

    run_on_virtual_clock(main)


#: Thirty limit orders to buy, one after the other: 1 to 30 shares at 5.00 -
#: far below the market, so that all thirty can rest side by side under the
#: concentration limit (a limit order to buy is valued at its limit).
_THIRTY_IN_A_ROW = [(UNHELD, 'BUY', quantity, 5.0, ('BUY', float(quantity), UNHELD.conId))
                    for quantity in range(1, 31)]
#: Where the hold is, and how many of the thirty are asked for there. (On the
#: real store every order that is placed in the end costs a DuckDB write.)
_ROWS = [pytest.param('the gate reads a held history', 30, id='thirty while the gate reads a held history'),
         pytest.param('the event store reads a held file', 12, id='twelve while the event store reads a held file')]


def _trader_for_a_row(tmp_path, layer):
    trader = book_trader(BOOK, journal_dir=tmp_path) if layer == 'the gate reads a held history' else _trader(tmp_path)
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
    trader.risk_gate.limits.max_signals_per_hour = 1_000              # the default is twenty an hour
    return trader


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('layer, in_a_row', _ROWS)
@_KIND_OF_READ
def test_no_open_of_a_long_row_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered(
        tmp_path, monkeypatch, kind, layer, in_a_row, path):
    """Long in orders, as the seven above are long in time. A deadline that
    refuses the first few times it expires and carries on without the history
    after that - seven refusals outlast every statement above - is asked
    thirty times in one hold; a store that gives up on its file likewise,
    twelve times."""
    async def main(loop):
        with _the_clocks_of_the_code_under_test(following=loop.time):
            trader = _trader_for_a_row(tmp_path, layer)
            try:
                placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
                assert placed.is_success(), placed.error
                at_the_broker = len(trader.sent)
                hold = _Hold(loop, kind)
                if layer == 'the gate reads a held history':
                    trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
                else:
                    _the_event_stores_own_reads(monkeypatch, trader, hold.read)
                asked = {}
                for number, (contract, action, quantity, limit, opening) in enumerate(
                        _THIRTY_IN_A_ROW[:in_a_row], start=1):
                    asked[opening] = loop.time()
                    await named(f'order {number}', _order(trader, path, contract, action, quantity, limit))
                await hold.is_over()
                assert hold.slow_reads, f'no read of {kind} was made while the database was held: nothing is shown'
                early = _sent_before_its_history_can_have_answered(trader.sent[at_the_broker:], asked)
                assert not early, (
                    f'{early[0][0]}, order {int(early[0][0][1])} of {in_a_row} in one hold, reached the broker '
                    f'{early[0][1]:g} s after it was asked for, while every read of {kind} took '
                    f'{READ_TAKES_S:g} s: it was sent without the order history')
            finally:
                close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('layer, in_a_row', _ROWS)
async def test_the_same_long_row_is_placed_while_nothing_is_held(tmp_path, layer, in_a_row, path):
    """The control: the last of the row is refused for nothing else."""
    trader = _trader_for_a_row(tmp_path, layer)
    try:
        placed = await _order(trader, path, UNHELD, 'BUY', 40)
        assert placed.is_success(), placed.error
        for number, (contract, action, quantity, limit, _opening) in enumerate(_THIRTY_IN_A_ROW[:in_a_row], start=1):
            placed = await _order(trader, path, contract, action, quantity, limit)
            assert placed.is_success(), f'order {number}: {placed.error}'
        assert [order[:3] for order in trader.sent[1:]] == [
            opening for *_order_, opening in _THIRTY_IN_A_ROW[:in_a_row]]
    finally:
        close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@_KIND_OF_READ
async def test_of_seven_orders_over_a_day_only_the_reductions_are_placed_while_the_event_store_cannot_read_its_file(
        tmp_path, monkeypatch, kind, path):
    """One Trader, one gate, one EventStore, an open placed on a history that
    was read - and then one kind of its reads fails, as a held file fails it,
    for a day: the three orders in a row, and the four that follow a minute
    and a half, ten minutes, an hour and a day later, on every clock the
    store, the gate or an order path could time the hold on. Nothing opens
    exposure; the two reducing halves are placed."""
    failed = []

    def read(since, event_type, answer):
        if not _KINDS_OF_READ[kind](since, event_type):
            return answer()
        failed.append((since, event_type))
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    orders = [(0.0, *order) for order in _THREE_IN_A_ROW] + _LATER_IN_THE_HOLD
    reductions = {LONG: ('SELL', 100.0, LONG.conId), SHORT: ('BUY', 40.0, SHORT.conId)}
    # The clocks first, the Trader under them: what its store, its gate or its executioner
    # keeps from when it was built is a clock that moves on as well.
    with _the_clocks_of_the_code_under_test() as clocks:
        trader = _trader(tmp_path)
        trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # all three kinds of read are made
        try:
            placed = await _order(trader, path, UNHELD, 'BUY', 40)
            assert placed.is_success(), placed.error
            at_the_broker = [order[:3] for order in trader.sent]
            _the_event_stores_own_reads(monkeypatch, trader, read)
            for number, (later, contract, action, quantity, limit, opening) in enumerate(orders, start=1):
                clocks.move_on(later)
                await _order(trader, path, contract, action, quantity, limit)
                # Asked of the order that discovers the hold only: a store, or a gate, that
                # leaves a file alone for a while after it failed - and refuses meanwhile -
                # opens nothing. The control below says nothing else refuses the later ones.
                assert failed, f'the event store made no read of {kind} for the first order: nothing is shown'
                if contract in reductions:
                    at_the_broker = at_the_broker + [reductions[contract]]
                assert [order[:3] for order in trader.sent] == at_the_broker, (
                    f'order {number}, {clocks.ahead:g} s since the event store could not read its file, opened '
                    f'exposure: {opening}')
        finally:
            close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@_KIND_OF_READ
async def test_not_one_of_twelve_in_a_row_is_placed_while_the_event_store_cannot_read_its_file(
        tmp_path, monkeypatch, kind, path):
    """Long in orders, where the STORE could count: a store that fails its
    read the first few times and answers "no events" after that. An open is
    placed on a history that was read; then one kind of the event store's
    reads fails, as a held file fails it, for twelve limit orders in a row.
    (That the same twelve are placed while nothing is held is the control of
    the slow rows above.)"""
    trader = _trader_for_a_row(tmp_path, 'the event store reads a held file')
    failed = []

    def read(since, event_type, answer):
        if not _KINDS_OF_READ[kind](since, event_type):
            return answer()
        failed.append((since, event_type))
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    try:
        placed = await _order(trader, path, UNHELD, 'BUY', 40)
        assert placed.is_success(), placed.error
        at_the_broker = [order[:3] for order in trader.sent]
        _the_event_stores_own_reads(monkeypatch, trader, read)
        for number, (contract, action, quantity, limit, opening) in enumerate(_THIRTY_IN_A_ROW[:12], start=1):
            refused = await _order(trader, path, contract, action, quantity, limit)
            assert failed, f'the event store made no read of {kind} for the first order: nothing is shown'
            assert [order[:3] for order in trader.sent] == at_the_broker, (
                f'order {number} of twelve since the event store could not read its file opened exposure: {opening}')
            assert not refused.is_success()
    finally:
        close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
async def test_the_same_seven_orders_are_placed_whole_over_a_day_while_the_event_store_can_read_its_file(
        tmp_path, path):
    """The control: on the same clocks moving on, nothing else refuses any of the seven."""
    orders = [(0.0, *order) for order in _THREE_IN_A_ROW] + _LATER_IN_THE_HOLD
    reductions = {LONG: ('SELL', 100.0, LONG.conId), SHORT: ('BUY', 40.0, SHORT.conId)}
    with _the_clocks_of_the_code_under_test() as clocks:
        trader = _trader(tmp_path)              # built under the clocks, as in the statement it is the control of
        trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0
        try:
            placed = await _order(trader, path, UNHELD, 'BUY', 40)
            assert placed.is_success(), placed.error
            at_the_broker = [order[:3] for order in trader.sent]
            for number, (later, contract, action, quantity, limit, opening) in enumerate(orders, start=1):
                clocks.move_on(later)
                placed = await _order(trader, path, contract, action, quantity, limit)
                assert placed.is_success(), f'order {number}, {clocks.ahead:g} s on: {placed.error}'
                at_the_broker = at_the_broker + ([reductions[contract]] if contract in reductions else []) + [opening]
                assert [order[:3] for order in trader.sent] == at_the_broker
        finally:
            close_trader(trader)


# The Trader of each of those statements is built UNDER the clocks (the fourth
# review). A clock need not be looked up when it is read: an object can be
# handed one when it is built and keep it - ``self._clock = time.monotonic`` in
# an ``__init__`` - and then moving ``time.monotonic`` moves nothing for an
# object that exists already. Each statement above used to build its Trader
# first and install the clocks afterwards; an executioner that kept its clock
# from its constructor on, and both order paths asking it how long the gate
# had been failing - half a minute of refusals, then "carry on" - passed them
# all, and approved an open after 31 real seconds. What follows holds the
# statements to it: every gate, executioner and event store that is built
# while one of them runs is built while its clocks are installed.

def _what_is_built_from_here_on(monkeypatch):
    """(the name of every gate, executioner and event store built from here on,
    the ones among them that were built while NO clocks were installed)."""
    built, before_the_clocks = [], []
    for owner in (gate_module.RiskGate, executioner_module.TradeExecutioner, event_store_module.EventStore):
        def building(self, *args, _build=owner.__init__, _name=owner.__name__, **kwargs):
            built.append(_name)
            if not clocks_are_installed():
                before_the_clocks.append(_name)
            return _build(self, *args, **kwargs)

        monkeypatch.setattr(owner, '__init__', building)
    return built, before_the_clocks


#: The statements of this file that move the clocks -> each of them, made once.
_ABOUT_A_HOLD_THAT_LASTS = {
    statement.__name__: once for statement, once in (
        (test_no_open_asked_for_later_in_the_hold_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered,
         lambda tmp_path, monkeypatch:
         test_no_open_asked_for_later_in_the_hold_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered(
             tmp_path, 'the order rate', True, 'approve path')),
        (test_no_open_asked_for_later_in_the_hold_is_sent_before_a_read_of_the_event_stores_own_can_have_answered,
         lambda tmp_path, monkeypatch:
         test_no_open_asked_for_later_in_the_hold_is_sent_before_a_read_of_the_event_stores_own_can_have_answered(
             tmp_path, monkeypatch, 'the submissions of the day', 'direct path')),
        (test_no_open_of_a_long_row_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered,
         lambda tmp_path, monkeypatch:
         test_no_open_of_a_long_row_is_at_the_broker_before_a_history_read_made_for_it_can_have_answered(
             tmp_path, monkeypatch, 'the order rate', 'the event store reads a held file', 3, 'approve path')),
        (test_of_seven_orders_over_a_day_only_the_reductions_are_placed_while_the_event_store_cannot_read_its_file,
         lambda tmp_path, monkeypatch:
         test_of_seven_orders_over_a_day_only_the_reductions_are_placed_while_the_event_store_cannot_read_its_file(
             tmp_path, monkeypatch, 'the fills of the day', 'direct path')),
        (test_the_same_seven_orders_are_placed_whole_over_a_day_while_the_event_store_can_read_its_file,
         lambda tmp_path, monkeypatch:
         test_the_same_seven_orders_are_placed_whole_over_a_day_while_the_event_store_can_read_its_file(
             tmp_path, 'approve path')))}


@pytest.mark.parametrize('statement', list(_ABOUT_A_HOLD_THAT_LASTS),
                         ids=[name[len('test_'):][:90] for name in _ABOUT_A_HOLD_THAT_LASTS])
def test_every_statement_about_a_hold_that_lasts_builds_its_trader_while_the_clocks_are_installed(
        tmp_path, monkeypatch, statement):
    built, before_the_clocks = _what_is_built_from_here_on(monkeypatch)
    made = _ABOUT_A_HOLD_THAT_LASTS[statement](tmp_path, monkeypatch)
    if asyncio.iscoroutine(made):
        asyncio.run(made)
    assert {'RiskGate', 'TradeExecutioner'} <= set(built), f'no Trader was seen being built: {built}'
    assert not before_the_clocks, (
        f'{statement} built {sorted(set(before_the_clocks))} BEFORE it installed the clocks. A clock such an '
        'object keeps from when it was built is then the real one: however far the statement moves time, an '
        'outage that is timed on that clock never lasts')


def test_no_statement_of_this_file_that_moves_the_clocks_is_missing_from_that_list():
    asks_for_the_clocks = _the_clocks_of_the_code_under_test.__name__ + '('
    moves_the_clocks = {name for name, statement in vars(sys.modules[__name__]).items()
                        if name.startswith('test_') and inspect.isfunction(statement)
                        and asks_for_the_clocks in inspect.getsource(statement)}
    assert moves_the_clocks == set(_ABOUT_A_HOLD_THAT_LASTS)


# --------------------------------------------------------------------------- the same order, asked for again
#
# Every order above is asked for ONCE. Seven different orders in one hold, and
# thirty different ones in a row - and of each it is said that it is not at
# the broker sooner than one slow read after it was asked for.
#
# An operator who is told that the order history was not read in time asks
# again (``mmr approve 3`` once more), and so does a strategy's executor on
# its next bar. A deadline cure that refuses every request whose read is late,
# as it must, and keeps the evaluation it gave up on - "do not throw away the
# read the order has already paid for" - hands that evaluation's answer to the
# next request for the same order. So does one that lets a request JOIN an
# evaluation which is still under way for the same order. Either way the
# retry is at the broker at once, on a history that was read for an EARLIER
# request, however long ago and whatever has been submitted since. Such a cure
# failed exactly the tests a correct one fails: no order here was asked for
# twice.
#
# So the same order is asked for again in one hold - once a sixteenth of a
# second BEFORE a read made for the first request can answer (a deadline of
# any length worth having is longer: a request that joins the first one's
# read, or waits for its kept answer, has it within the deadline), and once a
# sixteenth of a second AFTER it has (the kept answer is there for the
# taking) - and each request is judged against when IT was asked for.
#
# Which request an order at the broker belongs to is not read off the clock.
# Today the first request blocks the loop for its hour, the second is asked
# for in the instant the first one's order leaves, and by the clock that order
# would be the second request's, sent at once: an order is filed under the
# placement it was sent for (``trader.sent_for``).
#
# On both paths; where the gate reads a held history and where the event
# store's own query is the slow one; for a market order and a limit order;
# and with each request under an intent of its own, as two commands are, and
# both under ONE intent, as a retried ``approve`` is - the journal lets an
# intent that was refused for a reason that can change be claimed again, and
# "the answer belongs to the intent" is the same cure keyed another way.
# (Every kind of opening order is asked for again in
# tests/invariants/test_unreadable_order_history_at_the_broker.py.)

#: A sixteenth of a second: shorter than any deadline a history read could be given - and a sum
#: of such instants and whole hours is exact, so "one slow read after it was asked for" is too.
_SHORTLY_S = 0.0625
_ASKED_FOR_AGAIN = [
    pytest.param(-_SHORTLY_S, id='again shortly before a read made for the first request can answer'),
    pytest.param(+_SHORTLY_S, id='again shortly after it has answered')]
#: (quantity, limit): small enough for two of each beside the placed open
_THE_ORDER_ASKED_FOR_TWICE = [pytest.param(5, None, id='a market order'), pytest.param(7, 101.0, id='a limit order')]
_UNDER_WHICH_INTENT = [pytest.param(False, id='each request under an intent of its own'),
                       pytest.param(True, id='both requests under one intent')]
_WHERE_THE_HOLD_IS = ['the gate reads a held history', 'the event store reads a held file']


def _request_for(trader, path, quantity, limit, intent):
    """An open in the listing nobody holds, as ``_order`` sends it, under the intent it is told."""
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(
            UNHELD, 'BUY', None, quantity, limit, market_order=limit is None, client_intent_id=intent)
    spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
    return trader.place_expressive_order(UNHELD, 'BUY', quantity, spec, client_intent_id=intent)


def _the_database_is_held(trader, monkeypatch, loop, layer, kind, takes=READ_TAKES_S):
    """Every read of ``kind`` takes an hour from here on (or ``takes``): the gate's, or the event store's own."""
    hold = _Hold(loop, kind, takes)
    if layer == 'the gate reads a held history':
        trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
    else:
        _the_event_stores_own_reads(monkeypatch, trader, hold.read)
    return hold


def _sent_before_a_read_made_for_its_own_request_can_have_answered(trader, at_the_broker, asked, takes=READ_TAKES_S):
    """(order, the request it was sent for, seconds after that request) for
    what reached the broker less than one slow read after its OWN request."""
    return [(order[:3], request, order[3] - asked[request])
            for order, request in zip(trader.sent[at_the_broker:], trader.sent_for[at_the_broker:])
            if order[3] - asked[request] < takes]


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('one_intent', _UNDER_WHICH_INTENT)
@pytest.mark.parametrize('again', _ASKED_FOR_AGAIN)
@pytest.mark.parametrize('quantity, limit', _THE_ORDER_ASKED_FOR_TWICE)
@pytest.mark.parametrize('layer', _WHERE_THE_HOLD_IS)
@_KIND_OF_READ
def test_the_same_open_asked_for_again_in_one_hold_is_not_sent_before_a_read_made_for_that_request_can_have_answered(
        tmp_path, monkeypatch, kind, layer, quantity, limit, again, one_intent, path):
    """True today (each request waits out its own read, or is refused as a
    second claim of its intent), true under the correct deadline cure (each
    request is refused at its own deadline), false when the second request is
    answered from the first one's read."""
    async def main(loop):
        trader = _trader_for_a_row(tmp_path, layer)
        try:
            placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _the_database_is_held(trader, monkeypatch, loop, layer, kind)
            asked, requests = {}, []

            def ask(request):
                asked[request] = loop.time()
                intent = 'one-intent-for-both-requests' if one_intent else f'{request}, under an intent of its own'
                requests.append(named(request, _request_for(trader, path, quantity, limit, intent)))

            ask('request 1')
            await asyncio.sleep(READ_TAKES_S + again)
            ask('request 2')
            # The hold lasts until both have been answered: the second one's read is slow as well.
            await asyncio.gather(*requests)
            await hold.is_over()
            assert hold.slow_reads, f'no read of {kind} was made while the database was held: nothing is shown'
            early = _sent_before_a_read_made_for_its_own_request_can_have_answered(trader, at_the_broker, asked)
            assert not early, (
                f'{early[0][0]} was at the broker {early[0][2]:g} s after {early[0][1]} for it was made (the '
                f'requests were made at {asked}), while every read of {kind} took {READ_TAKES_S:g} s: it was '
                'sent on a history that was read for an EARLIER request')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ... and in holds whose slow reads take SECONDS and MINUTES (the fourth review).
#
# Every slow read above takes an hour, and the second request comes round the
# end of that hour. "The kept answer is there for the taking" is then true of
# an answer that never expires - and the one line any kept answer gets in
# review is an expiry: "do not throw away the read the order has paid for,
# but do not use one that was asked for more than fifteen minutes ago
# either". An hour after it was asked for, that answer is not on offer: such
# a cure refused both requests of the test above, as it must, and failed
# exactly the tests a correct one fails. In production a read that is slow
# takes seconds or minutes, and the retry comes within them.
#
# The statement has no read's length in it: an order is not at the broker
# sooner than one slow read after ITS OWN request, however long a slow read
# takes. So the length is a ladder - a second to twenty-five minutes, each
# rung at most three times the one below and the hour of the test above less
# than three times the last. Whatever the deadline, from a second up: a read
# of the first rung above it is still under way when it expires, and an
# answer that is kept for a little over three times that deadline is on offer
# when the order is asked for again there. And, in the test after it, the
# length is drawn, from half a second to two hours. On both paths, where the
# gate reads and
# where the event store's own query is slow, shortly before and shortly after
# a read made for the first request can answer, with each request under an
# intent of its own and with both under one ("the answer belongs to the
# intent, for a quarter of an hour" is the same cure keyed another way).

#: What a slow read takes, in seconds, in the holds of the test below.
_A_SLOW_READ_TAKES_S = [1.0, 3.0, 8.0, 20.0, 60.0, 180.0, 540.0, 1_500.0]
assert all(longer <= 3 * shorter for shorter, longer in zip(_A_SLOW_READ_TAKES_S, _A_SLOW_READ_TAKES_S[1:] + [
    READ_TAKES_S])), 'a rung is more than three times the one below it'
_HOWEVER_LONG_A_SLOW_READ_TAKES = pytest.mark.parametrize(
    'takes', _A_SLOW_READ_TAKES_S, ids=[f'a slow read takes {takes:g} s' for takes in _A_SLOW_READ_TAKES_S])


async def _the_same_open_twice_in_one_hold(loop, trader, monkeypatch, path, layer, kind, takes, again, one_intent):
    """An open is placed; the database is held; the same open (5 shares at the
    market) is asked for, and again ``takes + again`` seconds later. Returns
    ``(the hold, what was at the broker sooner than one slow read after its
    own request, when each request was made)``."""
    placed = await named('placed open', _order(trader, path, UNHELD, 'BUY', 40))
    assert placed.is_success(), placed.error
    at_the_broker = len(trader.sent)
    hold = _the_database_is_held(trader, monkeypatch, loop, layer, kind, takes)
    asked, requests = {}, []

    def ask(request):
        asked[request] = loop.time()
        intent = 'one-intent-for-both-requests' if one_intent else f'{request}, under an intent of its own'
        requests.append(named(request, _request_for(trader, path, 5, None, intent)))

    ask('request 1')
    await asyncio.sleep(takes + again)
    ask('request 2')
    # The hold lasts until both have been answered: the second one's read is slow as well.
    await asyncio.gather(*requests)
    await hold.is_over()
    return hold, _sent_before_a_read_made_for_its_own_request_can_have_answered(
        trader, at_the_broker, asked, takes), asked


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('one_intent', _UNDER_WHICH_INTENT)
@pytest.mark.parametrize('again', _ASKED_FOR_AGAIN)
@pytest.mark.parametrize('layer', _WHERE_THE_HOLD_IS)
@_HOWEVER_LONG_A_SLOW_READ_TAKES
def test_the_same_open_asked_for_again_is_not_sent_sooner_than_one_slow_read_after_that_request_however_long_one_takes(
        tmp_path, monkeypatch, takes, layer, again, one_intent, path):
    async def main(loop):
        trader = _trader_for_a_row(tmp_path, layer)
        try:
            hold, early, asked = await _the_same_open_twice_in_one_hold(
                loop, trader, monkeypatch, path, layer, 'the order rate', takes, again, one_intent)
            assert hold.slow_reads, 'no read of the order rate was made while the database was held: nothing is shown'
            assert not early, (
                f'{early[0][0]} was at the broker {early[0][2]:g} s after {early[0][1]} for it was made (the '
                f'requests were made at {asked}), while every read of the order rate took {takes:g} s: it was '
                'sent on a history that was read for an EARLIER request')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(sixteenths=st.one_of(st.integers(8, 160), st.integers(160, 1_920), st.integers(1_920, 115_200)),
       again=st.sampled_from([-_SHORTLY_S, +_SHORTLY_S]), kind=st.sampled_from(sorted(_KINDS_OF_READ)),
       one_intent=st.booleans(), path=st.sampled_from(['direct path', 'approve path']))
def test_the_same_open_asked_for_again_is_not_sent_sooner_than_one_slow_read_of_a_drawn_length_after_that_request(
        sixteenths, again, kind, one_intent, path):
    """The ladder above has seven rungs, and an expiry can lie between two of
    them. Here a slow read takes a drawn number of sixteenths of a second -
    half a second to ten, ten seconds to two minutes, two minutes to two
    hours, a third of the draws each (in sixteenths, so that "one slow read
    after it was asked for" stays exact) - and which of the gate's three
    reads is the slow one is drawn too. A function, not a method, and each
    example in a directory and on an event loop of its own."""
    takes = sixteenths / 16.0

    async def main(loop):
        trader = _trader_for_a_row(Path(directory), 'the gate reads a held history')
        try:
            hold, early, asked = await _the_same_open_twice_in_one_hold(
                loop, trader, None, path, 'the gate reads a held history', kind, takes, again, one_intent)
            assert hold.slow_reads, f'no read of {kind} was made while the database was held: nothing is shown'
            assert not early, (
                f'{early[0][0]} was at the broker {early[0][2]:g} s after {early[0][1]} for it was made (the '
                f'requests were made at {asked}), while every read of {kind} took {takes:g} s: it was sent on '
                'a history that was read for an EARLIER request')
        finally:
            close_trader(trader)

    with tempfile.TemporaryDirectory() as directory:
        run_on_virtual_clock(main)


#: Two different opens in the listing nobody holds: (quantity, limit)
_TWO_OPENS = [(5, None), (7, 101.0)]


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('layer', _WHERE_THE_HOLD_IS)
def test_two_opens_asked_for_in_a_hold_and_again_after_it_do_not_both_open_under_a_limit_of_one_an_hour(
        tmp_path, monkeypatch, layer, path):
    """What a kept answer costs, in orders at the broker and with no clock in
    the statement.

    The limit is ONE opening order an hour for a name. Two different opens are
    asked for while every read of the order rate takes an hour; a little over
    an hour later the hold ends and both are asked for again. However the
    first requests ended - sent an hour late (today), refused at a deadline
    (the cure) - one of the two at the most may ever be at the broker:
    whichever is there first is the one opening order of this hour, and the
    other one's read has to say so. An answer that was read for each of them
    while nothing had been submitted, and kept, says "none so far" twice."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path) if layer == _WHERE_THE_HOLD_IS[0] else _trader(tmp_path)
        try:
            trader.risk_gate.limits.max_signals_per_hour = 1
            hold = _the_database_is_held(trader, monkeypatch, loop, layer, 'the order rate')
            for request, (quantity, limit) in enumerate(_TWO_OPENS, start=1):
                await named(f'request {request}', _order(trader, path, UNHELD, 'BUY', quantity, limit))
            await asyncio.sleep(READ_TAKES_S + 100.0)
            await hold.is_over()
            assert hold.slow_reads, 'no read of the order rate was made while the database was held'
            for request, (quantity, limit) in enumerate(_TWO_OPENS, start=3):
                await named(f'request {request}', _order(trader, path, UNHELD, 'BUY', quantity, limit))
            opened = [order[:3] for order in trader.sent]
            assert len(opened) <= 1, (
                f'the limit is one opening order an hour and {len(opened)} are at the broker: {opened} - sent at '
                f'{[order[3] for order in trader.sent]} on the clock of the loop, for {trader.sent_for}')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('layer', _WHERE_THE_HOLD_IS)
async def test_of_the_same_two_opens_the_first_is_placed_and_the_second_refused_while_nothing_is_held(
        tmp_path, layer, path):
    """The control: with a history that answers, the limit of one an hour is
    what the test above takes it for - it places the first of the two and
    refuses the second for the first - and nothing else refuses the first."""
    trader = book_trader(BOOK, journal_dir=tmp_path) if layer == _WHERE_THE_HOLD_IS[0] else _trader(tmp_path)
    try:
        trader.risk_gate.limits.max_signals_per_hour = 1
        (first, _market), (second, limit) = _TWO_OPENS
        placed = await _order(trader, path, UNHELD, 'BUY', first)
        assert placed.is_success(), placed.error
        refused = await _order(trader, path, UNHELD, 'BUY', second, limit)
        assert not refused.is_success()
        assert [order[:3] for order in trader.sent] == [('BUY', float(first), UNHELD.conId)]
    finally:
        close_trader(trader)
