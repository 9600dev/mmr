"""A strategy's own SELL while it is not RUNNING, from the worker's result to the broker.

Owner decision 36 (2026-12-13; BUG-39, the RUNNING half): a strategy's own SELL
of what the executor holds for it is executed whether or not the strategy is
RUNNING; "the kill switch still stops it". It was built once as one branch of
``trader.trading.signal_decision.decide`` and WITHDRAWN in review: executed,
the SELL takes the executor's close, and with that close came its weaknesses
in an outage, a close that goes out after the kill switch was set, and the SELL
of a retired deployment selling its successor's holding. This file then stated
what the holding of such a strategy kept, scenario by scenario, and the owner
was asked. The answers (2026-12-15):

* Q08, "After repairs, then accept": "Built after the units that repair a
  refused send and a lost reply; the two cases they leave (a request the
  trader never received, a socket drop after the stop's cancel) are accepted
  as for a running strategy."
* Q09, "Accepted closes go out": "The switch stops new strategy decisions; a
  close accepted before it still completes, as time exits and stops do."
* A retired deployment keeps the skip (owner decision 22: "no more signals;
  time exits and stop remain").

So this file now states, through both services:

1. THE SELL OF A STOPPED STRATEGY CLOSES ITS HOLDING - in every state that is
   not RUNNING: the stop cancelled, one SELL for the attributed quantity.
2. IN AN OUTAGE IT IS THE CLOSE OF A RUNNING STRATEGY. The same walk is made
   by a strategy that is RUNNING and by one that is not, and everything that
   crossed the IB adapter, everything left working and both operator answers
   are equal at every point. What that close IS in each outage is the
   executor's close path and is not written down here as a requirement (other
   units own it). As measured on 2026-12-15, for the record:
     - no reply to the placement (the trader never received the request): the
       stop is cancelled, nothing is placed, the close stays UNKNOWN; the time
       exit places nothing and the operator's close through the executor
       answers PENDING. ACCEPTED by Q08, first case.
     - the socket drops after the stop's cancel: no stop until the reconnect,
       then the SELL goes out. ACCEPTED by Q08, second case.
     - the gateway refuses the send (ib_async's own proof that nothing left
       the process, ``OrderNotSent``): the close is filed REJECTED, the stop is
       put back, the close is attempted again while the outage lasts, and the
       holding's exit goes out once it is over. The repair Q08 waited for.
     - no receipt comes back for the send (a plain ``ConnectionError`` from
       the adapter - what this file called "the gateway refuses the send"
       until the proof existed): the trader cannot say what was sent; the stop
       is cancelled, nothing is placed, the close stays UNKNOWN, as in the
       first case.
     - the executor cannot write its journal: the SELL goes out as an
       emergency order beside the stop, and the stop is cancelled once that
       SELL is seen filled (owner answer Q07).
3. THE KILL SWITCH. A SELL that arrives while the switch is set is not
   executed, in any state. A close the executor accepted before the switch was
   set - here: while the position could not be read - goes out when the read
   recovers, the switch set (Q09).
4. THE SELL OF A RETIRED DEPLOYMENT IS SKIPPED, AS IT ALWAYS WAS - in every
   scenario above, and when it is handed over after its successor has bought
   again. The tests of it are the ones this file had before the change, and
   they assert what they asserted. What is not like that, and never was: the
   SELL of a retired deployment that arrives while the entry order is still
   working is acted on, as in every state of a strategy.

``TestTheScenariosAreReal`` keeps 2 from passing for nothing: the SELL of a
RUNNING strategy runs into each outage.

WHAT IS REAL. Both services on one trading database as deployed
(``stale_state_support.native_stack``): the strategy runtime's loader,
reconcile, enable / disable and its hand-over of a worker's result
(``_callback_result``), the ``AutoExecutor`` with its durable intent journal,
the SDK's propose / approve / protect / cancel, the proposal store, the RPC
handler, the ``Trader`` with both order paths, the placement chokepoint,
reduction coordination, the order journal and the lifecycle tracker. The
stand-in is the far side of the IB adapter: it acknowledges what it is sent,
and the test says what fills and what fails. The calling thread stands in for
the executor's worker and handles each queued item as the worker's loop does.

EVERY ROW is one thing that crossed the IB adapter, in the order it crossed:

    ('place', order id, side, quantity, type, stop price, time in force, owner)
    ('cancel', order id)

TO SEE THE CHANGE: on the tree before it (the SELL of a strategy that is not
RUNNING skipped) every test of the three classes about a STOPPED strategy
fails; the tests about a retired deployment and the controls pass on both.
"""
import asyncio
import queue
import re
from unittest.mock import AsyncMock

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from test_intent_support import inline_worker
from test_runtime_authority_lifecycle import Service
from trader.common.ib_compat import OrderNotSent
from trader.objects import Action
from trader.strategy.auto_executor import BarWork, ManagementWork, SignalWork
from trader.strategy.callback_worker import CallbackFailure, CallbackResult
from trader.trading.strategy import Signal, StrategyState

NAME = 'review'            # the deployment's name: the owner of its orders and of its holding
MANUAL = 100               # shares of the same instrument the operator holds beside the strategy's
QUANTITY = 40              # what the strategy buys
PART = 15                  # ...and what has filled of it while the entry order is still working
NOT_WORKING = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')


class Outage:
    """Something between the executor and the broker that fails until it is
    ``over()``. ``met`` counts the acts of the stack that ran into it."""

    def __init__(self, end):
        self.met = 0
        self._end = end

    def over(self):
        end, self._end = self._end, None
        if end is not None:
            end()


class Stack:
    """trader_service and strategy_service on one trading database; see the module docstring."""

    def __init__(self, tmp_path, monkeypatch, *, held=MANUAL):
        self.monkeypatch = monkeypatch
        self.clock = Clock()
        executor_environment(monkeypatch, self.clock, protective_pct='8')
        monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
        for name in ('trader', 'strategies'):
            (tmp_path / name).mkdir()
        self.ctx = native_stack(tmp_path / 'trader', monkeypatch, held=held, owner=NAME)
        self.server, self.api, self.contract = self.ctx.server, self.ctx.api, self.ctx.contract
        self.conid = self.contract.conId
        self.executor = inline_worker(self.ctx.executor)
        monkeypatch.setattr(self.executor, 'start', lambda: None)
        # The journal-independent reduction endpoint, which native_stack's RPC stand-in does not carry.
        self.ctx.rpc.emergency_close_position = lambda **kwargs: asyncio.run(
            self.api.emergency_close_position(**kwargs))

        self.sent = []
        self.mark = 0                   # how much of ``sent`` it took to build the holding
        self.before_place = None        # fn(contract, order): may raise, as a send that never leaves the process
        self.after_cancel = None        # fn(order): what happens right after a cancel has gone out
        self.outages = []
        self.finished = False
        self.worker_errors = []
        place = self.server.client.subscribe_place_order.side_effect
        cancel = self.server.client.ib.cancelOrder.side_effect

        async def recording_place(contract, order):
            if self.before_place is not None:
                self.before_place(contract, order)
            result = await place(contract, order)
            stop = None if order.auxPrice is None else float(order.auxPrice)
            self.sent.append(('place', order.orderId, order.action, float(order.totalQuantity), order.orderType,
                              stop, order.tif, str(order.orderRef).split('|mmr:', 1)[0]))
            return result

        def recording_cancel(order):
            self.sent.append(('cancel', order.orderId))
            result = cancel(order)
            if self.after_cancel is not None:
                self.after_cancel(order)
            return result

        self.server.client.subscribe_place_order.side_effect = recording_place
        self.server.client.ib.cancelOrder.side_effect = recording_cancel

        self.service = Service(tmp_path / 'strategies')
        self.service.write([self.service.entry()])
        self.runtime = self.service.start()
        self.runtime.auto_executor = self.executor
        self.executor.authority_check = self.runtime._opening_authorized      # as connect() builds it
        assert self.runtime.enable_strategy(NAME) == StrategyState.RUNNING
        # The deployment whose worker computes the results below, and the generation it computes them under.
        self.strategy = self.runtime.get_strategy(NAME)
        self.generation = self.strategy.ctx.deployment_generation
        self.queued = []

    def finish(self):
        """End every outage and stop the stack; once."""
        if not self.finished:
            self.finished = True
            for outage in self.outages:
                outage.over()
            self.ctx.stop()

    # -- the executor's worker ------------------------------------------------

    def work(self):
        """Handle everything queued, as ``AutoExecutor._run`` handles it."""
        executor = self.executor
        while True:
            try:
                item = executor._queue.get(timeout=0.01)
            except queue.Empty:
                return
            self.queued.append(type(item).__name__)
            try:
                if isinstance(item, SignalWork):
                    try:
                        executor._reconcile_once()
                    except Exception:
                        if item.action != Action.SELL:
                            raise
                    executor._process_signal(item)
                elif isinstance(item, BarWork):
                    executor._process_bar(item)
                elif isinstance(item, ManagementWork):
                    with executor._view_lock:
                        executor._management_queued = False
                    executor.manage_positions()
            except Exception as error:      # the worker's loop logs it and goes on
                self.worker_errors.append(f'{type(error).__name__}: {error}')

    def manage(self, passes=1):
        """``passes`` periodic management passes, and whatever they queue."""
        for _ in range(passes):
            self.executor.manage_positions()
            self.work()

    # -- the strategy's worker --------------------------------------------------

    def result(self, action, *, strategy=None, generation=None, **signal):
        """A worker's result reaches the runtime: ``action`` computed on the
        current bar by ``strategy`` under ``generation`` - by default the
        deployment this stack started with, whatever has become of it since."""
        strategy = self.strategy if strategy is None else strategy
        generation = self.generation if generation is None else generation
        self.runtime._callback_result(strategy, CallbackResult(
            self.conid, self.clock.bar.tz_localize('UTC'), generation,
            Signal('the worker', action, 0.6, 0.4, **signal)))

    def deliver(self, action, **kwargs):
        self.result(action, **kwargs)
        self.work()

    # -- what the scenarios are made of -----------------------------------------

    def hold(self, holding='attributed', **signal):
        """The executor's holding for the strategy, built while it is RUNNING:
        'attributed' (40 bought and filled, the disaster stop working at 9.20)
        or 'entry still working' (15 of the 40 filled, the stop over those).
        The clock is left on the next bar; ``since()`` starts here."""
        self.deliver(Action.BUY, quantity=QUANTITY, **signal)
        opening, = self.server.placed
        if holding == 'attributed':
            self.ctx.fill(opening)
        else:
            assert holding == 'entry still working'
            self.ctx.fill(opening, PART, status='Submitted')
        self.executor.manage_positions()
        self.clock.next_bar()
        self.mark = len(self.sent)

    def put_in(self, way):
        """The strategy stops being RUNNING, the way the runtime gets there."""
        if way == 'RETIRED':
            self.retire('an edit of its entry')
            return
        state = StrategyState[way]
        if state is StrategyState.DISABLED:
            assert self.runtime.disable_strategy(NAME) == StrategyState.DISABLED          # the operator
        elif state is StrategyState.ERROR:
            self.runtime._callback_error(self.strategy, CallbackFailure(                  # its worker failed
                self.conid, self.clock.bar.tz_localize('UTC'), self.generation, 'TimeoutError', 'callback hung'))
        else:
            self.strategy.state = state
        assert self.strategy.state is state

    def retire(self, how):
        """The deployment is retired between its worker computing a result and
        the runtime receiving it. ``result()`` goes on delivering what the
        retired deployment computed. Returns what is deployed under the name now."""
        retired = self.strategy
        if how == 'an edit of its entry':
            self.service.write([self.service.entry(params={'THRESHOLD': 6})])
        elif how == 'removal from the file':
            self.service.write([])
        else:
            assert how == 'an edit the loader refuses'
            self.service.write([self.service.entry(bar_size='1 week')])
        self.runtime._reconcile_sync()
        current = self.runtime.get_strategy(NAME)
        assert retired in self.runtime._retired_strategies and current is not retired
        assert retired.state is StrategyState.DISABLED and retired.ctx.auto_execute is False
        assert self.runtime._deployment_generations.get(NAME) != self.generation
        return current

    def time_exit(self, bars_held):
        """The runtime reports the holding's next bar: ``bars_held`` since the entry."""
        assert self.executor.submit_bar(NAME, self.conid, self.clock.bar, bars_held) is True
        self.work()
        self.manage()

    def direct(self, action, quantity, *, limit=None):
        """`mmr sell`: the operator's own order, not through the executor."""
        return asyncio.run(self.api.place_order_simple(self.contract, action, None, quantity, limit,
                                                       market_order=limit is None))

    def fill(self, order_id):
        trade, = [trade for trade in self.server.placed if trade.order.orderId == order_id]
        self.ctx.fill(trade)
        self.manage()

    # -- what fails ---------------------------------------------------------------

    def _outage(self, end):
        self.outages.append(Outage(end))
        return self.outages[-1]

    def the_trader_does_not_answer(self):
        """The placement RPC gets no reply: the executor's SDK gives up on it,
        and nothing has reached trader_service."""
        rpc, real = self.ctx.rpc, self.ctx.rpc.place_expressive_order
        outage = self._outage(lambda: setattr(rpc, 'place_expressive_order', real))

        def no_reply(**kwargs):
            outage.met += 1
            raise TimeoutError('RPC place_expressive_order timed out')

        rpc.place_expressive_order = no_reply
        return outage

    def _no_market_sell_gets_out(self, raised):
        outage = self._outage(lambda: setattr(self, 'before_place', None))

        def refuse(contract, order):
            if order.action == 'SELL' and order.orderType == 'MKT':
                outage.met += 1
                raise raised('Not connected')

        self.before_place = refuse
        return outage

    def the_gateway_refuses_the_send(self):
        """The gateway socket is not connected when a market SELL is sent, and
        ib_async refuses the send: the adapter raises its proof that nothing
        left the process (``ib_compat.place_order_checked``)."""
        return self._no_market_sell_gets_out(OrderNotSent)

    def no_receipt_comes_back_for_the_send(self):
        """The adapter raises a plain ``ConnectionError`` for a market SELL: a
        receipt that was lost, and nothing says what was sent."""
        return self._no_market_sell_gets_out(ConnectionError)

    def the_socket_drops_after_the_stops_cancel(self):
        """The gateway socket drops between the cancel of a stop and the order
        that was to replace it, and stays down."""
        client = self.server.client
        connected = (client.ib.isConnected, client.is_connected)

        def reconnect():
            self.after_cancel = None
            client.ib.isConnected, client.is_connected = connected

        outage = self._outage(reconnect)

        def drop(order):
            if order.orderType == 'STP':
                outage.met += 1
                client.ib.isConnected = lambda: False
                client.is_connected = lambda: False

        self.after_cancel = drop
        return outage

    def the_journal_cannot_be_written(self):
        """The executor's intent journal refuses a new intent: a disk error."""
        intents, real = self.executor.intents, self.executor.intents.create
        outage = self._outage(lambda: setattr(intents, 'create', real))

        def unavailable(*args, **kwargs):
            outage.met += 1
            raise OSError('disk I/O error')

        intents.create = unavailable
        return outage

    def the_position_read_fails(self):
        """The fresh position read the executor makes before a close times out."""
        ib, real = self.server.client.ib, self.server.client.ib.reqPositionsAsync
        outage = self._outage(lambda: setattr(ib, 'reqPositionsAsync', real))

        def timed_out():
            outage.met += 1
            raise TimeoutError('positions request timed out')

        ib.reqPositionsAsync = AsyncMock(side_effect=timed_out)
        return outage

    # -- what is read off afterwards --------------------------------------------

    def since(self):
        """What crossed the IB adapter since the holding stood."""
        return self.sent[self.mark:]

    def working(self):
        return [(trade.order.orderId, trade.order.orderType, trade.order.action, float(trade.order.totalQuantity))
                for trade in self.server.placed if trade.orderStatus.status not in NOT_WORKING]

    def seen(self, **more):
        return dict(sent=self.since(), working=self.working(), **more)

    def decisions(self):
        return self.executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
            [NAME], fetch='all')

    def closes(self):
        """The executor's CLOSE intents for the strategy: (status, order ids)."""
        return [(intent['status'], list(intent['payload'].get('order_ids') or []))
                for intent in self.executor.intents.all(strategy=NAME, conid=self.conid, kind='CLOSE')]

    def holding(self):
        position = self.executor.state.open_position(NAME, self.conid)
        return None if position is None else position['quantity']


@pytest.fixture
def stack(tmp_path, monkeypatch):
    built = []

    def build(**kwargs):
        home = tmp_path / f'stack-{len(built)}'
        home.mkdir()
        built.append(Stack(home, monkeypatch, **kwargs))
        return built[-1]

    yield build
    for one in built:
        one.finish()


# The five states of a strategy that are not RUNNING, and a deployment retired by an edit of its entry.
STOPPED = [state.name for state in StrategyState if state is not StrategyState.RUNNING]
WAYS = STOPPED + ['RETIRED']
OUTAGES = {
    'the trader does not answer': Stack.the_trader_does_not_answer,
    'the gateway refuses the send': Stack.the_gateway_refuses_the_send,
    'no receipt comes back for the send': Stack.no_receipt_comes_back_for_the_send,
    'the socket drops after the cancel of the stop': Stack.the_socket_drops_after_the_stops_cancel,
    'the executor cannot write its journal': Stack.the_journal_cannot_be_written,
}

# The holding as it stands: order 1 the entry (filled), order 2 its disaster stop at 9.20.
OPENED = ('BUY', 'open', 'proposal #1; awaiting fills')
STOP = (2, 'STP', 'SELL', 40.0)
# What the decision makes of the SELL of a RETIRED deployment, and of a stopped strategy.
SKIPPED = ('SELL', 'skip', 'strategy is not RUNNING')
CLOSED = ('SELL', 'close', 'proposal #2; awaiting fills')
# The exit that takes the stop's place, and what it puts at the broker.
EXIT = (3, 'MKT', 'SELL', 40.0)
THE_EXIT = [('cancel', 2), ('place', 3, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]

# What the holding of a RETIRED deployment keeps when the deployment's SELL arrives in an outage: at
# each point, what has crossed the IB adapter since the holding stood and which orders are working.
# It is the same in every outage: the SELL is skipped, so nothing of it meets the outage.
KEPT_TODAY = {
    'in the outage: the SELL, three management passes, the SELL again':
        dict(sent=[], working=[STOP]),
    'all is well again: two management passes':
        dict(sent=[], working=[STOP]),
    'the time exit is due':
        dict(sent=THE_EXIT, working=[EXIT]),
    "the operator's close of the holding through the executor":
        dict(sent=THE_EXIT, working=[EXIT], answer=('SUBMITTED', [3])),
    "the operator's direct sell of 40 of his own":
        dict(sent=THE_EXIT + [('place', 4, 'SELL', 40.0, 'MKT', None, 'DAY', 'global')],
             working=[EXIT, (4, 'MKT', 'SELL', 40.0)], answer=True),
}


def test_the_ways_are_every_state_that_is_not_running_and_a_retired_deployment():
    assert WAYS == ['NOT_INSTALLED', 'INSTALLED', 'WAITING_HISTORICAL_DATA', 'DISABLED', 'ERROR', 'RETIRED']
    assert STOPPED == WAYS[:-1]


# ---------------------------------------------------------------------------
# The SELL of a stopped strategy closes its holding
# ---------------------------------------------------------------------------

class TestTheSellOfAStoppedStrategyClosesItsHolding:
    """Owner decision 36: "Yes, execute it"."""

    @pytest.mark.parametrize('way', STOPPED)
    def test_the_stop_is_cancelled_and_one_sell_for_the_holding_goes_out(self, stack, way):
        s = stack()
        s.hold()
        s.put_in(way)

        s.deliver(Action.SELL)

        assert s.since() == THE_EXIT and s.working() == [EXIT]
        assert s.decisions() == [OPENED, CLOSED] and s.closes() == [('WORKING', [3])]

        s.fill(3)
        assert s.holding() is None and s.server.inventory == MANUAL, "the operator's shares are untouched"
        assert s.since() == THE_EXIT and s.working() == [] and s.worker_errors == []

    @pytest.mark.parametrize('way', STOPPED)
    def test_a_buy_in_the_same_state_opens_nothing_and_the_exit_still_goes_out(self, stack, way):
        """RUNNING stays a gate on opens."""
        s = stack()
        s.hold()
        s.put_in(way)

        s.deliver(Action.BUY, quantity=QUANTITY)
        assert s.since() == [] and s.working() == [STOP] and s.holding() == QUANTITY

        s.clock.next_bar()
        s.deliver(Action.SELL)
        assert s.since() == THE_EXIT and s.working() == [EXIT]


# ---------------------------------------------------------------------------
# The walk through an outage, as a record
# ---------------------------------------------------------------------------

def _walk(s, failing):
    """The SELL arrives in the outage; the outage ends; the time exit comes
    due; the operator closes the holding through the executor and sells 40 of
    his own; the strategy's exit, if one is working, fills. At each point:
    what has crossed the IB adapter since the holding stood, and what works."""
    found = {}
    s.deliver(Action.SELL)                     # bar 1: the strategy's SELL arrives in the outage
    found['the SELL arrives in the outage'] = s.seen()
    s.manage(3)
    s.clock.next_bar()
    s.deliver(Action.SELL)                     # bar 2: and again
    found['three management passes, and the SELL again'] = s.seen()

    failing.over()
    s.manage(2)
    found['all is well again: two management passes'] = s.seen()

    s.clock.next_bar()
    s.time_exit(bars_held=3)                   # bar 3
    found['the time exit is due'] = s.seen()

    report = s.executor.operator_close(NAME, s.conid, 'the operator')
    found["the operator's close of the holding through the executor"] = s.seen(
        answer=(report['status'], report['order_ids']))

    sold = s.direct('SELL', 40)                # the operator's own shares, beside it
    found["the operator's direct sell of 40 of his own"] = s.seen(answer=sold.is_success())

    for order_id in [order_id for _status, order_ids in s.closes() for order_id in order_ids]:
        if any(working[0] == order_id for working in s.working()):
            s.fill(order_id)
    s.manage(2)
    found["the strategy's working exit fills, and two more passes"] = s.seen(holding=s.holding())

    decisions = [tuple(re.sub(r'auto-[0-9a-f]{32}', 'auto-*', str(field)) for field in row) for row in s.decisions()]
    return dict(found=found, decisions=decisions, closes=s.closes(), met=failing.met, errors=s.worker_errors)


_AS_RUNNING = {}


def _the_walk_of_a_running_strategy(stack, outage):
    """The control, made once for each outage in a run."""
    if outage not in _AS_RUNNING:
        s = stack()
        s.hold(max_hold_bars=3)
        _AS_RUNNING[outage] = _walk(s, OUTAGES[outage](s))
        s.finish()                              # before the stack under test is built in the same directory tree
    return _AS_RUNNING[outage]


# ---------------------------------------------------------------------------
# 1. The SELL arrives in an outage
# ---------------------------------------------------------------------------

class TestTheSellArrivesInAnOutage:
    """Reviewed as r34 / r17a (no reply to the placement), r34b / r25a (the send
    refused), r16 (the socket drops after the stop's cancel) and r24 (the
    executor's journal cannot be written)."""

    @pytest.mark.parametrize('way', STOPPED)
    @pytest.mark.parametrize('outage', sorted(OUTAGES))
    def test_the_sell_of_a_stopped_strategy_is_the_close_of_a_running_one_at_every_point(
            self, stack, outage, way):
        """Q08: "accepted as for a running strategy". Everything that crossed
        the IB adapter, everything left working, both operator answers, the
        decision rows, the close intents and how often the outage was met."""
        as_running = _the_walk_of_a_running_strategy(stack, outage)
        assert as_running['met'] > 0, 'the control ran into the outage'

        s = stack()
        s.hold(max_hold_bars=3)                    # bought on bar 0; the time exit is due on bar 3
        s.put_in(way)

        assert _walk(s, OUTAGES[outage](s)) == as_running

    @pytest.mark.parametrize('way', ['RETIRED'])
    @pytest.mark.parametrize('outage', sorted(OUTAGES))
    def test_TODAY_the_stop_works_throughout_and_the_time_exit_and_the_operators_close_go_out(
            self, stack, outage, way):
        s = stack()
        s.hold(max_hold_bars=3)                    # bought on bar 0; the time exit is due on bar 3
        s.put_in(way)
        failing = OUTAGES[outage](s)

        found = {}

        s.deliver(Action.SELL)                     # bar 1: the strategy's SELL arrives in the outage
        s.manage(3)
        s.clock.next_bar()
        s.deliver(Action.SELL)                     # bar 2: and again
        found['in the outage: the SELL, three management passes, the SELL again'] = s.seen()

        failing.over()
        s.manage(2)
        found['all is well again: two management passes'] = s.seen()

        s.clock.next_bar()
        s.time_exit(bars_held=3)                   # bar 3
        found['the time exit is due'] = s.seen()

        report = s.executor.operator_close(NAME, s.conid, 'the operator')
        found["the operator's close of the holding through the executor"] = s.seen(
            answer=(report['status'], report['order_ids']))

        sold = s.direct('SELL', 40)                # the operator's own shares, beside it
        found["the operator's direct sell of 40 of his own"] = s.seen(answer=sold.is_success())

        assert found == KEPT_TODAY

        # How the tree gets there: both SELLs were skipped, so nothing of the deployment ever met the outage.
        assert s.decisions() == [OPENED, SKIPPED, SKIPPED, ('SELL', 'close', 'proposal #2; awaiting fills')]
        assert failing.met == 0 and s.closes() == [('WORKING', [3])]
        assert s.holding() == QUANTITY and s.worker_errors == []


# ---------------------------------------------------------------------------
# 2. The kill switch set while a close waits
# ---------------------------------------------------------------------------

class TestTheKillSwitchIsSetWhileThePositionCannotBeRead:
    """Reviewed as r28."""

    @pytest.mark.parametrize('way', STOPPED)
    def test_a_close_accepted_before_the_switch_was_set_goes_out_when_the_position_reads_again(self, stack, way):
        """Q09: "The switch stops new strategy decisions; a close accepted
        before it still completes, as time exits and stops do." As for a
        RUNNING strategy (TestTheScenariosAreReal)."""
        s = stack()
        s.hold()
        s.put_in(way)
        failing = s.the_position_read_fails()

        s.deliver(Action.SELL)                     # arrives while the position cannot be read: accepted, waiting
        assert s.since() == [] and s.working() == [STOP]
        assert failing.met > 0 and len(s.closes()) == 1, 'the executor has a close for the holding'

        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
        failing.over()                             # the read recovers, the switch set
        s.manage(3)
        assert s.since() == THE_EXIT and s.working() == [EXIT], 'the accepted close completes'

        s.clock.next_bar()
        s.deliver(Action.SELL)                     # a NEW decision, the switch set: stopped
        s.monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED')
        s.manage(2)
        assert s.since() == THE_EXIT and s.working() == [EXIT]
        assert s.decisions() == [OPENED, CLOSED] and s.closes() == [('WORKING', [3])]
        assert s.holding() == QUANTITY and s.worker_errors == []

    @pytest.mark.parametrize('way', WAYS + ['RUNNING'])
    def test_a_sell_that_arrives_while_the_switch_is_set_is_not_executed(self, stack, way):
        """Decision 36: "the kill switch still stops it". Nothing is accepted,
        so nothing waits for the release; the next SELL after it closes - or,
        from a retired deployment, is skipped as ever."""
        s = stack()
        s.hold()
        if way != 'RUNNING':
            s.put_in(way)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')

        s.deliver(Action.SELL)
        s.manage(3)
        assert s.since() == [] and s.working() == [STOP] and s.closes() == []

        s.monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED')
        s.manage(2)
        assert s.since() == [] and s.working() == [STOP], 'nothing was waiting for its release'
        assert s.decisions() == [OPENED]

        s.clock.next_bar()
        s.deliver(Action.SELL)
        if way == 'RETIRED':
            assert s.since() == [] and s.working() == [STOP] and s.decisions() == [OPENED, SKIPPED]
        else:
            assert s.since() == THE_EXIT and s.working() == [EXIT], 'it was the switch, and nothing else'

    @pytest.mark.parametrize('way', ['RETIRED'])
    def test_TODAY_nothing_waits_so_nothing_is_sent_when_the_read_recovers(self, stack, way):
        s = stack()
        s.hold()
        s.put_in(way)
        failing = s.the_position_read_fails()

        s.deliver(Action.SELL)                     # arrives while the position cannot be read
        assert s.since() == [] and s.working() == [STOP]

        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
        failing.over()                             # the read recovers, the switch set
        s.manage(3)
        assert s.since() == [] and s.working() == [STOP], 'an order of the strategy went out with the kill switch set'

        s.monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED')
        s.manage(2)
        assert s.since() == [] and s.working() == [STOP], 'and nothing was waiting for its release'

        # How the tree gets there: the SELL was skipped, so no close was ever accepted.
        assert s.decisions() == [OPENED, SKIPPED] and s.closes() == []
        assert s.holding() == QUANTITY and s.worker_errors == []


# ---------------------------------------------------------------------------
# 3. The SELL of a deployment that was retired before it was delivered
# ---------------------------------------------------------------------------

RETIRED_BY = ['an edit of its entry', 'removal from the file', 'an edit the loader refuses']


class TestTheSellOfARetiredDeployment:
    """``_callback_result`` checks the deployment generation for a BUY only. A
    SELL computed by a deployment that has since been replaced, removed or
    refused arrives from a strategy object that is DISABLED and disarmed: the
    same name, not RUNNING. Reviewed as r00 in state RETIRED, and r33."""

    @pytest.mark.parametrize('how', RETIRED_BY)
    def test_TODAY_it_is_skipped_and_the_holding_keeps_its_stop(self, stack, how):
        s = stack()
        s.hold()
        s.retire(how)

        s.deliver(Action.SELL)

        assert s.since() == [] and s.working() == [STOP], 'a retired deployment sold the holding of its name'
        assert s.decisions() == [OPENED, SKIPPED] and s.holding() == QUANTITY

        # A BUY the retired deployment had also computed is not even handed over.
        s.clock.next_bar()
        s.deliver(Action.BUY, quantity=QUANTITY)
        assert s.since() == [] and s.queued.count('SignalWork') == 2, 'the BUY that opened, and the SELL'
        assert s.worker_errors == []

    def test_TODAY_it_does_not_sell_what_the_successor_has_bought(self, stack):
        """The retired deployment's holding is closed by the operator; the
        deployment that replaced it buys again; only then is the SELL the
        retired one had computed handed over."""
        s = stack()
        s.hold()
        current = s.retire('an edit of its entry')
        assert current.state is StrategyState.RUNNING, 'the operator last ENABLED the name'

        report = s.executor.operator_close(NAME, s.conid, 'the operator')
        assert (report['status'], report['order_ids']) == ('SUBMITTED', [3])
        s.fill(3)
        assert s.holding() is None and s.server.inventory == MANUAL

        s.clock.next_bar()
        s.deliver(Action.BUY, strategy=current, generation=current.ctx.deployment_generation, quantity=QUANTITY)
        s.fill(4)
        assert s.since() == THE_EXIT + [('place', 4, 'BUY', 40.0, 'MKT', None, 'DAY', NAME),
                                        ('place', 5, 'SELL', 40.0, 'STP', 9.2, 'GTC', NAME)]
        assert s.holding() == QUANTITY, 'the successor holds 40, its own stop working'
        bought = len(s.sent)

        s.clock.next_bar()
        s.deliver(Action.SELL)                     # computed by the RETIRED deployment, under its generation

        # (Executed, it would cancel the successor's stop - order 5 - and sell its 40 - order 6.)
        assert s.sent[bought:] == [] and s.working() == [(5, 'STP', 'SELL', 40.0)], (
            "a retired deployment sold its successor's holding")
        assert s.decisions()[-1] == SKIPPED
        assert s.holding() == QUANTITY and s.server.inventory == MANUAL + QUANTITY
        assert s.worker_errors == []

    def test_TODAY_while_the_entry_order_is_still_working_it_is_acted_on(self, stack):
        """PINNED AS FOUND, and not one of the differences: a SELL that arrives
        while the entry order is still working goes straight to the close and
        never meets the RUNNING gate - from a retired deployment as from every
        state of a strategy (tests/test_executor_opening_admission.py::
        test_TODAY_the_same_sell_is_acted_on_while_the_entry_order_is_still_working).
        A change that makes the hand-over check the generation of a SELL has to
        say what becomes of it."""
        s = stack()
        s.hold('entry still working')
        assert s.working() == [(1, 'MKT', 'BUY', 40.0), (2, 'STP', 'SELL', 15.0)]
        s.retire('an edit of its entry')

        s.deliver(Action.SELL)

        assert s.since() == [('cancel', 1), ('cancel', 2), ('place', 3, 'SELL', 15.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(3, 'MKT', 'SELL', 15.0)] and s.worker_errors == []


# ---------------------------------------------------------------------------
# The control: each outage is one a SELL can run into
# ---------------------------------------------------------------------------

class TestTheScenariosAreReal:
    """The SELL of a strategy that IS RUNNING runs into every outage. What
    becomes of that close is not stated here: it is the executor's close path
    in an outage, which other units change."""

    @pytest.mark.parametrize('outage', sorted(OUTAGES))
    def test_the_sell_of_a_running_strategy_meets_the_outage(self, stack, outage):
        s = stack()
        s.hold(max_hold_bars=3)
        failing = OUTAGES[outage](s)

        s.deliver(Action.SELL)

        assert failing.met > 0

    def test_the_sell_of_a_running_strategy_is_accepted_while_the_position_cannot_be_read(self, stack):
        s = stack()
        s.hold()
        failing = s.the_position_read_fails()

        s.deliver(Action.SELL)

        assert failing.met > 0
        assert s.closes() != [], 'the SELL was accepted: the executor has a close for the holding'
