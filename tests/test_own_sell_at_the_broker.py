"""A strategy's own SELL while it is not RUNNING: what the holding keeps TODAY where executing the SELL took it away.

Owner decision 36 (2026-12-13; BUG-39, the RUNNING half): a strategy's own SELL
of what the executor holds for it is to be executed whether or not the strategy
is RUNNING; "the kill switch still stops it". That was built as one branch of
``trader.trading.signal_decision.decide`` (b835470: "strategy is not RUNNING"
refuses everything except ``action == 'SELL' and held_qty > 0``) and WITHDRAWN
in review. Run through both services against the tree without it, with reads,
sends and replies failing as well as succeeding, the branch left a holding
worse off in the three situations below; the owner's answer accepts none of
them; and none of them is decided in ``decide``, which sees neither what
becomes of the close it starts nor which deployment generation computed the
signal.

This file states the tree AS IT IS in each of those situations: what crosses
the IB adapter, and what is left working, when the SELL of a strategy that is
not RUNNING arrives. It does not say that the skip is right - the owner chose
the opposite, and the strict xfails of BUG-39 go on saying so
(tests/test_executor_opening_admission.py, tests/invariants/test_open_implies_every_gate.py).
It says what a change that executes the SELL has to leave alone, or what the
owner has to be asked about first:

1. THE SELL ARRIVES IN AN OUTAGE. The placement RPC gets no reply, or the
   gateway socket refuses the send, or the socket drops right after the stop's
   cancel, or the executor cannot write its journal. Today the SELL is
   skipped, so nothing of it meets the outage: the holding's stop works
   throughout, and once all is well again its time exit goes out and the
   operator's close of it through the executor finds that exit working. With
   the withdrawn branch, after a lost reply or a refused send, the stop was
   cancelled at the SELL and nothing took its place: the CLOSE intent stayed
   UNKNOWN through every later management pass, a second SELL and the time
   exit placed nothing, and the operator's close through the executor answered
   PENDING - 40 shares with no stop and no exit until
   `mmr strategies resolve-intent`. After a socket drop there was no stop
   until the reconnect, when the SELL went out. With the journal down the SELL
   went out as an emergency order BESIDE the stop, which was not cancelled:
   80 shares of working SELLs for a holding of 40. All of it is what a RUNNING
   strategy's SELL does in the same outage, on either tree (the executor's
   close cancels the stop before the send; an UNKNOWN close waits for a proof
   the trader gives only for a retryable claim - the BUG-85 family, owner
   decisions 17b, 18 and 19; the journal-independent emergency reduction
   leaves the stop where it is). The holding of a strategy that is not
   RUNNING does not have those weaknesses today.
2. THE KILL SWITCH SET WHILE A CLOSE WAITS. The SELL arrives while the fresh
   position read fails, MMR_AUTO_EXECUTE_DISABLED=1 is set, the read recovers.
   Today nothing was accepted, so nothing waits and nothing is sent. With the
   withdrawn branch the SELL was accepted, waited for the read, and went out
   with the switch set: position management asks no kill switch.
3. THE SELL OF A RETIRED DEPLOYMENT. ``StrategyRuntime._callback_result`` checks
   the deployment generation for a BUY only, so the SELL of a deployment that
   was replaced by an edit, removed from the file or refused by the loader
   arrives as a SELL of that name from a strategy that is not RUNNING. Today it
   is skipped. With the withdrawn branch it closed the holding attributed to
   the name - and, handed over after the successor had bought a new holding,
   cancelled the successor's stop and sold what the successor held. (The brief
   of the change lists this state under "Not covered by the answer".)
   What is NOT like that, and was the same with the branch: the SELL of a
   retired deployment that arrives while the entry order is still working is
   acted on, as it is in every state of a strategy. It never meets the gate.

``TestTheScenariosAreReal`` is the control that keeps 1 and 2 from passing for
nothing: the same SELL from a strategy that IS RUNNING runs into each outage.
What becomes of it there is not stated here; other units change it.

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

MEASURED (2026-12-14). On this tree: 41 passed. The same file inside 4a4bc19,
the tree with the withdrawn branch: 34 failed, 7 passed. The 34 are every test
of the three classes above the control except the SELL beside a working entry
order - 24 (four outages in six ways of not being RUNNING), 6 (the kill
switch in the same six ways) and 4 (a retired deployment); the 7 are that
exception, the five controls and the list of the ways. To repeat it for a
later change that executes the SELL: run this file before and after. One of
the 34 failing is a difference in what a holding keeps: it needs the owner's
sentence, or the change has to go.
"""
import asyncio
import queue
from unittest.mock import AsyncMock

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from test_intent_support import inline_worker
from test_runtime_authority_lifecycle import Service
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

    def direct(self, action, quantity):
        """`mmr sell`: the operator's own market order, not through the executor."""
        return asyncio.run(self.api.place_order_simple(self.contract, action, None, quantity, None,
                                                       market_order=True))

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

    def the_gateway_refuses_the_send(self):
        """The gateway socket is not connected when a market SELL is sent: the
        adapter raises before anything leaves the process."""
        outage = self._outage(lambda: setattr(self, 'before_place', None))

        def refuse(contract, order):
            if order.action == 'SELL' and order.orderType == 'MKT':
                outage.met += 1
                raise ConnectionError('Not connected')

        self.before_place = refuse
        return outage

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
        built.append(Stack(tmp_path, monkeypatch, **kwargs))
        return built[-1]

    yield build
    for one in built:
        for outage in one.outages:
            outage.over()
        one.ctx.stop()


# The five states of a strategy that are not RUNNING, and a deployment retired by an edit of its entry.
WAYS = [state.name for state in StrategyState if state is not StrategyState.RUNNING] + ['RETIRED']
OUTAGES = {
    'the trader does not answer': Stack.the_trader_does_not_answer,
    'the gateway refuses the send': Stack.the_gateway_refuses_the_send,
    'the socket drops after the cancel of the stop': Stack.the_socket_drops_after_the_stops_cancel,
    'the executor cannot write its journal': Stack.the_journal_cannot_be_written,
}

# The holding as it stands: order 1 the entry (filled), order 2 its disaster stop at 9.20.
OPENED = ('BUY', 'open', 'proposal #1; awaiting fills')
STOP = (2, 'STP', 'SELL', 40.0)
# What TODAY's decision makes of the SELL of a strategy that is not RUNNING.
SKIPPED = ('SELL', 'skip', 'strategy is not RUNNING')
# The exit that takes the stop's place, and what it puts at the broker.
EXIT = (3, 'MKT', 'SELL', 40.0)
THE_EXIT = [('cancel', 2), ('place', 3, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]

# 1. What the holding keeps TODAY when its strategy's SELL arrives in an outage: at each point, what
# has crossed the IB adapter since the holding stood and which orders are working. It is the same in
# every outage and in every way of not being RUNNING. (With the withdrawn branch the stop had been
# cancelled at the SELL and nothing was working at the first point - except with the journal down,
# where an emergency SELL 40 was working BESIDE the stop. After a socket drop the SELL went out at
# the second point, on the reconnect. After a lost reply or a refused send nothing of the strategy
# was working at any later point either: the time exit placed nothing and the operator's close
# through the executor answered PENDING, with no order.)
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


# ---------------------------------------------------------------------------
# 1. The SELL arrives in an outage
# ---------------------------------------------------------------------------

class TestTheSellArrivesInAnOutage:
    """Reviewed as r34 / r17a (no reply to the placement), r34b / r25a (the send
    refused), r16 (the socket drops after the stop's cancel) and r24 (the
    executor's journal cannot be written)."""

    @pytest.mark.parametrize('way', WAYS)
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

        # How the tree gets there: both SELLs were skipped, so nothing of the strategy ever met the outage.
        assert s.decisions() == [OPENED, SKIPPED, SKIPPED, ('SELL', 'close', 'proposal #2; awaiting fills')]
        assert failing.met == 0 and s.closes() == [('WORKING', [3])]
        assert s.holding() == QUANTITY and s.worker_errors == []


# ---------------------------------------------------------------------------
# 2. The kill switch set while a close waits
# ---------------------------------------------------------------------------

class TestTheKillSwitchIsSetWhileThePositionCannotBeRead:
    """Reviewed as r28."""

    @pytest.mark.parametrize('way', WAYS)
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
        # (With the withdrawn branch: the stop cancelled and SELL 40 sent, the switch set.)
        assert s.since() == [] and s.working() == [STOP], 'an order of the strategy went out with the kill switch set'

        s.monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED')
        s.manage(2)
        assert s.since() == [] and s.working() == [STOP], 'and nothing was waiting for its release'

        # How the tree gets there today: the SELL was skipped, so no close was ever accepted.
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

        # (With the withdrawn branch: the stop cancelled and the 40 sold.)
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

        # (With the withdrawn branch: the successor's stop cancelled - order 5 - and its 40 sold - order 6.)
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
        It was the same with the withdrawn branch. A change that makes the
        hand-over check the generation of a SELL has to say what becomes of it."""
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
    """In the tests above nothing meets the outage, because nothing is sent.
    The same SELL from a strategy that IS RUNNING runs into every one of them.
    What becomes of that close is not stated here: it is the executor's close
    path in an outage, which other units change."""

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
