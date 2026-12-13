"""A strategy's own SELL, from the worker's result to the broker: the differential of owner decision 36, kept.

Owner decision 36 (2026-12-13; BUG-39, the RUNNING half): a strategy's own SELL
of what the executor holds for it is executed whether or not the strategy is
RUNNING; the kill switch still stops it. One branch of the pure decision
changed (``trader.trading.signal_decision.decide``). It sits between a
strategy's signal and an order, so one set of scenarios was run through the
real stack on the tree before the change (4e44d43) and on the tree with it, and
what the broker was sent was compared. This file is that set, with the orders
written down, so that the comparison can be repeated and goes on running.

WHAT IS REAL. Both services, on one trading database as deployed
(``stale_state_support.native_stack``): the strategy runtime's loader,
reconcile, enable / disable and its hand-over of a worker's result
(``_callback_result`` - where the deployment generation is checked for a BUY
and only for a BUY), the ``AutoExecutor`` with its durable intent journal, the
SDK's propose / approve / protect / cancel, the proposal store, the RPC
handler, the ``Trader`` with both order paths, the placement chokepoint,
reduction coordination, the order journal and the lifecycle tracker. The
stand-in is the far side of the IB adapter: it acknowledges what it is sent,
and the test says what fills. The calling thread stands in for the executor's
worker and handles each queued item exactly as the worker's loop does.

EVERY ROW is one thing that crossed the IB adapter, in the order it crossed:

    ('place', order id, side, quantity, type, stop price, time in force, owner)
    ('cancel', order id)

THE RESULT OF THE COMPARISON (2026-12-14). 95 scenarios through this stack on
both trees: every scenario kept below, the state-dependent ones in all six
states of a strategy, and the SELL in three more books (the account holding
fewer shares than are attributed, an operator's stop working beside the
holding, a pyramided holding). With the change they put 230 orders and 70
cancels at the broker; without it 202 and 42.

* DIFFERENT in 28, and only in these: the SELL of an ATTRIBUTED holding
  delivered while the strategy is in one of the five states that are not
  RUNNING - reached through the state itself (waiting for history, installed,
  not installed), an operator's disable, a worker failure, or a deployment that
  was replaced, removed or refused between computing the SELL and delivering
  it. Before: one skip row, "strategy is not RUNNING", nothing sent, the stop
  left working. Now: one cancel and one order more - the holding's stop
  cancelled, then one MARKET SELL of the attributed quantity (clamped to what
  the account holds) under the strategy's name. In each of them the record is,
  field for field, the record of the same scenario with the strategy RUNNING.
* THE SAME in 67: everything else. A SELL with nothing held and a SELL while
  the entry order is still working, in every state and from a retired
  deployment; every scenario with the kill switch set; a BUY from a strategy
  that is not RUNNING or from a retired deployment (dropped); the time exit
  and the operator's close of a holding through the executor, in every state;
  the operator's own exits beside it (a plain close, a partial close at a
  limit, the cover of a short whole and in part, a close that displaces the
  operator's own stop, the reduction half of a flip, a close asked for every
  share and placed for the 100 the strategy's stop leaves, a trailing stop).

(The same table one level down - the executor against a broker stand-in at the
SDK, 18 scenarios, 5 different - is kept in tests/test_own_sell_when_not_running.py.)

To repeat it for a later change to the decision: run this file before and
after. On 4e44d43 exactly the tests of the scenarios named under DIFFERENT fail.
"""
import asyncio
import queue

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
NOT_RUNNING = 'strategy is not RUNNING'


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

        self.sent = []
        place = self.server.client.subscribe_place_order.side_effect
        cancel = self.server.client.ib.cancelOrder.side_effect

        async def recording_place(contract, order):
            result = await place(contract, order)
            stop = None if order.auxPrice is None else float(order.auxPrice)
            self.sent.append(('place', order.orderId, order.action, float(order.totalQuantity), order.orderType,
                              stop, order.tif, str(order.orderRef).split('|mmr:', 1)[0]))
            return result

        def recording_cancel(order):
            self.sent.append(('cancel', order.orderId))
            return cancel(order)

        self.server.client.subscribe_place_order.side_effect = recording_place
        self.server.client.ib.cancelOrder.side_effect = recording_cancel

        self.service = Service(tmp_path / 'strategies')
        self.service.write([self.service.entry()])
        self.runtime = self.service.start()
        self.runtime.auto_executor = self.executor
        self.executor.authority_check = self.runtime._opening_authorized      # as connect() builds it
        assert self.runtime.enable_strategy(NAME) == StrategyState.RUNNING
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
            if isinstance(item, SignalWork):
                executor._reconcile_once()
                executor._process_signal(item)
            elif isinstance(item, BarWork):
                executor._process_bar(item)
            elif isinstance(item, ManagementWork):
                with executor._view_lock:
                    executor._management_queued = False
                executor.manage_positions()

    # -- the strategy's worker --------------------------------------------------

    def result(self, action, *, strategy=None, generation=None, bar=None, **signal):
        """A worker's result reaches the runtime: ``action`` computed on ``bar``
        (the current bar unless given) under ``generation`` by ``strategy``."""
        strategy = self.strategy if strategy is None else strategy
        generation = self.generation if generation is None else generation
        bar = self.clock.bar if bar is None else bar
        self.runtime._callback_result(strategy, CallbackResult(
            self.conid, bar.tz_localize('UTC'), generation, Signal('the worker', action, 0.6, 0.4, **signal)))

    def deliver(self, action, **kwargs):
        self.result(action, **kwargs)
        self.work()

    # -- what the scenarios are made of -----------------------------------------

    def hold(self, holding, **signal):
        """The executor's holding for the strategy, built while it is RUNNING:
        'none', 'attributed' (40 bought and filled, the disaster stop working)
        or 'entry still working' (15 of the 40 filled, the stop over those)."""
        if holding == 'none':
            return
        self.deliver(Action.BUY, quantity=QUANTITY, **signal)
        opening, = self.server.placed
        if holding == 'attributed':
            self.ctx.fill(opening)
        else:
            self.ctx.fill(opening, PART, status='Submitted')
        self.executor.manage_positions()
        self.clock.next_bar()

    def put_in(self, state):
        """Bring the strategy to ``state`` the way the runtime gets there."""
        if state is StrategyState.DISABLED:
            assert self.runtime.disable_strategy(NAME) == StrategyState.DISABLED          # the operator
        elif state is StrategyState.ERROR:
            self.runtime._callback_error(self.strategy, CallbackFailure(                  # its worker failed
                self.conid, self.clock.bar.tz_localize('UTC'), self.generation, 'TimeoutError', 'callback hung'))
        elif state is not StrategyState.RUNNING:
            self.strategy.state = state
        assert self.strategy.state is state

    def replace(self, how):
        """The deployment is retired between a worker computing a result and
        the runtime receiving it. Returns the retired strategy object."""
        retired = self.strategy
        if how == 'an edit of its entry':
            self.service.write([self.service.entry(params={'THRESHOLD': 6})])
        elif how == 'removal from the file':
            self.service.write([])
        else:
            assert how == 'an edit the loader refuses'
            self.service.write([self.service.entry(bar_size='1 week')])
        self.runtime._reconcile_sync()
        assert retired in self.runtime._retired_strategies and self.runtime.get_strategy(NAME) is not retired
        assert retired.state is StrategyState.DISABLED and retired.ctx.auto_execute is False
        assert self.runtime._deployment_generations.get(NAME) != self.generation
        return retired

    def redeploy(self, **entry):
        """The operator edits the deployment's entry before anything is held."""
        self.service.write([self.service.entry(**entry)])
        self.runtime._reconcile_sync()
        self.strategy = self.runtime.get_strategy(NAME)
        self.generation = self.strategy.ctx.deployment_generation
        assert self.strategy.state is StrategyState.RUNNING, 'the operator last ENABLED it'

    def direct(self, action, quantity, *, limit=None):
        """`mmr buy` / `sell` / `close`: the operator's direct order."""
        return asyncio.run(self.api.place_order_simple(self.contract, action, None, quantity, limit,
                                                       market_order=limit is None))

    def fill(self, order_id):
        trade, = [trade for trade in self.server.placed if trade.order.orderId == order_id]
        self.ctx.fill(trade)
        self.executor.manage_positions()

    # -- what is read off afterwards --------------------------------------------

    def orders(self):
        return [(trade.order.orderId, trade.order.orderType, trade.order.action, float(trade.order.totalQuantity),
                 trade.orderStatus.status) for trade in self.server.placed]

    def decisions(self):
        return self.executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
            [NAME], fetch='all')

    def holding(self):
        position = self.executor.state.open_position(NAME, self.conid)
        return None if position is None else position['quantity']

    def record(self, since=0):
        return dict(sent=self.sent[since:], orders=self.orders(), decisions=self.decisions(),
                    holding=self.holding(), at_the_broker=float(self.server.inventory))


@pytest.fixture
def stack(tmp_path, monkeypatch):
    built = []

    def build(**kwargs):
        built.append(Stack(tmp_path, monkeypatch, **kwargs))
        return built[-1]

    yield build
    for one in built:
        one.ctx.stop()


# What is at the broker once the holding stands (order 1 the entry, order 2 the disaster stop at 9.20).
ENTRY = ('place', 1, 'BUY', 40.0, 'MKT', None, 'DAY', NAME)
HELD = {
    'none': [],
    'attributed': [ENTRY, ('place', 2, 'SELL', 40.0, 'STP', 9.2, 'GTC', NAME)],
    'entry still working': [ENTRY, ('place', 2, 'SELL', 15.0, 'STP', 9.2, 'GTC', NAME)],
}
# What the strategy's SELL then puts there - in EVERY state of the strategy.
THE_CLOSE = {
    'none': [],
    'attributed': [('cancel', 2), ('place', 3, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)],
    'entry still working': [('cancel', 1), ('cancel', 2), ('place', 3, 'SELL', 15.0, 'MKT', None, 'DAY', NAME)],
}
ORDERS_AFTER_THE_CLOSE = {
    'none': [],
    'attributed': [(1, 'MKT', 'BUY', 40.0, 'Filled'), (2, 'STP', 'SELL', 40.0, 'Cancelled'),
                   (3, 'MKT', 'SELL', 40.0, 'Submitted')],
    'entry still working': [(1, 'MKT', 'BUY', 40.0, 'Cancelled'), (2, 'STP', 'SELL', 15.0, 'Cancelled'),
                            (3, 'MKT', 'SELL', 15.0, 'Submitted')],
}
STATES = list(StrategyState)
NOT_RUNNING_STATES = [state for state in STATES if state is not StrategyState.RUNNING]


def _names(states):
    return [state.name for state in states]


# ---------------------------------------------------------------------------
# SELL x the strategy's state x what the executor holds for it
# ---------------------------------------------------------------------------

class TestTheSellInEveryStateOfTheStrategy:
    @pytest.mark.parametrize('holding', sorted(HELD))
    @pytest.mark.parametrize('state', STATES, ids=_names(STATES))
    def test_what_reaches_the_broker(self, stack, state, holding):
        s = stack()
        s.hold(holding)
        assert s.sent == HELD[holding]
        s.put_in(state)

        s.deliver(Action.SELL)

        assert s.sent == HELD[holding] + THE_CLOSE[holding]
        assert s.orders() == ORDERS_AFTER_THE_CLOSE[holding]
        if holding == 'none':
            # Long-only: nothing held, nothing sold - the operator's 100 least of all. Only the words differ.
            assert s.decisions() == [('SELL', 'skip', 'SELL while flat — long-only, no-op'
                                      if state is StrategyState.RUNNING else NOT_RUNNING)]
            assert s.holding() is None
        else:
            assert s.decisions() == [('BUY', 'open', 'proposal #1; awaiting fills'),
                                     ('SELL', 'close', 'proposal #2; awaiting fills')]
        assert s.server.inventory == MANUAL + (0 if holding == 'none' else QUANTITY if holding == 'attributed'
                                               else PART), 'nothing has filled yet'

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=_names(NOT_RUNNING_STATES))
    def test_the_close_fills_and_the_holding_is_retired_with_the_operators_shares_untouched(self, stack, state):
        s = stack()
        s.hold('attributed')
        s.put_in(state)
        s.deliver(Action.SELL)

        s.fill(3)

        assert s.holding() is None and s.server.inventory == MANUAL
        assert s.orders()[-1] == (3, 'MKT', 'SELL', 40.0, 'Filled')
        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed'], 'and nothing more was sent'

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=_names(NOT_RUNNING_STATES))
    def test_a_buy_in_the_same_state_is_dropped_and_the_exit_still_goes_out(self, stack, state):
        """RUNNING stays a gate on opens: the runtime drops the BUY of a strategy
        that is not RUNNING (and the executor would skip it), flat or holding."""
        s = stack()
        s.hold('attributed')
        s.put_in(state)

        s.deliver(Action.BUY, quantity=QUANTITY)
        assert s.sent == HELD['attributed'] and s.queued.count('SignalWork') == 1, 'the BUY was not even queued'

        s.clock.next_bar()
        s.deliver(Action.SELL)
        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed']


# In other books, for a strategy that is RUNNING (the control), one still waiting
# for its history and one the operator disabled. (Measured in all six states.)
BOOK_STATES = [StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA, StrategyState.DISABLED]


class TestTheSameCloseInOtherBooks:
    @pytest.mark.parametrize('state', BOOK_STATES, ids=_names(BOOK_STATES))
    def test_it_is_clamped_to_what_the_account_holds(self, stack, state):
        s = stack()
        s.hold('attributed')
        s.server.inventory = 25.0                    # 115 of the 140 shares were sold outside MMR
        s.put_in(state)

        s.deliver(Action.SELL)

        assert s.sent == HELD['attributed'] + [('cancel', 2), ('place', 3, 'SELL', 25.0, 'MKT', None, 'DAY', NAME)]

    @pytest.mark.parametrize('state', BOOK_STATES, ids=_names(BOOK_STATES))
    def test_an_operators_stop_beside_the_holding_is_left_working(self, stack, state):
        s = stack()
        s.hold('attributed')
        assert asyncio.run(s.api.place_standalone_order(s.contract, 'SELL', 100, 'STP', aux_price=8.0)).is_success()
        s.put_in(state)

        s.deliver(Action.SELL)

        assert s.sent == HELD['attributed'] + [('place', 3, 'SELL', 100.0, 'STP', 8.0, 'GTC', ''),
                                               ('cancel', 2),
                                               ('place', 4, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]
        assert s.orders()[2] == (3, 'STP', 'SELL', 100.0, 'Submitted')

    @pytest.mark.parametrize('state', BOOK_STATES, ids=_names(BOOK_STATES))
    def test_a_pyramided_holding_is_closed_whole(self, stack, state):
        s = stack()
        s.redeploy(pyramid_max_adds=1)
        s.hold('attributed')
        s.deliver(Action.BUY, quantity=QUANTITY)
        s.fill(3)                                    # the add fills; its stop is re-placed over both lots
        two_lots = HELD['attributed'] + [('place', 3, 'BUY', 40.0, 'MKT', None, 'DAY', NAME),
                                         ('cancel', 2),
                                         ('place', 4, 'SELL', 80.0, 'STP', 9.2, 'GTC', NAME)]
        assert s.sent == two_lots and s.holding() == 2 * QUANTITY
        s.clock.next_bar()
        s.put_in(state)

        s.deliver(Action.SELL)

        assert s.sent == two_lots + [('cancel', 4), ('place', 5, 'SELL', 80.0, 'MKT', None, 'DAY', NAME)]


# ---------------------------------------------------------------------------
# A SELL computed by a deployment that was retired before it was delivered
# ---------------------------------------------------------------------------

RETIRED_BY = ['an edit of its entry', 'removal from the file', 'an edit the loader refuses']


class TestTheSellOfARetiredDeployment:
    """``_callback_result`` checks the deployment generation for a BUY only. A
    SELL computed by a deployment that has since been replaced, removed or
    refused arrives from a strategy object that is DISABLED and disarmed - the
    same name, not RUNNING - and closes the holding the executor attributes to
    that name: once."""

    @pytest.mark.parametrize('how', RETIRED_BY)
    def test_it_closes_the_attributed_holding_once_and_its_buy_is_still_dropped(self, stack, how):
        s = stack()
        s.hold('attributed')
        retired = s.replace(how)
        sell_bar = s.clock.bar

        s.deliver(Action.SELL, strategy=retired, generation=s.generation, bar=sell_bar)

        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed']
        assert s.decisions()[-1] == ('SELL', 'close', 'proposal #2; awaiting fills')

        # The same result delivered again, and a BUY the retired deployment had also computed.
        s.deliver(Action.SELL, strategy=retired, generation=s.generation, bar=sell_bar)
        s.deliver(Action.BUY, strategy=retired, generation=s.generation, bar=s.clock.next_bar(), quantity=QUANTITY)

        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed'], 'one close, and no open'
        assert s.queued.count('SignalWork') == 3, 'the BUY of a superseded generation is not handed over'

        s.fill(3)
        assert s.holding() is None and s.server.inventory == MANUAL

    def test_the_replacement_goes_on_trading_under_its_own_generation(self, stack):
        """What the retired deployment's SELL leaves behind is an ordinary flat
        instrument: the deployment that replaced it opens and closes as usual."""
        s = stack()
        s.hold('attributed')
        retired = s.replace('an edit of its entry')
        current = s.runtime.get_strategy(NAME)
        assert current.state is StrategyState.RUNNING, 'the operator last ENABLED it'
        s.deliver(Action.SELL, strategy=retired, generation=s.generation)
        s.fill(3)

        s.clock.next_bar()
        s.deliver(Action.BUY, strategy=current, generation=current.ctx.deployment_generation, quantity=QUANTITY)

        assert s.sent[-1] == ('place', 4, 'BUY', 40.0, 'MKT', None, 'DAY', NAME)


# ---------------------------------------------------------------------------
# The kill switch still stops it
# ---------------------------------------------------------------------------

class TestTheKillSwitch:
    @pytest.mark.parametrize('state', STATES, ids=_names(STATES))
    def test_nothing_is_sent_while_it_is_set_and_the_stop_stays(self, stack, state):
        s = stack()
        s.hold('attributed')
        s.put_in(state)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')

        s.deliver(Action.SELL)

        assert s.sent == HELD['attributed'] and s.queued.count('SignalWork') == 1, 'not even queued'
        assert s.orders() == [(1, 'MKT', 'BUY', 40.0, 'Filled'), (2, 'STP', 'SELL', 40.0, 'Submitted')]
        assert s.holding() == QUANTITY and s.decisions() == [('BUY', 'open', 'proposal #1; awaiting fills')]

    @pytest.mark.parametrize('state', [StrategyState.RUNNING, StrategyState.DISABLED], ids=['RUNNING', 'DISABLED'])
    def test_a_sell_already_queued_when_it_is_set_is_not_sent_either(self, stack, state):
        s = stack()
        s.hold('attributed')
        s.put_in(state)
        s.result(Action.SELL)                                        # queued...
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')        # ...and then the operator stops the executor

        s.work()

        assert s.sent == HELD['attributed'] and s.queued.count('SignalWork') == 2
        assert s.holding() == QUANTITY

    def test_released_the_next_sell_of_a_disabled_strategy_closes(self, stack):
        """It was the kill switch that stopped it, and nothing else."""
        s = stack()
        s.hold('attributed')
        s.put_in(StrategyState.DISABLED)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
        s.deliver(Action.SELL)
        s.monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED')

        s.clock.next_bar()
        s.deliver(Action.SELL)

        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed']


# ---------------------------------------------------------------------------
# Exits that do not go through the decision: the same before and after
# ---------------------------------------------------------------------------

class TestOtherExitsOfADisabledStrategysHolding:
    def test_its_time_exit(self, stack):
        """Position management stays live while a strategy is DISABLED: a
        holding bought with a one-bar holding limit is closed on its next bar."""
        s = stack()
        s.hold('attributed', max_hold_bars=1)
        s.put_in(StrategyState.DISABLED)

        assert s.executor.submit_bar(NAME, s.conid, s.clock.bar, 1) is True
        s.work()

        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed']

    def test_the_operators_close_of_it_through_the_executor(self, stack):
        s = stack()
        s.hold('attributed')
        s.put_in(StrategyState.DISABLED)

        report = s.executor.operator_close(NAME, s.conid, 'the operator')

        assert report['status'] == 'SUBMITTED' and report['order_ids'] == [3]
        assert s.sent == HELD['attributed'] + THE_CLOSE['attributed']


class TestTheOperatorsOwnExitsBesideIt:
    """The operator's direct orders for the 100 shares that are not the
    strategy's. None of them meets the decision; all of them meet the same
    chokepoint the strategy's close does."""

    def test_a_plain_close_beside_the_strategys_working_stop(self, stack):
        s = stack()
        s.hold('attributed')
        s.put_in(StrategyState.DISABLED)
        assert s.direct('SELL', 100).is_success()
        assert s.sent == HELD['attributed'] + [('place', 3, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]

    def test_a_partial_close_at_a_limit(self, stack):
        s = stack()
        assert s.direct('SELL', 40, limit=9.5).is_success()
        assert s.sent == [('place', 1, 'SELL', 40.0, 'LMT', None, 'DAY', 'global')]
        assert float(s.server.placed[0].order.lmtPrice) == 9.5

    def test_the_cover_of_a_short(self, stack):
        s = stack(held=-40)
        assert s.direct('BUY', 40).is_success()
        assert s.sent == [('place', 1, 'BUY', 40.0, 'MKT', None, 'DAY', 'global')]

    def test_the_reduction_half_of_a_flip(self, stack):
        """SELL 150 against 100 held, with proposal approval required: the 100
        that reduce are placed, the 50 that would open a short are refused."""
        s = stack()
        result = s.direct('SELL', 150)
        assert str(result.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
        assert s.sent == [('place', 1, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]

    def test_a_close_that_displaces_the_operators_own_stop(self, stack):
        s = stack()
        stop = asyncio.run(s.api.place_standalone_order(s.contract, 'SELL', 100, 'STP', aux_price=8.0))
        assert stop.is_success()
        assert s.direct('SELL', 100).is_success()
        assert s.sent == [('place', 1, 'SELL', 100.0, 'STP', 8.0, 'GTC', ''),
                          ('cancel', 1),
                          ('place', 2, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
