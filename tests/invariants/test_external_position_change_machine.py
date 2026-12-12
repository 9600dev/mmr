"""Working exits follow the position, whoever changed it.

HARM. A position can shrink with no order of ours: a written call is
assigned and the shares are called away, an option is exercised or expires, a
trade is made in TWS or the IBKR app. None of these produces an order event -
the broker position simply changes. A protective order that was sized for the
old position is then larger than what is held, and exit-class orders are
exempt from every gate: if the stop triggers it sells shares the account no
longer has and opens a short out of a mechanism whose job is to close.

Today nothing reacts (BUG-79). A position update refreshes caches; working
exits are compared with the position only when the NEXT exit happens to be
placed on that instrument, and then only the new order is fitted - another
owner's order is left as it is. An operator's GTC stop for 140 shares stays
working for 140 after 100 are called away.

WHAT IS STATED, over the real Trader, executioner, reservation journal and
placement chokepoint (the review harness's coordinated Trader) and a broker
that reports what it is told:

  * ``OurOrdersOnly`` - a state machine in which the position changes only
    through fills of our own exits. The invariant holds: the working exits of
    the instrument never sum to more than its position, and a position that is
    gone has none. TRUE TODAY; it is the control that shows the harness and
    the invariant are sound.
  * ``WithChangesWeDidNotMake`` - the same machine plus one rule: the broker
    position shrinks with no execution, and the production position handler
    is given the update. The same invariant, checked after the update has been
    delivered and the event loop has run. FAILS TODAY: strict xfail naming
    BUG-79. Who re-checks working exits, and when, is the owner's decision 18;
    whatever is decided, it has to make this machine pass.
    The report reaches the handler where production delivers it: ON the
    running event loop, in a callback of that loop. The machine then runs
    the loop until what the report started is over - five turns at the
    least, and for as long as a task started since the report is still
    running (``_REACTION_BUDGET_S`` at the most; a task that has not
    finished by then is an error, not a result). A reaction may therefore
    do its work in the handler itself, or schedule it on the loop, wait
    behind a lock and read in worker threads, as a re-check on the order
    path does. (Until 2026-12-12 the handler was called with no loop
    running and the loop was turned five times afterwards: a re-check
    scheduled on the running loop was never seen, and the four xfails
    would have outlived the defect.)
    The Trader has no periodic pass today, so there is nothing else
    to run; if the decision is such a pass - or a timer - rather than a
    reaction to the report, the shrink rule has to run it before the
    invariant is read ("never for longer than one management pass").
    tests/test_position_report_delivery.py calls these statements over
    Traders that do react on the loop, and they pass: the marks can expire.
  * In both machines a position report that changes nothing changes nothing:
    the same exits are working afterwards, for the same quantities. Whatever
    re-checks exits must not withdraw protection every time IB re-sends a
    position.

Fixtures are not unit: the instrument is an option (multiplier 100), the
position may be SHORT (exits are then BUYs), orders belong to two owners (the
operator and a strategy), and several exits can be working at once.

The executor's own stop is the twin that already behaves: the last two tests
show a WORKING stop cut down, and then withdrawn, after the broker quantity
falls with no fill of ours.
"""
import asyncio
import shutil
import tempfile
from pathlib import Path

import pytest
from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine, initialize, invariant, precondition, rule, run_state_machine_as_test,
)
from ib_async import Position

from non_stock_harness import coordinated_trader, option, retire, run, stock
from test_intent_support import CONID, OWNER, SnapshotSDK, age_opening_fills, build_executor, make_work
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.portfolio import Portfolio

OPERATOR, STRATEGY = '', 'orb_audit'
EXIT_KINDS = ('STP', 'TRAIL', 'LMT')
TERMINAL = {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}


async def _the_loop_runs():
    import asyncio
    for _ in range(5):
        await asyncio.sleep(0)


# The longest the loop is run for what one position report started. A re-check
# on the order path - behind the account's order lock, with its journal reads
# in a worker thread - takes milliseconds here; the bound only keeps a
# reaction that never finishes from holding a test for ever, and such a
# reaction is an error, not a result.
_REACTION_BUDGET_S = 5.0


async def _reported_on_the_loop(handler, report):
    """Hand ``report`` to ``handler`` where the positions stream does - in a
    callback of the RUNNING event loop - and run the loop until everything
    that started is over: five turns at the least, and then for as long as a
    task that did not exist before the report is still running. One that is
    still running when the budget is spent raises ``TimeoutError``."""
    loop = asyncio.get_running_loop()
    before = asyncio.all_tasks(loop)
    received = loop.create_future()

    def the_positions_stream_calls_its_observer():
        try:
            handler(report)
        except BaseException as raised:         # a handler that raises fails the test, as when it was called directly
            received.set_exception(raised)
        else:
            received.set_result(None)

    loop.call_soon(the_positions_stream_calls_its_observer)
    await received
    deadline = loop.time() + _REACTION_BUDGET_S
    while True:
        await _the_loop_runs()
        started = [task for task in asyncio.all_tasks(loop) if task not in before and not task.done()]
        if not started:
            return
        if loop.time() >= deadline:             # said, not read half-way: what is working now is not the outcome
            raise TimeoutError(f'what a position report started was still running after '
                               f'{_REACTION_BUDGET_S:g} s: {started}')
        await asyncio.wait(started, timeout=deadline - loop.time())


def _deliver_position(trader, contract):
    """What production does when the broker reports a position: the Trader's
    own handler receives it, and the event loop runs. Anything the Trader
    schedules in reaction has had its chance by the time this returns.

    The handler is called ON the loop. In production it is the observer of
    the positions stream, which ib_async's positionEvent feeds as the
    broker's messages are handled: always inside the running event loop.
    Called from plain code with no loop running - as this function used to
    call it, turning the loop afterwards - a reaction that schedules its
    re-check on the running loop (``asyncio.get_running_loop().create_task(...)``,
    what a re-check under the account's order lock has to do) finds no loop,
    and the BUG-79 statements kept failing after the defect was gone: 140
    working after such a report, against 0 for the same report delivered on
    the loop."""
    report = Position(trader.ib_account, contract, trader.held.get(int(contract.conId), 0.0), 1.0)
    run(_reported_on_the_loop(trader._Trader__update_positions, report))


def _working_exits(trader, contract, side):
    return [trade for trade in trader.working_trades(contract)
            if trade.order.action == side and trade.orderStatus.status not in TERMINAL]


def _exit_order_fields(side, kind):
    """A price on the protective side of the 0.45 / 0.55 quote; the fake
    broker never triggers anything, so only the shape matters."""
    below, above = 0.20, 0.90
    if kind == 'STP':
        return dict(aux_price=below if side == 'SELL' else above)
    if kind == 'LMT':
        return dict(limit_price=above if side == 'SELL' else below)
    return dict(trailing_percent=10.0)


class OurOrdersOnly(RuleBasedStateMachine):
    """Exits are placed by two owners and filled by the broker; nothing else
    moves the position."""

    def __init__(self):
        super().__init__()
        self.directory = tempfile.mkdtemp(prefix='mmr-external-change-')
        self.contract = option()
        self.trader = None
        self.side = 'SELL'

    @initialize(size=st.integers(min_value=1, max_value=12), short=st.booleans())
    def a_position_is_held(self, size, short):
        self.trader = coordinated_trader(Path(self.directory), self.contract, held=-size if short else size)
        self.trader.portfolio = Portfolio()
        self.side = 'BUY' if short else 'SELL'           # the side that reduces it

    def teardown(self):
        if self.trader is not None:
            retire(self.trader)
        shutil.rmtree(self.directory, ignore_errors=True)

    # -- what the model reads ------------------------------------------------

    @property
    def held(self) -> float:
        return self.trader.held.get(int(self.contract.conId), 0.0)

    def _set_held(self, magnitude: float) -> None:
        sign = -1.0 if self.side == 'BUY' else 1.0
        self.trader.held[int(self.contract.conId)] = sign * magnitude
        _deliver_position(self.trader, self.contract)

    def _working(self) -> list:
        """The exits working at the broker: (order id, quantity still to trade)."""
        return sorted((trade.order.orderId, float(trade.orderStatus.remaining))
                      for trade in _working_exits(self.trader, self.contract, self.side))

    # -- rules ---------------------------------------------------------------

    @rule()
    def the_broker_reports_the_position_again(self):
        """IB re-sends positions at will; an unchanged report changes nothing."""
        before = self._working()
        _deliver_position(self.trader, self.contract)
        assert self._working() == before, (
            f'a position report that changed nothing withdrew or resized working exits: '
            f'{before} before, {self._working()} after')

    @precondition(lambda self: self.trader is not None and abs(self.held) > 0)
    @rule(size=st.integers(min_value=1, max_value=12), kind=st.sampled_from(EXIT_KINDS),
          owner=st.sampled_from([OPERATOR, STRATEGY]))
    def an_exit_is_placed(self, size, kind, owner):
        """A protective order for part or all of the position. It may be
        placed, fitted around other owners' orders, or deferred: all are
        correct, and none may leave more working than is held."""
        quantity = float(min(size, abs(self.held)))
        run(TraderServiceApi(self.trader).place_standalone_order(
            self.contract, self.side, quantity, kind, order_ref=owner, **_exit_order_fields(self.side, kind)))
        run(_the_loop_runs())

    @precondition(lambda self: self.trader is not None
                  and bool(_working_exits(self.trader, self.contract, self.side)))
    @rule(which=st.integers(min_value=0, max_value=50))
    def one_of_our_exits_fills(self, which):
        """The broker fills a working exit completely: an execution of OURS,
        and the position falls by exactly that much."""
        working = _working_exits(self.trader, self.contract, self.side)
        trade = working[which % len(working)]
        quantity = float(trade.orderStatus.remaining)
        trade.orderStatus.filled = float(trade.order.totalQuantity)
        trade.orderStatus.remaining = 0.0
        trade.orderStatus.status = 'Filled'
        self.trader.order_tracker.on_trade(trade)
        self._set_held(max(0.0, abs(self.held) - quantity))

    # -- the invariant ---------------------------------------------------------

    @invariant()
    def working_exits_never_sum_to_more_than_the_position(self):
        if self.trader is None:
            return
        working = _working_exits(self.trader, self.contract, self.side)
        reserved = sum(float(trade.orderStatus.remaining) for trade in working)
        assert reserved <= abs(self.held) + 1e-9, (
            f'{self.side} exits for {reserved:g} are working over a position of {self.held:g}: '
            f'{[(t.order.orderType, float(t.orderStatus.remaining), t.order.orderRef or "operator") for t in working]}')


class WithChangesWeDidNotMake(OurOrdersOnly):
    """The same life, plus what the broker can do without us."""

    @precondition(lambda self: self.trader is not None and abs(self.held) > 0)
    @rule(left=st.integers(min_value=0, max_value=11))
    def the_position_shrinks_with_no_order_of_ours(self, left):
        """Assignment, exercise, expiry, a trade made elsewhere: no execution
        of ours, only a smaller position - possibly none."""
        self._set_held(float(min(left, abs(self.held) - 1)))


_MACHINE = settings(max_examples=40, stateful_step_count=10, deadline=None, derandomize=True, database=None,
                    suppress_health_check=list(HealthCheck))


def test_exits_never_exceed_the_position_while_only_our_own_orders_move_it():
    run_state_machine_as_test(OurOrdersOnly, settings=_MACHINE)


@pytest.mark.xfail(strict=True, reason='BUG-79 (decision needed: 18): working exits are not re-checked when a '
                                       'position shrinks with no order of ours - an exit larger than the '
                                       'position stays working')
def test_exits_never_exceed_the_position_whoever_changed_it():
    # No shrinking: the minimal case is the named example below, and every
    # failing run of this machine fails for the same reason.
    run_state_machine_as_test(
        WithChangesWeDidNotMake, settings=settings(_MACHINE, phases=(Phase.generate,)))


# --------------------------------------------------------------------------
# The reproduced cases, by name
# --------------------------------------------------------------------------

def _after_an_external_change(tmp_path, contract, held, side, stop_for, left):
    trader = coordinated_trader(tmp_path, contract, held=held)
    trader.portfolio = Portfolio()
    try:
        stop = run(TraderServiceApi(trader).place_standalone_order(
            contract, side, stop_for, 'STP', aux_price=8.0 if side == 'SELL' else 12.0))
        assert stop.is_success(), stop.error
        trader.held[int(contract.conId)] = left
        _deliver_position(trader, contract)
        working = _working_exits(trader, contract, side)
        return sum(float(trade.orderStatus.remaining) for trade in working), trader.client.ib.cancelOrder.call_count
    finally:
        retire(trader)


@pytest.mark.xfail(strict=True, reason='BUG-79 (decision needed: 18): an operator stop for 140 stays working '
                                       'over 40 shares after 100 are called away')
def test_a_stop_for_140_shares_does_not_stay_working_after_100_are_called_away(tmp_path):
    working, _cancels = _after_an_external_change(tmp_path, stock(), held=140, side='SELL', stop_for=140, left=40)
    assert working <= 40


@pytest.mark.xfail(strict=True, reason='BUG-79 (decision needed: 18): a BUY stop for 3 written puts stays '
                                       'working after 2 of them are assigned - triggered, it buys 2 it does '
                                       'not owe')
def test_a_buy_stop_over_three_written_puts_does_not_stay_working_after_two_are_assigned(tmp_path):
    working, _cancels = _after_an_external_change(
        tmp_path, option(right='P'), held=-3, side='BUY', stop_for=3, left=-1)
    assert working <= 1


@pytest.mark.xfail(strict=True, reason='BUG-79 (decision needed: 18): a stop stays working over a position '
                                       'that expired')
def test_no_stop_stays_working_over_an_option_that_expired(tmp_path):
    working, _cancels = _after_an_external_change(tmp_path, option(), held=5, side='SELL', stop_for=5, left=0)
    assert working == 0


# --------------------------------------------------------------------------
# The executor's own stop: the twin that already follows the broker
# --------------------------------------------------------------------------

def test_the_executor_cuts_its_working_stop_when_the_broker_holds_less_with_no_fill_of_ours(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor._process_signal(make_work(quantity=140))
    first, = sdk.active_stops
    assert sdk.active_stops[first]['quantity'] == 140.0

    sdk.broker[CONID] = 40.0                        # 100 called away: no execution, no order of ours
    executor.manage_positions()                     # one management pass

    assert sdk.cancel_calls == [first]
    assert [stop['quantity'] for stop in sdk.active_stops.values()] == [40.0]
    assert sum(stop['quantity'] for stop in sdk.active_stops.values()) <= sdk.broker[CONID]
    # the attribution itself is not rewritten by a broker read
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140.0


def test_the_executor_withdraws_its_stop_when_the_broker_no_longer_has_the_holding(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor._process_signal(make_work(quantity=140))
    first, = sdk.active_stops

    sdk.broker[CONID] = 0.0                         # expired, exercised or called away entirely
    sdk.broker[2222] = 5.0                          # the book itself still reads fine
    age_opening_fills(executor, seconds=61.0)       # this is not the moment right after our own fill
    executor.manage_positions()

    assert sdk.cancel_calls == [first] and sdk.active_stops == {}
    assert executor.state.open_position(OWNER, CONID) is None
