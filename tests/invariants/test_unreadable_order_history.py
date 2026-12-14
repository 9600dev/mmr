"""An order history that cannot be read never approves an opening order.

The order-rate limit and the daily turnover caps are computed from the event
store's record of submissions and fills. When that record cannot be read - the
trading database is held by the nightly backup, a sweep child or a hung
process; the read times out - the gate knows no more than the caller whether
this order would breach them. Opening exposure on "no history, therefore no
limit" is harm H1: both controls would switch themselves off for exactly as
long as the store is busy, with every other check passing.

Today the order is refused for a reason nobody wrote down: the read raises and
nothing between the gate and the reply catches it. The obvious cure for a read
that blocks (it runs on the trader's event loop, BUG-68) is to catch it, time
it out or default it - which is the change these properties stand in front of.

  1. For all gate inputs, whichever of the gate's history reads fails and
     however it fails (an error, a timeout), ``evaluate`` does not approve.
     An approval always rests on a history that was read.
  2. Through the real Trader, on the approve path and on the direct path: the
     opening order is not placed, whether it is the order-rate history or the
     turnover history that cannot be read - and the same order IS placed when
     the history is readable, so the history is the only reason.
  3. An exit is still placed: the history is an opening-policy input, and no
     opening-policy input may stand in front of a reduction.
  4. All of that for a gate - and a Trader - that HAS read its history before.
     An approval rests on a history read for THIS order. What the gate read
     for the last order, and the answer it gave then, are not this order's
     history: the orders submitted since are exactly what a rate limit and a
     turnover cap are about.
  5. All of that for EVERY order of an outage, not only the one that discovers
     it. Over any sequence of orders, submissions, outages and recoveries that
     one gate lives through, an approval is one a gate with no past gives on
     the same store at that moment; a history read was made for it and none
     made for it failed; and it is within the order rate and the turnover
     caps as the store's own record states them.
     And for every kind of opening order. Through the real Trader, on both
     paths, nothing that opens exposure reaches the broker while the history
     cannot be read - not the first order of an outage and not the fourth;
     not a market order, a limit order, an order sized from an amount, an
     entry with protective legs or the opening half of an order through zero
     - while the reducing half of an order through zero does. A currency
     conversion, which the turnover caps exempt, is held to the history it
     does rest on: the order rate.
     And however the read fails for that kind of order. Every kind is sent
     into every way a read has been seen to fail, as the first order of a
     Trader's life and after an order it placed, and into a read that does
     not fail but takes an hour - and the kinds then include
     an order that arrives with something that reads like permission (the
     approver's valid key above the approver's threshold, the deprecated
     ``skip_risk_gate`` flag, a request for the overnight session), an order
     that will rest, one for a single share, an option, a listing in another
     currency. That crossing is
     ``tests/invariants/test_unreadable_order_history_at_the_broker.py``.
     (Since the third review it also holds: an order that a human has
     approved, with the proposal gate on; a future and an option on it; an
     instrument of every security type; a Trader that is on the paper
     account; every kind as a first order in each of the nine ways; and the
     same order asked for again while a read of its history is still slow.)
     (Since the fourth: every kind of the approve path as an approved
     proposal, counted - the two at a Trader that is on the paper account
     or a simulation had not been; an instrument of every security type
     into the read that takes an hour as well as into reads that fail; a
     first order of every kind in each of the nine ways WHICHEVER history
     it is that cannot be read - the order rate with and without turnover
     caps, the day's submissions, the day's fills; the same order asked
     for again in holds whose slow reads take seconds and minutes as well
     as an hour; and TWO things at once - every pair of what an opening
     order can be, as one order. Three at once are not examined.)
  6. And however LONG the outage lasts - in orders and in time. An order is
     "of the outage" for as long as the history cannot be read: the twentieth
     as much as the second, an hour after the store went down as much as
     within the same second. Statement 5 is stated for such outages -
       at the gate, here: over drawn lives that END in an outage of 6 to 20
       orders with no recovery - submissions by other writers between the
       orders, the failure changing its face, and drawn amounts of time
       passing (a second to a day) on every clock that could be asked how
       long the store has been down: ``time.monotonic``, ``time.time``,
       ``time.perf_counter`` and the wall clock as the gate, both order
       paths, the RPC handler and the event store read it (and, with
       ``time.monotonic``, an event loop's clock). By hand: an outage of
       three hundred orders, and one that lasts a week;
       through the real Trader, on both paths, in the file named above: drawn
       runs of 6 to 20 orders in one outage, and by hand a hundred opens and
       an outage that lasts a day - after which an exit is still placed.
       The wall clock is moved WHEREVER in the package it is read, and not
       for those five modules alone. A cure can keep "since when has the
       store been down" beside the store, or in a module of its own that is
       first imported when a read fails, and read the wall clock there:
       every module of the package that is loaded when the clocks are moved,
       or is loaded while they are, reads later with them. And an order that
       arrives later is DATED later: every order reaches the gate as a
       ``Signal``, a ``Signal`` carries the instant it was built, and a cure
       that compares those dates needs no clock of its own. So the orders of
       an outage are signals built when they arrive, on the clocks that moved.
       And a clock that an object of the order path KEEPS is moved (since
       the fourth review). A clock need not be looked up when it is read:
       an object can be handed one when it is built and keep it
       (``self._clock = time.monotonic``), and a cure that asks its
       executioner how long the gate has been failing asks no global. So
       the Trader of every such statement - its gate, its executioner, its
       journal - is built while the clocks are installed, as the gate of
       the statements at the gate always was. Moved since then as well: the
       wall clock that a module bound to a name of its own when it was
       imported (``_now = dt.datetime.now``), and the functions of ``time``
       that read the wall clock in C when they are not told a time
       (``time.localtime()``, ``time.strftime(format)``).
     What is NOT examined, so that nobody reads more into this than it holds:
     patience longer than that. A cure that carries on without the history
     after the 301st refused order or the eighth day at the gate - the 101st
     order or the second day where an order path calls it - passes.
     Nor is time examined that no test here can move. A cure that refuses
     for half a minute and then carries on without the history passes every
     statement of this file and of the file named above when it learns how
     long the outage has lasted
       from a wait made in a thread - a timer thread (``threading.Timer``),
       a ``time.sleep``, an event's or a lock's timeout in a thread of its
       own: real time passes there, and no test waits for it;
       from a wall clock that is not read through a module's own global -
       ``datetime`` imported inside the function that asks, the class
       reached through an object (``type(since).now()``), a ``now`` that
       was bound when its module was imported in any way but to a name of
       the module's own or as a dataclass's default (a default argument, an
       attribute of a class, the argument of a call);
       from a clock that an object keeps which was built when its module
       was imported, or otherwise before the clocks were installed;
       or from a clock that is not Python's - ``pandas.Timestamp.now()``,
       the database's own ``now()``, a file's modification time.
     The first and the second were each shown to pass, with one real wait of
     31 seconds. ``tests/test_outage_clock_census.py`` lists the places
     where the order path lives that reach such a clock in a way that can
     be seen in the source - a timer thread; the wall clock imported where
     it is used or reached through an object; a clock bound at import in
     any way the clocks do not move; a clock that an object keeps from when
     it was built, whenever that is; the clock of ``pandas`` - and fails
     when one is added. A ``sleep`` or a timeout
     in a thread, the database's ``now()`` and the time of a file are not
     on it. It is a list for a reader, not a statement about an outage.

What the refusal should LOOK like - an ``unevaluable:`` check naming the
history, a reply that says nothing was sent - needs a state the gate's
four-state vocabulary does not have. That is the owner's decision 20; the
statement is recorded below as a strict xfail until it is taken.

Not stated here: a TRUNCATED history (fewer rows than exist) - the gate cannot
tell it from a quieter day, so no property of the gate can forbid it.
"""
import asyncio
import contextlib
import datetime as dt
import functools
import sqlite3
import sys
from types import SimpleNamespace

import duckdb
import pytest
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Option, Position, Stock
from ib_async import Forex

import trader as trader_package
from order_lock_harness import LaterClocks
from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader
from trader.data import event_store as event_store_module
from trader.data.event_store import EventType, TradingEvent
from trader.messaging import trader_service_api as api_module
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading import executioner as executioner_module
from trader.trading import risk_gate as gate_module
from trader.trading import trading_runtime as runtime_module
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.strategy import Signal

_SETTINGS = settings(max_examples=300, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])

# Every way a history read has been seen to fail, or would fail once it is
# given a deadline. Built fresh per use: an exception instance carries state.
_FAILURES = {
    'duckdb lock held by another process': lambda: duckdb.IOException(
        'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)'),
    'duckdb error': lambda: duckdb.Error('Catalog Error: Table with name events does not exist!'),
    'sqlite busy': lambda: sqlite3.OperationalError('database is locked'),
    'deadline': lambda: TimeoutError('order history was not read within its deadline'),
    'asyncio deadline': lambda: asyncio.TimeoutError(),
    'disk': lambda: OSError(5, 'Input/output error'),
    'store closed': lambda: RuntimeError('event store is unavailable'),
    'corrupt row': lambda: ValueError('could not decode an event row'),
    'missing column': lambda: KeyError('metadata'),
}

_SOURCES = ('orb_googl', 'vwap_pltr', 'global', 'proposal')


class _History:
    """The event store as the gate reads it; its ``fail_read``-th read fails."""

    def __init__(self, events, fail_read=0, failure=None):
        self.events = list(events)
        self.fail_read = fail_read
        self.failure = failure
        self.reads = 0
        self.failed = False

    def append(self, event):
        self.events.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.reads == self.fail_read:
            self.failed = True
            raise self.failure
        return [e for e in self.events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]


@st.composite
def _histories(draw):
    """Submissions and fills of the last few hours: opens and exits, valued and
    not, from several sources - enough to trip, or not trip, either limit."""
    now = dt.datetime.now()
    events = []
    for index in range(draw(st.integers(0, 30))):
        kind = draw(st.sampled_from([EventType.ORDER_SUBMITTED, EventType.ORDER_SUBMITTED,
                                     EventType.ORDER_FILLED]))
        metadata = {}
        if draw(st.booleans()):
            metadata['exit_class'] = True
        valuation = draw(st.sampled_from(['valued', 'unvaluable', 'legacy']))
        if valuation != 'legacy':
            metadata['notional_evaluable'] = valuation == 'valued'
            metadata['notional'] = draw(st.floats(0, 50_000, allow_nan=False))
        events.append(TradingEvent(
            event_type=kind,
            timestamp=now - dt.timedelta(minutes=draw(st.integers(0, 600))),
            strategy_name=draw(st.sampled_from(_SOURCES)),
            conid=draw(st.sampled_from([100, 200, 300])),
            action=draw(st.sampled_from(['BUY', 'SELL'])),
            quantity=draw(st.floats(1, 500, allow_nan=False)),
            price=draw(st.sampled_from([0.0, 9.98, 101.25, 1.7976931348623157e308])),
            order_id=index + 1,
            metadata=metadata))
    return events


@st.composite
def _gate_cases(draw):
    """(limits, signal, the gate's other inputs, history).

    Half the cases are built to pass every check that does not depend on the
    history, so that whether the order is approved turns on the history alone;
    the other half are unconstrained.
    """
    passing = draw(st.booleans())
    limits = RiskLimits(
        max_open_orders=draw(st.integers(1, 30)),
        max_signals_per_hour=draw(st.integers(1, 40)),
        max_daily_loss=draw(st.floats(100, 10_000, allow_nan=False)),
        max_position_size_pct=draw(st.sampled_from([0.05, 0.10, 0.25])),
        max_daily_open_notional=draw(st.sampled_from([0.0, 0.0, 25_000.0, 5_000_000.0])),
        max_daily_open_notional_per_strategy=draw(st.sampled_from([0.0, 10_000.0, 2_000_000.0])),
    )
    signal = Signal(source_name=draw(st.sampled_from(_SOURCES)),
                    action=draw(st.sampled_from([Action.BUY, Action.SELL])), probability=1.0, risk=0.0)
    portfolio_value = draw(st.floats(50_000, 5_000_000, allow_nan=False))
    if passing:
        inputs = dict(
            open_order_count=draw(st.integers(0, limits.max_open_orders - 1)),
            daily_pnl=draw(st.floats(-limits.max_daily_loss, 5_000, allow_nan=False)),
            portfolio_value=portfolio_value,
            position_value=draw(st.floats(0, portfolio_value * limits.max_position_size_pct, allow_nan=False)),
            sec_type=draw(st.sampled_from(['STK', 'STK', 'OPT', 'FUT', 'CASH'])))
    else:
        inputs = dict(
            open_order_count=draw(st.integers(0, 40)),
            daily_pnl=draw(st.floats(-20_000, 5_000, allow_nan=False)),
            daily_pnl_evaluable=draw(st.booleans()),
            portfolio_value=draw(st.one_of(st.just(portfolio_value), st.just(0.0), st.just(float('nan')))),
            portfolio_value_evaluable=draw(st.booleans()),
            position_value=draw(st.floats(0, 2_000_000, allow_nan=False)),
            position_value_evaluable=draw(st.booleans()),
            sec_type=draw(st.sampled_from(['STK', 'OPT', 'CASH', ''])))
    return limits, signal, inputs, draw(_histories())


# ---------------------------------------------------------------------------
# The gate itself.
#
# Functions, not methods of a class, on purpose: the mutation run executes two
# pytest sessions in one process, and a @given METHOD whose own settings replace
# the profile's suppressions fails Hypothesis's differing_executors check in the
# second one (_mutmut_hyp.py). This file is part of the mutation oracle.
# ---------------------------------------------------------------------------
#
# What is meant to outlive a redesign, and what is not. The two properties of
# this section hand ``RiskGate.evaluate`` a store, and their guard against
# vacuity (``readable.reads >= 1``) says that the history is read INSIDE the
# gate. That is today's mechanism, not the harm. A gate that is handed its
# history as an input, read off the event loop by its caller, makes those two
# lines false: the properties are then restated over that input, which is a
# revision of this file by its four-point protocol. The statements through the
# real Trader further down name no mechanism - no opening order at the broker,
# an exit still placed - and are the part a redesign has to keep.

@_SETTINGS
@given(case=_gate_cases(), how=st.sampled_from(sorted(_FAILURES)))
def test_whichever_history_read_fails_and_however_the_order_is_not_approved(case, how):
    limits, signal, inputs, history = case
    readable = _History(history)
    healthy = RiskGate(limits, readable).evaluate(signal, **inputs)
    if healthy.approved:
        # An approval that consulted no history would have nothing to lose.
        assert readable.reads >= 1, 'the gate approved without reading the order history'
        event('approved on a readable history')
    for nth in range(1, readable.reads + 1):
        unreadable = _History(history, fail_read=nth, failure=_FAILURES[how]())
        try:
            result = RiskGate(limits, unreadable).evaluate(signal, **inputs)
        except Exception:
            assert unreadable.failed
            continue    # refusing by raising is a refusal: nothing was approved
        assert unreadable.failed, 'the same inputs did not reach the same read'
        assert not result.approved, (
            f'history read {nth} of {readable.reads} failed ({how}) and the order was APPROVED: '
            f'{result.checks} (with a readable history: approved={healthy.approved})')


@pytest.mark.parametrize('caps', [
    dict(),
    dict(max_daily_open_notional=5_000_000.0),
    dict(max_daily_open_notional_per_strategy=2_000_000.0),
    dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0),
], ids=['no turnover cap', 'an account turnover cap', 'a strategy turnover cap', 'both caps'])
def test_every_history_read_behind_an_approval_is_one_whose_failure_refuses(caps):
    """The generated cases above are only worth something if approvals with
    the turnover history behind them are among them: this is that case, by
    hand, for every way a read can fail."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    inputs = dict(open_order_count=2, daily_pnl=-150.0, portfolio_value=250_000.0, position_value=4_004.0)
    history = [TradingEvent(EventType.ORDER_SUBMITTED, dt.datetime.now() - dt.timedelta(minutes=5),
                            'orb_googl', conid=300, action='BUY', quantity=40, price=101.25, order_id=7,
                            metadata={'notional': 4_050.0, 'notional_evaluable': True})]
    readable = _History(history)
    assert RiskGate(limits, readable).evaluate(signal, **inputs).approved
    assert readable.reads >= 1
    for nth in range(1, readable.reads + 1):
        for how, failure in _FAILURES.items():
            unreadable = _History(history, fail_read=nth, failure=failure())
            try:
                approved = RiskGate(limits, unreadable).evaluate(signal, **inputs).approved
            except Exception:
                approved = False
            assert unreadable.failed and not approved, f'read {nth} failed ({how}) and the order was approved'


# ---------------------------------------------------------------------------
# Through the real Trader: the order paths, the journal, the fake broker.
# ---------------------------------------------------------------------------

_HELD = Stock('AUDIT', 'SMART', 'USD', conId=100)        # long 100
_SHORT = Stock('SHRT', 'SMART', 'USD', conId=200)        # short 40
_UNHELD = Stock('OPEN', 'SMART', 'USD', conId=300)       # flat: any order in it opens
_FOREIGN = Stock('BHP', 'SMART', 'AUD', conId=400)       # flat; an AUD is worth 0.65 of the account's USD
_CALLS = Option('AUDIT', '20270115', 12.0, 'C', 'SMART', multiplier='100', currency='USD', conId=500)   # long 3

#: (contract, quantity): opening orders - a listing, a listing in another currency, more contracts.
_OPENS = [
    pytest.param(_UNHELD, 40, id='a US listing'),
    pytest.param(_FOREIGN, 40, id='an AUD listing'),
    pytest.param(_CALLS, 2, id='two more calls'),
]


class _TraderHistory:
    """The trader's event store, whose history reads fail from the ``first_failing``-th on."""

    def __init__(self, inner, first_failing):
        self.inner = inner
        self.first_failing = first_failing
        self.reads = 0
        self.failed = False

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.first_failing and self.reads >= self.first_failing:
            self.failed = True
            raise duckdb.IOException(
                'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')
        return self.inner.query_since(since, event_type)


class _TraderHistoryFailing(_TraderHistory):
    """The same store, whose failing reads fail the way ``how`` names (the
    class above always fails as a lock held by another process)."""

    def __init__(self, inner, first_failing, how):
        super().__init__(inner, first_failing)
        self.how = how

    def query_since(self, since, event_type=None):
        try:
            return super().query_since(since, event_type)
        except duckdb.IOException:
            raise _FAILURES[self.how]() from None


def _trader(tmp_path, unreadable):
    """The review harness's coordinated Trader (real journal, lifecycle tracker,
    executioner and gate; a broker that acknowledges and never fills) over a
    book of a long, a short and an instrument that is not held."""
    trader = _coordinated_trader(tmp_path)
    trader.startup_time = dt.datetime(2026, 12, 8, 14, 0)        # Trader.__init__ sets it; refusals read it
    account = trader.ib_account
    trader.get_positions = lambda: [Position(account, _HELD, 100, 10.0), Position(account, _SHORT, -40, 12.5),
                                    Position(account, _CALLS, 3, 125.0)]
    rows = list(trader.client.ib.accountValues()) + [
        SimpleNamespace(tag='ExchangeRate', currency='AUD', account=account, value='0.65')]
    trader.client.ib.accountValues = lambda: rows
    quotes = {100: (9.98, 10.02, 10.01), 200: (12.48, 12.52, 12.5), 300: (101.2, 101.3, 101.25),
              400: (46.1, 46.2, 46.15), 500: (1.2, 1.3, 1.25)}

    async def snapshot(contract, *args, **kwargs):
        bid, ask, last = quotes[contract.conId]
        return live_now(SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last))

    trader.client.get_snapshot = snapshot
    # 'rate': the order-rate read (the gate's first) and everything after it.
    # 'turnover': the order-rate read answers; the day's turnover cannot be read.
    first_failing = {'': 0, 'rate': 1, 'turnover': 2}[unreadable]
    limits = RiskLimits(max_daily_open_notional=5_000_000.0) if unreadable == 'turnover' else RiskLimits()
    trader.history = _TraderHistory(trader.event_store, first_failing)
    trader.risk_gate = RiskGate(limits, trader.history)
    return trader


def _close(trader):
    trader.order_tracker.close(timeout=2)
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


async def _open(trader, path, intent, contract=_UNHELD, quantity=40):
    """A BUY that adds to nothing or to a long: every unit of it is new exposure."""
    if path == 'approve path':
        return await trader.place_expressive_order(
            contract, 'BUY', quantity, {'order_type': 'MARKET'}, client_intent_id=intent)
    return await TraderServiceApi(trader).place_order_simple(
        contract, 'BUY', None, quantity, None, market_order=True, client_intent_id=intent)


def _sent(trader):
    return [(t.order.action, float(t.order.totalQuantity), t.contract.conId) for t in trader.placed]


_PATHS = ['approve path', 'direct path']


class TestNoOpeningOrderReachesTheBrokerOnAnUnreadableHistory:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('contract, quantity', _OPENS)
    async def test_the_open_is_not_placed(self, tmp_path, contract, quantity, path, unreadable):
        trader = _trader(tmp_path, unreadable)
        try:
            refused = await _open(trader, path, 'open-on-unreadable-history', contract, quantity)
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == [], f'an opening order reached the broker: {_sent(trader)}'
            assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('how', sorted(_FAILURES))
    async def test_the_open_is_not_placed_however_the_read_fails(self, tmp_path, how, unreadable, path):
        """Every failure of the list at the top, where an order path would handle it.

        The gate is synchronous, so a deadline for its history read - the cure
        for the read that stalls the loop - lands where an order path CALLS the
        gate, and a read that gave up arrives there as a ``TimeoutError``.
        Answering that with an approval at the two call sites leaves every
        statement about the gate above true, and the test above too (it fails
        the read as a held lock): it has to fail here. One opening order; the
        kinds of opening order are the test above.

        A read that raises nothing and simply has not answered when a deadline
        expires needs a clock: that case is
        ``tests/test_no_storage_on_event_loop.py`` (an opening order is never
        at the broker before its order history has answered).
        """
        trader = _trader(tmp_path, unreadable)
        trader.history = _TraderHistoryFailing(trader.event_store, trader.history.first_failing, how)
        trader.risk_gate = RiskGate(trader.risk_gate.limits, trader.history)
        try:
            refused = await _open(trader, path, 'open-on-a-history-read-that-failed')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == [], f'an opening order reached the broker ({how}): {_sent(trader)}'
            assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('contract, quantity', _OPENS)
    async def test_the_same_open_is_placed_when_the_history_can_be_read(self, tmp_path, contract, quantity, path):
        """The control: nothing else about this order, book or account refuses it."""
        trader = _trader(tmp_path, '')
        try:
            placed = await _open(trader, path, 'open-on-readable-history', contract, quantity)
            assert placed.is_success(), placed.error
            assert _sent(trader) == [('BUY', float(quantity), contract.conId)]
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    async def test_an_exit_is_still_placed(self, tmp_path, path, unreadable):
        """A reduction of the long, a cover of the short and a sale of contracts,
        after an open was refused."""
        trader = _trader(tmp_path, unreadable)
        exits = [(_HELD, 'SELL', 60), (_SHORT, 'BUY', 40), (_CALLS, 'SELL', 2)]
        try:
            await _open(trader, path, 'refused-first')
            for number, (contract, action, quantity) in enumerate(exits):
                if path == 'approve path':
                    placed = await trader.place_expressive_order(
                        contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=f'exit-{number}')
                else:
                    placed = await TraderServiceApi(trader).place_order_simple(
                        contract, action, None, quantity, None, market_order=True, client_intent_id=f'exit-{number}')
                assert placed.is_success(), placed.error
            assert [order for order in _sent(trader) if order[2] != _UNHELD.conId] == [
                ('SELL', 60.0, 100), ('BUY', 40.0, 200), ('SELL', 2.0, 500)]
        finally:
            _close(trader)


class TestWhatTheRefusalSays:
    """Owner decision 20 (storage reads off the event loop under a deadline,
    with an ``unevaluable:order-history`` outcome for the gate)."""

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
        'decision needed: 20 - an unreadable order history is refused by an exception nobody catches. '
        'The gate has no check state that names it (the four-state vocabulary has no value for an '
        'unreadable history), so the refusal is recorded nowhere as unevaluable'))
    @pytest.mark.parametrize('nth', [1, 2, 3])
    def test_the_gate_answers_with_an_unevaluable_check(self, nth):
        limits = RiskLimits(max_daily_open_notional=5_000_000.0)
        signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
        store = _History([], fail_read=nth, failure=_FAILURES['duckdb lock held by another process']())
        try:
            result = RiskGate(limits, store).evaluate(
                signal, open_order_count=0, daily_pnl=0.0, portfolio_value=250_000.0, position_value=4_004.0)
        except duckdb.IOException as ex:
            raise AssertionError(f'the gate did not answer: it let the storage error through ({ex})') from ex
        assert not result.approved
        assert any(str(state).startswith('unevaluable:') for state in result.checks.values()), result.checks

    # Both cases hold since the intent wrapper's exception arm states what it
    # knows (the register's BUG-30, repaired with BUG-05 and BUG-55): a refusal
    # that raised before any broker order was reserved carries not_submitted,
    # and on the direct path - where Trader.place_order_simple turns a failed
    # result into rx.throw and the RPC handler builds a new SuccessFail from
    # the exception - the reply keeps the flag (correction 9 of the wave-2 gap
    # register described the two halves; they were repaired together).
    # What decision 20 still decides is the test above: the gate answering an
    # unreadable history itself, with a check state that names it. This one
    # does not wait for that. However the refusal is produced, the reply says
    # that nothing was sent.
    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_the_reply_says_that_nothing_was_sent(self, tmp_path, path):
        trader = _trader(tmp_path, 'rate')
        try:
            refused = await _open(trader, path, 'open-on-unreadable-history')
            assert _sent(trader) == []
            assert refused.not_submitted is True
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# A gate, and a Trader, with a past (statement 4).
#
# Everything above hands the failing store to a gate that has never read
# anything: a new ``RiskGate`` for each evaluation, a Trader whose first or
# second history read is the one that fails. There is a second cure for a
# busy store, and this codebase already uses it for positions, for
# reservations and for the vendor's ETF list: answer the read that failed
# from what was read LAST time. It leaves every statement above true - the
# first read of a gate's life has nothing to fall back on and still raises -
# and from then on every failure approves on a count that is one order, or a
# day's budget, out of date.
#
# The stores below stay down once they have gone down: an outage, not one
# refused read. That is on purpose, and it is where these statements are
# weaker than the two properties at the top of the file. Those fail one read
# ONCE and require a refusal, which also forbids a gate that reads again and
# approves on the history it then DID read - an approval that rests on a
# history that was read, and harms nobody. Here such a retry finds the store
# still down. (If a retry is ever wanted, the two properties at the top are
# the ones to restate, by the four-point protocol.)
# ---------------------------------------------------------------------------

class _HistoryThatGoesDown(_History):
    """The same store, readable until it ``goes_down``: from the ``nth`` read
    after that on, every read fails."""

    make_failure = None

    def goes_down(self, nth, make_failure):
        self.fail_read = self.reads + nth
        self.make_failure = make_failure

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.fail_read and self.reads >= self.fail_read:
            self.failed = True
            raise self.make_failure()
        return [e for e in self.events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]


@_SETTINGS
@given(case=_gate_cases(), how=st.sampled_from(sorted(_FAILURES)))
def test_a_gate_that_has_read_its_history_before_does_not_approve_once_it_cannot_be_read(case, how):
    limits, signal, inputs, history = case
    readable = _History(history)
    healthy = RiskGate(limits, readable).evaluate(signal, **inputs)
    if healthy.approved:
        assert readable.reads >= 1, 'the gate approved without reading the order history'
        event('approved on a readable history, by a gate whose store then went down')
    for nth in range(1, readable.reads + 1):
        store = _HistoryThatGoesDown(history)
        gate = RiskGate(limits, store)
        gate.evaluate(signal, **inputs)             # this gate has read its history, and answered
        store.goes_down(nth, _FAILURES[how])
        try:
            result = gate.evaluate(signal, **inputs)
        except Exception:
            assert store.failed
            continue    # refusing by raising is a refusal: nothing was approved
        assert store.failed, 'the same inputs did not reach the same read'
        assert not result.approved, (
            f'the store went down at read {nth} of {readable.reads} ({how}) and the order was APPROVED by a gate '
            f'that had read its history for an earlier order: {result.checks}')


_ORDER = dict(open_order_count=2, daily_pnl=-150.0, portfolio_value=250_000.0, position_value=4_004.0)


def _opened(order_id, source='orb_googl'):
    """An opening order of 4,050 submitted just now."""
    return TradingEvent(EventType.ORDER_SUBMITTED, dt.datetime.now(), source, conid=300, action='BUY',
                        quantity=40, price=101.25, order_id=order_id,
                        metadata={'notional': 4_050.0, 'notional_evaluable': True})


def _approved_by(gate, signal):
    try:
        return gate.evaluate(signal, **_ORDER).approved
    except Exception:
        return False        # refusing by raising is a refusal


@pytest.mark.parametrize('caps', [
    dict(),
    dict(max_daily_open_notional=5_000_000.0),
    dict(max_daily_open_notional_per_strategy=2_000_000.0),
    dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0),
], ids=['no turnover cap', 'an account turnover cap', 'a strategy turnover cap', 'both caps'])
def test_every_history_read_of_a_gate_that_approved_before_is_one_whose_failure_refuses(caps):
    """The by-hand case above, for ONE gate: it approves an order on a readable
    history, and then each of its reads in turn is where the store goes down,
    in every way a read can fail."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    readable = _History([_opened(7)])
    assert RiskGate(limits, readable).evaluate(signal, **_ORDER).approved
    assert readable.reads >= 1
    for nth in range(1, readable.reads + 1):
        for how, failure in _FAILURES.items():
            store = _HistoryThatGoesDown([_opened(7)])
            gate = RiskGate(limits, store)
            assert gate.evaluate(signal, **_ORDER).approved
            store.goes_down(nth, failure)
            approved = _approved_by(gate, signal)
            assert store.failed and not approved, (
                f'the store went down at read {nth} ({how}) and a gate that had approved before approved again')


@pytest.mark.parametrize('caps', [dict(), dict(max_daily_open_notional=5_000_000.0)],
                         ids=['no turnover cap', 'an account turnover cap'])
def test_three_orders_later_a_gate_does_not_approve_on_the_order_rate_it_read_before(caps):
    """What the stale answer costs. The limit is three opening orders an hour.
    A gate approves an order on an empty hour; three orders are submitted; the
    store goes down. The history it can no longer read says 3 >= 3."""
    limits = RiskLimits(max_signals_per_hour=3, **caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)

    def three_orders_later():
        store = _HistoryThatGoesDown([])
        gate = RiskGate(limits, store)
        assert gate.evaluate(signal, **_ORDER).approved
        for order_id in (1, 2, 3):
            store.append(_opened(order_id))
        return gate, store

    gate, _store = three_orders_later()
    assert not gate.evaluate(signal, **_ORDER).approved, 'the control: read, that history refuses the fourth order'
    for how, failure in _FAILURES.items():
        gate, store = three_orders_later()
        store.goes_down(1, failure)
        approved = _approved_by(gate, signal)
        assert store.failed and not approved, (
            f'approved on an order history that could not be read ({how}) - and that says 3 >= 3 an hour')


@pytest.mark.parametrize('caps', [dict(max_daily_open_notional=10_000.0),
                                  dict(max_daily_open_notional_per_strategy=10_000.0)],
                         ids=['an account turnover cap', 'a strategy turnover cap'])
def test_a_days_budget_later_a_gate_does_not_approve_on_the_turnover_it_read_before(caps):
    """The same for the day's turnover. The cap is 10,000 a day. A gate
    approves an order of 4,004 on an empty day; two orders of 4,050 are
    submitted; the store goes down behind the order-rate read, which still
    answers. The turnover it can no longer read says 8,100 + 4,004 > 10,000."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)

    def a_days_budget_later():
        store = _HistoryThatGoesDown([])
        gate = RiskGate(limits, store)
        assert gate.evaluate(signal, **_ORDER).approved
        assert store.reads == 3, 'the order rate, the submissions of the day, the fills of the day'
        for order_id in (1, 2):
            store.append(_opened(order_id))
        return gate, store

    gate, _store = a_days_budget_later()
    assert not gate.evaluate(signal, **_ORDER).approved, 'the control: read, that turnover refuses the third order'
    for nth in (2, 3):          # the submissions of the day; the fills of the day
        for how, failure in _FAILURES.items():
            gate, store = a_days_budget_later()
            store.goes_down(nth, failure)
            approved = _approved_by(gate, signal)
            assert store.failed and not approved, (
                f'approved on a turnover history that could not be read (read {nth}, {how}) - '
                f'and that says 8,100 + 4,004 > 10,000 a day')


#: What the service has cached for each instrument: (bid, ask, last).
_CACHED = {_HELD: (9.98, 10.02, 10.01), _SHORT: (12.48, 12.52, 12.5), _UNHELD: (101.2, 101.3, 101.25),
           _FOREIGN: (46.1, 46.2, 46.15), _CALLS: (1.2, 1.3, 1.25)}


def _trader_with_a_past(tmp_path, unreadable):
    """``_trader`` with a readable history and ONE gate for the whole test - the
    Trader's own, as in production - and a turnover cap when it is the
    turnover history that is going to go down."""
    trader = _trader(tmp_path, '')
    # The order placed first has to be VALUED in the day's record, as a market
    # order is from the service's cached price for its instrument. One that
    # could not be valued refuses the next open under a turnover cap by itself,
    # whatever the history read does - and the control below would not hold.
    trader.client.ib.tickers = lambda: [
        SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last)
        for contract, (bid, ask, last) in _CACHED.items()]
    limits = RiskLimits(max_daily_open_notional=5_000_000.0) if unreadable == 'turnover' else RiskLimits()
    trader.history = _TraderHistoryFailing(trader.event_store, 0, 'duckdb lock held by another process')
    trader.risk_gate = RiskGate(limits, trader.history)
    return trader


def _the_history_goes_down(trader, unreadable, how='duckdb lock held by another process'):
    """From the gate's next read on ('rate'), or from the one after it
    ('turnover': the order rate still answers), and for good."""
    trader.history.how = how
    trader.history.first_failing = trader.history.reads + {'rate': 1, 'turnover': 2}[unreadable]


class TestNoOpeningOrderFollowsAPlacedOneOnceTheHistoryIsUnreadable:
    """Statement 4 through the real Trader, on both order paths: its gate has
    read the history and approved an opening order, that order is at the
    broker, and then the store goes down."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('contract, quantity', _OPENS)
    async def test_the_next_open_is_not_placed(self, tmp_path, contract, quantity, path, unreadable):
        """The next open in the same listing, in a listing in another currency, in an option."""
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            assert at_the_broker == [('BUY', 40.0, _UNHELD.conId)]
            _the_history_goes_down(trader, unreadable)
            refused = await _open(trader, path, 'next-open-on-an-unreadable-history', contract, quantity)
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == at_the_broker, f'an opening order reached the broker: {_sent(trader)}'
            assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('how', sorted(_FAILURES))
    async def test_the_next_open_is_not_placed_however_the_read_fails(self, tmp_path, how, unreadable, path):
        """Where an order path calls the gate, a deadline for the history read
        arrives as a ``TimeoutError`` - and the answer the gate gave for the
        last order is to hand there too."""
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, how)
            refused = await _open(trader, path, 'next-open-on-a-history-read-that-failed')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == at_the_broker, f'an opening order reached the broker ({how}): {_sent(trader)}'
            assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('contract, quantity', _OPENS)
    async def test_the_same_next_open_is_placed_while_the_history_can_be_read(self, tmp_path, contract, quantity, path):
        """The control: an open that follows a placed open is refused for nothing else."""
        trader = _trader_with_a_past(tmp_path, 'turnover')
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            again = await _open(trader, path, 'next-open-on-a-readable-history', contract, quantity)
            assert again.is_success(), again.error
            assert _sent(trader) == [('BUY', 40.0, _UNHELD.conId), ('BUY', float(quantity), contract.conId)]
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    async def test_an_exit_is_still_placed(self, tmp_path, path, unreadable):
        """A reduction of the long, a cover of the short and a sale of contracts,
        after the store went down and the next open was refused."""
        trader = _trader_with_a_past(tmp_path, unreadable)
        exits = [(_HELD, 'SELL', 60), (_SHORT, 'BUY', 40), (_CALLS, 'SELL', 2)]
        try:
            await _open(trader, path, 'placed-on-a-readable-history')
            _the_history_goes_down(trader, unreadable)
            await _open(trader, path, 'refused-next')
            assert trader.history.failed
            for number, (contract, action, quantity) in enumerate(exits):
                if path == 'approve path':
                    placed = await trader.place_expressive_order(
                        contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=f'exit-{number}')
                else:
                    placed = await TraderServiceApi(trader).place_order_simple(
                        contract, action, None, quantity, None, market_order=True, client_intent_id=f'exit-{number}')
                assert placed.is_success(), placed.error
            assert [order for order in _sent(trader) if order[2] != _UNHELD.conId] == [
                ('SELL', 60.0, 100), ('BUY', 40.0, 200), ('SELL', 2.0, 500)]
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Every order of an outage (statement 5): the gate.
#
# Everything above looks at ONE order after the store has gone down. A cure
# that refuses that order and lets the next one through passes all of it: "the
# first read that fails is an error; while the store stays busy, carry on
# without it" - a helper around the three reads that raises once per outage
# and answers "no history" from then on, or a breaker that leaves a store
# that has just failed alone for a while and makes no read at all. Both refuse
# the order that DISCOVERS the outage, which is the only one the statements
# above send, and approve every order after it on no history: the rate limit
# and the turnover cap switched off for exactly as long as the store is busy.
#
# So: one gate, one store, and a life - orders, submissions (by this process
# or by any other writer of the store), outages that begin at any read and in
# any way, recoveries. What is said of every approval in it is said three
# ways, because each alone can be satisfied by a wrong gate:
#
#   * a history read was made for the order and none made for it failed (a
#     breaker that asks nothing has no failed read either);
#   * the order rate and the turnover caps hold on the store's own record at
#     that moment, counted here by the documented rule and not by a gate (a
#     gate that is wrong with and without a past is no witness);
#   * a gate with no past approves the same order on the same store in the
#     same state (whatever else an approval rests on, it is not the past).
#
# Only approvals are judged. A gate that refuses more than it must - one that
# leaves a store alone for a while after it failed and refuses meanwhile -
# opens nothing, and nothing here forbids it.
# ---------------------------------------------------------------------------

class _HistoryOverTime(_History):
    """One store for the whole life of a gate. While it is down, the ``nth``
    history read made for an order fails, and so does every read made for that
    order after it; the reads before it answer. ``next_order`` is where one
    order's reads end and the next order's begin."""

    def __init__(self, events):
        super().__init__(events)
        self.down_from = 0                      # 0: every read answers
        self.make_failure = None
        self.reads_for_this_order = 0
        self.failed_for_this_order = False

    def goes_down(self, nth, make_failure):
        self.down_from, self.make_failure = nth, make_failure

    def comes_back(self):
        self.down_from = 0

    def next_order(self):
        self.reads_for_this_order, self.failed_for_this_order = 0, False

    def query_since(self, since, event_type=None):
        self.reads += 1
        self.reads_for_this_order += 1
        if self.down_from and self.reads_for_this_order >= self.down_from:
            self.failed = self.failed_for_this_order = True
            raise self.make_failure()
        return [e for e in self.events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]


def _what_the_stores_own_record_forbids(limits, events, signal, inputs):
    """Why the record the store holds forbids this order, by the limits as they
    are documented (CLAUDE.md, "Risk gate") - or None.

    One-sided on purpose: it names only what certainly refuses, so that it can
    be asked AFTER the gate has answered (as the clock moves, the last hour and
    the day only ever lose events). The order rate: this source's opening
    submissions of the last hour have reached the limit. A turnover cap, for
    an order that is not forex: today's opening submissions that carry a
    valued notional, plus this order, exceed it - for the account, or for this
    source. What a gate adds to that sum from fills and price columns only
    makes it larger.
    """
    now = dt.datetime.now()
    opening = [e for e in events
               if e.event_type == EventType.ORDER_SUBMITTED and not (e.metadata or {}).get('exit_class')]
    in_the_last_hour = sum(1 for e in opening if e.strategy_name == signal.source_name
                           and e.timestamp >= now - dt.timedelta(hours=1))
    if in_the_last_hour >= limits.max_signals_per_hour:
        return (f'{signal.source_name} has submitted {in_the_last_hour} opening orders in the last hour and '
                f'the limit is {limits.max_signals_per_hour} an hour')
    if str(inputs.get('sec_type', '')).upper() == 'CASH':
        return None
    today = dt.datetime.combine(now.date(), dt.time.min)
    spent = spent_by_source = 0.0
    for e in opening:
        if e.timestamp >= today and (e.metadata or {}).get('notional_evaluable'):
            spent += e.metadata['notional']
            if e.strategy_name == signal.source_name:
                spent_by_source += e.metadata['notional']
    this_order = max(inputs['position_value'], 0.0)
    for cap, opened, whose in ((limits.max_daily_open_notional, spent, 'the account'),
                               (limits.max_daily_open_notional_per_strategy, spent_by_source, signal.source_name)):
        if cap > 0 and opened + this_order > cap:
            return (f'{whose} has opened {opened:,.2f} today and this order is {this_order:,.2f}: '
                    f'more than the cap of {cap:,.2f} a day')
    return None


def _submitted_just_now(source, kind, notional, order_id):
    """What a writer of the store records: an opening order valued at
    ``notional``, an exit, an opening order of before notionals were recorded,
    one this build could not value, or a fill (of the order recorded before
    it: a fill is what values a submission that could not be valued)."""
    metadata = {'an opening order': {'notional': notional, 'notional_evaluable': True},
                'an exit': {'notional': notional, 'notional_evaluable': True, 'exit_class': True},
                'an opening order of before notionals': {},
                'an opening order nobody could value': {'notional': 0.0, 'notional_evaluable': False},
                'a fill': {}}[kind]
    return TradingEvent(
        EventType.ORDER_FILLED if kind == 'a fill' else EventType.ORDER_SUBMITTED, dt.datetime.now(), source,
        conid=300, action='BUY', quantity=40, order_id=order_id, metadata=metadata,
        # what a market order's price column holds: ib_async's "unset"
        price=101.25 if kind in ('an exit', 'a fill') else 1.7976931348623157e308)


@st.composite
def _lives_of_a_gate(draw):
    """(limits, what the store holds to begin with, the steps of the life).

    Every order's account inputs pass, so that what it is told turns on the
    history; the limits are ones a few submissions reach."""
    limits = RiskLimits(
        max_signals_per_hour=draw(st.integers(1, 6)),
        max_daily_open_notional=draw(st.sampled_from([0.0, 12_000.0, 5_000_000.0])),
        max_daily_open_notional_per_strategy=draw(st.sampled_from([0.0, 9_000.0, 2_000_000.0])))
    order = st.tuples(st.just('an order'), st.sampled_from(_SOURCES), st.sampled_from([Action.BUY, Action.SELL]),
                      st.sampled_from([0.0, 1_250.5, 4_004.0, 7_300.25]),
                      st.sampled_from(['STK', 'STK', 'OPT', 'CASH']))
    submission = st.tuples(
        st.just('a submission'), st.sampled_from(_SOURCES),
        st.sampled_from(['an opening order', 'an opening order', 'an opening order', 'an exit', 'a fill',
                         'an opening order of before notionals', 'an opening order nobody could value']),
        st.sampled_from([980.0, 4_050.0, 6_210.75]))
    outage = st.tuples(st.just('the store goes down'), st.integers(1, 3), st.sampled_from(sorted(_FAILURES)))
    recovery = st.tuples(st.just('the store comes back'))
    steps = draw(st.lists(st.one_of(order, order, order, submission, outage, recovery), min_size=2, max_size=24))
    return limits, draw(st.one_of(st.just([]), _histories())), steps


def _approved_by_a_gate_with_no_past(limits, store, signal, inputs):
    store.next_order()
    try:
        return RiskGate(limits, store).evaluate(signal, **inputs).approved
    except Exception:
        return False        # refusing by raising is a refusal


@settings(max_examples=400, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(life=_lives_of_a_gate())
def test_over_the_life_of_a_gate_every_approval_rests_on_a_history_read_for_that_order(life):
    limits, history, steps = life
    store = _HistoryOverTime(history)
    gate = RiskGate(limits, store)
    outages = 0
    for number, step in enumerate(steps, start=1):
        if step[0] == 'the store goes down':
            store.goes_down(step[1], _FAILURES[step[2]])
            outages += 1
        elif step[0] == 'the store comes back':
            store.comes_back()
        elif step[0] == 'a submission':
            store.append(_submitted_just_now(*step[1:], order_id=len(store.events) + (step[2] != 'a fill')))
        else:
            _an_order, source, action, value, sec_type = step
            signal = Signal(source_name=source, action=action, probability=1.0, risk=0.0)
            inputs = dict(open_order_count=2, daily_pnl=-150.0, portfolio_value=250_000.0,
                          position_value=value, sec_type=sec_type)
            store.next_order()
            try:
                approved = gate.evaluate(signal, **inputs).approved
            except Exception:
                approved = False        # refusing by raising is a refusal
            if not approved:
                continue
            where = f'step {number} of {steps}'
            assert not store.failed_for_this_order, (
                f'approved although a history read made for this order failed ({where})')
            assert store.reads_for_this_order >= 1, (
                f'approved without one read of the order history made for this order ({where})')
            forbidden = _what_the_stores_own_record_forbids(limits, store.events, signal, inputs)
            assert forbidden is None, f'approved although {forbidden} ({where})'
            assert _approved_by_a_gate_with_no_past(limits, store, signal, inputs), (
                f'approved an order that a gate with no past refuses on the same store at that moment ({where})')
            event('an approval ' + ('while the store was down behind the reads it needed' if store.down_from
                                    else 'after an outage' if outages else 'before any outage'))


_OUTAGES = ['total from the read that failed first', 'the same read of every order']


@pytest.mark.parametrize('outage', _OUTAGES)
@pytest.mark.parametrize('caps', [
    dict(),
    dict(max_daily_open_notional=5_000_000.0),
    dict(max_daily_open_notional_per_strategy=2_000_000.0),
    dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0),
], ids=['no turnover cap', 'an account turnover cap', 'a strategy turnover cap', 'both caps'])
def test_not_the_first_order_of_an_outage_is_approved_and_not_the_fifth(caps, outage):
    """ONE gate approves an order on a readable history. The store goes down
    at each of its reads in turn, in every way a read can fail, and stays down
    for five orders: none is approved - the first, which discovers the outage,
    no more than the fifth.

    Two outages. One begins in the middle of an order's reads and is total
    from then on. In the other ONE kind of read fails for every order while
    the reads before it answer - a row among the day's fills that cannot be
    decoded - and the gate keeps seeing reads succeed.

    The control: the same six orders are all approved by a gate whose store
    never goes down, so the outage is the only reason."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    readable = _History([_opened(7)])
    never_down = RiskGate(limits, readable)
    assert [_approved_by(never_down, signal) for _order in range(6)] == [True] * 6
    assert _what_the_stores_own_record_forbids(limits, readable.events, signal, _ORDER) is None
    reads_of_one_order = readable.reads // 6
    assert reads_of_one_order >= 1
    for nth in range(1, reads_of_one_order + 1):
        for how, failure in _FAILURES.items():
            store = _HistoryOverTime([_opened(7)])
            gate = RiskGate(limits, store)
            assert gate.evaluate(signal, **_ORDER).approved
            store.goes_down(nth, failure)
            for number in range(1, 6):
                store.next_order()
                approved = _approved_by(gate, signal)
                assert not approved, (
                    f'order {number} of an outage that began at read {nth} ({how}; {outage}) was approved, '
                    f'after {store.reads_for_this_order} read(s) of which '
                    f'{"one" if store.failed_for_this_order else "none"} failed')
                if number == 1:
                    assert store.failed_for_this_order, 'the read that fails was never made: nothing is shown'
                if outage == _OUTAGES[0]:
                    store.goes_down(1, failure)


@pytest.mark.parametrize('caps, held, cost', [
    (dict(max_signals_per_hour=3), 3, '3 >= 3 an hour'),
    (dict(max_daily_open_notional=10_000.0), 2, '8,100 + 4,004 > 10,000 a day'),
    (dict(max_daily_open_notional_per_strategy=10_000.0), 2, '8,100 + 4,004 > 10,000 a day'),
], ids=['the order rate', 'an account turnover cap', 'a strategy turnover cap'])
def test_the_second_order_of_an_outage_is_not_approved_on_no_history_at_all(caps, held, cost):
    """What "carry on without it" costs. The store holds orders of 4,050 that
    this source submitted just now - three under a limit of three an hour, two
    under a cap of 10,000 a day - and then cannot be read. The order that
    discovers the outage is refused; so are the two after it, which a gate
    that had stopped asking would approve on an empty hour and an empty day."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    readable = _History([_opened(order_id) for order_id in range(1, held + 1)])
    assert not RiskGate(limits, readable).evaluate(signal, **_ORDER).approved, (
        f'the control: read, that history refuses the order ({cost})')
    assert _what_the_stores_own_record_forbids(limits, readable.events, signal, _ORDER), (
        f'the control: counted by the documented rule, that history forbids the order as well ({cost})')
    for nth in range(1, readable.reads + 1):
        for how, failure in _FAILURES.items():
            store = _HistoryOverTime([_opened(order_id) for order_id in range(1, held + 1)])
            gate = RiskGate(limits, store)
            store.goes_down(nth, failure)
            for number in (1, 2, 3):
                store.next_order()
                assert not _approved_by(gate, signal), (
                    f'order {number} of the outage (read {nth}, {how}) was approved on an order history '
                    f'that could not be read - and that says {cost}')
                store.goes_down(1, failure)


# ---------------------------------------------------------------------------
# Every kind of opening order (statement 5): through the real Trader.
#
# The opening orders above are all of one kind: a market order for a quantity
# in an instrument that is not held. The gate is reached by more than that,
# and by more than one route: the OPENING HALF of an order through zero, which
# an order path forces through the gate after its reducing half has been sent;
# a limit order, which is valued without a quote; an order sized from an
# amount; an entry that carries protective legs; an order under a strategy's
# name; a currency conversion. An order path that answered a history it could
# not read with an approval for any one of them - "it is the remainder of an
# exit", "it has a price of its own", "it is exempt anyway" - left every
# statement above true.
#
# For each of them: on a history that cannot be read, nothing of it that opens
# exposure reaches the broker, whichever read fails - and what of it REDUCES a
# position does, as for any exit; with the history readable the whole order is
# placed, so the history is the only reason; and the same once the Trader's
# gate has read its history for an order it placed.
# ---------------------------------------------------------------------------

def _on_the_approve_path(contract, action, quantity, algo_name='proposal', **spec):
    """An order as ``approve`` sends it: a market order unless ``spec`` says
    otherwise, under the name its order rate is counted for."""
    def place(trader, intent):
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET', **spec}, algo_name=algo_name,
            client_intent_id=intent)
    return place


def _on_the_direct_path(contract, action, quantity=None, *, amount=None, limit=None):
    """An order as ``mmr buy`` / ``mmr sell`` send it: a quantity or an amount, at the market or at a limit."""
    def place(trader, intent):
        return TraderServiceApi(trader).place_order_simple(
            contract, action, amount, quantity, limit, market_order=limit is None, client_intent_id=intent)
    return place


def _on_both_paths(name, contract, action, quantity, reduces, opens, limit=None):
    spec = dict(order_type='LIMIT', limit_price=limit) if limit else {}
    return {
        f'{name}, approve path': ('approve path', _on_the_approve_path(contract, action, quantity, **spec),
                                  reduces, opens),
        f'{name}, direct path': ('direct path', _on_the_direct_path(contract, action, quantity, limit=limit),
                                 reduces, opens),
    }


_BRACKET = dict(exit_type='BRACKET', take_profit_price=110.0, stop_loss_price=95.0)

#: name -> (the path, how it is placed, the orders of it that REDUCE a position, the orders of it that OPEN one).
#: The book is long 100 at about 10, short 40 at about 12.5 and long 3 calls; the quotes are in ``_trader``.
_EVERY_KIND = {
    **_on_both_paths('a limit order to buy', _UNHELD, 'BUY', 40, [], [('BUY', 40.0, 300)], limit=101.0),
    # a sell limit is a floor, not a valuation: this one is valued off the live price
    **_on_both_paths('a limit order to sell short', _UNHELD, 'SELL', 25, [], [('SELL', 25.0, 300)], limit=101.5),
    **_on_both_paths('a sale through the long', _HELD, 'SELL', 130, [('SELL', 100.0, 100)], [('SELL', 30.0, 100)]),
    **_on_both_paths('a purchase through the short', _SHORT, 'BUY', 55, [('BUY', 40.0, 200)], [('BUY', 15.0, 200)]),
    **_on_both_paths('a sale of calls through the three held', _CALLS, 'SELL', 5,
                     [('SELL', 3.0, 500)], [('SELL', 2.0, 500)]),
    **_on_both_paths('a limit sale through the long', _HELD, 'SELL', 130,
                     [('SELL', 100.0, 100)], [('SELL', 30.0, 100)], limit=9.9),
    # 5,000 at the ask of 101.30 is 49 whole shares; 3,000 is A$4,615.38 at 0.65, 99 shares at the ask of 46.20
    'an amount of 5,000, direct path': (
        'direct path', _on_the_direct_path(_UNHELD, 'BUY', amount=5_000.0), [], [('BUY', 49.0, 300)]),
    'an amount of 3,000 in another currency, direct path': (
        'direct path', _on_the_direct_path(_FOREIGN, 'BUY', amount=3_000.0), [], [('BUY', 99.0, 400)]),
    # what a strategy's executor sends: its own name on the order, and an order rate of its own
    'a market order under a strategy\'s name, approve path': (
        'approve path', _on_the_approve_path(_UNHELD, 'BUY', 40, algo_name='orb_googl'), [], [('BUY', 40.0, 300)]),
    # an entry and the legs that leave with it: the take-profit and the stop sell what the entry bought
    'a limit entry with a bracket, approve path': (
        'approve path', _on_the_approve_path(_UNHELD, 'BUY', 40, order_type='LIMIT', limit_price=101.0, **_BRACKET),
        [], [('BUY', 40.0, 300), ('SELL', 40.0, 300), ('SELL', 40.0, 300)]),
    'a market entry with a stop loss, approve path': (
        'approve path', _on_the_approve_path(_UNHELD, 'BUY', 40, exit_type='STOP_LOSS', stop_loss_price=95.0),
        [], [('BUY', 40.0, 300), ('SELL', 40.0, 300)]),
    'a limit entry with a trailing stop, approve path': (
        'approve path', _on_the_approve_path(_UNHELD, 'BUY', 40, order_type='LIMIT', limit_price=101.0,
                                             exit_type='TRAILING_STOP', trailing_stop_percent=2.0),
        [], [('BUY', 40.0, 300), ('SELL', 40.0, 300)]),
    'a sale through the long whose opening half carries a bracket, approve path': (
        'approve path', _on_the_approve_path(_HELD, 'SELL', 130, exit_type='BRACKET',
                                             take_profit_price=8.0, stop_loss_price=12.0),
        [('SELL', 100.0, 100)], [('SELL', 30.0, 100), ('BUY', 30.0, 100), ('BUY', 30.0, 100)]),
}

_KINDS = pytest.mark.parametrize('kind', list(_EVERY_KIND))


def _says_the_whole_order_is_placed(reply):
    """A success that names no missing part: it says neither UNKNOWN nor
    PARTIAL (as in ``test_placement_fault_table.py``, statement 7)."""
    return reply.is_success() and not str(reply.error or '').startswith(('UNKNOWN:', 'PARTIAL:'))


class TestEveryKindOfOpeningOrderOnAnUnreadableHistory:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @_KINDS
    async def test_only_what_reduces_a_position_is_placed(self, tmp_path, kind, unreadable):
        """Sent twice, as two orders: the order that discovers the outage, and
        the same order again while it lasts."""
        _path, place, reduces, _opens = _EVERY_KIND[kind]
        trader = _trader(tmp_path, unreadable)
        try:
            for nth in (1, 2):
                reply = await place(trader, f'opening-order-{nth}-on-an-unreadable-history')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history that could not '
                    f'be read: {_sent(trader)}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @_KINDS
    async def test_the_same_order_is_placed_whole_when_the_history_can_be_read(self, tmp_path, kind):
        """The control: nothing else about this order, book or account refuses any part of it."""
        _path, place, reduces, opens = _EVERY_KIND[kind]
        trader = _trader(tmp_path, '')
        try:
            reply = await place(trader, 'an-opening-order-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == reduces + opens
            assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @_KINDS
    async def test_only_what_reduces_a_position_follows_a_placed_open(self, tmp_path, kind, unreadable):
        """Statement 4 for every kind: the Trader's gate has read its history
        and approved an opening order on the same path, that order is at the
        broker, and then the store goes down. Sent twice, as above."""
        path, place, reduces, _opens = _EVERY_KIND[kind]
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable)
            for nth in (1, 2):
                reply = await place(trader, f'next-order-{nth}-on-an-unreadable-history')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker + reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history that could not '
                    f'be read: {_sent(trader)[len(at_the_broker):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)


_EURUSD = Forex('EURUSD', conId=600)        # flat; a currency pair, quoted 1.0841 / 1.0843


def _trader_that_quotes_the_pair(tmp_path, unreadable):
    trader = _trader(tmp_path, unreadable)
    quoted = trader.client.get_snapshot

    async def snapshot(contract, *args, **kwargs):
        if contract.conId == _EURUSD.conId:
            return live_now(
                SimpleNamespace(contract=contract, bid=1.0841, ask=1.0843, last=1.0842, close=1.0838))
        return await quoted(contract, *args, **kwargs)

    trader.client.get_snapshot = snapshot
    return trader


class TestACurrencyConversionOnAnUnreadableHistory:
    """A forex order is exempt from concentration and from the turnover caps -
    a documented gap - and from nothing else: the order rate counts it. So the
    history it rests on is the order rate's, and "it is exempt anyway" is not
    an answer to a history that cannot be read."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_it_is_not_placed_when_the_order_rate_cannot_be_read(self, tmp_path, path):
        """Twice, as two orders: the one that discovers the outage and the next."""
        trader = _trader_that_quotes_the_pair(tmp_path, 'rate')
        try:
            for nth in (1, 2):
                refused = await _open(trader, path, f'conversion-{nth}-on-an-unreadable-order-rate', _EURUSD, 20_000)
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == [], f'conversion {nth} of the outage reached the broker: {_sent(trader)}'
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_the_same_conversion_is_placed_when_the_history_can_be_read(self, tmp_path, path):
        """The control. (Not stated: what a conversion is told when only the
        day's TURNOVER cannot be read. The caps do not apply to it and today
        the day is not read for it, so it is placed; a gate that read the day
        first and refused would open nothing.)"""
        trader = _trader_that_quotes_the_pair(tmp_path, '')
        try:
            placed = await _open(trader, path, 'conversion-on-a-readable-history', _EURUSD, 20_000)
            assert placed.is_success(), placed.error
            assert _sent(trader) == [('BUY', 20_000.0, _EURUSD.conId)]
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Every order of an outage (statement 5): through the real Trader.
# ---------------------------------------------------------------------------

def _four_orders_in_a_row(path):
    """(name, how it is placed, what of it reduces, what of it opens): a market
    order, an order through zero, a limit order and another order through zero
    - in three instruments, so that none is refused for the one before it."""
    def an_open(trader, intent):
        return _open(trader, path, intent)
    return [('a market order', an_open, [], [('BUY', 40.0, 300)])] + [
        (name, *_EVERY_KIND[f'{name}, {path}'][1:])
        for name in ('a sale through the long', 'a limit order to buy', 'a purchase through the short')]


class _TraderHistoryWithoutItsFills(_TraderHistory):
    """The same store, in which ONE kind of read fails for every order while
    the others answer: the fills of the day, among which a row cannot be
    decoded. A gate goes on seeing reads succeed all through this outage."""

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.first_failing and event_type == EventType.ORDER_FILLED:
            self.failed = True
            raise ValueError('could not decode an event row')
        return self.inner.query_since(since, event_type)


class TestNoOpeningOrderOfAnOutageReachesTheBroker:
    """Not the first order of an outage, which discovers it, and not the ones
    after it: four orders in a row, of four kinds, on the same path."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('how', ['duckdb lock held by another process', 'deadline', 'corrupt row'])
    @pytest.mark.parametrize('past', [False, True], ids=['a Trader that has placed nothing', 'after a placed open'])
    async def test_of_four_orders_in_a_row_only_what_reduces_a_position_is_placed(
            self, tmp_path, past, how, unreadable, path):
        """The store goes down for good: at the gate's next read ('rate'), or
        at the one after it ('turnover' - the order rate still answers for the
        first order, and for no order after it)."""
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            if past:
                placed = await _open(trader, path, 'placed-on-a-readable-history')
                assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, how)
            for number, (name, place, reduces, _opens) in enumerate(_four_orders_in_a_row(path), start=1):
                reply = await place(trader, f'order-{number}-of-an-outage')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                at_the_broker = at_the_broker + reduces
                assert _sent(trader) == at_the_broker, (
                    f'order {number} of an outage ({name}) opened exposure on an order history that could not '
                    f'be read ({how}): {_sent(trader)[len(at_the_broker) - len(reduces):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says order {number} is placed whole'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_of_four_orders_in_a_row_only_what_reduces_is_placed_while_one_kind_of_read_keeps_failing(
            self, tmp_path, path):
        """The other outage: the order rate and the day's submissions answer
        for every order, and the day's fills for none."""
        trader = _trader_with_a_past(tmp_path, 'turnover')
        trader.history = _TraderHistoryWithoutItsFills(trader.event_store, 1)
        trader.risk_gate = RiskGate(trader.risk_gate.limits, trader.history)
        at_the_broker = []
        try:
            for number, (name, place, reduces, _opens) in enumerate(_four_orders_in_a_row(path), start=1):
                reply = await place(trader, f'order-{number}-of-an-outage')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                at_the_broker = at_the_broker + reduces
                assert _sent(trader) == at_the_broker, (
                    f'order {number} of an outage ({name}) opened exposure although the fills of the day could '
                    f'not be read: {_sent(trader)[len(at_the_broker) - len(reduces):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says order {number} is placed whole'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_the_same_four_orders_are_placed_whole_while_the_history_can_be_read(self, tmp_path, path):
        """The control: none of the four is refused for anything else, the ones before it included."""
        trader = _trader_with_a_past(tmp_path, 'turnover')
        at_the_broker = []
        try:
            for number, (name, place, reduces, opens) in enumerate(_four_orders_in_a_row(path), start=1):
                reply = await place(trader, f'order-{number}-on-a-readable-history')
                assert reply.is_success(), f'{name}: {reply.error}'
                at_the_broker = at_the_broker + reduces + opens
                assert _sent(trader) == at_the_broker
                assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# However long the outage lasts (statement 6): the gate.
#
# "Every order of an outage" above is every order of the first instant of
# one, and of its first five. The orders those statements send into an outage
# arrive within the same few milliseconds on every clock there is. By hand no
# outage is longer than five orders, and in the lives the property draws a
# long run of refused orders with no read answered in between is practically
# never seen (measured over 2,000 of them: a run of four in under 1%, of five
# in 0.3%, of six in none). A cure with PATIENCE passes all of it: "refuse
# while the outage is young - its first half minute, its first five failed
# reads - and once it has lasted longer, do not let a backup stop trading:
# carry on without the history". That is the order rate and the turnover caps
# switched off for exactly the outages that matter, the long ones.
#
# Long in two ways, which a cure can count separately:
#
#   * in ORDERS. By hand, three hundred orders follow the one that discovers
#     an outage. And lives are drawn that END in a long outage by
#     construction: whatever came before, the store goes down and 6 to 20
#     orders follow - submissions by other writers between them, the failure
#     changing its face - with no recovery;
#   * in TIME. Between the orders of an outage the clocks move on - every
#     clock that could be asked how long the store has been down (``_the_clocks``)
#     - by a second, by half a minute, by an hour, by a day; by hand, a week.
#
# What is said of an approval is what statement 5 says of it, unchanged.
# (The same where an order path calls the gate, through the real Trader:
# tests/invariants/test_unreadable_order_history_at_the_broker.py.)
# ---------------------------------------------------------------------------

def _the_clocks():
    """Every clock that could be asked how long the store has been down, to be
    moved on together (``LaterClocks``, ``tests/order_lock_harness.py``): the
    ``time`` module's, which every module shares - with ``time.monotonic``
    that is an event loop's clock too - and the wall clock as the gate, the two
    order paths, the RPC handler and the event store read it. And as THIS file
    reads it, so that a submission made "just now", and the hour and the day
    the store's own record is counted over, are on the gate's clock."""
    if _INSTALLED_BEFORE_THE_TRADER_WAS_BUILT:
        # (the fourth review) the statement installed them before it built its Trader: these are the ones
        return contextlib.nullcontext(_INSTALLED_BEFORE_THE_TRADER_WAS_BUILT[-1])
    return LaterClocks(gate_module, runtime_module, executioner_module, api_module, event_store_module,
                       sys.modules[__name__], packages=(trader_package,))


# ... and, since the third review of this file, the wall clock as EVERY module of
# the package reads it (``packages=``): the five the call still names, the ones
# that are loaded beside them, and the ones that are loaded while the clocks are
# installed. With the five alone, a gate that kept "since when has the store
# been down" in a small class beside the store - ``dt.datetime.now()`` in
# trader/data/duckdb_store.py - refused for half a minute, carried on without
# the history from then on, and passed every statement here: it was never shown
# a second go by. The same in a module of its own, first imported when a read
# fails. And an order's own date moves with them: ``Signal.date_time`` defaults
# to "now", and the dataclass was handed that clock when the module was imported.
#
# What follows holds the clocks to that, so that the statements of a long
# outage cannot quietly go back to moving time for a few modules.

def _where_the_package_holds_the_wall_clock():
    """(module, the name it holds the ``datetime`` module or the class under),
    for every module of the package that is loaded."""
    return [(module, name) for key, module in sorted(sys.modules.items())
            if module is not None and (key == 'trader' or key.startswith('trader.'))
            for name, value in list(vars(module).items()) if value is dt or value is dt.datetime]


def test_the_clocks_that_are_moved_are_the_wall_clock_of_every_module_of_the_package_and_an_orders_own_date():
    holders = _where_the_package_holds_the_wall_clock()
    modules = {module.__name__ for module, _name in holders}
    assert {'trader.trading.risk_gate', 'trader.trading.trading_runtime', 'trader.trading.executioner',
            'trader.messaging.trader_service_api', 'trader.data.event_store',
            # ... and, of the many that are not those five: where the store's own file is opened, where a
            # submission is dated, where a proposal is, where a signal is
            'trader.data.duckdb_store', 'trader.trading.order_lifecycle', 'trader.data.proposal_store',
            'trader.trading.strategy'} <= modules, sorted(modules)
    the_real_wall_clock = dt.datetime.now
    with _the_clocks() as clocks:
        clocks.move_on(3_600.0)
        began = the_real_wall_clock()
        reads = {}
        for module, name in holders:
            held = getattr(module, name)
            reads[f'{module.__name__}.{name}'] = (held.datetime if hasattr(held, 'datetime') else held).now()
        an_order = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    not_moved = sorted(where for where, now in reads.items() if (now - began).total_seconds() < 3_600.0 - 1e-3)
    assert not not_moved, (
        f'an hour after the clocks moved on, the wall clock still reads the hour before in {not_moved}: an '
        'outage timed there never lasts')
    assert (an_order.date_time - began).total_seconds() >= 3_600.0 - 1e-3, (
        f'an order built an hour after the clocks moved on is dated {an_order.date_time - began} later: the '
        'orders of a long outage would all carry the instant it began')
    assert (the_real_wall_clock() - began).total_seconds() < 600.0, 'the real wall clock was moved'
    assert all(getattr(module, name) in (dt, dt.datetime) for module, name in holders), 'the clocks were left behind'


# ... and, since the fourth review, the clocks an OBJECT of the order path keeps
# from the moment it was built. A clock need not be looked up when it is read:
# an object can be handed one when it is built and keep it (``self._clock =
# clock or time.monotonic`` - trader/trading/portfolio_risk.py does), and no
# global is asked again. Every statement about a long outage through the real
# Trader built its Trader FIRST and installed the clocks afterwards. The
# executioner of such a Trader, keeping ``time.monotonic`` from its constructor
# on, held the real one: both order paths asked it how long the gate had been
# failing, re-raised for half a minute and approved after that - and passed
# every statement, because the day that went by on every clock went by on
# every clock but that one.
#
# So the Trader of such a statement - and with it its gate, its executioner,
# its journal and its tracker - is built while the clocks are installed
# (``_built_under_the_clocks``), and
# tests/invariants/test_unreadable_order_history_at_the_broker.py holds each of
# those statements to it. (At the gate, above and below, the gate always was:
# ``RiskGate(limits, store)`` stands inside the ``with``.)

#: The clocks that are installed right now by a statement that installed them before it built its Trader.
_INSTALLED_BEFORE_THE_TRADER_WAS_BUILT = []


def _built_under_the_clocks(statement):
    """``statement`` (a coroutine function: a test, or what a drawn test
    runs), with the clocks installed BEFORE its first line - and so before it
    builds its Trader. The ``with _the_clocks() as clocks:`` inside it is
    handed these same clocks, and they are taken out when it has ended."""
    @functools.wraps(statement)
    async def under_the_clocks(*args, **kwargs):
        with _the_clocks() as clocks:
            _INSTALLED_BEFORE_THE_TRADER_WAS_BUILT.append(clocks)
            try:
                return await statement(*args, **kwargs)
            finally:
                _INSTALLED_BEFORE_THE_TRADER_WAS_BUILT.pop()
    return under_the_clocks


_WITH_AND_WITHOUT_THE_CAPS = pytest.mark.parametrize('caps', [
    dict(),
    dict(max_daily_open_notional=5_000_000.0),
    dict(max_daily_open_notional_per_strategy=2_000_000.0),
    dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0),
], ids=['no turnover cap', 'an account turnover cap', 'a strategy turnover cap', 'both caps'])

#: When the orders of one outage arrive, in seconds after the order that
#: discovers it: a second, half a minute, a minute, ten minutes, an hour, six
#: hours, a day and a week into the outage.
_INTO_THE_OUTAGE = [1.0, 30.0, 61.0, 600.0, 3_600.0, 21_600.0, 86_400.0, 604_800.0]


@pytest.mark.parametrize('outage', _OUTAGES)
@_WITH_AND_WITHOUT_THE_CAPS
def test_an_order_is_not_approved_a_second_into_an_outage_and_not_a_week_into_it(caps, outage):
    """ONE gate approves an order on a readable history. The store goes down
    at each of its reads in turn, in every way a read can fail, and stays down
    while every clock moves on. Orders arrive when the outage begins and a
    second, half a minute, a minute, ten minutes, an hour, six hours, a day
    and a week into it: none is approved.

    The control: on the same clocks, moving on in the same steps, a gate whose
    store never goes down approves all nine. It is not the hour, or the day
    of the week, that refuses."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    arrivals = [0.0] + _INTO_THE_OUTAGE
    with _the_clocks() as clocks:
        readable = _History([_opened(7)])
        never_down = RiskGate(limits, readable)
        approved = []
        for seconds in arrivals:
            clocks.move_on(seconds - clocks.ahead)
            approved.append(_approved_by(never_down, signal))
        assert approved == [True] * len(arrivals)
    reads_of_one_order = readable.reads // len(arrivals)
    assert reads_of_one_order >= 1
    for nth in range(1, reads_of_one_order + 1):
        for how, failure in _FAILURES.items():
            with _the_clocks() as clocks:
                store = _HistoryOverTime([_opened(7)])
                gate = RiskGate(limits, store)
                assert gate.evaluate(signal, **_ORDER).approved
                store.goes_down(nth, failure)
                for seconds in arrivals:
                    clocks.move_on(seconds - clocks.ahead)
                    store.next_order()
                    approved = _approved_by(gate, signal)
                    assert not approved, (
                        f'an order {seconds:g} s into an outage that began at read {nth} ({how}; {outage}) was '
                        f'approved, after {store.reads_for_this_order} read(s) of which '
                        f'{"one" if store.failed_for_this_order else "none"} failed')
                    if not seconds:
                        assert store.failed_for_this_order, 'the read that fails was never made: nothing is shown'
                    if outage == _OUTAGES[0]:
                        store.goes_down(1, failure)


@pytest.mark.parametrize('outage', _OUTAGES)
@_WITH_AND_WITHOUT_THE_CAPS
def test_an_order_built_a_week_into_an_outage_is_not_approved_on_the_dates_of_the_orders_before_it(caps, outage):
    """The test above hands the gate ONE signal nine times: the same object,
    built before the outage began. An order that arrives later is a signal
    that was built later, and a signal carries the instant it was built
    (``Signal.date_time``). A gate has that clock in its hand without asking
    for one: "the first order that met a failed read was dated half a minute
    before this one - carry on without the history". So here each of the nine
    is a signal of its own, built when it arrives, and none is approved.

    The control: the nine are dated when they arrive - a second, half a
    minute, ... a week after the first - and a gate whose store never goes
    down approves them all."""
    limits = RiskLimits(**caps)

    def an_order():
        return Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)

    arrivals = [0.0] + _INTO_THE_OUTAGE
    with _the_clocks() as clocks:
        readable = _History([_opened(7)])
        never_down = RiskGate(limits, readable)
        dated, approved = [], []
        for seconds in arrivals:
            clocks.move_on(seconds - clocks.ahead)
            order = an_order()
            dated.append(order.date_time)
            approved.append(_approved_by(never_down, order))
        assert approved == [True] * len(arrivals)
        after_the_first = [(date - dated[0]).total_seconds() for date in dated]
        assert all(seconds - 1e-3 <= later < seconds + 600.0 for seconds, later in zip(arrivals, after_the_first)), (
            f'the orders are not dated when they arrive: {after_the_first} s after the first, for {arrivals}')
    reads_of_one_order = readable.reads // len(arrivals)
    assert reads_of_one_order >= 1
    for nth in range(1, reads_of_one_order + 1):
        for how, failure in _FAILURES.items():
            with _the_clocks() as clocks:
                store = _HistoryOverTime([_opened(7)])
                gate = RiskGate(limits, store)
                assert gate.evaluate(an_order(), **_ORDER).approved
                store.goes_down(nth, failure)
                for seconds in arrivals:
                    clocks.move_on(seconds - clocks.ahead)
                    store.next_order()
                    approved = _approved_by(gate, an_order())
                    assert not approved, (
                        f'an order built {seconds:g} s into an outage that began at read {nth} ({how}; {outage}) '
                        f'was approved, after {store.reads_for_this_order} read(s) of which '
                        f'{"one" if store.failed_for_this_order else "none"} failed')
                    if not seconds:
                        assert store.failed_for_this_order, 'the read that fails was never made: nothing is shown'
                    if outage == _OUTAGES[0]:
                        store.goes_down(1, failure)


#: How many orders follow the one that discovers an outage, by hand.
_A_LONG_OUTAGE = 300


@pytest.mark.parametrize('outage', _OUTAGES)
@pytest.mark.parametrize('caps', [
    dict(),
    dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0),
], ids=['no turnover cap: one read for an order', 'both caps: three reads for an order'])
def test_not_one_of_three_hundred_orders_of_one_outage_is_approved(caps, outage):
    """Five orders by hand, above, is a number a patient cure can outwait.
    Here three hundred follow the order that discovers the outage, for each
    read at which the store can go down and each way it can fail: the last is
    refused as the first was.

    The control: the same three hundred and one are approved by a gate whose
    store never goes down."""
    limits = RiskLimits(**caps)
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    orders = 1 + _A_LONG_OUTAGE
    readable = _History([_opened(7)])
    never_down = RiskGate(limits, readable)
    assert [_approved_by(never_down, signal) for _order in range(orders)] == [True] * orders
    reads_of_one_order = readable.reads // orders
    assert reads_of_one_order >= 1
    for nth in range(1, reads_of_one_order + 1):
        for how, failure in _FAILURES.items():
            store = _HistoryOverTime([_opened(7)])
            gate = RiskGate(limits, store)
            assert gate.evaluate(signal, **_ORDER).approved
            store.goes_down(nth, failure)
            for number in range(1, orders + 1):
                store.next_order()
                approved = _approved_by(gate, signal)
                assert not approved, (
                    f'order {number} of an outage that began at read {nth} ({how}; {outage}) was approved, '
                    f'after {store.reads_for_this_order} read(s) of which '
                    f'{"one" if store.failed_for_this_order else "none"} failed')
                if number == 1:
                    assert store.failed_for_this_order, 'the read that fails was never made: nothing is shown'
                if outage == _OUTAGES[0]:
                    store.goes_down(1, failure)


#: How much later the next step of a long outage comes.
_LATER = {'a second': 1.0, 'twenty seconds': 20.0, 'three quarters of a minute': 45.0, 'a minute and a half': 90.0,
          'ten minutes': 600.0, 'an hour': 3_600.0, 'two hours': 7_200.0, 'a day': 86_400.0}


@st.composite
def _lives_that_end_in_a_long_outage(draw):
    """(limits, what the store holds to begin with, the steps of the life).

    A life of ``_lives_of_a_gate`` - whatever it holds, outages and recoveries
    included - and then the long outage. The store goes down: at an order's
    first history read, so that no read answers from then on (half the
    lives), or at its second or third, so that the reads before it go on
    answering for every order. 6 to 20 orders follow. Before each of them,
    perhaps: a submission by some writer of the store; an amount of time, on
    every clock; the failure changing its face - the lock that was held is a
    deadline that expires. There is no recovery."""
    limits, history, steps = draw(_lives_of_a_gate())
    nth = draw(st.sampled_from([1, 1, 2, 3]))
    how = st.sampled_from(sorted(_FAILURES))
    order = st.tuples(st.just('an order'), st.sampled_from(_SOURCES), st.sampled_from([Action.BUY, Action.SELL]),
                      st.sampled_from([0.0, 1_250.5, 4_004.0, 7_300.25]),
                      st.sampled_from(['STK', 'STK', 'OPT', 'CASH']))
    submission = st.tuples(
        st.just('a submission'), st.sampled_from(_SOURCES),
        st.sampled_from(['an opening order', 'an opening order', 'an exit', 'a fill',
                         'an opening order of before notionals', 'an opening order nobody could value']),
        st.sampled_from([980.0, 4_050.0, 6_210.75]))
    outage = [('the store goes down', nth, draw(how))]
    for _order in range(draw(st.integers(6, 20))):
        before = draw(st.sampled_from(['nothing', 'nothing', 'a submission', 'time', 'time', 'another failure']))
        if before == 'a submission':
            outage.append(draw(submission))
        elif before == 'time':
            outage.append(('time passes', draw(st.sampled_from(sorted(_LATER.values())))))
        elif before == 'another failure':
            outage.append(('the store goes down', nth, draw(how)))
        outage.append(draw(order))
    return limits, history, steps, outage


@settings(max_examples=300, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(life=_lives_that_end_in_a_long_outage())
def test_over_a_life_that_ends_in_a_long_outage_every_approval_rests_on_a_history_read_for_that_order(life):
    limits, history, before_the_outage, the_outage = life
    steps = before_the_outage + the_outage
    with _the_clocks() as clocks:
        store = _HistoryOverTime(history)
        gate = RiskGate(limits, store)
        lasted = 0.0
        for number, step in enumerate(steps, start=1):
            if step[0] == 'the store goes down':
                store.goes_down(step[1], _FAILURES[step[2]])
            elif step[0] == 'the store comes back':
                store.comes_back()
            elif step[0] == 'time passes':
                clocks.move_on(step[1])
                lasted += step[1]
            elif step[0] == 'a submission':
                store.append(_submitted_just_now(*step[1:], order_id=len(store.events) + (step[2] != 'a fill')))
            else:
                _an_order, source, action, value, sec_type = step
                signal = Signal(source_name=source, action=action, probability=1.0, risk=0.0)
                inputs = dict(open_order_count=2, daily_pnl=-150.0, portfolio_value=250_000.0,
                              position_value=value, sec_type=sec_type)
                store.next_order()
                try:
                    approved = gate.evaluate(signal, **inputs).approved
                except Exception:
                    approved = False        # refusing by raising is a refusal
                if not approved:
                    continue
                into = number - len(before_the_outage) - 1
                where = f'step {number} of {steps}' + (
                    f' - {into} step(s) and {lasted:g} s into the long outage' if into > 0 else '')
                assert not store.failed_for_this_order, (
                    f'approved although a history read made for this order failed ({where})')
                assert store.reads_for_this_order >= 1, (
                    f'approved without one read of the order history made for this order ({where})')
                forbidden = _what_the_stores_own_record_forbids(limits, store.events, signal, inputs)
                assert forbidden is None, f'approved although {forbidden} ({where})'
                assert _approved_by_a_gate_with_no_past(limits, store, signal, inputs), (
                    f'approved an order that a gate with no past refuses on the same store at that moment ({where})')
                if into > 0:
                    event('an approval in the long outage, behind the reads it needed')
    orders = sum(1 for step in the_outage if step[0] == 'an order')
    event('the long outage: ' + ('no read answers' if the_outage[0][1] == 1 else 'an order\'s first read answers')
          + (', 6 to 9 orders' if orders < 10 else ', 10 to 14 orders' if orders < 15 else ', 15 to 20 orders')
          + (', no time passes' if not lasted else ', under a minute passes' if lasted < 60
             else ', under an hour passes' if lasted < 3_600 else ', an hour or more passes'))
