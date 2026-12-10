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

What the refusal should LOOK like - an ``unevaluable:`` check naming the
history, a reply that says nothing was sent - needs a state the gate's
four-state vocabulary does not have. That is the owner's decision 20; the
statement is recorded below as a strict xfail until it is taken.

Not stated here: a TRUNCATED history (fewer rows than exist) - the gate cannot
tell it from a quieter day, so no property of the gate can forbid it.
"""
import asyncio
import datetime as dt
import sqlite3
from types import SimpleNamespace

import duckdb
import pytest
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Option, Position, Stock

from review.test_review_order_contract import _coordinated_trader
from trader.data.event_store import EventType, TradingEvent
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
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
        return SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last)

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

    # The two cases below will not flip together. Once the gate answers an
    # unreadable history itself, the approve path's refusal can say that
    # nothing was sent. The direct path's cannot yet, whatever the gate does:
    # Trader.place_order_simple turns a failed result into rx.throw and the RPC
    # handler builds a new SuccessFail from the exception, without the flag
    # (correction 9 of the wave-2 gap register; the mechanism behind the
    # register's BUG-30). Measured with the exception arm made to set
    # not_submitted: the approve-path case passed, the direct-path case did not.
    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
        'decision needed: 20 - the refusal of an open on an unreadable history reaches the caller through '
        'the exception arm of the intent wrapper, which never states that nothing was sent: '
        'not_submitted is False although no order was reserved'))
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
