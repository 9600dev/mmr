"""Invariants of record: what an APPROVAL by the risk gate means.

``tests/invariants/test_gate_properties.py`` already states that an approval
carries no failed check. That relates an approval to its own RECORD, and it
holds by construction: every ``fail`` is followed by a refusal. It never says
the record is right. These properties relate an approval to the LIMITS:

  * SOUND. An approved opening order implies that every limit it was subject
    to held, on inputs that were read and are real numbers: open orders below
    the cap; the day's loss within the limit; concentration within the cap
    (forex excepted); orders in the last hour below the limit; the day's
    opening notional, for the account and for the order's owner, within each
    cap that is switched on (forex excepted).
  * EXACT. When every one of those holds the order is approved. The gate has
    no other reason to refuse, so a refusal always points at a limit.
  * NOT READ IS NOT ZERO. A count or a history the gate was not given is never
    an approval; neither is NaN, an infinity, or a flag that says "unreadable"
    — whatever the other inputs are.
  * ``RiskGate.evaluate`` is that decision over the event store: the orders it
    counts are its owner's opening submissions of the last sixty minutes, the
    notional it sums is what was opened since local midnight.
  * The margin preview: an approved open implies post-trade leverage and
    margin cushion within their limits, on a NetLiquidation and margin figures
    that are real numbers.
  * A limit that got through ``coerce_limit`` is a number those comparisons can
    rely on: finite, not negative, at most 1 when it is a fraction.

The generators include what the feeds really deliver when something is wrong:
NaN, both infinities, IBKR's unset sentinel (1.797e308), negatives, and
``Decimal`` (ib_async 3's numeric type).

The facts are written out below (``_every_limit_holds``), not imported from
the implementation, so a change to the implementation cannot rewrite the spec.

One property does not hold today and is marked xfail(strict): BUG-17, the
account-value reader believes the unset sentinel.
"""

from __future__ import annotations

import datetime as dt
import math
import sys
from dataclasses import replace
from decimal import Decimal

import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st

from gate_harness import GateClock, gate_trader, shut_down, use_real_account_reader
from trader.data.event_store import EventType, TradingEvent
from trader.objects import Action
from trader.trading.gate_decision import (GateInputs, GateLimits, TurnoverHistory,
                                          approval_is_justified, coerce_limit, gate_decision)
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.strategy import Signal

_SETTINGS = settings(max_examples=500, deadline=None)

NAN = float('nan')
INF = float('inf')
SENTINEL = sys.float_info.max            # ib_async's UNSET_DOUBLE: "this field was never set"

_NOT_A_NUMBER = [NAN, INF, -INF]
_ODD = [SENTINEL, -SENTINEL, -1.0, -50_000.0, 0.0, -0.0, 5e-324]


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def _money(*, bad=True):
    plain = st.one_of(
        st.sampled_from([0.0, 0.01, 1.0, 99.99, 100.0, 1_000.0, 9_999.99, 10_000.0, 10_000.01,
                         50_000.0, 100_000.0, 1e9]),
        st.floats(min_value=-2e6, max_value=2e6, allow_nan=False, allow_infinity=False),
        st.integers(min_value=-5_000, max_value=5_000))
    if not bad:
        return plain
    return st.one_of(plain, st.sampled_from(_NOT_A_NUMBER + _ODD))


_limits = st.builds(
    RiskLimits,
    max_position_size_pct=st.one_of(st.sampled_from([0.0, 0.1, 0.25, 1.0]),
                                    st.floats(min_value=0.0, max_value=1.0)),
    max_daily_loss=st.one_of(st.sampled_from([0.0, 500.0, 1_000.0]),
                             st.floats(min_value=0.0, max_value=1e5)),
    max_open_orders=st.integers(min_value=0, max_value=30),
    max_signals_per_hour=st.integers(min_value=0, max_value=30),
    max_daily_open_notional=st.sampled_from([0.0, 0.0, 0.01, 5_000.0, 5_000, 250_000.0]),
    max_daily_open_notional_per_strategy=st.sampled_from([0.0, 0.0, 1_500.0, 60_000.0]),
)

_turnover = st.builds(
    TurnoverHistory,
    source_name=st.sampled_from(['orb_googl', 'momentum', '']),
    spent=st.one_of(st.sampled_from([0.0, 1_000.0, 4_999.99, 5_000.0, INF]),
                    st.floats(min_value=0.0, max_value=3e5)),
    spent_by_source=st.one_of(st.sampled_from([0.0, 1_000.0, 1_499.99, 1_500.0]),
                              st.floats(min_value=0.0, max_value=3e5)),
    unvaluable=st.sampled_from([0, 0, 0, 1, 3]),
)


def _inputs(*, bad=True, money=None):
    money = money or _money(bad=bad)
    readable = st.booleans() if bad else st.just(True)
    return st.builds(
        GateInputs,
        open_order_count=st.integers(min_value=0, max_value=40),
        daily_pnl=money, daily_pnl_evaluable=readable,
        portfolio_value=money, portfolio_value_evaluable=readable,
        position_value=money, position_value_evaluable=readable,
        sec_type=st.sampled_from(['STK', 'STK', 'OPT', 'FUT', 'CASH', 'cash', '']),
        aggregate_position_value=st.one_of(st.none(), money),
        recent_order_count=(st.one_of(st.none(), st.integers(min_value=0, max_value=40))
                            if bad else st.integers(min_value=0, max_value=40)),
        turnover=st.one_of(st.none(), _turnover) if bad else _turnover,
    )


# ---------------------------------------------------------------------------
# The limits, as facts
# ---------------------------------------------------------------------------

def _is_a_number(value) -> bool:
    return math.isfinite(value)


def _every_limit_holds(limits, inputs) -> bool:
    """Every limit an opening order with ``inputs`` is subject to holds, on
    inputs that were read and are real numbers."""
    forex = str(inputs.sec_type).upper() == 'CASH'

    open_orders_below_the_cap = inputs.open_order_count < limits.max_open_orders

    daily_loss_within_the_limit = (
        inputs.daily_pnl_evaluable and _is_a_number(inputs.daily_pnl)
        and inputs.daily_pnl >= -limits.max_daily_loss)

    if forex:
        concentration_within_the_cap = True
    elif not (inputs.portfolio_value_evaluable and _is_a_number(inputs.portfolio_value)
              and inputs.position_value_evaluable and _is_a_number(inputs.position_value)):
        concentration_within_the_cap = False
    elif inputs.position_value <= 0:
        concentration_within_the_cap = True          # an order worth nothing concentrates nothing
    else:
        exposure = (inputs.position_value if inputs.aggregate_position_value is None
                    else inputs.aggregate_position_value)
        concentration_within_the_cap = (
            inputs.portfolio_value > 0 and _is_a_number(exposure) and exposure >= 0
            and exposure / inputs.portfolio_value <= limits.max_position_size_pct)

    order_rate_below_the_limit = (
        inputs.recent_order_count is not None
        and inputs.recent_order_count < limits.max_signals_per_hour)

    account_cap = limits.max_daily_open_notional
    owner_cap = limits.max_daily_open_notional_per_strategy
    if forex or (account_cap <= 0 and owner_cap <= 0):
        turnover_within_the_caps = True
    elif inputs.turnover is None or inputs.turnover.unvaluable > 0:
        turnover_within_the_caps = False
    elif not concentration_within_the_cap:
        turnover_within_the_caps = False
    else:
        this_order = max(inputs.position_value, 0.0)
        turnover_within_the_caps = (
            (owner_cap <= 0 or inputs.turnover.spent_by_source + this_order <= owner_cap)
            and (account_cap <= 0 or inputs.turnover.spent + this_order <= account_cap))

    return (open_orders_below_the_cap and daily_loss_within_the_limit
            and concentration_within_the_cap and order_rate_below_the_limit
            and turnover_within_the_caps)


# ---------------------------------------------------------------------------
# SOUND and EXACT
# ---------------------------------------------------------------------------

@settings(max_examples=3000, deadline=None)
@given(limits=_limits, inputs=_inputs())
def test_an_open_is_approved_exactly_when_every_limit_holds_on_readable_finite_inputs(limits, inputs):
    """For ALL limits and inputs — unreadable flags, NaN, infinities, the unset
    sentinel, negatives, missing histories included."""
    result = gate_decision(limits, inputs)
    assert result.approved is _every_limit_holds(limits, inputs), (
        f'approved={result.approved} ({result.reason!r}) but the limits '
        f'{"hold" if not result.approved else "do not hold"}: {result.checks}')


@settings(max_examples=1500, deadline=None)
@given(limits=_limits, inputs=_inputs(bad=False))
def test_every_refusal_on_readable_inputs_points_at_a_limit(limits, inputs):
    """On clean inputs the two directions meet: approved exactly when every
    limit holds. A refusal names a limit that did not."""
    result = gate_decision(limits, inputs)
    assert result.approved is _every_limit_holds(limits, inputs)
    if not result.approved:
        assert result.reason
        assert 'fail' in result.checks.values() or any(
            value.startswith('unevaluable:') for value in result.checks.values())


@_SETTINGS
@given(limits=_limits, inputs=_inputs())
def test_the_contracts_own_statement_of_an_approval_is_this_one(limits, inputs):
    """``approval_is_justified`` is the postcondition ``gate_decision`` is
    checked against at runtime and by CrossHair. It must be the facts above —
    a contract that restated the code would prove nothing."""
    assert approval_is_justified(limits, inputs) is _every_limit_holds(limits, inputs)


# Boundaries, pinned: each limit and the value one step past it.
_AT = dict(open_order_count=14, daily_pnl=-1_000.0, daily_pnl_evaluable=True,
           portfolio_value=100_000.0, portfolio_value_evaluable=True,
           position_value=10_000.0, position_value_evaluable=True, sec_type='STK',
           aggregate_position_value=None, recent_order_count=19,
           turnover=TurnoverHistory('orb_googl', spent=40_000.0, spent_by_source=20_000.0,
                                    unvaluable=0))
_CAPPED = RiskLimits(max_daily_open_notional=50_000.0, max_daily_open_notional_per_strategy=30_000.0)


@pytest.mark.parametrize('change, check', [
    ({}, None),
    ({'open_order_count': 15}, 'max_open_orders'),
    ({'daily_pnl': -1_000.01}, 'daily_loss'),
    ({'position_value': 10_000.01}, 'concentration'),
    ({'aggregate_position_value': 10_000.01}, 'concentration'),
    ({'recent_order_count': 20}, 'order_rate'),
    ({'turnover': replace(_AT['turnover'], spent=40_000.01)}, 'daily_turnover'),
    ({'turnover': replace(_AT['turnover'], spent_by_source=20_000.01)}, 'daily_turnover'),
], ids=lambda value: str(value) if isinstance(value, str) else None)
def test_each_limit_binds_one_step_past_itself_and_not_before(change, check):
    """Every input sits exactly ON its limit and the order is approved; move
    any one of them one cent (or one order) further and that check refuses."""
    result = gate_decision(_CAPPED, GateInputs(**{**_AT, **change}))
    if check is None:
        assert result.approved is True
        assert set(result.checks.values()) == {'pass'}
        assert list(result.checks) == ['max_open_orders', 'daily_loss', 'concentration',
                                       'order_rate', 'daily_turnover']
    else:
        assert result.approved is False
        assert result.checks[check] == 'fail'
        assert list(result.checks)[-1] == check


# ---------------------------------------------------------------------------
# NOT READ IS NOT ZERO
# ---------------------------------------------------------------------------

_CLEAN = dict(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
              portfolio_value=1_000_000.0, portfolio_value_evaluable=True,
              position_value=1_000.0, position_value_evaluable=True, sec_type='STK',
              aggregate_position_value=None, recent_order_count=0,
              turnover=TurnoverHistory('orb_googl', 0.0, 0.0, 0))


@_SETTINGS
@given(
    limits=st.builds(RiskLimits, max_daily_open_notional=st.sampled_from([0.0, 1e9]),
                     max_daily_open_notional_per_strategy=st.sampled_from([0.0, 1e9])),
    spoiled=st.sampled_from(['daily_pnl', 'portfolio_value', 'position_value', 'aggregate_position_value']),
    value=st.sampled_from(_NOT_A_NUMBER),
)
def test_an_input_that_is_not_a_number_is_never_an_approval_even_when_flagged_readable(
        limits, spoiled, value):
    """Everything else is clean and every flag says "readable". NaN compares
    False with everything, so a limit asked "is NaN in breach?" answers no:
    the guard, not the comparison, is what refuses."""
    assert gate_decision(limits, GateInputs(**_CLEAN)).approved is True
    result = gate_decision(limits, GateInputs(**{**_CLEAN, spoiled: value}))
    assert result.approved is False
    assert any(recorded.startswith('unevaluable:') or recorded == 'fail'
               for recorded in result.checks.values())


@pytest.mark.parametrize('spoiled, value, names', [
    ('daily_pnl', NAN, 'daily pnl'), ('daily_pnl', INF, 'daily pnl'), ('daily_pnl', -INF, 'daily pnl'),
    ('portfolio_value', NAN, 'netliquidation'), ('portfolio_value', INF, 'netliquidation'),
    ('portfolio_value', -INF, 'netliquidation'),
    ('position_value', NAN, 'price'), ('position_value', INF, 'price'), ('position_value', -INF, 'price'),
])
def test_a_non_finite_input_is_refused_naming_it(spoiled, value, names):
    """Pinned, one per guard and per kind of non-number."""
    result = gate_decision(RiskLimits(), GateInputs(**{**_CLEAN, spoiled: value}))
    assert result.approved is False
    assert names in result.reason.lower()
    assert list(result.checks.values())[-1].startswith('unevaluable:')


@_SETTINGS
@given(limits=_limits, inputs=_inputs())
def test_a_history_that_was_not_read_is_never_an_approval(limits, inputs):
    """The hour's order count and the day's turnover come from the event
    store. "Not read" must not behave like "nothing there"."""
    without_count = gate_decision(limits, replace(inputs, recent_order_count=None))
    assert without_count.approved is False
    capped = limits.max_daily_open_notional > 0 or limits.max_daily_open_notional_per_strategy > 0
    if capped and str(inputs.sec_type).upper() != 'CASH':
        assert gate_decision(limits, replace(inputs, turnover=None)).approved is False


@_SETTINGS
@given(limits=_limits, inputs=_inputs(bad=False))
def test_a_history_the_decision_does_not_need_does_not_change_it(limits, inputs):
    """The converse, and what lets ``RiskGate.evaluate`` read the store lazily:
    when the turnover caps are off (or the order is forex) the day's history is
    irrelevant, whatever it is."""
    off = replace(limits, max_daily_open_notional=0.0, max_daily_open_notional_per_strategy=0.0)
    with_history = gate_decision(off, inputs)
    without = gate_decision(off, replace(inputs, turnover=None))
    assert (with_history.approved, with_history.checks) == (without.approved, without.checks)
    assert 'daily_turnover' not in with_history.checks


# ---------------------------------------------------------------------------
# The verdict and its record
# ---------------------------------------------------------------------------

@_SETTINGS
@given(limits=_limits, inputs=_inputs())
def test_the_verdict_agrees_with_its_record_and_a_refusal_says_why(limits, inputs):
    """What the placement chokepoint relies on when it re-reads the record of
    an opening order: approved exactly when the record is non-empty and holds
    no failed and no unevaluable check."""
    result = gate_decision(limits, inputs)
    refusing = [value for value in result.checks.values()
                if value == 'fail' or value.startswith('unevaluable:')]
    assert result.checks
    assert result.approved is (not refusing)
    assert type(result.approved) is bool
    if result.approved:
        assert result.reason == ''
        assert all(value == 'pass' or value.startswith('skipped:') for value in result.checks.values())
    else:
        assert result.reason
        assert len(refusing) == 1 and list(result.checks.values())[-1] == refusing[0]


@_SETTINGS
@given(limits=_limits, inputs=_inputs())
def test_forex_is_exempt_from_concentration_and_turnover_and_from_nothing_else(limits, inputs):
    """A CASH order is a currency conversion: no concentration, no turnover cap
    (a documented gap). Every other limit still applies to it."""
    forex = gate_decision(limits, replace(inputs, sec_type='CASH'))
    account_only = (inputs.open_order_count < limits.max_open_orders
                    and inputs.daily_pnl_evaluable and math.isfinite(inputs.daily_pnl)
                    and inputs.daily_pnl >= -limits.max_daily_loss
                    and inputs.recent_order_count is not None
                    and inputs.recent_order_count < limits.max_signals_per_hour)
    assert forex.approved is account_only
    assert 'daily_turnover' not in forex.checks


# ---------------------------------------------------------------------------
# Decimal: ib_async 3's numbers, should one reach the gate unconverted
# ---------------------------------------------------------------------------

def _as_decimal(value):
    if isinstance(value, bool) or value is None:
        return value
    return Decimal(value)               # exact for a float, NaN and infinities included


@settings(max_examples=1500, deadline=None)
@given(limits=_limits, inputs=_inputs(),
       which=st.sets(st.sampled_from(['daily_pnl', 'portfolio_value', 'position_value',
                                      'aggregate_position_value']), min_size=1))
def test_a_decimal_never_buys_an_approval_the_same_number_as_a_float_would_not_get(
        limits, inputs, which):
    """MMR is float; ib_async 3 is Decimal. A Decimal that reaches the gate
    either cannot be computed with (TypeError: the order is not placed) or is
    judged no more leniently than the float it stands for."""
    as_decimals = replace(inputs, **{name: _as_decimal(getattr(inputs, name)) for name in which})
    try:
        result = gate_decision(limits, as_decimals)
    except TypeError:
        return
    if result.approved:
        assert _every_limit_holds(limits, inputs)


# ---------------------------------------------------------------------------
# RiskGate.evaluate is that decision over the event store
# ---------------------------------------------------------------------------

NOW = dt.datetime(2026, 3, 4, 0, 40, 0)          # forty minutes past local midnight, on purpose:
MIDNIGHT = dt.datetime(2026, 3, 4)               # the last hour and "today" are different windows
OWNERS = ['orb_googl', 'momentum']


class _Store:
    """EventStore.query_since over a list: at or after ``since``, one type."""

    def __init__(self, events):
        self.events = events

    def query_since(self, since, event_type=None):
        rows = [e for e in self.events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]
        return sorted(rows, key=lambda e: e.timestamp, reverse=True)


# One opening or closing submission, described by what a reader of the audit
# trail would say about it — the turnover it stands for is part of the draw.
_submission = st.fixed_dictionaries(dict(
    minutes_ago=st.sampled_from([0, 1, 39, 40, 41, 59, 60, 61, 240]),
    seconds_ago=st.sampled_from([0, 0, 1]),
    owner=st.sampled_from(OWNERS),
    kind=st.sampled_from(['valued', 'valued', 'exit', 'never-valued', 'valued-by-its-fill',
                          'legacy-with-a-price', 'legacy-without-one', 'not-a-submission']),
    notional=st.sampled_from([0.0, 250.0, 1_000.0, 4_000.0]),
    quantity=st.sampled_from([1.0, 10.0, 100.0]),
    price=st.sampled_from([5.0, 12.5]),
))


def _history(draws):
    """The events for the draws, and what they amount to, per owner, as facts:
    (orders in the last hour, today's notional, today's unvaluable, legacy)."""
    events, facts = [], {owner: dict(recent=0, spent=0.0) for owner in OWNERS}
    totals = dict(spent=0.0, unvaluable=0, legacy=0)
    for order_id, draw in enumerate(draws, start=1):
        when = NOW - dt.timedelta(minutes=draw['minutes_ago'], seconds=draw['seconds_ago'])
        in_the_hour = when >= NOW - dt.timedelta(hours=1)
        today = when >= MIDNIGHT
        kind, owner, quantity = draw['kind'], draw['owner'], draw['quantity']

        def submitted(metadata, price=SENTINEL):
            events.append(TradingEvent(EventType.ORDER_SUBMITTED, when, owner, conid=100, symbol='AUDIT',
                                       action='BUY', quantity=quantity, price=price,
                                       order_id=order_id, metadata=metadata))

        if kind == 'not-a-submission':
            events.append(TradingEvent(EventType.SIGNAL, when, owner, conid=100))
            events.append(TradingEvent(EventType.ORDER_FILLED, when, owner, conid=100, quantity=quantity,
                                       price=draw['price'], order_id=0))
            continue
        if kind == 'exit':
            submitted({'exit_class': True, 'notional': draw['notional'], 'notional_evaluable': True})
            continue
        if in_the_hour:
            facts[owner]['recent'] += 1
        worth = None
        if kind == 'valued':
            submitted({'notional': draw['notional'], 'notional_evaluable': True})
            worth = draw['notional']
        elif kind == 'never-valued':
            submitted({'notional': 0.0, 'notional_evaluable': False})
            totals['unvaluable'] += today
        elif kind == 'valued-by-its-fill':
            submitted({'notional': 0.0, 'notional_evaluable': False})
            events.append(TradingEvent(EventType.ORDER_FILLED, when, owner, conid=100, quantity=quantity,
                                       price=draw['price'], order_id=order_id))
            worth = draw['price'] * quantity
        elif kind == 'legacy-with-a-price':
            submitted({}, price=draw['price'])
            worth = draw['price'] * quantity
        else:
            submitted(None)
            totals['legacy'] += today
        if worth is not None and today:
            facts[owner]['spent'] += worth
            totals['spent'] += worth
    return events, facts, totals


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(limits=_limits, inputs=_inputs(bad=False), owner=st.sampled_from(OWNERS + ['nobody']),
       draws=st.lists(_submission, max_size=12))
def test_evaluate_is_the_decision_over_the_owners_last_hour_and_the_accounts_day(
        monkeypatch, limits, inputs, owner, draws):
    """For ALL histories: ``evaluate`` returns what ``gate_decision`` returns
    when it is told (a) how many opening orders this owner submitted in the
    last sixty minutes — exits, other owners, older orders and other event
    types excluded — and (b) what was opened since local midnight, by the
    account and by this owner, with unvalued and pre-notional rows counted
    apart. Yesterday's orders count toward the hour (it is 00:40) and never
    toward the day."""
    GateClock(NOW).install(monkeypatch)
    events, facts, totals = _history(draws)
    mine = facts.get(owner, dict(recent=0, spent=0.0))
    told = replace(inputs, recent_order_count=mine['recent'], turnover=TurnoverHistory(
        source_name=owner, spent=totals['spent'], spent_by_source=mine['spent'],
        unvaluable=totals['unvaluable']))
    expected = gate_decision(limits, told)

    gate = RiskGate(limits, _Store(events))
    result = gate.evaluate(
        Signal(source_name=owner, action=Action.BUY, probability=1.0, risk=0.0),
        open_order_count=inputs.open_order_count, daily_pnl=inputs.daily_pnl,
        portfolio_value=inputs.portfolio_value, position_value=inputs.position_value,
        daily_pnl_evaluable=inputs.daily_pnl_evaluable,
        portfolio_value_evaluable=inputs.portfolio_value_evaluable,
        position_value_evaluable=inputs.position_value_evaluable, sec_type=inputs.sec_type,
        aggregate_position_value=inputs.aggregate_position_value)

    assert (result.approved, result.checks) == (expected.approved, expected.checks)
    assert result.reason == expected.reason
    assert result.approved is _every_limit_holds(limits, told)

    # ... and the day's fold is those facts, whether or not this order needed
    # it: the pre-notional rows are counted apart and are worth nothing.
    spent, by_owner, unvaluable, legacy = gate._daily_open_notional()
    assert (spent, unvaluable, legacy) == (totals['spent'], totals['unvaluable'], totals['legacy'])
    assert {name: by_owner.get(name, 0.0) for name in OWNERS} == {
        name: facts[name]['spent'] for name in OWNERS}
    assert set(by_owner) <= set(OWNERS)


@pytest.mark.parametrize('when, in_the_hour, in_the_day', [
    (NOW, True, True),
    (NOW - dt.timedelta(minutes=40), True, True),                      # 00:00:00.000000: today
    (NOW - dt.timedelta(minutes=40, microseconds=1), True, False),     # 23:59:59.999999: yesterday
    (NOW - dt.timedelta(hours=1), True, False),                        # exactly an hour old: counts
    (NOW - dt.timedelta(hours=1, microseconds=1), False, False),
    (NOW - dt.timedelta(days=1), False, False),
], ids=['now', 'midnight', 'last-instant-of-yesterday', 'an-hour-ago', 'just-over-an-hour', 'a-day-ago'])
def test_the_two_windows_begin_exactly_an_hour_ago_and_exactly_at_local_midnight(
        monkeypatch, when, in_the_hour, in_the_day):
    """Pinned boundaries of both windows, read at 00:40 so they differ."""
    GateClock(NOW).install(monkeypatch)
    event = TradingEvent(EventType.ORDER_SUBMITTED, when, 'orb_googl', conid=100, quantity=1.0,
                         price=SENTINEL, order_id=1,
                         metadata={'notional': 4_000.0, 'notional_evaluable': True})
    signal = Signal(source_name='orb_googl', action=Action.BUY, probability=1.0, risk=0.0)
    clean = dict(portfolio_value=1e9, position_value=1_500.0)

    rate = RiskGate(RiskLimits(max_signals_per_hour=1), _Store([event])).evaluate(signal, **clean)
    assert rate.approved is (not in_the_hour)
    assert rate.checks['order_rate'] == ('fail' if in_the_hour else 'pass')

    day = RiskGate(RiskLimits(max_daily_open_notional=5_000.0), _Store([event])).evaluate(signal, **clean)
    assert day.approved is (not in_the_day)                             # 4,000 + 1,500 > 5,000
    assert day.checks['daily_turnover'] == ('fail' if in_the_day else 'pass')


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(metadata=st.one_of(
    st.none(),
    st.dictionaries(
        st.sampled_from(['notional', 'notional_evaluable', 'exit_class', 'account', 'other']),
        st.one_of(st.none(), st.booleans(), st.integers(-5, 5), st.sampled_from(
            [0.0, 12.5, -3.0, NAN, INF, -INF, SENTINEL, 'abc', '12.5', '', [1], {'a': 1}])))),
    price=st.sampled_from([0.0, 7.5, -1.0, NAN, INF, SENTINEL, None, 'x']),
    quantity=st.sampled_from([0.0, 10.0, -10.0, NAN, INF, None]),
    order_id=st.sampled_from([0, 3, None]),
    fill_price=st.sampled_from([None, 4.0, 0.0, -2.0, NAN, 'x', SENTINEL]))
def test_no_audit_row_however_malformed_makes_the_days_total_meaningless(
        monkeypatch, metadata, price, quantity, order_id, fill_price):
    """The audit trail is JSON off disk. Whatever one row holds, reading the
    day must not raise (a gate that raises while reading history breaks every
    open) and must not produce a total that compares False with every cap:
    never NaN, never negative. A row is either worth a real amount, or it is
    counted as unvalued / pre-notional — never both, never neither."""
    GateClock(NOW).install(monkeypatch)
    events = [TradingEvent(EventType.ORDER_SUBMITTED, NOW, 'orb_googl', conid=100, quantity=quantity,
                           price=price, order_id=order_id, metadata=metadata)]
    if fill_price is not None:
        events.append(TradingEvent(EventType.ORDER_FILLED, NOW, 'orb_googl', conid=100, quantity=quantity,
                                   price=fill_price, order_id=order_id))
    total, by_owner, unvaluable, legacy = RiskGate(RiskLimits(), _Store(events))._daily_open_notional()
    assert total == total and total >= 0.0
    assert unvaluable in (0, 1) and legacy in (0, 1) and unvaluable + legacy <= 1
    exit_row = bool((metadata or {}).get('exit_class'))
    counted_apart = unvaluable + legacy == 1
    if exit_row:
        assert (total, by_owner, counted_apart) == (0.0, {}, False)
    elif counted_apart:
        assert (total, by_owner) == (0.0, {})
        assert (legacy == 1) is ('notional_evaluable' not in (metadata or {}))
    else:
        assert by_owner == {'orb_googl': total}


# ---------------------------------------------------------------------------
# The margin preview
# ---------------------------------------------------------------------------

_margin_field = st.one_of(
    st.sampled_from([None, NAN, INF, -INF, SENTINEL, 1e300, 0.0, -1.0, 'n/a', '2500', 2_500, Decimal('2500')]),
    st.floats(min_value=0.0, max_value=5e5, allow_nan=False))
_leverage_limits = st.builds(
    RiskLimits,
    max_leverage=st.one_of(st.sampled_from([0.0, 1.0, 2.0]), st.floats(min_value=0.0, max_value=4.0)),
    min_margin_cushion=st.one_of(st.sampled_from([0.0, 0.1, 1.0]), st.floats(min_value=0.0, max_value=1.0)))


def _margin_number(value):
    """A margin figure the preview really carried, or None."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and abs(number) < 1e300 else None


@settings(max_examples=2000, deadline=None)
@given(limits=_leverage_limits, init_margin=_margin_field, equity=_margin_field,
       net_liquidation=st.one_of(st.sampled_from([NAN, INF, -INF, 0.0, -100_000.0, 0.5, 100_000.0]),
                                 st.floats(min_value=1.0, max_value=5e5, allow_nan=False)),
       present=st.sampled_from(['both', 'no-init', 'no-equity', 'neither']))
def test_an_approved_margin_preview_implies_leverage_and_cushion_within_their_limits(
        limits, init_margin, equity, net_liquidation, present):
    """For ALL previews and NetLiquidation values — absent fields, NaN,
    infinities, the unset sentinel, zero, negatives, text — the leverage check
    approves exactly when NetLiquidation is a positive number, both margin
    figures are positive numbers, post-trade leverage is within the limit and
    the cushion is at least the minimum."""
    preview = {}
    if present in ('both', 'no-equity'):
        preview['initMarginAfter'] = init_margin
    if present in ('both', 'no-init'):
        preview['equityWithLoanAfter'] = equity
    result = RiskGate(limits, _Store([])).check_leverage(preview, net_liquidation)

    init = _margin_number(preview.get('initMarginAfter'))
    equity_after = _margin_number(preview.get('equityWithLoanAfter'))
    within = (math.isfinite(net_liquidation) and net_liquidation > 0
              and init is not None and init > 0
              and equity_after is not None and equity_after > 0
              and init / net_liquidation <= limits.max_leverage
              and (equity_after - init) / net_liquidation >= limits.min_margin_cushion)
    assert result.approved is within
    assert (result.reason == '') is within
    if within:
        assert result.checks == {'leverage': 'pass', 'margin_cushion': 'pass'}
    else:
        assert 'fail' in result.checks.values() or any(
            value.startswith('unevaluable:') for value in result.checks.values())


@pytest.mark.parametrize('net_liquidation', [NAN, INF, -INF])
def test_a_non_finite_net_liquidation_refuses_a_preview_whose_margins_are_fine(net_liquidation):
    """Pinned (it had no test of its own): with readable margins, a NaN
    NetLiquidation makes both ratios NaN and both comparisons False."""
    result = RiskGate(RiskLimits(), _Store([])).check_leverage(
        {'initMarginAfter': 1_000.0, 'equityWithLoanAfter': 90_000.0}, net_liquidation)
    assert result.approved is False
    assert result.checks == {'leverage': 'unevaluable:net-liq', 'margin_cushion': 'unevaluable:net-liq'}
    assert 'NetLiquidation' in result.reason


# ---------------------------------------------------------------------------
# coerce_limit: what a limit that got through looks like
# ---------------------------------------------------------------------------

_FRACTIONS = {'max_position_size_pct', 'min_margin_cushion'}
_COUNTS = {'max_open_orders', 'max_signals_per_hour'}
_KEYS = sorted(field for field in GateLimits.__dataclass_fields__)

_limit_value = st.one_of(
    st.sampled_from([0, 1, 15, 0.0, 0.1, 1.0, 1.0000001, 2.5, -0.0, -1, -0.001, NAN, INF, -INF,
                     SENTINEL, True, False, None, '', '0.25', '15', 'nan', 'inf', '-3', 'abc', [1], 10 ** 400]),
    st.floats(allow_nan=True, allow_infinity=True), st.integers(-10, 10 ** 6),
    st.decimals(allow_nan=False, allow_infinity=False, min_value=-10, max_value=1000))


@settings(max_examples=3000, deadline=None)
@given(key=st.one_of(st.sampled_from(_KEYS), st.sampled_from(['max_dialy_loss', '', 'MAX_DAILY_LOSS'])),
       value=_limit_value)
def test_a_limit_that_gets_through_is_finite_not_negative_and_of_its_fields_type(key, value):
    """For ALL keys and values: ``coerce_limit`` either refuses (ValueError,
    TypeError, OverflowError — never anything else) or returns the same number,
    finite, not negative, at most 1 for a fraction of the account, a whole
    ``int`` for a count and a ``float`` otherwise. Nothing that would make a
    comparison in the gate meaningless gets through."""
    try:
        result = coerce_limit(key, value)
    except (ValueError, TypeError, OverflowError):
        acceptable = (key in _KEYS and not isinstance(value, bool) and _is_acceptable(key, value))
        assert not acceptable, f'{key}={value!r} is a perfectly good limit and was refused'
        return
    assert key in _KEYS and not isinstance(value, bool)
    assert math.isfinite(result) and result >= 0
    assert key not in _FRACTIONS or result <= 1
    assert type(result) is (int if key in _COUNTS else float)
    assert result == float(value)
    # coercing twice changes nothing: what is stored can be re-validated
    assert coerce_limit(key, result) == result and type(coerce_limit(key, result)) is type(result)


def _is_acceptable(key, value) -> bool:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return False
    return (math.isfinite(number) and number >= 0 and (key not in _FRACTIONS or number <= 1)
            and (key not in _COUNTS or number == int(number)))


@pytest.mark.parametrize('key', _KEYS)
@pytest.mark.parametrize('value', [NAN, INF, -INF, -0.01, True, None, 'abc'])
def test_nonsense_is_refused_for_every_limit(key, value):
    with pytest.raises((ValueError, TypeError)):
        coerce_limit(key, value)


def _a_valid(key):
    if key in _COUNTS:
        return st.sampled_from([0, 3, 15, '20'])
    if key in _FRACTIONS:
        return st.sampled_from([0, 0.0, 0.1, 0.5, 1, '0.25'])
    return st.sampled_from([0, 0.0, 0.5, 1000, 5e5, '750'])


@_SETTINGS
@given(raw=st.fixed_dictionaries({key: _a_valid(key) for key in _KEYS}), inputs=_inputs(bad=False))
def test_limits_built_from_coerced_values_make_the_decision_exact(raw, inputs):
    """The composition the two contracts rely on: limits as YAML or the RPC
    hand them over (ints, floats, numeric text) come through ``coerce_limit``,
    and against what comes out the decision is exactly the facts — no limit is
    silently off, none is of a type the comparison misreads."""
    limits = RiskLimits(**{key: coerce_limit(key, value) for key, value in raw.items()})
    assert all(float(getattr(limits, key)) == float(value) for key, value in raw.items())
    assert gate_decision(limits, inputs).approved is _every_limit_holds(limits, inputs)


# ---------------------------------------------------------------------------
# BUG-17: the account-value reader believes the unset sentinel
# ---------------------------------------------------------------------------

_net_liquidation_text = st.one_of(
    st.sampled_from(['250000', '250000.00', '2.5e5', '0', '-5000', 'nan', 'inf', '-inf', '', 'garbage',
                     '1e300', '2147483647']),
    st.floats(allow_nan=True, allow_infinity=True).map(repr),
    st.integers(-10 ** 6, 10 ** 12).map(str))


@pytest.mark.xfail(strict=True, reason=(
    'BUG-17: gather_risk_inputs marks any text float() parses as an evaluable NetLiquidation, so '
    "IBKR's unset sentinel (1.7976931348623157E308) is believed as the portfolio value and the "
    'concentration and leverage checks pass for any size'))
@settings(max_examples=200, deadline=None, suppress_health_check=list(HealthCheck))
@example(text='1.7976931348623157E308')
@example(text='-1.7976931348623157e+308')
@given(text=_net_liquidation_text)
def test_an_evaluable_net_liquidation_is_never_the_unset_sentinel(text):
    """For ALL texts the account feed can carry: when the reader calls the
    portfolio value evaluable, it is a number an account can be worth — not
    "this field was never set". (docs/STRATEGY_EXECUTION_CONTRACT.md:
    "Unreadable, nonfinite or sentinel ... account values ... refuse opens.")"""
    trader, books = gate_trader()
    use_real_account_reader(trader)
    books.net_liquidation_text = text
    try:
        inputs = trader.gather_risk_inputs()
    finally:
        shut_down(trader)
    if inputs.portfolio_value_evaluable:
        assert abs(inputs.portfolio_value) < SENTINEL
