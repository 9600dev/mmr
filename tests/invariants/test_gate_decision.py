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
    Since decision 27 (4) also: the ACCOUNT's opening orders in the last hour,
    under any label, below its ceiling - or that ceiling off, the default.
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

Every property here holds. One did not when the file was written and was
marked xfail(strict) until the reader was repaired: BUG-17, the account-value
reader believed the unset sentinel.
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
                                          approval_is_justified, coerce_limit, concentration_check,
                                          daily_loss_check, gate_decision, open_orders_check,
                                          order_rate_check, turnover_check)
from trader.trading.gate_decision import account_order_rate_check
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
#
# Two kinds of example, mixed in every property below.
#
#   ANYTHING    Every field of the limits and of the inputs drawn on its own
#               from a wide pool. This is the whole domain, and it is where a
#               refusal that should not be there shows up. It is close to
#               useless for the opposite defect — an approval that should not
#               be there. An order count of 0..40 against a cap of 0..30 is
#               refused two times in three, so of 3,000 such examples about
#               twenty are approvals, and in fewer than five is one guard or
#               one cap the only thing between the inputs and an approval.
#   ON A LIMIT  Limits with room in them and inputs every limit lets through —
#               and then ONE fact put exactly on its limit, one step past it,
#               or replaced by something that was not read or is not a number.
#               The verdict of such an example turns on one check alone, which
#               is the example a missing guard or an off-by-one cap needs.
#
# The limits of an example are drawn once and SHARED (``_limits``), so that the
# inputs of the same example can be placed on them.

def _money(*, bad=True):
    plain = st.one_of(
        st.sampled_from([0.0, 0.01, 1.0, 99.99, 100.0, 1_000.0, 9_999.99, 10_000.0, 10_000.01,
                         50_000.0, 100_000.0, 1e9]),
        st.floats(min_value=-2e6, max_value=2e6, allow_nan=False, allow_infinity=False),
        st.integers(min_value=-5_000, max_value=5_000))
    if not bad:
        return plain
    return st.one_of(plain, st.sampled_from(_NOT_A_NUMBER + _ODD))


_any_limits = st.builds(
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

# Limits an order can get through: no cap of zero, a turnover cap on more often than off.
_roomy_limits = st.builds(
    RiskLimits,
    max_position_size_pct=st.sampled_from([0.1, 0.25, 1.0]),
    max_daily_loss=st.sampled_from([0.0, 500.0, 1_000.0]),
    max_open_orders=st.sampled_from([1, 3, 15, 30]),
    max_signals_per_hour=st.sampled_from([1, 2, 20, 30]),
    max_daily_open_notional=st.sampled_from([0.0, 5_000.0, 5_000, 250_000.0]),
    max_daily_open_notional_per_strategy=st.sampled_from([0.0, 1_500.0, 60_000.0]),
)


@st.composite
def _limits_of_an_example(draw):
    return draw(_any_limits) if draw(st.integers(0, 3)) == 0 else draw(_roomy_limits)


_limits = st.shared(_limits_of_an_example(), key='the limits of this example')

_turnover = st.builds(
    TurnoverHistory,
    source_name=st.sampled_from(['orb_googl', 'momentum', '']),
    spent=st.one_of(st.sampled_from([0.0, 1_000.0, 4_999.99, 5_000.0, INF]),
                    st.floats(min_value=0.0, max_value=3e5)),
    spent_by_source=st.one_of(st.sampled_from([0.0, 1_000.0, 1_499.99, 1_500.0]),
                              st.floats(min_value=0.0, max_value=3e5)),
    unvaluable=st.sampled_from([0, 0, 0, 1, 3]),
)


def _any_inputs(*, bad=True, money=None):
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
        recent_account_order_count=(st.one_of(st.none(), st.integers(min_value=0, max_value=40))
                                    if bad else st.integers(min_value=0, max_value=40)),
    )


_STEP = 0.01                # one step past a limit on money: a cent


def _a_count_within(draw, cap):
    """An order count a cap of ``cap`` lets through (0 when it lets none through)."""
    return max(cap - 1 - draw(st.sampled_from([0, 0, 1, 7])), 0)


@st.composite
def _on_a_limit(draw, bad, limits):
    """Inputs every limit of this example lets through, with one fact — now and
    then two — moved onto its limit, one step past it, or out of the numbers.
    ``bad=False`` keeps to facts that were read and are finite. ``limits`` is
    the strategy for the limits of the example (shared with the test)."""
    limits = draw(limits)
    account_cap = limits.max_daily_open_notional
    owner_cap = limits.max_daily_open_notional_per_strategy
    net_liquidation = draw(st.sampled_from([250_000.0, 1_000_000.0]))
    room = limits.max_position_size_pct * net_liquidation     # what the concentration cap allows
    # An order worth something that fits under the concentration cap and under
    # each turnover cap that is on, beside what the day already holds.
    order = draw(st.sampled_from([0.25, 0.5])) * min(
        [room] + [float(cap) for cap in (account_cap, owner_cap) if cap > 0])
    mine = (draw(st.sampled_from([0.0, 0.5])) * max(owner_cap - order, 0.0) if owner_cap > 0
            else draw(st.sampled_from([0.0, 1_000.0])))
    spent = (draw(st.sampled_from([0.0, 0.5])) * max(account_cap - order, 0.0) if account_cap > 0
             else mine + draw(st.sampled_from([0.0, 2_500.0])))
    day = TurnoverHistory(draw(st.sampled_from(['orb_googl', 'momentum', ''])), spent=spent,
                          spent_by_source=mine, unvaluable=0)
    within = dict(
        open_order_count=_a_count_within(draw, limits.max_open_orders),
        daily_pnl=draw(st.sampled_from([0.0, 25.0, -limits.max_daily_loss / 2])), daily_pnl_evaluable=True,
        portfolio_value=net_liquidation, portfolio_value_evaluable=True,
        position_value=order, position_value_evaluable=True,
        sec_type=draw(st.sampled_from(['STK', 'STK', 'OPT', 'FUT', ''])),
        aggregate_position_value=draw(st.sampled_from([None, None, order])),
        recent_order_count=_a_count_within(draw, limits.max_signals_per_hour),
        turnover=day,
        # the account's count: within its ceiling (never asked while the ceiling is off)
        recent_account_order_count=_a_count_within(draw, limits.max_opening_orders_per_hour),
    )

    one_fact = [
        {},                                                               # nothing: every limit holds
        # open orders: the last one the cap lets through, and the cap itself
        {'open_order_count': max(limits.max_open_orders - 1, 0)},
        {'open_order_count': limits.max_open_orders},
        # the day's loss: on the limit, one cent past it
        {'daily_pnl': -limits.max_daily_loss},
        {'daily_pnl': -limits.max_daily_loss - _STEP},
        # concentration: the exposure this order adds to, on the cap and one cent past it;
        # an exposure below zero; an order worth nothing; an account worth nothing, or less
        {'aggregate_position_value': room},
        {'aggregate_position_value': room + _STEP},
        {'aggregate_position_value': -1.0},
        {'position_value': 0.0},
        {'position_value': -50.0},
        {'portfolio_value': 0.0},
        {'portfolio_value': -net_liquidation},
        # the order rate: the last order the limit lets through, and the limit itself
        {'recent_order_count': max(limits.max_signals_per_hour - 1, 0)},
        {'recent_order_count': limits.max_signals_per_hour},
        # the account's order ceiling: the last order it lets through, the ceiling itself,
        # and far past it while this order's owner has submitted nothing
        {'recent_account_order_count': max(limits.max_opening_orders_per_hour - 1, 0)},
        {'recent_account_order_count': limits.max_opening_orders_per_hour},
        {'recent_account_order_count': limits.max_opening_orders_per_hour + 400, 'recent_order_count': 0},
        # a currency conversion: exempt from concentration and from the turnover caps
        {'sec_type': 'CASH'},
        {'sec_type': 'cash', 'position_value': 5 * room + 1.0,
         'turnover': replace(day, spent=5e9, spent_by_source=5e9, unvaluable=2)},
    ]
    if account_cap <= 0 and owner_cap <= 0:
        # no turnover cap narrows the order: the order itself on the concentration cap, and past it
        one_fact += [{'position_value': room, 'aggregate_position_value': None},
                     {'position_value': room + _STEP, 'aggregate_position_value': None}]
    else:
        # the day: a submission nobody could value; a total that is not a number
        one_fact += [{'turnover': replace(day, unvaluable=1)}, {'turnover': replace(day, unvaluable=3)},
                     {'turnover': replace(day, spent=INF)}]
    if owner_cap > 0:
        # what this owner opened today plus this order: on its cap, one cent past it,
        # and well past it although what was opened before is still within
        one_fact += [{'turnover': replace(day, spent_by_source=owner_cap - order)},
                     {'turnover': replace(day, spent_by_source=owner_cap - order + _STEP)},
                     {'turnover': replace(day, spent_by_source=owner_cap - order / 2)}]
    if account_cap > 0:
        # the same for the account as a whole
        one_fact += [{'turnover': replace(day, spent=account_cap - order)},
                     {'turnover': replace(day, spent=account_cap - order + _STEP)},
                     {'turnover': replace(day, spent=account_cap - order / 2)}]
    if bad:
        for not_a_number in _NOT_A_NUMBER:
            one_fact += [{'daily_pnl': not_a_number}, {'portfolio_value': not_a_number},
                         {'position_value': not_a_number}, {'aggregate_position_value': not_a_number}]
        one_fact += [
            {'daily_pnl_evaluable': False}, {'portfolio_value_evaluable': False},
            {'position_value_evaluable': False},
            {'daily_pnl': SENTINEL}, {'daily_pnl': -SENTINEL}, {'portfolio_value': SENTINEL},
            {'recent_order_count': None},
            {'turnover': None},
            {'recent_account_order_count': None},
            # ... and a currency conversion is exempt even from what could not be read
            {'sec_type': 'CASH', 'portfolio_value': NAN, 'position_value_evaluable': False, 'turnover': None},
        ]

    changed = dict(draw(st.sampled_from(one_fact)))
    if draw(st.integers(0, 5)) == 0:
        changed.update(draw(st.sampled_from(one_fact)))
    return GateInputs(**{**within, **changed})


@st.composite
def _inputs(draw, *, bad=True, money=None, limits=_limits):
    """One example in four is ANYTHING; the rest sit ON A LIMIT of ``limits``."""
    if draw(st.integers(0, 3)) == 0:
        return draw(_any_inputs(bad=bad, money=money))
    return draw(_on_a_limit(bad, limits))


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

    # Decision 27 (4): the account's count is below the ceiling, or the ceiling is off.
    ceiling = limits.max_opening_orders_per_hour
    account_orders_below_the_ceiling = ceiling <= 0 or (
        inputs.recent_account_order_count is not None
        and inputs.recent_account_order_count < ceiling)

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
            and account_orders_below_the_ceiling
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


@settings(max_examples=3000, deadline=None)
@given(limits=_limits, inputs=_inputs())
def test_the_contracts_own_statement_of_an_approval_is_this_one(limits, inputs):
    """``approval_is_justified`` is the postcondition ``gate_decision`` is
    checked against at runtime and by CrossHair. It must be the facts above —
    a contract that restated the code would prove nothing."""
    assert approval_is_justified(limits, inputs) is _every_limit_holds(limits, inputs)


# The decision is five checks, applied in order; each is a function of its own
# so that it can be searched symbolically within a budget. A check asked ALONE
# must still be that limit and nothing else: the facts above, with every other
# limit made to hold.
_OTHERS_HOLD = dict(open_order_count=-1, daily_pnl=0.0, daily_pnl_evaluable=True, recent_order_count=-1)


def _but(inputs, *kept, **changed):
    """``inputs`` with every limit made to hold except those that read ``kept``."""
    neutral = {name: value for name, value in _OTHERS_HOLD.items() if name not in kept}
    return replace(inputs, **neutral, **changed)


@settings(max_examples=3000, deadline=None)
@given(limits=_limits, inputs=_inputs())
def test_each_check_asked_alone_refuses_exactly_when_its_own_limit_does_not_hold(limits, inputs):
    """For ALL limits and inputs: the open-order check lets an order through
    exactly when open orders are below the cap; the daily-loss check exactly
    when the day's loss is within the limit on a daily PnL that was read; and
    so on for concentration, the order rate and the day's turnover. A check
    that refuses says why; one that does not gives no reason."""
    uncapped = replace(limits, max_daily_open_notional=0.0, max_daily_open_notional_per_strategy=0.0)
    alone = {
        open_orders_check: _every_limit_holds(uncapped, _but(inputs, 'open_order_count', sec_type='CASH')),
        daily_loss_check: _every_limit_holds(
            uncapped, _but(inputs, 'daily_pnl', 'daily_pnl_evaluable', sec_type='CASH')),
        concentration_check: _every_limit_holds(uncapped, _but(inputs)),
        order_rate_check: _every_limit_holds(uncapped, _but(inputs, 'recent_order_count', sec_type='CASH')),
    }
    if alone[concentration_check]:
        # the day's total counts this order at its value, which concentration has just vouched for
        alone[turnover_check] = _every_limit_holds(limits, _but(inputs))
    for check, limit_holds in alone.items():
        record, reason = check(limits, inputs)
        assert (reason == '') is limit_holds, (
            f'{check.__name__} {"refused" if reason else "let through"} an order whose limit '
            f'{"holds" if limit_holds else "does not hold"}: {record!r} {reason!r}')
        assert (record == 'fail' or record.startswith('unevaluable:')) is (reason != '')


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
@given(owner=st.sampled_from(OWNERS), draws=st.lists(_submission, max_size=12),
       order=st.sampled_from([0.5, 100.0, 1_420.0, 25_000.0]),
       capped=st.sampled_from(['the owner', 'the account', 'both']))
def test_the_order_being_judged_counts_toward_the_day_it_is_judged_against(
        monkeypatch, owner, draws, order, capped):
    """For ALL histories in the event store: set a cap to exactly what the day
    already holds plus this order, and the order is the last one that fits —
    approved; one cent more of order and it is refused for that cap. A cap
    that compared only what was opened BEFORE the order would admit any single
    order, of any size, as long as the day so far was within it."""
    GateClock(NOW).install(monkeypatch)
    events, facts, totals = _history(draws)
    limits = RiskLimits(
        max_position_size_pct=1.0, max_signals_per_hour=10 ** 6,
        max_daily_open_notional=totals['spent'] + order if capped != 'the owner' else 0.0,
        max_daily_open_notional_per_strategy=facts[owner]['spent'] + order if capped != 'the account' else 0.0)
    gate = RiskGate(limits, _Store(events))
    signal = Signal(source_name=owner, action=Action.BUY, probability=1.0, risk=0.0)
    fits = gate.evaluate(signal, portfolio_value=1e12, position_value=order)
    one_cent_more = gate.evaluate(signal, portfolio_value=1e12, position_value=order + 0.01)
    if totals['unvaluable']:
        # a day that cannot be valued refuses both, whatever the caps
        assert fits.approved is False and one_cent_more.approved is False
        assert fits.checks['daily_turnover'] == 'unevaluable:turnover-history'
        return
    assert fits.approved is True and fits.checks['daily_turnover'] == 'pass'
    assert one_cent_more.approved is False and one_cent_more.checks['daily_turnover'] == 'fail'
    assert ('daily turnover cap for' in one_cent_more.reason) is (capped != 'the account')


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
_COUNTS.add('max_opening_orders_per_hour')      # the account's order ceiling is a count too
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


def _coerced(raw):
    return RiskLimits(**{key: coerce_limit(key, value) for key, value in raw.items()})


# Limits as they are written down, drawn once per example and shared, so that
# the inputs of the example can stand on what they are coerced to.
_written_limits = st.shared(st.fixed_dictionaries({key: _a_valid(key) for key in _KEYS}),
                            key='the limits of this example, as written')


@_SETTINGS
@given(raw=_written_limits, inputs=_inputs(bad=False, limits=_written_limits.map(_coerced)))
def test_limits_built_from_coerced_values_make_the_decision_exact(raw, inputs):
    """The composition the two contracts rely on: limits as YAML or the RPC
    hand them over (ints, floats, numeric text) come through ``coerce_limit``,
    and against what comes out the decision is exactly the facts — no limit is
    silently off, none is of a type the comparison misreads."""
    limits = _coerced(raw)
    assert all(float(getattr(limits, key)) == float(value) for key, value in raw.items())
    assert gate_decision(limits, inputs).approved is _every_limit_holds(limits, inputs)


# ---------------------------------------------------------------------------
# BUG-17 (repaired): the account-value reader believed the unset sentinel
# ---------------------------------------------------------------------------

_net_liquidation_text = st.one_of(
    st.sampled_from(['250000', '250000.00', '2.5e5', '0', '-5000', 'nan', 'inf', '-inf', '', 'garbage',
                     '1e300', '2147483647']),
    st.floats(allow_nan=True, allow_infinity=True).map(repr),
    st.integers(-10 ** 6, 10 ** 12).map(str))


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


# ---------------------------------------------------------------------------
# What "evaluable" means for the NetLiquidation row, in both directions
# ---------------------------------------------------------------------------
#
# The property above forbids one value. It would not notice a reader that
# believed IBKR's unset INTEGER (2147483647: a balance, to float()), a row of
# 1e300, or - the opposite harm - one that called a healthy balance unreadable
# and so refused every opening order on an account that is fine.
#
# "A number" is text that BOTH parsers a row meets read as one: the library's
# ``Decimal``, which is asked whether the row holds a number at all, and
# ``float()``, which reads the number. Text only one of them reads is no
# number. As first written, the rule below was ``float()`` alone and the
# property was false: '0e1000000000000000000' is 0.0 to ``float()`` and
# nothing to a ``Decimal``, which cannot hold that exponent, and the reader
# calls the row unreadable. Such text is only ever a zero to ``float()``:
# there is no amount among it.

# IBKR's unset sentinels as a monetary account row spells them (ib_async's
# list). Written out, not imported.
_UNSET_AS_SPELLED = frozenset({
    '2147483647', '9223372036854775807', '-9223372036854775808',
    '1.7976931348623157E308', '1.7976931348623157e+308', '1.7976931348623157e308'})


def _the_number_a_row_carries(text):
    """The number an account row carries, or None. The rule, written out: the
    text is not one of the unset sentinels as spelled; it is a number to
    ``decimal.Decimal`` (what the library asks whether the row holds a number
    at all) AND to ``float()`` (what reads the number, and is all the row ever
    had); and that number is finite and below 1e300 in magnitude.

    The two parsers disagree about two kinds of text, and each kind is NO
    number:

      * only ``Decimal`` reads it: an underscore where a float literal allows
        none, or a control character 0x1c-0x1f as padding ('250000_',
        '\\x1c250000'). ``float()`` never read such a row;
      * only ``float()`` reads it: an exponent a ``Decimal`` cannot hold,
        beyond 999999999999999999 or below -1999999999999999997
        ('0e1000000000000000000', '-6E-78049024703215312753'). To ``float()``
        such text is only ever a zero - or an infinity, which is no number in
        any case - and on a NetLiquidation of zero an opening order is
        refused as it is on one that could not be read."""
    if text in _UNSET_AS_SPELLED:
        return None
    try:
        Decimal(text)
        number = float(text)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return number if math.isfinite(number) and abs(number) < 1e300 else None


# A number written with an exponent at, around and far past the last one a
# ``Decimal`` can hold (999999999999999999 upwards, -1999999999999999997
# downwards), and with ordinary ones. To ``float()`` the far ones are a zero
# or an infinity.
_a_far_exponent = st.builds(
    lambda sign, digits, exponent: f'{sign}{digits}e{exponent}',
    st.sampled_from(['', '-', '+']),
    st.sampled_from(['0', '00', '0.0', '0.00', '1', '6', '2.5', '250000']),
    st.one_of(st.integers(10 ** 18 - 6, 10 ** 18 + 6),
              st.integers(-2 * 10 ** 18 - 6, -2 * 10 ** 18 + 6),
              st.integers(-(10 ** 24), 10 ** 24),
              st.integers(-400, 400)))

_account_row_text = st.one_of(
    _net_liquidation_text,
    st.sampled_from(sorted(_UNSET_AS_SPELLED)),
    # the sentinels' neighbours and the sentinels written any other way: numbers
    st.sampled_from(['2147483646', '2147483648', '2147483647.0', '2147483647.00', ' 2147483647', '+2147483647',
                     '9223372036854775806', '9223372036854775807.0', '-9223372036854775807']),
    # the unset double written other ways, and the bound from both sides
    st.sampled_from(['1.7976931348623157E+308', '-1.7976931348623157E308', '17976931348623157E292',
                     '1e300', '-1e300', '9.99e299', '-9.99e299', '1E400']),
    # text float() cannot read although a decimal parser can
    st.sampled_from(['250000_', '_250000', '25__0000', '2.5e_5', '\x1c250000', '250000\x1f', '1,000', '$5', ' ']),
    # ... and text a Decimal cannot read although float() can (as a zero),
    # beside the last exponents a Decimal can still hold
    st.sampled_from(['0e1000000000000000000', '-0e+99999999999999999999', '-6E-78049024703215312753',
                     '0e-1999999999999999998', '0e999999999999999999', '0e-1999999999999999997']),
    _a_far_exponent,
    st.text(alphabet='0123456789.eE+-_ ', max_size=12),
    st.decimals(min_value=-10 ** 9, max_value=10 ** 9, places=2).map(str))


@settings(max_examples=400, deadline=None, suppress_health_check=list(HealthCheck))
@example(text='2147483647')
@example(text='9223372036854775807')
@example(text='-9223372036854775808')
@example(text='1.7976931348623157e+308')
@example(text='1e300')
@example(text='250000_')
@example(text='2147483646')
@example(text='2147483647.00')
@example(text='1020304.05')
@example(text='0e1000000000000000000')
@example(text='-0e+99999999999999999999')
@example(text='-6E-78049024703215312753')
@example(text='0e999999999999999999')
@example(text='250000e-1999999999999999997')
@given(text=_account_row_text)
def test_net_liquidation_is_evaluable_exactly_when_its_row_carries_a_number(text):
    """For ALL texts the account feed can carry: the reader calls the portfolio
    value evaluable exactly when the row carries a number — and then the value
    is that number, zero and negatives included. A row that is empty, is not a
    number, is NaN or an infinity, is one of IBKR's unset sentinels as this row
    spells them, is 1e300 or beyond, or is text only one of the two parsers
    reads (``_the_number_a_row_carries``), is "could not be read": not
    evaluable, and no value stands in for it."""
    trader, books = gate_trader()
    use_real_account_reader(trader)
    books.net_liquidation_text = text
    try:
        inputs = trader.gather_risk_inputs()
    finally:
        shut_down(trader)
    carried = _the_number_a_row_carries(text)
    assert inputs.portfolio_value_evaluable is (carried is not None), (
        f'row {text!r}: evaluable={inputs.portfolio_value_evaluable}, the row carries {carried!r}')
    assert inputs.portfolio_value == (0.0 if carried is None else carried)


@pytest.mark.parametrize('text, carried', [
    # An exponent no Decimal can hold. To float() each is a zero; here it is no
    # number. The first three are the rows the review of the property found.
    ('0e1000000000000000000', None), ('-0e+99999999999999999999', None), ('-6E-78049024703215312753', None),
    ('0e-1999999999999999998', None), ('250000e-1999999999999999998', None), ('0e' + '9' * 40, None),
    # The last exponents a Decimal can hold, and nearer ones: the number zero.
    ('0e999999999999999999', 0.0), ('0e-1999999999999999997', 0.0), ('250000e-1999999999999999997', 0.0),
    ('2.5e-400', 0.0), ('0e400', 0.0),
    # Text only a Decimal reads: no number, as it was to float().
    ('250000_', None), ('_250000', None), ('2.5e_5', None), ('\x1c250000', None),
    # An underscore float() allows, and padding float() strips: numbers.
    ('250_000', 250000.0), (' 250000\n', 250000.0),
])
def test_the_rows_the_two_parsers_disagree_about_and_their_neighbours(text, carried):
    """A row only ONE of the two parsers reads is not evaluable; its nearest
    neighbour that both read is. The answer is written beside each row rather
    than computed: it is what the rule says, and it is what the reader does."""
    assert _the_number_a_row_carries(text) == carried
    trader, books = gate_trader()
    use_real_account_reader(trader)
    books.net_liquidation_text = text
    try:
        inputs = trader.gather_risk_inputs()
    finally:
        shut_down(trader)
    assert inputs.portfolio_value_evaluable is (carried is not None)
    assert inputs.portfolio_value == (0.0 if carried is None else carried)


# ---------------------------------------------------------------------------
# The same for an exchange-rate row
# ---------------------------------------------------------------------------
#
# The gates value an order in the account's base currency, and the approver
# tier in USD. A rate row holding an unset sentinel was a rate of 2.1 billion
# (or 9.2e18, or 1.8e308) to float(): multiplied by it an order is worth more
# than any account, divided by it next to nothing.
#
# "A number" is what it is for the NetLiquidation row above
# (``_the_number_a_row_carries``): text BOTH parsers read, not a sentinel as
# spelled, finite and below 1e300. A rate is such a number above zero.
#
# The rule is stated for an account that carries ONE row for the currency.
# When it carries both tag forms, the ledger row answers if it is a rate and
# the plain row answers otherwise (the owner's decision 54: "a real row beside
# a sentinel answers"); that is pinned in tests/test_fx_rates_ledger_tags.py.

from types import SimpleNamespace  # noqa: E402


@settings(max_examples=400, deadline=None, suppress_health_check=list(HealthCheck))
@example(text='2147483647', tag='ExchangeRate')
@example(text='2147483647', tag='$LEDGER-ExchangeRate')
@example(text='9223372036854775807', tag='ExchangeRate')
@example(text='1.7976931348623157E308', tag='$LEDGER-ExchangeRate')
@example(text='1e300', tag='ExchangeRate')
@example(text='1.42_', tag='ExchangeRate')
@example(text='2147483646', tag='ExchangeRate')
@example(text='1.3774216', tag='$LEDGER-ExchangeRate')
@example(text='0', tag='ExchangeRate')
@example(text='-1.42', tag='$LEDGER-ExchangeRate')
@example(text='0e1000000000000000000', tag='ExchangeRate')
@example(text='1.42e-1999999999999999998', tag='$LEDGER-ExchangeRate')
@given(text=_account_row_text, tag=st.sampled_from(['ExchangeRate', '$LEDGER-ExchangeRate']))
def test_a_currency_has_a_rate_exactly_when_its_row_carries_a_number_above_zero(text, tag):
    """For ALL texts the account's row for a currency can carry, under either
    tag IB uses for it: the currency has a rate exactly when the row carries a
    number above zero, and the rate is that number. With no rate, a value in
    that currency has no value in the base currency and a base-currency value
    has none in it: the conversion answers None in both directions, never a
    figure computed from something that was not a rate."""
    trader, books = gate_trader()
    del books.fx['USD']                         # the only USD row of the account is the one below
    account, other_rows = trader.ib_account, books.account_values
    trader.client.ib.accountValues = lambda: other_rows() + [
        SimpleNamespace(account=account, tag=tag, currency='USD', value=text)]
    try:
        rates = trader.fx_rates_to_base()
        into_base = trader.convert_notional(1_000.0, 'USD')
        out_of_base = trader.convert_notional(1_000.0, books.base_currency, 'USD')
    finally:
        shut_down(trader)
    carried = _the_number_a_row_carries(text)
    rate = carried if carried is not None and carried > 0 else None
    assert rates.get('USD') == rate, f'row {text!r} under {tag}: rate {rates.get("USD")!r}, the row carries {carried!r}'
    if rate is None:
        assert into_base is None and out_of_base is None


# ---------------------------------------------------------------------------
# The account-wide ceiling on opening orders per hour (owner decision 27 (4))
# ---------------------------------------------------------------------------
#
# "Add an account-wide ceiling on opening orders per hour, default off;
# per-label counting stays." ``max_signals_per_hour`` counts the submissions
# that carry the label of the order being judged, so a caller that labels each
# order differently never fills a bucket (BUG-26). The ceiling is the same
# count without the owner filter.
#
# Every property above this section draws limits that leave the ceiling at its
# default (0 = off): they state that the gate WITHOUT the ceiling is unchanged.
# The properties below switch it on.

_CEILINGS = st.sampled_from([1, 1, 2, 3, 20, 30])


@st.composite
def _limits_with_the_ceiling_on(draw):
    return replace(draw(_limits_of_an_example()), max_opening_orders_per_hour=draw(_CEILINGS))


_ceiling_limits = st.shared(_limits_with_the_ceiling_on(), key='the limits of this example, the ceiling on')


@settings(max_examples=3000, deadline=None)
@given(limits=_ceiling_limits, inputs=_inputs(limits=_ceiling_limits))
def test_with_the_ceiling_on_an_open_is_approved_exactly_when_every_limit_holds(limits, inputs):
    """SOUND and EXACT with the ceiling among the limits, for ALL limits and
    inputs: the ceiling is one more limit an approval implies, and no reason
    to refuse beyond the facts."""
    result = gate_decision(limits, inputs)
    assert result.approved is _every_limit_holds(limits, inputs), (
        f'approved={result.approved} ({result.reason!r}): {result.checks}')
    assert approval_is_justified(limits, inputs) is _every_limit_holds(limits, inputs)
    if result.approved:
        assert result.checks['account_order_rate'] == 'pass'
        assert list(result.checks).index('account_order_rate') == list(result.checks).index('order_rate') + 1


@settings(max_examples=2000, deadline=None)
@given(limits=_ceiling_limits, inputs=_inputs(limits=_ceiling_limits),
       over=st.sampled_from([0, 0, 1, 7, 10 ** 6]),
       owners_count=st.one_of(st.none(), st.integers(min_value=0, max_value=40)))
def test_no_open_is_approved_at_or_above_the_ceiling_whatever_its_own_label_has_submitted(
        limits, inputs, over, owners_count):
    """For ALL inputs: with the account's count at the ceiling or past it there
    is no approval - whatever the count under the order's OWN label is, zero
    included (a label nobody has used before buys nothing). And when every
    other limit holds, the refusal is the ceiling's, in its own words."""
    ceiling = limits.max_opening_orders_per_hour
    at = replace(inputs, recent_account_order_count=ceiling + over, recent_order_count=owners_count)
    result = gate_decision(limits, at)
    assert result.approved is False
    assert result.reason
    if _every_limit_holds(limits, replace(at, recent_account_order_count=0)):
        assert result.checks['account_order_rate'] == 'fail'
        assert result.reason == f'account order rate limit exceeded: {ceiling + over} >= {ceiling}/hour'
        assert account_order_rate_check(limits, at) == ('fail', result.reason)


@settings(max_examples=2000, deadline=None)
@given(limits=_ceiling_limits, inputs=_inputs(limits=_ceiling_limits))
def test_with_the_ceiling_on_an_account_count_that_was_not_read_is_never_an_approval(limits, inputs):
    """NOT READ IS NOT ZERO, for the account's count as for the owner's."""
    not_read = replace(inputs, recent_account_order_count=None)
    result = gate_decision(limits, not_read)
    assert result.approved is False
    if _every_limit_holds(limits, replace(inputs, recent_account_order_count=0)):
        assert result.checks['account_order_rate'] == 'unevaluable:order-history-not-read'


@settings(max_examples=3000, deadline=None)
@given(limits=_limits, inputs=_inputs(),
       count=st.one_of(st.none(), st.integers(min_value=0, max_value=10 ** 6)))
def test_with_the_ceiling_off_the_decision_is_the_decision_without_the_field(limits, inputs, count):
    """The default. For ALL limits that leave the ceiling off and ALL inputs:
    the verdict, the reason and the record - its entries and their order - are
    those of the same inputs built WITHOUT the account's count, whatever that
    count is. Nothing is recorded for a ceiling that is off."""
    assert limits.max_opening_orders_per_hour == 0
    as_it_was = GateInputs(
        open_order_count=inputs.open_order_count, daily_pnl=inputs.daily_pnl,
        daily_pnl_evaluable=inputs.daily_pnl_evaluable, portfolio_value=inputs.portfolio_value,
        portfolio_value_evaluable=inputs.portfolio_value_evaluable, position_value=inputs.position_value,
        position_value_evaluable=inputs.position_value_evaluable, sec_type=inputs.sec_type,
        aggregate_position_value=inputs.aggregate_position_value,
        recent_order_count=inputs.recent_order_count, turnover=inputs.turnover)
    before = gate_decision(limits, as_it_was)
    result = gate_decision(limits, replace(inputs, recent_account_order_count=count))
    assert (result.approved, result.reason) == (before.approved, before.reason)
    assert list(result.checks.items()) == list(before.checks.items())
    assert 'account_order_rate' not in result.checks
    assert account_order_rate_check(limits, replace(inputs, recent_account_order_count=count)) == ('', '')


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(limits=_ceiling_limits, inputs=_inputs(bad=False, limits=_ceiling_limits),
       owner=st.sampled_from(OWNERS + ['nobody', 'a-label-of-its-own']),
       draws=st.lists(_submission, max_size=12))
def test_evaluate_counts_the_accounts_last_hour_whatever_labels_the_orders_carry(
        monkeypatch, limits, inputs, owner, draws):
    """For ALL histories: with the ceiling on, ``evaluate`` returns what
    ``gate_decision`` returns when it is told the owner's count AND the
    account's - every opening submission of the last sixty minutes, under any
    label; exits, older orders and other event types excluded. An order under
    a label no row carries is judged on the same account count as any other."""
    GateClock(NOW).install(monkeypatch)
    events, facts, totals = _history(draws)
    mine = facts.get(owner, dict(recent=0, spent=0.0))
    everyone = sum(of['recent'] for of in facts.values())
    told = replace(inputs, recent_order_count=mine['recent'], recent_account_order_count=everyone,
                   turnover=TurnoverHistory(source_name=owner, spent=totals['spent'],
                                            spent_by_source=mine['spent'], unvaluable=totals['unvaluable']))
    expected = gate_decision(limits, told)

    result = RiskGate(limits, _Store(events)).evaluate(
        Signal(source_name=owner, action=Action.BUY, probability=1.0, risk=0.0),
        open_order_count=inputs.open_order_count, daily_pnl=inputs.daily_pnl,
        portfolio_value=inputs.portfolio_value, position_value=inputs.position_value,
        daily_pnl_evaluable=inputs.daily_pnl_evaluable,
        portfolio_value_evaluable=inputs.portfolio_value_evaluable,
        position_value_evaluable=inputs.position_value_evaluable, sec_type=inputs.sec_type,
        aggregate_position_value=inputs.aggregate_position_value)

    assert (result.approved, result.checks, result.reason) == (expected.approved, expected.checks, expected.reason)
    assert result.approved is _every_limit_holds(limits, told)
    if everyone >= limits.max_opening_orders_per_hour:
        assert result.approved is False
