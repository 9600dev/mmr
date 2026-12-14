"""Invariants of record: the broker-side disaster stop.

This is the only protection that survives a dead feed or a dead
strategy_service while a position is held — the stale-bar gate guards opens,
and nothing else guards a position already on the book. So its arithmetic is
load-bearing precisely when nobody is watching, which is the worst possible
place for an untested branch.

Two properties are the whole point:

  * it must never OVERSELL. A protective SELL larger than the live position is
    exit-class, therefore exempt from every gate, and would open a SHORT out of
    a mechanism whose entire job is to close one.
  * it must sit STRICTLY BELOW entry. A stop at or above entry is not
    protection, it is an immediate market exit.

The second was not hypothetical. ``round(avg_cost * (1 - pct/100), 2)`` returns
the entry price itself for any entry under about 6 cents at the default 8%, so
the disaster stop became the disaster. Pinned below.

Both properties are one-directional on their own, so the spec also states the
converse — a healthy position always gets a plan. "Never oversell" and "always
below entry" are trivially satisfied by never planning a stop at all, and a
position silently left naked is the failure this mechanism exists to prevent.
"""

import math

from hypothesis import assume, given, settings, strategies as st

from trader.trading.protective_stop import protective_stop_plan

_SETTINGS = settings(max_examples=500, deadline=None)

# Spans the degenerate region deliberately — sub-cent prices, zero, negative,
# NaN, inf — because every pre-existing test of this code used a $100 entry and
# a healthy position, and that is exactly why the rounding bug survived.
_QTY = st.one_of(
    st.floats(min_value=-1e4, max_value=1e6),
    st.sampled_from([0, 0.0, -0.0, 0.5, 1, float('nan'), float('inf'), None, 'x']),
)
_PRICE = st.one_of(
    st.floats(min_value=-100.0, max_value=1e5),
    st.sampled_from([0, 0.0, 0.001, 0.01, 0.05, 0.06, 1e-300,
                     float('nan'), float('inf'), None, 'x']),
)
_PCT = st.one_of(
    st.floats(min_value=-10.0, max_value=200.0),
    st.sampled_from([0, 0.0, 8.0, 100.0, 1e300, float('nan'), None, 'x']),
)


def _as_float(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


# ---------------------------------------------------------------------------
# Never oversell
# ---------------------------------------------------------------------------

@_SETTINGS
@given(attributed=_QTY, broker=_QTY, avg_cost=_PRICE, pct=_PCT)
def test_a_protective_stop_never_exceeds_the_live_position(
        attributed, broker, avg_cost, pct):
    """The stop covers min(attributed, broker) and never more.

    Both bounds matter for different reasons: exceeding the BROKER position
    would short the account, and exceeding the ATTRIBUTED quantity would close
    someone else's position — a manual holding in the same instrument that this
    strategy has no claim on.
    """
    plan = protective_stop_plan(attributed, broker, avg_cost, pct)
    if plan is None:
        return
    assert plan.quantity > 0
    assert plan.quantity <= _as_float(broker)
    assert plan.quantity <= _as_float(attributed)


# ---------------------------------------------------------------------------
# Strictly below entry
# ---------------------------------------------------------------------------

@_SETTINGS
@given(attributed=_QTY, broker=_QTY, avg_cost=_PRICE, pct=_PCT)
def test_a_planned_stop_is_always_strictly_below_entry(
        attributed, broker, avg_cost, pct):
    """At or above entry, a STP SELL on a long fires immediately at market."""
    plan = protective_stop_plan(attributed, broker, avg_cost, pct)
    if plan is None:
        return
    assert 0.0 < plan.stop_price < _as_float(avg_cost)


@_SETTINGS
@given(
    qty=st.floats(min_value=1.0, max_value=1e5, allow_nan=False, allow_infinity=False),
    avg_cost=st.floats(min_value=0.001, max_value=1e5, allow_nan=False,
                       allow_infinity=False),
    pct=st.floats(min_value=0.5, max_value=99.0, allow_nan=False, allow_infinity=False),
)
def test_the_stop_is_never_closer_to_entry_than_the_requested_distance(
        qty, avg_cost, pct):
    """Rounding must only ever step AWAY from entry.

    An 8% stop that lands 7.9% away is a stop that fires sooner than the
    operator asked for, on a mechanism deliberately set wide so it never
    competes with the strategy's own exits. Floor guarantees the direction;
    round does not.
    """
    plan = protective_stop_plan(qty, qty, avg_cost, pct)
    assume(plan is not None)
    assert plan.stop_price <= avg_cost * (1.0 - pct / 100.0)


def test_a_five_cent_entry_never_gets_a_stop_at_five_cents():
    """Pinned counterexample (2026-07-26).

    The previous implementation computed round(avg_cost * (1 - pct/100), 2).
    At an entry of $0.05 and the default 8% that is round(0.046, 2) == 0.05 —
    the stop equals the entry price, so the position is sold at market the
    moment the stop is accepted. Every entry below about $0.0625 rounds up into
    that state, and no test reached the region because they all used $100.
    """
    plan = protective_stop_plan(100, 100, 0.05, 8.0)
    assert plan is None or plan.stop_price < 0.05


# ---------------------------------------------------------------------------
# The converse: a healthy position is never left naked
# ---------------------------------------------------------------------------

@_SETTINGS
@given(
    attributed=st.floats(min_value=1.0, max_value=1e5, allow_nan=False,
                         allow_infinity=False),
    broker_extra=st.floats(min_value=0.0, max_value=1e5, allow_nan=False,
                           allow_infinity=False),
    avg_cost=st.floats(min_value=1.0, max_value=1e5, allow_nan=False,
                       allow_infinity=False),
    pct=st.floats(min_value=1.0, max_value=50.0, allow_nan=False,
                  allow_infinity=False),
)
def test_a_normal_position_always_gets_a_stop(
        attributed, broker_extra, avg_cost, pct):
    """Without this, both safety properties above are satisfiable by a function
    that returns None forever — and a naked position is the thing the disaster
    stop exists to prevent. Any position at a sane price gets covered."""
    plan = protective_stop_plan(attributed, attributed + broker_extra, avg_cost, pct)
    assert plan is not None
    assert plan.quantity == attributed


def test_a_disabled_percentage_plans_nothing():
    """MMR_PROTECTIVE_STOP_PCT=0 is the documented off switch; a malformed
    value degrades to off rather than to some default distance."""
    assert protective_stop_plan(100, 100, 50.0, 0) is None
    assert protective_stop_plan(100, 100, 50.0, -1) is None
    assert protective_stop_plan(100, 100, 50.0, 'nonsense') is None


def test_the_off_switch_holds_for_a_fractional_cent_entry():
    """IB reports avgCost to more than two decimals, and at zero percent the
    'stop' is the entry price itself — which the below-entry rule then rejects
    only because it compares equal. At $100.005 it does NOT compare equal: the
    floor lands at $100.00, a cent below, and a disabled stop would be placed.
    The off switch has to be an off switch, not an emergent consequence."""
    assert protective_stop_plan(100, 100, 100.005, 0) is None


def test_an_entry_near_the_float_ceiling_plans_nothing():
    """The price is scaled by 100 to work in cents, and that product can
    overflow to infinity while the price itself is finite. math.floor(inf)
    raises OverflowError — inside the protective-stop path, which is a bare
    `except Exception` away from silently leaving a position naked."""
    assert protective_stop_plan(100, 100, 1e307, 1.0) is None


def test_a_floor_that_lands_above_target_is_stepped_down():
    """Pinned counterexample (2026-07-26), found by the property above.

    Flooring is supposed to guarantee the stop is never nearer to entry than
    asked. It does not, on its own: at an entry of 99999.99999999999 and
    1.00001%, `target * 100` rounds up onto exactly 9899999.0, so the floor is
    a cent CLOSER to entry than the operator requested. The step-down is what
    makes the guarantee hold — same idiom, same reason, as the step-down in
    order_math._floor_shares_for_notional.
    """
    plan = protective_stop_plan(1, 1, 99999.99999999999, 1.00001)
    assert plan is not None
    assert plan.stop_price == 98999.98


def test_a_position_not_yet_visible_at_the_broker_plans_nothing():
    """The fill can lag the open. Planning against a zero broker position would
    mean placing no stop at all or, worse, one sized from attribution alone."""
    assert protective_stop_plan(100, 0, 50.0, 8.0) is None


# ---------------------------------------------------------------------------
# The price increment (the owner's decision 34, 2026-12-13)
# ---------------------------------------------------------------------------
#
# The plan takes the instrument's price increment as a fifth argument. Two
# statements, and they are deliberately lopsided:
#
#   * an increment that is missing, unreadable, or a CENT OR FINER changes
#     nothing at all - the plan is the four-argument plan, which is held here
#     against a transcription of the body as it stood before the argument
#     existed. What a caller knows is the instrument's smallest increment, not
#     the one at the stop's price, and a cent is a multiple of every finer one.
#   * an increment COARSER than a cent moves the price onto that grid, and only
#     ever away from the entry: the largest multiple at or below the target.
#     A cent price there is one the exchange does not have (BUG-111).

from decimal import Decimal  # noqa: E402
from fractions import Fraction  # noqa: E402

from hypothesis import example  # noqa: E402

from trader.trading.order_math import reducible_quantity  # noqa: E402


def _the_plan_before_the_increment_was_an_argument(attributed_qty, broker_qty, avg_cost, stop_pct):
    """``protective_stop_plan`` as it stood before the fifth argument,
    transcribed: the cent grid and its bounded step-down. Returns
    (quantity, stop price) or None."""
    pct = _as_float(stop_pct)
    if pct is None or pct <= 0:
        return None
    cost = _as_float(avg_cost)
    if cost is None or cost <= 0:
        return None
    quantity = reducible_quantity(attributed_qty, broker_qty)
    if quantity <= 0:
        return None
    target = cost * (1.0 - pct / 100.0)
    if not math.isfinite(target) or not math.isfinite(target * 100.0):
        return None
    cents = math.floor(target * 100.0)
    if cents > 0 and cents / 100.0 > target:
        safe, over_target = 0, cents
        while over_target - safe > 1:
            midpoint = (safe + over_target) // 2
            if midpoint / 100.0 > target:
                over_target = midpoint
            else:
                safe = midpoint
        cents = safe
    stop_price = cents / 100.0
    if not (0.0 < stop_price < cost):
        return None
    return (quantity, stop_price)


def _same(plan, before):
    """Equal as plans; each float is compared by its bits."""
    if plan is None or before is None:
        return plan is None and before is None
    return (plan.quantity.hex(), plan.stop_price.hex()) == (float(before[0]).hex(), float(before[1]).hex())


# Every increment the plan ignores: nothing, something that is not a number,
# not finite, zero, negative, and every number at most a cent.
_IGNORED_TICK = st.one_of(
    st.sampled_from([None, 'x', '', float('nan'), float('inf'), float('-inf'), 0, 0.0, -0.0, -1, -0.05, -5.0,
                     0.01, 0.005, 0.001, 0.0001, 1e-300, 5e-324, Decimal('0.01'), '0.01', '0.001', [], {}]),
    st.floats(max_value=0.01, allow_nan=False),
)
# Increments exchanges state that are coarser than a cent, and arbitrary ones.
_REAL_COARSE_TICKS = [0.02, 0.05, 0.1, 0.125, 0.25, 0.5, 1.0, 5.0, 10.0, 0.015625, 0.03125]
_COARSE_TICK = st.one_of(
    st.sampled_from(_REAL_COARSE_TICKS),
    st.floats(min_value=0.0100001, max_value=1e4, allow_nan=False, allow_infinity=False),
)


@_SETTINGS
@given(attributed=_QTY, broker=_QTY, avg_cost=_PRICE, pct=_PCT, tick=_IGNORED_TICK)
@example(attributed=1, broker=1, avg_cost=99999.99999999999, pct=1.00001, tick=0.01)   # the stepped-down floor
@example(attributed=100, broker=100, avg_cost=0.05, pct=8.0, tick=0.001)               # the five-cent entry
@example(attributed=7, broker=7, avg_cost=5.13, pct=8.0, tick=None)
def test_an_increment_of_a_cent_or_finer_or_none_at_all_leaves_the_plan_exactly_as_it_was(
        attributed, broker, avg_cost, pct, tick):
    """State a of the decision: the plan, to the bit, is the one from before
    the increment was an argument - with the argument and without it."""
    before = _the_plan_before_the_increment_was_an_argument(attributed, broker, avg_cost, pct)
    assert _same(protective_stop_plan(attributed, broker, avg_cost, pct), before)
    assert _same(protective_stop_plan(attributed, broker, avg_cost, pct, tick), before)
    assert _same(protective_stop_plan(attributed, broker, avg_cost, pct, tick=tick), before)


def _steps(price, tick):
    """How many increments ``price`` is, when it is the double nearest to a
    whole number of them (taken as the decimal the increment is written as)."""
    step = Fraction(repr(float(tick)))
    steps = round(Fraction(price) / step)
    return steps if steps >= 1 and float(steps * step) == price else None


@_SETTINGS
@given(attributed=_QTY, broker=_QTY, avg_cost=_PRICE, pct=_PCT, tick=_COARSE_TICK)
@example(attributed=7, broker=7, avg_cost=5.13, pct=8.0, tick=0.05)          # 4.7196 -> 4.70, not 4.71
@example(attributed=7, broker=7, avg_cost=5001.25, pct=8.0, tick=0.25)       # 4601.15 -> 4601.00
@example(attributed=7, broker=7, avg_cost=123.40, pct=8.0, tick=0.1)         # 113.528 -> 113.5
@example(attributed=7, broker=7, avg_cost=0.5, pct=40.0, tick=0.1)           # the target is the double BELOW 0.3
@example(attributed=7, broker=7, avg_cost=0.5, pct=1e-20, tick=0.25)         # the target is the entry itself
def test_on_an_increment_coarser_than_a_cent_the_stop_is_the_highest_grid_price_at_or_below_the_target(
        attributed, broker, avg_cost, pct, tick):
    plan = protective_stop_plan(attributed, broker, avg_cost, pct, tick)
    if plan is None:
        return
    cost, target = float(avg_cost), float(avg_cost) * (1.0 - float(pct) / 100.0)
    # Positive, strictly below entry, never nearer the entry than asked for.
    assert 0.0 < plan.stop_price < cost
    assert plan.stop_price <= target
    # On the grid, as the decimal it is: 3 x 0.1 in doubles is 0.30000000000000004.
    steps = _steps(plan.stop_price, tick)
    assert steps is not None, f'{plan.stop_price!r} is not a multiple of {tick!r}'
    if tick in _REAL_COARSE_TICKS:      # a short decimal: the price reads as the multiple it is
        assert Decimal(repr(plan.stop_price)) % Decimal(repr(tick)) == 0
    # ...and the highest such price: the next one up is above the target, or is not below entry.
    above = float((steps + 1) * Fraction(repr(float(tick))))
    assert above > target or above >= cost, f'{above!r} was available at or below {target!r}'
    # Which is to say: within one increment below the target.
    assert plan.stop_price > target - float(tick) * (1 + 1e-9)


@st.composite
def _entries_whose_cent_stop_is_on_a_coarser_grid(draw):
    """(entry, stop distance, increment): the target lies in the cent that
    starts at a multiple of the increment, so the cent price IS that multiple."""
    tick = draw(st.sampled_from(_REAL_COARSE_TICKS))
    on_both = Decimal(repr(tick)) * draw(st.integers(min_value=1, max_value=200_000))
    while on_both % Decimal('0.01'):            # an eighth is on the cent grid at every second step
        on_both *= 2
    percent = draw(st.integers(min_value=1, max_value=60))
    into_the_cent = Decimal(draw(st.integers(min_value=0, max_value=99))) / 10_000
    entry = float((on_both + into_the_cent) / (1 - Decimal(percent) / 100))
    return entry, float(percent), tick


@_SETTINGS
@given(qty=st.floats(min_value=1.0, max_value=1e5), holding=_entries_whose_cent_stop_is_on_a_coarser_grid())
@example(qty=7.0, holding=(5.5, 10.0, 0.05))        # 4.95 on both grids
@example(qty=7.0, holding=(0.5, 40.0, 0.1))         # 0.3 on both grids
@example(qty=7.0, holding=(100.0, 8.0, 1.0))        # 92 on both grids
def test_a_cent_price_that_is_already_on_the_coarser_grid_is_the_price_on_that_grid(qty, holding):
    """What the decision's "no position that gets a stop today loses it" comes
    to for this function: where the cent price is itself a multiple of the
    increment handed in, handing it in changes nothing."""
    avg_cost, pct, tick = holding
    cent = protective_stop_plan(qty, qty, avg_cost, pct)
    assume(cent is not None)
    assume(Decimal(repr(cent.stop_price)) % Decimal(repr(tick)) == 0)
    assert protective_stop_plan(qty, qty, avg_cost, pct, tick) == cent


@_SETTINGS
@given(attributed=_QTY, broker=_QTY, avg_cost=_PRICE, pct=_PCT,
       tick=st.one_of(_IGNORED_TICK, _COARSE_TICK), other=st.one_of(_IGNORED_TICK, _COARSE_TICK))
def test_the_quantity_never_depends_on_the_increment(attributed, broker, avg_cost, pct, tick, other):
    """The never-oversell clamp is one definition, upstream of the price. An
    increment can leave a holding without a plan (no multiple below entry); it
    cannot change how much a plan covers."""
    one = protective_stop_plan(attributed, broker, avg_cost, pct, tick)
    two = protective_stop_plan(attributed, broker, avg_cost, pct, other)
    quantities = {plan.quantity for plan in (one, two) if plan is not None}
    assert len(quantities) <= 1
    for quantity in quantities:
        assert quantity == reducible_quantity(attributed, broker)
        assert quantity <= _as_float(broker) and quantity <= _as_float(attributed)


def test_on_a_coarser_increment_the_stop_only_ever_moves_away_from_the_entry():
    """Pinned (BUG-111): the three instruments of the register, and the price
    a stop is planned at for each. Rounding to the NEAREST increment would
    give 4.70, 4601.25 and 113.5 - the second above the 4601.15 asked for."""
    assert protective_stop_plan(7, 7, 5.13, 8.0, 0.05).stop_price == 4.7
    assert protective_stop_plan(7, 7, 5001.25, 8.0, 0.25).stop_price == 4601.0
    assert protective_stop_plan(7, 7, 123.40, 8.0, 0.1).stop_price == 113.5
    # The same three on the cent grid, as they were and are.
    assert [protective_stop_plan(7, 7, cost, 8.0).stop_price for cost in (5.13, 5001.25, 123.40)] \
        == [4.71, 4601.15, 113.52]


def test_a_grid_price_is_the_decimal_not_the_product_of_two_doubles():
    """3 x 0.1 computed in doubles is 0.30000000000000004: off the grid, and
    above a target of 0.3. The plan's price is the double nearest to the
    decimal three tenths."""
    plan = protective_stop_plan(7, 7, 0.5, 40.0, 0.1)
    assert plan.stop_price == 0.3 and plan.stop_price != 3 * 0.1
    assert protective_stop_plan(7, 7, 0.75, 20.0, 0.1).stop_price == 0.6 != 6 * 0.1


def test_an_entry_at_or_under_one_increment_plans_nothing():
    """No positive multiple of the increment is strictly below the entry: no
    plan, as when no cent price is. The cent grid still has one - which an
    exchange that ticks in 0.25 rejects."""
    assert protective_stop_plan(7, 7, 0.25, 8.0, 0.25) is None
    assert protective_stop_plan(7, 7, 0.30, 20.0, 0.25) is None          # target 0.24: under one increment
    assert protective_stop_plan(7, 7, 0.30, 8.0, 0.25).stop_price == 0.25
    assert protective_stop_plan(7, 7, 0.30, 20.0).stop_price == 0.24
    assert protective_stop_plan(7, 7, 100.0, 100.0, 0.25) is None        # and the off-the-scale distance
    assert protective_stop_plan(7, 7, 1e308, 1e300, 0.25) is None        # a target that is not a number
