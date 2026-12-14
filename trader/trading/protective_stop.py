"""Pure protective-stop plan — size and price for the broker-side disaster stop.

WHY THIS MODULE EXISTS
    Every attributed auto-executed open gets a GTC STP SELL some percentage
    below entry. It is not trade management — the strategy's own exits fire long
    before it. It exists because it is the ONLY protection that survives a dead
    feed or a dead strategy_service while a position is held: the stale-bar gate
    guards opens, nothing else guards a position already on the book.

    So the arithmetic that sizes and prices it is load-bearing in exactly the
    situation where nothing else is watching, and it lived inline in
    ``AutoExecutor._ensure_protective`` between two SDK calls — unreachable by
    contracts, by CrossHair, and by any test that did not stand up a fake broker.
    Every existing test used a $100 entry and a healthy position, so the whole
    degenerate region was unexplored.

TWO THINGS IT MUST NEVER DO
    * OVERSELL. The stop covers ``min(attributed, broker)`` — never more than
      the position actually at the broker, and never more than this strategy is
      attributed. Exit-class orders are exempt from every gate by design, so a
      too-large protective SELL would be placed without argument and, if it
      fired, would open a SHORT out of a protective mechanism.
    * SIT AT OR ABOVE ENTRY. A stop that is not strictly below the entry price
      is not protection, it is an immediate market exit — and the code this
      replaces could produce one. ``round(avg_cost * 0.92, 2)`` at an entry of
      $0.05 returns $0.05: the stop equals the entry and fires at once. Any
      entry under about 6 cents rounds UP into that state at the default 8%.
      Pinned in tests/invariants/test_protective_stop.py.

    Hence: floor rather than round (never step TOWARD entry), and refuse
    outright when no representable price is strictly below entry. Refusing is
    honest — the caller retries on the next bar and logs — whereas placing a
    stop at entry silently converts the disaster stop into the disaster.

THE PRICE GRID (the owner's decision 34, 2026-12-13)
    The stop is priced on a one-cent grid unless the caller hands in the
    instrument's price increment and that increment is coarser than a cent (an
    index future in 0.25, a Hong Kong stock in 0.1). Then the price is the
    largest multiple of the increment at or below the target and strictly
    below entry. A cent price is one such an exchange may not have: IB then
    rejects the stop, and the holding has none (BUG-111). An increment that is
    missing, unreadable, or a cent or finer leaves the cent grid exactly as it
    was - what a caller knows is the instrument's SMALLEST increment, not the
    one at the stop's price, and a cent is a multiple of every finer tick.
"""

import math

from typing import NamedTuple, Optional, Tuple

import deal

from trader.trading.order_math import reducible_quantity


class ProtectiveStop(NamedTuple):
    quantity: float
    stop_price: float


def _as_float(x) -> Optional[float]:
    """Coerce to a finite float, or None. Everything here arrives from a
    broker DataFrame or an env var, so 'not a number' is a real input."""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _coarse_step(tick) -> Optional[Tuple[int, int]]:
    """The price increment as an exact decimal, when it is coarser than a cent:
    (numerator, denominator) in whole numbers.

    None for everything else - missing, unreadable, not finite, zero, negative,
    a cent or finer - and None means the cent grid, exactly as before the
    increment was an argument. The decimal is the one the number is written
    as (one tenth, not the double nearest to it): the grid an exchange states.
    """
    value = _as_float(tick)
    if value is None or not value > 0.01:
        return None
    mantissa, _, exponent = repr(value).partition('e')      # '0.05', '2.5e+16'
    whole, _, fraction = mantissa.partition('.')
    written = int(whole + fraction)
    power = (int(exponent) if exponent else 0) - len(fraction)
    return (written * 10 ** power, 1) if power >= 0 else (written, 10 ** -power)


def _nearest_double(numerator: int, denominator: int) -> float:
    """The double nearest to a ratio of whole numbers (their true division
    rounds once, correctly)."""
    try:
        return numerator / denominator
    except OverflowError:
        return math.inf


def _stop_ceiling(avg_cost, stop_pct) -> Optional[float]:
    """The highest double a stop may be: at or below the target and strictly
    below entry. None when the inputs give none above zero."""
    cost, pct = _as_float(avg_cost), _as_float(stop_pct)
    if cost is None or pct is None or cost <= 0 or pct <= 0:
        return None
    target = cost * (1.0 - pct / 100.0)
    if not math.isfinite(target):
        return None
    ceiling = min(target, math.nextafter(cost, 0.0))
    return ceiling if ceiling > 0 else None


def _price_on_step(ceiling: float, step: Tuple[int, int]) -> Optional[float]:
    """The largest multiple of ``step`` whose nearest double is at or below
    ``ceiling``, as that double; None when no positive multiple is.

    Multiples are taken exactly, in whole numbers, and only the result is a
    double: 3 x 0.1 in doubles is 0.30000000000000004, a price no grid has. A
    multiple just above the ceiling still counts when its nearest double IS
    the ceiling (a target of 0.3 is the double below three tenths, and 0.3 is
    on the grid).
    """
    top, bottom = ceiling.as_integer_ratio()
    numerator, denominator = step
    steps = (top * denominator) // (bottom * numerator)
    if _nearest_double((steps + 1) * numerator, denominator) <= ceiling:
        steps += 1
    if steps < 1:
        return None
    return _nearest_double(steps * numerator, denominator)


def _within_one_step_of_the_ceiling(result, avg_cost, stop_pct, tick) -> bool:
    """A price on a coarse grid is not more than one increment below the
    highest price a stop may have (the contract's statement of 'the largest')."""
    step = _coarse_step(tick)
    if result is None or step is None:
        return True
    ceiling = _stop_ceiling(avg_cost, stop_pct)
    if ceiling is None:
        return False
    top, bottom = ceiling.as_integer_ratio()
    numerator, denominator = step
    return result.stop_price >= _nearest_double(top * denominator - numerator * bottom, bottom * denominator)


def _at_or_below_the_target(result, avg_cost, stop_pct) -> bool:
    if result is None:
        return True
    cost, pct = _as_float(avg_cost), _as_float(stop_pct)
    return cost is not None and pct is not None and result.stop_price <= cost * (1.0 - pct / 100.0)


@deal.safe
@deal.ensure(
    lambda _: _.result is None or _.result.quantity > 0,
    message='planned a protective stop for a non-positive quantity')
@deal.ensure(
    lambda _: (_.result is None
               or (_as_float(_.broker_qty) is not None
                   and _.result.quantity <= _as_float(_.broker_qty))),
    message='protective stop would OVERSELL the live broker position')
@deal.ensure(
    lambda _: (_.result is None
               or (_as_float(_.attributed_qty) is not None
                   and _.result.quantity <= _as_float(_.attributed_qty))),
    message='protective stop exceeds the quantity attributed to this strategy')
@deal.ensure(
    lambda _: (_.result is None
               or (_as_float(_.avg_cost) is not None
                   and 0.0 < _.result.stop_price < _as_float(_.avg_cost))),
    message='protective stop is not strictly below entry — that is an '
            'immediate market exit, not protection')
@deal.ensure(
    lambda _: _at_or_below_the_target(_.result, _.avg_cost, _.stop_pct),
    message='protective stop is nearer the entry than the distance asked for')
@deal.ensure(
    lambda _: _within_one_step_of_the_ceiling(_.result, _.avg_cost, _.stop_pct, _.tick),
    message='protective stop is more than one price increment below the '
            'highest price it may have')
def protective_stop_plan(
    attributed_qty: float,
    broker_qty: float,
    avg_cost: float,
    stop_pct: float,
    tick: Optional[float] = None,
) -> Optional[ProtectiveStop]:
    """Size and price the disaster stop, or None if one must not be placed.

    None means "do not place, try again later" for every reason: the feature is
    disabled (``stop_pct <= 0``), an input was unreadable, the position is not
    visible at the broker yet, or no price strictly below entry is expressible.
    The caller self-heals on the next bar, so None is never terminal.

    ``tick`` is the instrument's price increment. Coarser than a cent, the
    price is the largest multiple of it at or below the target and strictly
    below entry (None when no positive multiple is). Anything else - None,
    unreadable, not finite, a cent or finer - is the cent grid. The quantity
    never depends on it.
    """
    pct = _as_float(stop_pct)
    if pct is None or pct <= 0:
        return None                      # disabled, or malformed → disabled

    cost = _as_float(avg_cost)
    if cost is None or cost <= 0:
        return None                      # no entry price to measure down from

    # One definition of the never-oversell clamp, shared with the close path.
    quantity = reducible_quantity(attributed_qty, broker_qty)
    if quantity <= 0:
        return None                      # nothing (or nothing of ours) to cover

    step = _coarse_step(tick)
    if step is not None:
        ceiling = _stop_ceiling(cost, pct)
        stop_price = None if ceiling is None else _price_on_step(ceiling, step)
        if stop_price is None:
            return None                  # no multiple of the increment below entry
        return ProtectiveStop(quantity=quantity, stop_price=stop_price)

    target = cost * (1.0 - pct / 100.0)
    if not math.isfinite(target) or not math.isfinite(target * 100.0):
        return None
    # FLOOR, not round: stepping toward entry is the one direction that can
    # destroy the stop's meaning, and rounding does exactly that at low prices.
    cents = math.floor(target * 100.0)
    # Scaling and division can round the integer floor ABOVE target. At
    # large finite prices, decrementing one cent at a time can take billions
    # of iterations before the represented price changes. Preserve the fast
    # path and otherwise find the last safe cent count with a bounded search.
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
        return None                      # no representable stop below entry

    return ProtectiveStop(quantity=quantity, stop_price=stop_price)
