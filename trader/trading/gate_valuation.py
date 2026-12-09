"""Pure valuation rules for the gates: what an opening order is worth.

WHY THIS MODULE EXISTS
    The concentration check compares ``value / NetLiquidation`` with a cap and
    the approver tier compares a notional with a threshold. Neither is any
    better than the number it is handed, and those numbers were assembled
    inline in ``trading_runtime.py``, between broker reads, outside every
    verification layer. Every test of them used a stock at one price with a
    multiplier of 1 in a USD account, so the arithmetic could be wrong in any
    direction that a unit hides - a short valued as if it were a long, an
    unreadable position read as flat - and the suite stayed green.

    The rules are extracted here unchanged: same expressions, same order, so
    the callers behave exactly as before. What changes is that each is now a
    pure function with a ``deal`` contract, checked symbolically by CrossHair
    and measured by mutation testing.

WHAT STAYS WITH THE CALLER
    Everything that is I/O or broker state: the snapshot, the position read,
    the working-order book, and the currency conversion
    (``Trader.convert_notional`` reads the account's FX rows; its "no rate is
    not a rate of one" rule is its own). These functions take the numbers.

Contracts are postconditions only. ``deal.has()`` / ``deal.pure`` are
deliberately absent: at runtime they replace ``sys.stdout``, ``sys.stderr``
and ``socket.socket`` process-wide for the duration of the call, and these
run on the order path of a multi-threaded service. Without ``deal.safe`` an
argument that is not a number also raises the same ``TypeError`` the inline
arithmetic raised, rather than a contract error.
"""

import math

from typing import Any, Optional, Tuple

import deal

from trader.trading.order_math import order_notional


def _usable_price(value: Any) -> Optional[float]:
    """``value`` as a price - a finite number strictly above zero - or None.

    Everything that is not one is "no price": ``None`` (ib_async 3's unset),
    NaN (MMR's unset ticker field), IB's ``-1`` / ``0`` for "no quote",
    infinity, text.
    """
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    return price if math.isfinite(price) and price > 0 else None


# ---------------------------------------------------------------------------
# The approver tier's notional
# ---------------------------------------------------------------------------

def _marketable_side(bid: Any, ask: Any, action: str) -> Any:
    """What the order trades against: a BUY pays the ask, anything else
    receives the bid."""
    return ask if str(action).strip().upper() == 'BUY' else bid


def _tier_used_a_live_price(
    bid: Any, ask: Any, last: Any, close: Any, action: str, result: Tuple[float, bool],
) -> bool:
    """Contract clause: an evaluable tier notional rests on a live price."""
    if not result[1]:
        return True
    return any(_usable_price(candidate) is not None
               for candidate in (_marketable_side(bid, ask, action), last, close))


def _tier_not_below_the_market(
    bid: Any, ask: Any, action: str, quantity: float, multiplier: float, anchor: str,
    result: Tuple[float, bool],
) -> bool:
    """Contract clause: at the default anchor, an evaluable notional is never
    below quantity x the live marketable price x the multiplier - a client
    limit can push it up and never down. Silent when that side has no price
    (the last trade or the close stands in) and for the ``last`` anchor."""
    try:
        if not result[1] or anchor == 'last':
            return True
        side = _usable_price(_marketable_side(bid, ask, action))
        if side is None:
            return True
        return result[0] >= abs(float(quantity)) * side * float(multiplier)
    except (TypeError, ValueError, OverflowError):
        return True


@deal.ensure(
    lambda _: _.result[0] >= 0.0 and (_.result[1] or _.result[0] == 0.0),
    message='a tier notional is never negative, and a non-evaluable one is 0.0, never a guess')
@deal.ensure(
    lambda _: _tier_used_a_live_price(_.bid, _.ask, _.last, _.close, _.action, _.result),
    message='the tier valued an order with no live price: a bare client limit was trusted')
@deal.ensure(
    lambda _: _tier_not_below_the_market(
        _.bid, _.ask, _.action, _.quantity, _.multiplier, _.anchor, _.result),
    message='the tier valued an order below the live marketable price')
def tier_valuation(
    bid: Optional[float], ask: Optional[float], last: Optional[float], close: Optional[float],
    action: str, order_type: str, limit_price: Optional[float],
    quantity: float, multiplier: float,
    anchor: str = 'marketable', limit_pushes_up: bool = True,
) -> Tuple[float, bool]:
    """The NON-FORGEABLE notional of an order, in the instrument's currency,
    as ``(notional, evaluable)``.

    The price is anchored on the LIVE quote: the marketable side (ask for a
    BUY, bid for a SELL), then the last trade, then the close - the first that
    is a price. A client limit is considered only for a non-MARKET order and
    only when it is a price; the valuation is ``max(live, limit)``, so a
    proposer can push it UP and never DOWN. With no live price the notional is
    NOT evaluable (``(0.0, False)``) whatever limit came with the order: a
    bare client limit is never trusted.

    ``anchor='last'`` tries the last trade before the marketable side, and
    ``limit_pushes_up=False`` ignores the client limit. That is how
    ``sdk.approve`` sizes an amount-budgeted proposal, so the budget match
    re-derives the same figure instead of a systematically higher one.

    The arithmetic is ``order_notional``: a quantity that is not a positive
    number, or a multiplier that is not one (a derivative whose multiplier is
    unknown arrives as NaN), is not evaluable either.
    """
    marketable = _marketable_side(bid, ask, action)
    candidates = (last, marketable) if anchor == 'last' else (marketable, last)
    snapshot_price: Optional[float] = None
    for candidate in (*candidates, close):
        snapshot_price = _usable_price(candidate)
        if snapshot_price is not None:
            break

    limit_val: Optional[float] = None
    if limit_pushes_up and str(order_type).strip().upper() != 'MARKET':
        limit_val = _usable_price(limit_price)

    if snapshot_price is None:
        # NOT evaluable - never trust a bare client limit downward.
        return (0.0, False)
    price = max(snapshot_price, limit_val) if limit_val is not None else snapshot_price
    notional, evaluable = order_notional((price,), quantity, multiplier)
    return (notional, evaluable)


# ---------------------------------------------------------------------------
# The exposure an opening order leaves
# ---------------------------------------------------------------------------

def exposure_readable(held: Optional[float], quantity: float) -> bool:
    """Can the exposure an order leaves be computed at all?

    Not when the position could not be read (``None``), is not a number, or
    the order has no positive size. The caller asks this BEFORE it reads the
    working-order book, so an unreadable position is reported as such and the
    book is not consulted for a number that cannot be produced anyway.
    """
    return not (held is None or not math.isfinite(held) or quantity <= 0)


def _never_below_the_order_itself(
    held: Optional[float], action: str, quantity: float, pending: float,
    order_value: float, result: float,
) -> bool:
    """Contract clause: an order that ADDS to the position is never judged on
    fewer shares than its own. Silent about inputs it cannot express."""
    try:
        if held is None or not exposure_readable(held, quantity):
            return True
        if not all(math.isfinite(x) for x in (quantity, pending, order_value)):
            return True
        if pending < 0 or order_value < 0:
            return True
        buying = str(action).upper() == 'BUY'
        if not ((buying and held >= 0) or (not buying and held <= 0)):
            return True                     # the order reduces: no claim
        # NaN (an infinite share count times a zero price) is not a pass: the
        # gate refuses a non-finite exposure.
        return math.isnan(result) or result >= quantity * (order_value / quantity)
    except (TypeError, ValueError, OverflowError, ZeroDivisionError):
        return True


@deal.ensure(
    lambda _: exposure_readable(_.held, _.quantity) or math.isnan(_.result),
    message='an unreadable position or a non-positive order size must give NaN, '
            'never a number the gate could pass')
@deal.ensure(
    lambda _: _never_below_the_order_itself(
        _.held, _.action, _.quantity, _.pending, _.order_value, _.result),
    message='an order that adds to the position was judged on fewer shares than its own')
def aggregate_exposure(
    held: Optional[float], action: str, quantity: float, pending: float, order_value: float,
) -> float:
    """The value of the position an opening order LEAVES, for the cap.

    ``held`` is the signed position already at the broker (``None`` =
    unreadable), ``pending`` the same-side opening quantity already working,
    ``order_value`` the value of this order's ``quantity`` shares. The result
    is ``|held +/- (quantity + pending)|`` shares at this order's per-share
    value: a BUY adds, anything else subtracts.

    NaN - which the gate refuses as unevaluable - when the position is
    unreadable or not a number, or the order has no positive size. Unreadable
    is not flat: read as zero, an add to a full position would be judged on
    the add alone.
    """
    if held is None or not exposure_readable(held, quantity):
        return float('nan')
    sign = 1 if str(action).upper() == 'BUY' else -1
    return abs(held + sign * (quantity + pending)) * (order_value / quantity)
