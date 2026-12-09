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

from typing import Optional

import deal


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
