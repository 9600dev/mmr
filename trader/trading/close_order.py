"""Which order closes a position - or none.

`close` sends ONE market order: on the side that reduces the position, for no
more than is held. Both facts come from the position's size, and the code that
read them was two comparisons written inline in ``MMR.close_position`` and
again in the CLI handler:

    close_qty = abs(quantity) if quantity is not None else abs(pos_size)
    if close_qty > abs(pos_size): close_qty = abs(pos_size)
    action = 'SELL' if pos_size > 0 else 'BUY'

guarded only by ``pos_size == 0``. For a size that is NaN - what the server
reports for a position IB has listed and not yet sized, served from its cache -
neither comparison is the test it looks like: NaN is not above zero, so the
side is BUY; nothing is above NaN, so the clamp lets every quantity through.
`mmr close AMD --quantity 5` on such a row sent BUY 5, and the server placed it
as an opening order beside the long (BUG-24). ``order_math.reducible_quantity``
exists for the same reason: an inline ``min(attributed, broker)`` is not the
clamp it looks like.

The rule, once:

* a size that is not a finite, non-zero number states no side and no bound:
  nothing is planned, and the caller sends nothing;
* otherwise the order is today's, to the digit: SELL a long, BUY a short, for
  what is held, or for the size asked when that is not more. An asked size
  with a minus sign is that size; an infinite one is the whole position.

What a request for zero or for NaN shares means is NOT decided here. Both are
passed on as they were (an order for 0, an order for NaN, on the position's
own side) and the server refuses them before the broker sees them; that is
pinned as it stands in tests/test_cli_buy_sell_dispatch.py
(``TestARequestedSizeThatIsNoSize``) and is the owner's to change. A request
that is not a number at all (a word, a mapping) raised TypeError where it was
read; it is a refusal now.

``may_close_from_positions_report`` and ``unreadable_size_refusal`` are what a
caller does when the size it holds is unreadable and it has asked the positions
read instead: the ONE order that may still go out is the BUY that was already
sent in that state - a stated quantity against a reported short, now clamped to
it. A SELL, or a whole-position close, built from the positions read alone
would be an order MMR does not send today and would displace a stop that stays
working today: that is a decision, not a repair.

No ``deal.has`` / ``deal.pure``: these run inside the SDK, which the strategy
service calls from its executor thread while other threads log.
"""
import math

from typing import NamedTuple, Optional

import deal


class CloseOrder(NamedTuple):
    action: str         # 'SELL' or 'BUY'; '' when nothing is planned
    quantity: float     # 0.0 when nothing is planned
    refusal: str        # why nothing is planned; '' when an order is


def finite_size(value) -> Optional[float]:
    """``value`` as a finite float, or None: not a number, NaN, an infinity.

    A word is not a number even when ``float()`` could parse it ('5'): a size
    arrives as a number from a frame or from a caller, never as text.
    """
    if isinstance(value, (str, bytes, bytearray)):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return number if math.isfinite(number) else None


def _states_a_side(position) -> bool:
    size = finite_size(position)
    return size is not None and size != 0


def _readable_request(requested) -> bool:
    """``requested`` has a magnitude that can be compared with a size: any
    number, NaN and the infinities included (they are passed on or clamped, as
    they always were). A word, a list, a mapping have none."""
    try:
        abs(requested) > 0.0
    except (TypeError, ValueError, ArithmeticError):
        return False
    return True


def _planned(position, requested) -> bool:
    return _states_a_side(position) and (requested is None or _readable_request(requested))


def _quantity_is_the_rule(position, requested, quantity) -> bool:
    held = abs(position)
    if requested is None:
        return quantity == held
    asked = abs(requested)
    if asked != asked:                          # NaN is passed on as NaN
        return quantity != quantity
    return quantity == min(asked, held)


@deal.safe
@deal.ensure(
    lambda position, requested, result: bool(result.refusal) == (not _planned(position, requested)),
    message='a close is planned exactly when the position states a side and the request can be read')
@deal.ensure(
    lambda position, requested, result: (
        (result.action == '' and result.quantity == 0.0) if result.refusal
        else result.action == ('SELL' if position > 0 else 'BUY')),
    message='a close is on the side that reduces the position, and a refusal names no side')
@deal.ensure(
    lambda position, requested, result: bool(result.refusal) or not result.quantity > abs(position),
    message='a close is never for more than is held')
@deal.ensure(
    lambda position, requested, result: (
        bool(result.refusal) or _quantity_is_the_rule(position, requested, result.quantity)),
    message='a close is for what is held, or for the size asked when that is not more')
def close_order(position: float, requested: Optional[float] = None) -> CloseOrder:
    """The market order that closes ``position`` (signed), or the part of it
    ``requested`` asks for. ``refusal`` is non-empty when no order is planned.
    """
    if not _states_a_side(position):
        return CloseOrder('', 0.0, f'the position size is not a finite, non-zero number ({position!r})')
    action = 'SELL' if position > 0 else 'BUY'
    held = abs(position)
    if requested is None:
        return CloseOrder(action, held, '')
    if not _readable_request(requested):
        return CloseOrder('', 0.0, f'the quantity asked for is not a number ({requested!r})')
    asked = abs(requested)
    # Closing more than is held would flip the position into the opposite one
    # at market instead of flattening it.
    if asked > held:
        asked = held
    return CloseOrder(action, asked, '')


def may_close_from_positions_report(reported, requested) -> bool:
    """Whether a close whose own size is unreadable may be planned from the
    size the positions read REPORTED: only a stated quantity against a short.

    That is the order such a close already sent (NaN reads as short: BUY the
    quantity asked), kept where the positions read confirms it reduces. Every
    other case - no quantity asked, a reported long, a flat one, no readable
    report - plans nothing.
    """
    size = finite_size(reported)
    return requested is not None and size is not None and size < 0


def unreadable_size_refusal(symbol, held, reported, requested, reported_as: str = '') -> str:
    """What a close says when the size it holds (``held``) is unreadable and
    the positions read answered ``reported`` (None: it stated no finite size;
    ``reported_as`` says why, when the caller knows). '' when the close may go
    out from the positions read (``may_close_from_positions_report``).
    """
    if may_close_from_positions_report(reported, requested):
        return ''
    size = finite_size(reported)
    if size is None:
        second = reported_as or 'the positions report states no finite size for it'
    else:
        second = f'the positions report says {size:g}'
    message = (f'close {symbol}: the position size could not be read - the portfolio summary says '
               f'{held!r}; {second}. Nothing was sent.')
    if size is not None and size > 0:
        message += (f' The positions report shows a long: to sell part of it use '
                    f'`mmr sell {symbol} --quantity N --market`.')
    elif size is not None and size < 0:
        message += (f' The positions report shows a short: a close for a stated quantity can be sent '
                    f'(`mmr close {symbol} --quantity N`).')
    return message
