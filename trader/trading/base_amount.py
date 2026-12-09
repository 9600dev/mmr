"""Pure conversion of a base-currency amount into what it buys.

WHY THIS MODULE EXISTS
    ``mmr buy X --amount N`` names an amount in the ACCOUNT's base currency.
    The live account is CAD-based and trades USD and AUD names, so every such
    order crosses a currency: the amount is divided by the base-per-instrument
    FX rate, then by price x multiplier, and floored to whole shares.

    The division by the rate was three inline lines of
    ``Trader._place_order_simple`` that no test executed, and a second copy in
    the RPC layer that ran only at a rate of 1.0. Multiplying instead of
    dividing, skipping the conversion, and reading a missing rate as 1 all
    left the suite green. At 1 USD = 1.40 CAD:

        1,420 CAD on a USD stock offered at 10.10
            divided by the rate:   1,014.29 USD  ->  100 shares      (right)
            multiplied:            1,988.00 USD  ->  196 shares
            not converted:         1,420.00 USD  ->  140 shares

TWO FUNCTIONS
    ``local_amount`` is the step that was inline, and is what
    ``_place_order_simple`` calls: amount / rate, or ``None`` when there is no
    usable rate (the caller refuses the order; a missing rate is never a rate
    of one).

    ``shares_for_base_amount`` is the whole conversion stated in one place:
    ``local_amount`` followed by the kernel's floor-and-refuse share count
    (``order_math.whole_shares_for_notional``). Production reaches the same
    composition in two steps - ``local_amount`` here, the share count in
    ``TradeExecutioner.helper_create_order`` - and nothing in production calls
    this function yet: tests/test_money_kernel.py sends amount-sized orders
    down the real direct path and checks that what reaches the broker is what
    this function returns. The RPC layer's own copy of the first step
    (``trader_service_api.place_order_simple``) is to adopt ``local_amount``.

Contracts are postconditions only. ``deal.has()`` / ``deal.pure`` are
deliberately absent: at runtime they replace ``sys.stdout``, ``sys.stderr``
and ``socket.socket`` process-wide for the duration of the call, and
``local_amount`` runs on the order path of a multi-threaded service.
"""

import math

from typing import Optional

import deal

from trader.trading.order_math import whole_shares_for_notional

NO_RATE = 'Cannot size base-currency amount: FX rate unavailable'


def _converted_in_the_right_direction(
    amount_base: float, base_per_local: Optional[float], result: Optional[float],
) -> bool:
    """Contract clause: a unit of a currency worth MORE than the base
    (rate >= 1) is bought with fewer units than the amount, never more; a
    currency worth less (rate <= 1), with more, never fewer.

    The comparison is with the amount AS A DOUBLE, because that is the number
    the division used: Python converts an integer amount to a double before
    dividing it by a float, and rounds the quotient of two integers the same
    way. Between doubles both directions hold exactly - rounding to nearest
    never carries a quotient across the amount it was divided from. Against
    the INTEGER they do not: an integer no double represents (above 2**53) at
    a rate of exactly 1 comes back as the nearest double, which can be below
    it, and Python compares an int with a float exactly, so that reads as
    "fewer". The inline code this replaced returned that double, and so does
    this function; a clause that called it a violation was a new exception on
    the order path (found in review, 2026-12-10).

    Silent where it has nothing true to say: a negative or non-finite amount
    (the share count refuses those), an amount or a rate that is neither an
    int nor a float (decimal arithmetic rounds by its own rules, and text does
    not divide at all), and no result."""
    try:
        if result is None or base_per_local is None:
            return True
        if not (isinstance(amount_base, (int, float)) and isinstance(base_per_local, (int, float))):
            return True
        amount = float(amount_base)
        if not (math.isfinite(amount) and amount >= 0 and math.isfinite(base_per_local)):
            return True
        if base_per_local >= 1 and not result <= amount:
            return False
        if base_per_local <= 1 and not result >= amount:
            return False
        return True
    except (TypeError, ValueError, OverflowError):
        return True


@deal.ensure(
    lambda _: (_.result is None) == (_.base_per_local is None or _.base_per_local <= 0),
    message='no usable rate must size nothing - and a usable rate must size something')
@deal.ensure(
    lambda _: _converted_in_the_right_direction(_.amount_base, _.base_per_local, _.result),
    message='the amount was converted in the wrong direction (multiplied by the rate)')
def local_amount(amount_base: float, base_per_local: Optional[float]) -> Optional[float]:
    """``amount_base`` (the account's base currency) in the instrument's
    currency, or ``None`` when there is no usable rate.

    ``base_per_local`` is how many base units one unit of the instrument's
    currency is worth (1.40 for USD in a CAD account; ``None`` when the
    account reports no rate). ``None`` or a rate that is not above zero sizes
    nothing: a missing rate is not a rate of one.

    The result is the plain quotient, as it was inline: an amount sent as an
    integer is divided as the double nearest to it (the RPC accepts integers;
    one above 2**53 is not that double).
    """
    if base_per_local is None or base_per_local <= 0:
        return None
    return amount_base / base_per_local


@deal.raises(ValueError)
@deal.ensure(
    lambda _: (_.result >= 1
               and _.result * _.price_local * _.multiplier
               <= _.amount_base / _.base_per_local),
    message='the shares cost more, in the instrument\'s currency, than the converted amount')
def shares_for_base_amount(
    amount_base: float, price_local: float, base_per_local: Optional[float],
    multiplier: float = 1.0,
) -> int:
    """Whole shares (or contracts) a base-currency amount buys at
    ``price_local`` in the instrument's currency.

    Postcondition: at least one share, and their cost in the instrument's
    currency never exceeds the amount converted at the account's rate.

    Raises ``ValueError`` when there is no usable rate, when any number is not
    a finite value above zero, or when the amount does not cover one whole
    share: it never rounds up to one.
    """
    local = local_amount(amount_base, base_per_local)
    if local is None:
        raise ValueError(NO_RATE)
    return whole_shares_for_notional(local, price_local, multiplier)
