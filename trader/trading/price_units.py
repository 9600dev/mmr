"""In what unit an instrument is quoted, and what that makes one unit of it worth.

THE HARM (Cluster L of ``docs/AUDIT_ROADMAP.md``)
    IB quotes some instruments in a fraction of their currency, and takes limits, stops and
    fills in it too: shares of London, Johannesburg and Tel Aviv in pence, cents and agorot,
    and futures on grain, livestock and softs in cents. ``price x multiplier`` is then 100
    times what the thing costs. An ``--amount`` bought 100 times too few, and the risk gate
    refused an opening above a thousandth of the account as too concentrated.

WHO KNOWS
    IB, per CONTRACT: the field ``priceMagnifier`` of its details. The currency does not say
    it (measured 2026-12-23: 100 for VOD and 1 for VUSA, both in London and in GBP; 100 for
    ZC and 1 for CL, both futures in USD). ``may_be_magnified`` names the instruments that
    are worth a question, and decides nothing.

THE RULE
    ``money_multiplier(multiplier, magnifier)`` is ``multiplier / magnifier``. A magnifier
    that is not stated, or is none of the powers of ten IB uses, changes nothing: the value
    is then too HIGH by the magnifier, so an amount buys too few and a gate refuses. It is
    never lowered on a guess.

``checked_money_multiplier`` is the same function with its contract. CrossHair and the tests
ask it; the order path runs the plain one, so no order can be stopped by the check.
"""

import math
from typing import Any, Optional

import deal

#: The magnifiers that are believed. IB states 1 and 100.
MAGNIFIERS = (1, 10, 100, 1000)

#: The currencies whose home market is quoted in hundredths.
QUOTED_IN_HUNDREDTHS = frozenset({'GBP', 'ZAR', 'ILS'})


def usable_magnifier(stated: Any) -> Optional[int]:
    """``stated`` as one of ``MAGNIFIERS``, or None: nothing usable is stated."""
    if isinstance(stated, bool):
        return None
    try:
        value = float(stated)
    except (TypeError, ValueError, OverflowError):
        return None
    return next((magnifier for magnifier in MAGNIFIERS if value == magnifier), None)


def may_be_magnified(sec_type: Any, currency: Any) -> bool:
    """Is it worth asking IB in what unit this instrument is quoted? Any future (corn is in
    cents and oil in dollars), and anything in a currency with a home market in hundredths -
    but a currency pair, which is quoted in whole ones."""
    kind = str(sec_type or '').strip().upper()
    return kind in ('FUT', 'FOP') or (
        kind != 'CASH' and str(currency or '').strip().upper() in QUOTED_IN_HUNDREDTHS)


def money_multiplier(multiplier: float, magnifier: Optional[int]) -> float:
    """What a price of 1 in the unit of the quote makes one unit of the instrument worth, in
    its currency. ``multiplier`` unchanged when the magnifier is not one that is believed, and
    when there is nothing to divide (NaN: the size of the contract is not known)."""
    if magnifier is None or magnifier not in MAGNIFIERS:
        return multiplier
    value = multiplier / magnifier
    return value if value > 0 else multiplier


def _is_what_the_rule_says(multiplier: float, magnifier: Optional[int], result: float) -> bool:
    """Written out from the rule, not taken from the function: no usable magnifier or no
    multiplier above zero changes nothing; else the result is above zero, no more than the
    multiplier, and the multiplier over the magnifier unless that is too small for a float."""
    if math.isnan(multiplier):
        return math.isnan(result)
    if magnifier not in (1, 10, 100, 1000) or not multiplier > 0:
        return result == multiplier
    exact = multiplier / magnifier
    return 0 < result <= multiplier and (result == exact or exact == 0)


@deal.safe
@deal.ensure(lambda multiplier, magnifier, result: _is_what_the_rule_says(multiplier, magnifier, result),
             message='the multiplier over a magnifier IB stated, else the multiplier')
def checked_money_multiplier(multiplier: float, magnifier: Optional[int]) -> float:
    """``money_multiplier`` with its contract (see the module)."""
    return money_multiplier(multiplier, magnifier)
