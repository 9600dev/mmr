"""What an OPENING order is worth in the account's currency when the account states no rate for the order's.

THE GAP
    IB states an exchange rate only for a currency the account holds. The first share in a new
    one (Toyota, on an account with no yen) had no value in the account's currency, so the risk
    gate refused it: "no price available to value the position", beside a live quote.

THE OWNER'S DECISION (2026-12-25)
    Such an opening is valued at IB's last price of the currency against the dollar, if that is
    a few days old at most. Openings alone: an exit is sent, sized and recorded as it was, and
    waits for none of this. A rate the account does state is always the one that is used.

THE RULE
    IDEALPRO lists four currencies before the dollar (EUR.USD: dollars for one euro) and every
    other one behind it (USD.JPY: yen for one dollar). ``rate_to_base`` makes of such a price what
    one unit of the currency is worth in the account's. ``base_per_dollar`` is the same question
    of the account's own currency, for an account that holds no dollars either. A price that is no
    number above zero, is older than ``MAX_AGE_DAYS`` or of a day after tomorrow gives no rate, and
    never a rate of one. (Tomorrow's is a price of now: a day of the currency market begins at 17:15
    in New York on the evening before.)

A price can stand for days: currencies are not traded from Friday to Sunday evening (New York),
nor on two holidays. Five days reach across the longest of these gaps, and no further.

The ``checked_`` functions are the same with their contracts, for CrossHair and the tests. The
order path runs the plain ones, so no order can be stopped by a check.
"""

import math
from typing import Optional, Tuple

import deal

DOLLAR = 'USD'

#: The currencies that IDEALPRO lists before the dollar; the others stand behind it, as USD.JPY.
BEFORE_THE_DOLLAR = ('EUR', 'GBP', 'AUD', 'NZD')

#: The oldest price that is used, in days since the day it is of.
MAX_AGE_DAYS = 5

#: Why there is no rate of any currency yet, just after a connect.
NO_CURRENCY_OF_THE_ACCOUNT = 'the account has not told its own currency yet (its net liquidation)'


def dollar_pair(currency: str) -> Optional[Tuple[str, str]]:
    """The two halves of the pair as IDEALPRO lists it; None for the dollar and for what is no currency."""
    name = currency.strip().upper()
    if len(name) != 3 or not (name.isascii() and name.isalpha()) or name == DOLLAR:
        return None
    return (name, DOLLAR) if name in BEFORE_THE_DOLLAR else (DOLLAR, name)


def usable(price: float, age_days: int) -> bool:
    """A price above zero of one of the last days. Of tomorrow too: the day of a currency begins on the evening before."""
    return math.isfinite(price) and price > 0 and -1 <= age_days <= MAX_AGE_DAYS


def _number_above_zero(value: float) -> Optional[float]:
    return value if math.isfinite(value) and value > 0 else None


def base_per_dollar(price: float, dollar_first: bool, age_days: int) -> Optional[float]:
    """What a dollar is worth in the account's currency, by the pair of these two; None: not known."""
    if not usable(price, age_days):
        return None
    return price if dollar_first else _number_above_zero(1.0 / price)


def rate_to_base(per_dollar: float, price: float, dollar_first: bool, age_days: int) -> Optional[float]:
    """What one unit of a currency is worth in the account's, by its pair with the dollar and what
    a dollar is worth there; None: not known."""
    if not usable(price, age_days) or _number_above_zero(per_dollar) is None:
        return None
    return _number_above_zero(per_dollar / price if dollar_first else per_dollar * price)


def _is_the_rate(per_dollar: float, price: float, dollar_first: bool, age_days: int, result: Optional[float]) -> bool:
    """Written out from the rule. No rate without a usable price and a known dollar. With them the
    rate goes the way the pair is quoted: a hundred yen to the dollar make a yen worth less than a
    dollar, and a euro at 1.10 dollars is worth more than one."""
    known = 0 < price < math.inf and 0 < per_dollar < math.inf and age_days in range(-1, 6)
    if result is None:
        # a quotient or a product no float holds is none either
        return not known or not 0 < (per_dollar / price if dollar_first else per_dollar * price) < math.inf
    if not known or not 0 < result < math.inf:
        return False
    worth_more = price < 1 if dollar_first else price > 1
    return result >= per_dollar if worth_more or price == 1 else result <= per_dollar


@deal.safe
@deal.ensure(lambda per_dollar, price, dollar_first, age_days, result: _is_the_rate(per_dollar, price, dollar_first, age_days, result),
             message='a rate comes of a usable price and a known dollar alone, and goes the way the pair is quoted')
def checked_rate_to_base(per_dollar: float, price: float, dollar_first: bool, age_days: int) -> Optional[float]:
    """``rate_to_base`` with its contract (see the module)."""
    return rate_to_base(per_dollar, price, dollar_first, age_days)


@deal.safe
@deal.ensure(lambda price, dollar_first, age_days, result: (
                 (result is None or result == price) if dollar_first else _is_the_rate(1.0, price, True, age_days, result)),
             message='the price of USD.CAD is what a dollar is worth in Canada, and that of EUR.USD is one over it in Europe')
@deal.ensure(lambda price, dollar_first, age_days, result: not dollar_first or (result is not None) == (
                 0 < price < math.inf and age_days in range(-1, 6)),
             message='a usable price is an answer, and no other is')
def checked_base_per_dollar(price: float, dollar_first: bool, age_days: int) -> Optional[float]:
    """``base_per_dollar`` with its contract."""
    return base_per_dollar(price, dollar_first, age_days)
