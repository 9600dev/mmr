"""A value in an instrument's currency, in the account's base currency.

Every base-currency number the SDK shows or sizes with is one multiplication:
``value x rate``, where ``rate`` is base currency per unit of the instrument's
currency (the account's own currency has rate 1). The resize plan, the risk
report, the portfolio snapshot, the leverage estimate of `propose` and the
amount-to-shares step of `approve` all go through it.

The multiplication is not what needs stating. The refusals are: a rate that
is missing, zero, negative or not finite, a value that is not finite, or a
product too large to be a number must never come back as a number. The
obvious fallback - "no rate, so 1" - reads a USD position in a CAD account
1.4 times too small, and nothing downstream can tell: the figure is finite,
positive and plausible.

This was the body of ``MMR._to_base`` in ``trader/sdk.py``: a static method
with no contract, whose guard no test executed (the whole ``if`` could be
deleted with the suite green). It is here, unchanged, so that it carries a
contract CrossHair checks and sits in the mutation scope; ``MMR._to_base``
delegates to it.

There is deliberately no ``@deal.has()`` on it. At runtime that decorator
replaces ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide
for the duration of the call, and this function runs on the strategy
service's executor thread (through ``sdk.approve``) while other threads log.
"""
import math

import deal


def _can_be_valued(value: float, currency: str, fx_rates: dict[str, float]) -> bool:
    """``value`` is finite, ``currency`` is named, and ``fx_rates`` holds a
    finite, positive rate for it.

    These are the refusals the module exists for, stated as a condition on
    what may be answered. Without it a function that valued a blank currency,
    or multiplied by a rate of zero, satisfied every other condition below (a
    zero is on either side of zero and no larger than the value).
    """
    if not currency or currency not in fx_rates:
        return False
    rate = float(fx_rates[currency])
    return math.isfinite(rate) and rate > 0 and math.isfinite(value)


def _same_side(value: float, result: float) -> bool:
    """``result`` is on the side of zero ``value`` is on.

    Zero is allowed on either side: the product of a tiny value and a tiny
    rate rounds to zero. What is never allowed is the opposite sign.
    """
    if value > 0:
        return result >= 0
    if value < 0:
        return result <= 0
    return result == 0


def _scaled_the_way_the_rate_says(value: float, rate: float, result: float) -> bool:
    """A rate above 1 never shrinks a value and a rate below 1 never grows it.

    This is what tells "base per unit of local" from its inverse without
    restating the multiplication: dividing by a rate of 1.4 shrinks.
    """
    size, base_size = abs(float(value)), abs(result)
    return (rate < 1 or base_size >= size) and (rate > 1 or base_size <= size)


# What a caller can get instead of a number. ValueError is the refusal every
# caller is written for. TypeError and OverflowError are what a value or a
# rate that is not a real number has always raised here (None, text, a
# Decimal value, an int no float can hold); they are listed so that nothing
# changes for such input. No order-path caller produces it: the server's
# ``fx_rates_to_base`` drops rows that do not parse, and values are floats by
# the time they arrive.
#
# The conditions on a number that does come back are evaluated on NUMBERS:
# ``float(value)`` and ``float(result)``, which the body has already required
# to exist (``math.isfinite`` converts both). Evaluated on the objects, they
# refused a value the body accepts - one that converts to a float and
# multiplies with one but is not ordered against a number (a class with only
# ``__float__`` and ``__mul__``; a ``MagicMock``, which is what a test double
# hands over): a ``TypeError`` from inside the contract, where the method this
# function came from returned the product.
#
# deal evaluates the conditions bottom-up, so the first one asked is whether
# there was anything to value and a rate to value it at.
@deal.raises(ValueError, TypeError, OverflowError)
@deal.ensure(lambda _: math.isfinite(_.result),
             message='a base-currency value is always a finite number')
@deal.ensure(lambda _: _same_side(float(_.value), float(_.result)),
             message='conversion never moves a value to the other side of zero')
@deal.ensure(lambda _: _scaled_the_way_the_rate_says(
                 float(_.value), float(_.fx_rates[_.currency]), float(_.result)),
             message='the rate is base currency per unit of local currency: '
                     'above 1 it never shrinks a value, below 1 it never grows one')
@deal.ensure(lambda _: _can_be_valued(_.value, _.currency, _.fx_rates),
             message='a number comes back only for a finite value in a named currency '
                     'whose rate is finite and positive')
def to_base(value: float, currency: str, fx_rates: dict[str, float]) -> float:
    """``value`` (an amount in ``currency``) in base currency: ``value * fx_rates[currency]``.

    ``fx_rates`` maps a currency to base currency per unit of it. The base
    currency must be in it (at 1) like any other: nothing is assumed about a
    currency that has no entry.

    Raises ``ValueError`` when the currency is blank or has no rate, when the
    rate is zero, negative or not finite, when ``value`` is not finite, or
    when the product is not finite. A rate is never substituted.
    """
    if not currency or currency not in fx_rates:
        raise ValueError(f'FX rate unavailable for {currency!r}')
    rate = float(fx_rates[currency])
    if not math.isfinite(rate) or rate <= 0 or not math.isfinite(value):
        raise ValueError(f'invalid FX valuation for {currency!r}')
    result = value * rate
    if not math.isfinite(result):
        raise ValueError(f'FX valuation overflow for {currency!r}')
    return result
