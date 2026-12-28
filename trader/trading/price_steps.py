"""Which prices an instrument has: the step at a price, by IBKR's schedule of it.

In much of the world the step depends on the price: SAP on Xetra has steps of 0.02 between 100 and 200 and of 0.05 above, a
share in Hong Kong ten of them. ``ContractDetails.minTick`` is the smallest of all (0.0001 for SAP), and by that 196.013 is a
price. IBKR refuses it (110). On 2026-12-28 that was a bracket: both of its exits were refused, the entry was never let go,
the reply was UNKNOWN, and the approval hung with an order that somebody had to cancel.

IBKR's schedule is a list of ``(from this price on, the step)`` (``reqMarketRule``), in whole currency: of a share that is
quoted in pence, 1.267 where the quote is 126.7.
"""
from __future__ import annotations

import math
from typing import NamedTuple, Optional, Tuple

import deal

#: In parts of a step: what the arithmetic of two doubles makes of a price that is on one.
SLACK = 1e-6


class Between(NamedTuple):
    """A price that is on no step."""
    below: float
    above: float
    step: float


def usable(steps: Tuple[Tuple[float, float], ...]) -> bool:
    return bool(steps) and all(math.isfinite(start) and math.isfinite(step) and start >= 0.0 and 0.0 < step < 1e12 for start, step in steps)


def step_at(steps: Tuple[Tuple[float, float], ...], price: float) -> Optional[float]:
    """The step at ``price``; None: the schedule does not say."""
    known = [(start, step) for start, step in steps if start <= price]
    return max(known)[1] if known else None


def between(steps: Tuple[Tuple[float, float], ...], price: float, magnifier: int = 1) -> Optional[Between]:
    """The prices around ``price`` that the instrument has; None: it has this one, or it is not known. ``price`` and the answer are
    in the unit of the quote, which is a ``magnifier``-th of the currency."""
    if not usable(steps) or not 0.0 < price < 1e12 or magnifier < 1:
        return None
    step = step_at(steps, price / magnifier)
    if step is None:
        return None
    count = price / magnifier / step
    if count > 1e9 or abs(count - round(count)) <= SLACK:
        return None
    return Between(round(math.floor(count) * step * magnifier, 10), round(math.ceil(count) * step * magnifier, 10), step * magnifier)


@deal.pre(lambda steps, price, magnifier: math.isfinite(price) and 0.0 < price < 1e9 and 1 <= magnifier <= 1000)
@deal.pre(lambda steps, price, magnifier: all(math.isfinite(start) and math.isfinite(step) for start, step in steps))
# Nothing is said against a price without a schedule that has a step for it.
@deal.ensure(lambda _: _.result is None or usable(_.steps) and any(start <= _.price / _.magnifier for start, _step in _.steps))
# What is named instead is around the price, and one step wide.
@deal.ensure(lambda _: _.result is None or _.result.below - 1e-9 <= _.price <= _.result.above + 1e-9)
@deal.ensure(lambda _: _.result is None or abs(_.result.above - _.result.below - _.result.step) <= 1e-6 * max(1.0, _.price))
@deal.safe
def checked_between(steps: Tuple[Tuple[float, float], ...], price: float, magnifier: int) -> Optional[Between]:
    """The contracted form, for CrossHair and the tests; nothing under trader/ calls it."""
    return between(steps, price, magnifier)
