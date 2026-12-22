"""Was the pre-market of a split day divided by the split twice?

A split executes before the pre-market of its day, so everything from 04:00 on
was traded at the new price and needs no adjustment. TwelveData adjusts the
bars before 09:30 of that day all the same: prices are divided by the factor
once more and volumes multiplied by it, and the series drops at 04:00 and comes
back at the open (MNST 2026-08-11, 2-for-1: 45.70 the evening before, 23.22 at
09:29, 46.37 at 09:30). A fresh download returns the same bars.

Measured 2026-12-23. Against Massive's bars of the same minutes the morning is
off by exactly the factor on all ten splits compared, and on 37 further ones,
forward and reverse, from 1.061 (a spin-off) to 200, the open stands away from
the last bar before it by the factor within 8%. On the eight forward splits
looked at every morning volume is a multiple of the factor; from 09:30 on about
one in ``factor`` is.

Two questions, because the second costs a request (20 of the vendor's credits):
``opens_apart`` says whether a day is worth asking the vendor's split list
about - 140 of 98,101 stored symbol-days opened more than 5% from their
pre-market - and ``divided_twice`` whether the split listed for that day is
what separates the two. A split of less than 3% is below the first.
"""

from __future__ import annotations

import math

import deal

# In logs. HON's spin-off of 1.061 is 0.059; a 4% stock dividend is 0.039.
SMALLEST_JUMP = 0.03


def _price(value: float) -> bool:
    return math.isfinite(value) and value > 0


def _gap(last_before_open: float, first_open: float) -> float:
    return math.log(first_open) - math.log(last_before_open)


@deal.safe
@deal.pre(lambda last_before_open, first_open: _price(last_before_open) and _price(first_open),
          message='two positive prices')
def opens_apart(last_before_open: float, first_open: float) -> bool:
    """The regular session opened far enough from the last bar before it to look for a split."""
    return abs(_gap(last_before_open, first_open)) >= SMALLEST_JUMP


@deal.safe
@deal.pre(lambda last_before_open, first_open, factor:
          _price(last_before_open) and _price(first_open) and _price(factor),
          message='two positive prices and a positive factor')
@deal.ensure(lambda last_before_open, first_open, factor, result:
             not result or abs(_gap(last_before_open, first_open) - math.log(factor))
             < abs(_gap(last_before_open, first_open)),
             message='undoing it brings the morning nearer to the open')
def divided_twice(last_before_open: float, first_open: float, factor: float) -> bool:
    """The gap at the open is the split's (``factor`` = new shares per old one)
    rather than none: it lies nearer to the factor than half way.

    A morning the vendor returns right does not open that far from the
    session, so nothing is changed once the vendor repairs its bars. Ask
    ``opens_apart`` first: beside a split of 1% an ordinary gap of 1% is one.
    """
    size = math.log(factor)
    return abs(_gap(last_before_open, first_open) - size) < abs(size) / 2
