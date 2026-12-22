"""Is a one-minute bar's volume the day's running total and not the minute's?

TwelveData writes the volume of the whole day so far into single one-minute
bars: F 2026-12-21 at 10:55 has 13,403,242 shares where the minutes since 09:30
add up to 13,295,663. A fresh download returns the same. In the stored series
18,477 of 60,965 symbol-days since July 2026 have one or more, most of them
since October. The minute's own volume is what the total has beyond the minutes
before it.

Measured 2026-12-22 against Massive's bars of the same minutes, 14 drawn at
random from each group. ``before`` is the sum of the day's earlier minutes,
"usual" the median of its minutes with a trade:

* from 1% below ``before`` to 5 usual minutes above it: 42 of 42 were totals,
  and the difference was the minute's volume, within a factor of about two;
* 5 to 10 above: 12 of 14; more than 10 above: 22 of 28. The others were single
  large trades, nearly all in the first twenty minutes;
* 1% to 10% below: 11 of 14, 10% to 50% below: 7 of 14.

Only the first group is judged a total during the session: the rest cannot be
told from a large trade by its size. After the close it can: one bar between
16:00 and 16:10 has the day's volume, closing auction included, and all 14 drawn
were that.
"""

from __future__ import annotations

import math
from typing import Dict, Sequence

import deal

# A bar below this many usual minutes, or with fewer than that before it, is
# never judged: ordinary minutes at the open are as large as what precedes them.
FEWEST_USUAL_MINUTES = 20.0
BELOW = 0.01
ABOVE_IN_USUAL_MINUTES = 5.0


def _amount(value: float) -> bool:
    return math.isfinite(value) and value >= 0


@deal.safe
@deal.pre(lambda volume, before, usual, session_over: _amount(volume) and _amount(before) and _amount(usual),
          message='three volumes')
@deal.ensure(lambda volume, before, usual, session_over, result: not result or volume >= before * (1 - BELOW),
             message='a total is not less than what it is the total of')
def is_running_total(volume: float, before: float, usual: float, session_over: bool) -> bool:
    """``volume`` is the day's total up to and including its minute. ``before``:
    the volume of the day's earlier minutes, their own totals taken out."""
    least = FEWEST_USUAL_MINUTES * usual
    if usual <= 0 or volume < least or before < least:
        return False
    if session_over:
        return volume >= before
    return before * (1 - BELOW) <= volume <= before + ABOVE_IN_USUAL_MINUTES * usual


@deal.safe
@deal.pre(lambda volume, before: _amount(volume) and _amount(before), message='two volumes')
@deal.ensure(lambda volume, before, result: 0 <= result <= volume, message='no more than was reported')
def own_volume(volume: float, before: float) -> float:
    """The minute's share of a running total. 0 for a total slightly below the
    sum of the minutes before it: the minute was small, how small is not said."""
    return max(volume - before, 0.0)


# New York minutes of the day. A half day's closing bar comes at 13:00 and is
# judged as one of the session: left as it is, being far above the sum.
OPEN, CLOSE = 9 * 60 + 30, 16 * 60
# Of a day with fewer traded minutes no "usual" one is known.
FEWEST_TRADED_MINUTES = 100


def own_volumes(minutes: Sequence[int], volumes: Sequence[float]) -> Dict[int, float]:
    """One day's one-minute bars in order, by their New York minute: the
    position of each bar that carries a running total, and its own volume."""
    traded = sorted(volume for volume in volumes if volume > 0 and math.isfinite(volume))
    if len(traded) < FEWEST_TRADED_MINUTES:
        return {}
    usual = float(traded[len(traded) // 2])
    before, found = 0.0, {}
    for position, (minute, volume) in enumerate(zip(minutes, volumes)):
        if minute < OPEN or not _amount(volume):
            continue
        # The first half saves the call for the many ordinary minutes.
        if volume >= FEWEST_USUAL_MINUTES * usual and is_running_total(volume, before, usual, minute >= CLOSE):
            volume = found[position] = own_volume(volume, before)
        before += volume
    return found
