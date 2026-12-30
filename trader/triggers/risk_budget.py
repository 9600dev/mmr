"""How much a called LLM may lose with what it opens, and how much of an instrument that is. Pure.

THE OWNER'S DECISION (2026-12-27)
    A trade of a called LLM loses at most a quarter of a percent of the account from its entry to
    its stop, and the open trades of all of them together at most half a percent: two desks that
    were short of gold and of AUDUSD on one evening had made one bet on the dollar, each inside a
    limit of its own.

WHY A LOSS ALONE IS NO LIMIT
    With a stop of seven pips a quarter of a percent is 220,000 AUD, more than twice the account,
    and a price that opens beyond the stop does not ask for it. So what is traded in currency
    pairs has a limit in value as well; a share and a future have one already, the risk gate's.

Without a stop everything that was paid can be lost, and of a short position there is no end to it.
"""

import math
from typing import Optional

import deal

#: In percent of what the account is worth.
A_TRADE_PCT, ALL_TRADES_PCT, PAIRS_VALUE_PCT = 0.25, 0.5, 50.0


def _numbers(*values: float) -> bool:
    return all(math.isfinite(each) and each >= 0 for each in values)


@deal.pre(lambda quantity, entry, stop, sells, point: _numbers(quantity, entry, point) and (stop is None or _numbers(stop)))
@deal.ensure(lambda quantity, entry, stop, sells, point, result: result >= 0)
@deal.ensure(lambda quantity, entry, stop, sells, point, result: sells or stop is None or result <= quantity * entry * point * (1 + 1e-9))
def loss_at_stop(quantity: float, entry: float, stop: Optional[float], sells: bool, point: float) -> float:
    """What is lost between the entry and the stop, in the account's currency; nothing where the stop lies on the side of a gain.

    ``point``: what a move of 1 in the price of one unit is worth there (the multiplier, over the
    unit of the price, times the exchange rate)."""
    if quantity == 0:
        return 0.0
    if stop is None:
        return math.inf if sells else quantity * entry * point
    return max(0.0, stop - entry if sells else entry - stop) * quantity * point


@deal.pre(lambda loss, value, entry, stop, sells, point, lot: _numbers(loss, entry, point, lot) and value >= 0 and entry > 0 and point > 0 and lot > 0 and (stop is None or _numbers(stop)))
@deal.ensure(lambda loss, value, entry, stop, sells, point, lot, result: result >= 0 and math.isfinite(result))
@deal.ensure(lambda loss, value, entry, stop, sells, point, lot, result: result * entry * point <= value * (1 + 1e-6))
@deal.ensure(lambda loss, value, entry, stop, sells, point, lot, result: result == 0 or (stop is not None or not sells) and max(0.0, (
    entry if stop is None else stop - entry if sells else entry - stop)) * result * point <= loss * (1 + 1e-6))
def largest_quantity(loss: float, value: float, entry: float, stop: Optional[float], sells: bool, point: float, lot: float) -> float:
    """The most whole lots that lose no more than ``loss`` at the stop and are worth no more than ``value``.

    0 also where the stop is no stop: on the side of a gain, or none under a short sale."""
    of_one = loss_at_stop(1.0, entry, stop, sells, point)
    if not (0 < of_one < math.inf):
        return 0.0
    most = min(loss / of_one, value / (entry * point))
    lots = math.floor(most / lot * (1 + 1e-9)) if math.isfinite(most / lot) else 0
    return float(lots * lot)


@deal.pre(lambda gain, loss, cost: _numbers(gain, loss, cost) and gain + loss > 0)
@deal.ensure(lambda gain, loss, cost, result: result >= 0)
@deal.ensure(lambda gain, loss, cost, result: cost > 0 or result <= 1)
@deal.ensure(lambda gain, loss, cost, result: abs(result * gain - (1 - result) * loss - cost) <= 1e-6 * (gain + loss + cost))
def chance_needed(gain: float, loss: float, cost: float) -> float:
    """The chance of its target at which a trade that ends there or at its stop comes to nothing on average. Above 1 where the costs are more than the gain."""
    return (loss + cost) / (gain + loss)
