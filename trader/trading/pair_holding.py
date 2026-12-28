"""How much of a currency pair the account holds: what this service's own orders have bought and sold of it.

IBKR's list of positions leaves out the FIRST trade in a pair and has every later one. Measured on the paper gateway on
2026-12-27: 300 EUR.USD bought and sold again are listed as -300, 700 AUD.USD that were sold, bought, bought and sold as
+700, and 49,000 that were bought and sold again as -49,000 - each of them an account that holds nothing of the pair.
An order against such a row was taken for one that REDUCES, and what reduces faces no gate: 49,000 could have been bought
with no approval, whatever the account had lost. And what was really held was not listed, so the order that closed it
was taken for one that OPENS, and was refused whenever an opening is.

The record of the orders (``order_lifecycle``) is durable, knows every fill of an own order and is complete across
restarts: on the same evening it added up to nothing in both pairs, over 27 orders of five weeks. So a pair is held as
that record says, where there is a fill of it. Not where there is none, nor where one of the orders is in doubt (its
filled quantity is not known, or it was working when the connection was lost and nothing has been said of it since):
then IBKR's row is taken, as before.
"""
from __future__ import annotations

from typing import NamedTuple, Optional, Tuple

import deal

from trader.trading.position_picture import in_step, readable


#: The statuses of the record after which nothing more of an order is filled.
ENDED = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})


class OwnOrder(NamedTuple):
    """An order of this service on the pair."""
    buys: bool
    filled: float
    certain: bool                    # what it has filled is known, and known to be all there is of it by now


def net_of(orders: Tuple[OwnOrder, ...]) -> Optional[float]:
    """Bought less sold; None: nothing of it was filled, or it cannot be told."""
    net, turned = 0.0, 0.0
    for order in orders:
        if not order.certain or not readable(order.filled) or order.filled < 0.0:
            return None
        net += order.filled if order.buys else -order.filled
        turned += order.filled
    if turned == 0.0:
        return None
    return 0.0 if in_step(net, turned) else net


def held(told: float, orders: Tuple[OwnOrder, ...]) -> float:
    """What the account holds of the pair, where IBKR's list says ``told``."""
    net = net_of(orders)
    return told if net is None else net


def _turned(orders: Tuple[OwnOrder, ...], buys: bool) -> float:
    """What the orders of one side have filled, and a little more: the sum is made in another order here."""
    return sum((order.filled for order in orders if order.buys is buys), 0.0) + 1e-9 * (1.0 + sum((order.filled for order in orders), 0.0))


def _bounded(orders: Tuple[OwnOrder, ...]) -> bool:
    return all(readable(order.filled) and 0.0 <= order.filled < 1e12 for order in orders)


@deal.pre(lambda told, orders: readable(told) and _bounded(orders))
@deal.ensure(lambda _: bool(_.orders) or _.result == _.told)
@deal.ensure(lambda _: all(order.certain for order in _.orders) or _.result == _.told)
# Never more than was bought, on the one side, nor than was sold, on the other - unless it is IBKR's own word.
@deal.ensure(lambda _: _.result == _.told or -_turned(_.orders, False) <= _.result <= _turned(_.orders, True))
@deal.safe
def checked_held(told: float, orders: Tuple[OwnOrder, ...]) -> float:
    """The contracted form, for CrossHair and the tests; nothing under trader/ calls it."""
    return held(told, orders)
