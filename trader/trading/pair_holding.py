"""How much of a currency pair the account holds: what this service's own orders have bought and sold of it.

IBKR's list of positions has what was traded in a pair since some moment, WITHOUT the first of those trades, and nothing of
what was before. Measured on the paper gateway on 2026-12-27 and 28, on the trader's connection and on fresh ones alike:
300 EUR.USD bought and sold again are listed as -300; 49,000 AUD.USD bought and sold again as -49,000; 700 bought are not
listed, 300 more are listed as 300, and when all 1,000 are sold it says -700. After the nightly restart the list is empty.
An order against such a row was taken for one that REDUCES, and what reduces faces no gate: 49,000 could have been bought
with no approval, whatever the account had lost. And what was really held was not listed, so the order that closed it
was taken for one that OPENS, and was refused whenever an opening is.

The record of the orders (``order_lifecycle``) is durable, knows every fill of an own order and is complete across
restarts: on the same evening it added up to nothing in both pairs, over 27 orders of five weeks.

THE RULE. IBKR's row is its own omission, and the pair is held as the record says, where the row is what the own orders
after some moment add up to (after the last one: nothing). Where it is not, something of the pair was traded elsewhere
(TWS, another API client), and the record knows a part alone: IBKR's row counts, as before, and the record only where it
says more on the same side. So what reduces a holding by IBKR's word is an exit still, but against a row that is an omission.
IBKR's row counts also where there is no own fill in the pair, and where one of the orders is in doubt (its filled quantity
is not known, or it was working when the connection was lost and nothing has been said of it since).

LEFT. A pair that was bought elsewhere and sold here to the last unit reads as sold short by that amount: IBKR lists
nothing then, as it does for a real short of one trade. What it changes is that buying it back is no opening.
"""
from __future__ import annotations

from typing import NamedTuple, Optional, Tuple

import deal

from trader.trading.position_picture import in_step, readable


class OwnOrder(NamedTuple):
    """An order of this service on the pair."""
    buys: bool
    filled: float
    certain: bool                    # what it has filled is known, and known to be all there is of it by now
    at: float = 0.0                  # when it was filled
    price: float = 0.0               # what it was filled at, on average; 0: not known


def signed(order: OwnOrder) -> float:
    return order.filled if order.buys else -order.filled


def net_of(orders: Tuple[OwnOrder, ...]) -> Optional[float]:
    """Bought less sold; None: it cannot be told."""
    net, turned = 0.0, 0.0
    for order in orders:
        if not order.certain or not readable(order.filled) or order.filled < 0.0:
            return None
        net += signed(order)
        turned += order.filled
    return 0.0 if in_step(net, turned) else net


def is_an_omission(told: float, orders: Tuple[OwnOrder, ...]) -> bool:
    """``told`` is what the orders after some moment add up to: IBKR's list, without the first trade and what was before."""
    since, turned = 0.0, abs(told)
    for order in sorted(orders, key=lambda each: each.at, reverse=True):
        if in_step(told - since, turned):
            return True
        since += signed(order)
        turned += order.filled
    return False                     # all of them, or something else besides


def held(told: float, orders: Tuple[OwnOrder, ...]) -> float:
    """What the account holds of the pair, where IBKR's list says ``told``."""
    net = net_of(orders)
    if net is None:
        return told
    return net if is_an_omission(told, orders) or net * told > 0.0 and abs(net) > abs(told) else told


def average_cost(orders: Tuple[OwnOrder, ...]) -> Optional[float]:
    """What a unit of the holding that is left was bought (or sold short) at, as IBKR averages a position: what adds to it moves the
    average, what takes from it does not. None: nothing is left, or one of the prices it takes is not known. For a list that is
    shown; no order is judged by it."""
    size, cost, turned = 0.0, 0.0, 0.0
    for order in sorted(orders, key=lambda each: each.at):
        if not order.certain or not readable(order.filled) or order.filled < 0.0:
            return None
        turned += order.filled
        after = size + signed(order)
        if in_step(after, turned):
            size, cost = 0.0, 0.0
        elif size * after <= 0.0:                        # from flat, or through it: what is left is of this order
            size, cost = after, order.price
        elif abs(after) > abs(size):
            size, cost = after, (cost * abs(size) + order.price * order.filled) / abs(after) if cost > 0.0 and order.price > 0.0 else 0.0
        else:
            size = after
    return cost if size != 0.0 and readable(cost) and cost > 0.0 else None


def _bounded(orders: Tuple[OwnOrder, ...]) -> bool:
    return all(readable(order.filled) and 0.0 <= order.filled < 1e12 and readable(order.at) for order in orders)


@deal.pre(lambda told, orders: readable(told) and abs(told) < 1e12 and _bounded(orders))
# IBKR's word or the record's, and nothing else.
@deal.ensure(lambda _: _.result == _.told or _.result == net_of(_.orders))
@deal.ensure(lambda _: all(order.certain for order in _.orders) or _.result == _.told)
# What is held by IBKR's word is held, on that side and no less of it, unless its word is an omission.
@deal.ensure(lambda _: is_an_omission(_.told, _.orders) or (_.result >= _.told if _.told > 0.0 else _.result <= _.told))
@deal.safe
def checked_held(told: float, orders: Tuple[OwnOrder, ...]) -> float:
    """The contracted form, for CrossHair and the tests; nothing under trader/ calls it."""
    return held(told, orders)
