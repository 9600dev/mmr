"""Who an order is, and whether this client placed it.

WHY THIS MODULE EXISTS
    IB knows an order by three numbers. ``orderId`` is the number the API
    client that placed it gave it, and it is that client's own: client 9's
    order 100 and this trader's order 100 are different orders. ``clientId``
    is the client that placed it (0 for TWS itself). ``permId`` is IB's
    permanent id of the order, whoever placed it. An order placed by hand in
    TWS or the mobile app has no API order id at all: IB reports it with
    ``orderId`` 0 and ib_async files it under its ``permId``.

    Reduction coordination, the concentration check and the executor's
    snapshot each need to say "these two records are one order" and "this
    order is one this client placed". Until 2026-12 each said it inline, and
    not the same way (owner decision 12 of 2026-12-13: "identity by
    client+order id or permId"). This is the one statement.

THE RULE
    ``order_identity(client_id, order_id, perm_id)``:

      * ``(client_id, order_id)`` when the order has an API order id - a
        whole number above zero - and its client id is a whole number that
        is not negative;
      * ``('permId', perm_id)`` when it has no API order id and ``perm_id``
        is a whole number other than zero;
      * ``None`` otherwise: nothing is known that names the order. Two
        records without an identity are never one order.

    A ``bool`` is not a whole number here (``True == 1`` in Python: an order
    id of ``True`` must not be order 1), nor is a float or text.

    ``placed_by(client_id, order_id, own_client_id)``: the order has an API
    order id and its client id is ``own_client_id``. An order without an API
    order id was placed by nobody's API client, this one included. When
    ``own_client_id`` is not a whole number the answer is False for every
    order; a caller that cannot read its own client id cannot tell orders
    apart and has to say so itself.

    Two records are one order iff their identities are equal and not None.

CONTRACTS
    ``deal.pre`` / ``deal.ensure`` with ``deal.safe`` only (never
    ``deal.has()`` / ``deal.pure``: those replace process-wide sockets and
    streams around every call, and this runs on the exit path). The
    parameters are annotated with the values a broker record can really
    carry - a whole number, a float, text, or nothing - because through a
    parameter annotated ``object`` CrossHair explores nothing.
"""
from typing import Optional, Tuple, Union

import deal

#: What a broker record can carry where a number is expected.
Reported = Union[int, float, str, None]
#: ``(client id, order id)`` or ``('permId', permanent id)``.
Identity = Tuple[Union[int, str], int]


@deal.safe
@deal.ensure(lambda value, result: result == (isinstance(value, int) and not isinstance(value, bool)))
def _whole(value: Reported) -> bool:
    """A whole number: an ``int`` that is not a ``bool``."""
    return isinstance(value, int) and not isinstance(value, bool)


@deal.safe
@deal.ensure(lambda order_id, result:
             result == (isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0))
def has_api_order_id(order_id: Reported) -> bool:
    """True when ``order_id`` is a number an API client gave an order: a
    whole number above zero."""
    return isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0


@deal.safe
@deal.ensure(lambda client_id, result:
             result == (isinstance(client_id, int) and not isinstance(client_id, bool) and client_id >= 0))
def _names_a_client(client_id: Reported) -> bool:
    """A client id: a whole number that is not negative (0 is TWS itself)."""
    return isinstance(client_id, int) and not isinstance(client_id, bool) and client_id >= 0


@deal.safe
@deal.ensure(lambda perm_id, result:
             result == (isinstance(perm_id, int) and not isinstance(perm_id, bool) and perm_id != 0))
def _names_an_order(perm_id: Reported) -> bool:
    """A permanent id: a whole number other than zero."""
    return isinstance(perm_id, int) and not isinstance(perm_id, bool) and perm_id != 0


@deal.safe
# The client's order of that number, exactly when there is an API order id and
# a client id that can be read ...
@deal.ensure(lambda client_id, order_id, perm_id, result:
             (result is not None and _whole(result[0]))
             == (has_api_order_id(order_id) and _names_a_client(client_id)))
@deal.ensure(lambda client_id, order_id, perm_id, result:
             result is None or not _whole(result[0]) or (result[0] == client_id and result[1] == order_id))
# ... the permanent id, exactly when there is no API order id and a permanent
# id ...
@deal.ensure(lambda client_id, order_id, perm_id, result:
             (result is not None and not _whole(result[0]))
             == (not has_api_order_id(order_id) and _names_an_order(perm_id)))
@deal.ensure(lambda client_id, order_id, perm_id, result:
             result is None or _whole(result[0]) or (result[0] == 'permId' and result[1] == perm_id))
# ... and whatever it is, a pair of which the second is a whole number.
@deal.ensure(lambda client_id, order_id, perm_id, result:
             result is None or (len(result) == 2 and _whole(result[1])))
def order_identity(client_id: Reported, order_id: Reported, perm_id: Reported) -> Optional[Identity]:
    """Who the order is: ``(client_id, order_id)``, ``('permId', perm_id)``
    or None (see the module docstring)."""
    if isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0:
        if isinstance(client_id, int) and not isinstance(client_id, bool) and client_id >= 0:
            return (client_id, order_id)
        return None
    if isinstance(perm_id, int) and not isinstance(perm_id, bool) and perm_id != 0:
        return ('permId', perm_id)
    return None


@deal.safe
@deal.ensure(lambda client_id, order_id, own_client_id, result:
             result == (_whole(own_client_id) and has_api_order_id(order_id)
                        and _whole(client_id) and client_id == own_client_id))
def placed_by(client_id: Reported, order_id: Reported, own_client_id: Reported) -> bool:
    """True when the order was placed by the API client ``own_client_id``:
    it has an API order id and carries that client id."""
    return (_whole(own_client_id) and has_api_order_id(order_id)
            and _whole(client_id) and client_id == own_client_id)
