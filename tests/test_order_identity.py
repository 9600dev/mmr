"""Who an order is, and whether this client placed it (D37, owner decision 12).

``trader/trading/order_identity.py`` is the one statement of "identity by
client+order id or permId":

* ``(client id, order id)`` when the order has an API order id - a whole
  number above zero - and a client id that can be read;
* ``('permId', permanent id)`` when it has none and a permanent id (a whole
  number other than zero);
* nothing otherwise.

"Placed by this client": its client id is this trader's and it has an API
order id. The tables below are exhaustive over the values a broker record
carries where a number is expected: 0, a negative, a positive, ``True`` /
``False`` (``True == 1`` in Python), a float, text, nothing.
"""
import itertools

import pytest

from trader.trading.order_identity import has_api_order_id, order_identity, placed_by

VALUES = [0, 1, 41, -3, True, False, 41.0, '41', None]


def _whole(value):
    return type(value) is int


def _expected(client_id, order_id, perm_id):
    """The rule, written a second time and as plainly as possible."""
    if _whole(order_id) and order_id > 0:
        return (client_id, order_id) if _whole(client_id) and client_id >= 0 else None
    return ('permId', perm_id) if _whole(perm_id) and perm_id != 0 else None


@pytest.mark.parametrize('client_id, order_id, perm_id', list(itertools.product(VALUES, repeat=3)),
                         ids=lambda value: repr(value))
def test_the_identity_of_every_record(client_id, order_id, perm_id):
    identity = order_identity(client_id, order_id, perm_id)
    assert identity == _expected(client_id, order_id, perm_id)
    # The answer's own types: a bool or a float never becomes part of an identity.
    assert identity is None or (type(identity[1]) is int and (identity[0] == 'permId' or type(identity[0]) is int))


@pytest.mark.parametrize('record, identity', [
    ((7, 41, 0), (7, 41)),                    # this client's order 41
    ((7, 41, 500), (7, 41)),                  # the number decides, whatever the permId says
    ((9, 41, 500), (9, 41)),                  # client 9's order 41 is another order
    ((0, 41, 0), (0, 41)),                    # TWS's own client id is a client id
    ((0, 0, 9001), ('permId', 9001)),         # a manual order: no API order id
    ((9, 0, 9001), ('permId', 9001)),         # the permanent id is the order's, whoever reports it
    ((0, None, 9001), ('permId', 9001)),
    ((0, -3, 9001), ('permId', 9001)),        # a negative order id is not an API order id
    ((0, 0, -9001), ('permId', -9001)),       # a negative permanent id names an order
    ((0, 0, 0), None),                        # neither id
    ((0, -3, 0), None),
    ((0, True, 0), None),                     # True is not order 1 ...
    ((0, 0, True), None),                     # ... and not permanent id 1
    ((0, 41.0, 0), None),                     # a float is not a whole number
    ((0, '41', '9001'), None),
    ((None, 41, 9001), None),                 # an API order id of a client that cannot be read: not the permId's order
    ((-1, 41, 9001), None),
    ((True, 41, 0), None),
])
def test_the_rows_the_rule_is_for(record, identity):
    assert order_identity(*record) == identity


def test_two_records_are_one_order_iff_their_identities_are_equal_and_not_none():
    records = list(itertools.product([0, 7, 9, None], [0, 41, 42, -3, None], [0, 9001, 9002]))
    for first, second in itertools.product(records, repeat=2):
        one, other = order_identity(*first), order_identity(*second)
        same_order = one is not None and one == other
        if same_order:
            # ... which is: the same client's order of the same number, or - with no
            # API order id on either - the same permanent id.
            both_numbered = has_api_order_id(first[1]) and has_api_order_id(second[1])
            assert (both_numbered and first[:2] == second[:2]) or (
                not has_api_order_id(first[1]) and not has_api_order_id(second[1]) and first[2] == second[2])
        if first == second and one is None:
            assert not same_order                  # two records without an identity are never one order
    # a permanent id is not an order number: client 0's order 41 and a manual order whose permId is 41
    assert order_identity(0, 41, 0) != order_identity(0, 0, 41)


@pytest.mark.parametrize('client_id, order_id, own', list(itertools.product(VALUES, repeat=3)),
                         ids=lambda value: repr(value))
def test_placed_by_this_client(client_id, order_id, own):
    expected = (_whole(own) and _whole(client_id) and client_id == own and _whole(order_id) and order_id > 0)
    assert placed_by(client_id, order_id, own) is expected


@pytest.mark.parametrize('client_id, order_id, own, placed', [
    (7, 41, 7, True),
    (9, 41, 7, False),          # another API client's
    (0, 0, 7, False),           # a manual order
    (7, 0, 7, False),           # no API order id: placed by nobody's API client, this one included
    (7, -3, 7, False),
    (0, 41, 0, True),           # a trader that IS client 0 placed client 0's order 41
    (0, 0, 0, False),           # ... and still not the manual orders
    (7, 41, None, False),       # a trader that cannot read its own client id placed nothing it can name
    (True, 41, 1, False),
    (1, 41, True, False),
])
def test_placed_by_the_rows_the_rule_is_for(client_id, order_id, own, placed):
    assert placed_by(client_id, order_id, own) is placed


def test_an_order_this_client_placed_always_has_the_identity_of_its_number():
    for client_id, order_id, perm_id in itertools.product(VALUES, repeat=3):
        if placed_by(client_id, order_id, client_id) and client_id >= 0:
            assert order_identity(client_id, order_id, perm_id) == (client_id, order_id)
