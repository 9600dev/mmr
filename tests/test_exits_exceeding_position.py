"""Working exits larger than the position: the arithmetic of the report (D47).

Owner decision 20 of 2026-12-13 (BUG-79): "operator exits never touched,
mismatch reported in reconcile and the pulse". A position can shrink with no
order of ours - an assignment, an expiry, a trade made elsewhere - and a stop
for 140 shares then stays working over 40, or over none. Nothing corrects it;
``reduction_capacity.exits_exceeding_position`` is what says so.

Stated here, over the pure function alone:

  * a table: (position sign and size) x (one stop; a stop and a target in one
    blocking group; the same two independent; a bracket's attached children;
    an order whose quantity cannot be read), with the finding of each cell;
  * agreement with reduction coordination: for any book, an instrument that
    is held is reported exactly when ``reserved_capacity`` of its reducing
    side exceeds what is held - the number an exit placed beside those orders
    would be judged by;
  * what the report cannot see and says nothing about: a limit order over no
    position, a stop on the position's own side;
  * the function reads; it changes neither of its inputs.
"""
import math

import pytest
from hypothesis import given, settings, strategies as st

from trader.trading.reduction_capacity import (
    EXITS_EXCEED_POSITION, STOP_WITHOUT_POSITION, ExitMismatch, WorkingOrder, exits_exceeding_position,
    reserved_capacity,
)

CON = 100


def order(order_id, action, quantity, *, stop=True, group='', oca=0, parent=0, con_id=CON) -> WorkingOrder:
    return WorkingOrder(con_id=con_id, order_id=order_id, action=action, quantity=quantity, oca_group=group,
                        oca_type=oca, stop=stop, parent_id=parent)


def exits(side, size):
    """The books of the table, on the side that reduces the position."""
    entry_side = 'BUY' if side == 'SELL' else 'SELL'
    return {
        'one stop': [order(31, side, size)],
        'stop and target, one blocking group': [order(31, side, size, group='bracket', oca=1),
                                               order(32, side, size, stop=False, group='bracket', oca=1)],
        'stop and target, independent': [order(31, side, size), order(32, side, size, stop=False)],
        'stop and target, a group that does not block (type 3)': [
            order(31, side, size, group='bracket', oca=3), order(32, side, size, stop=False, group='bracket', oca=3)],
        "an added bracket's children, its entry working": [
            order(31, side, size),                                          # the stop that covers what is held
            order(40, entry_side, size, stop=False),                        # the entry of the add
            order(41, side, size, group='add', oca=1, parent=40),
            order(42, side, size, stop=False, group='add', oca=1, parent=40)],
        'a stop, and one whose quantity cannot be read': [order(31, side, size), order(32, side, None)],
    }


# position held, as a multiple of what each order is for -> the books that are a finding there
OVER = {
    # the orders fit: only the books that count the same shares twice exceed the position
    1.0: {'stop and target, independent': 2.0, 'stop and target, a group that does not block (type 3)': 2.0},
    # the position shrank to 40% of what the orders are for: every book exceeds it
    0.4: {'one stop': 1.0, 'stop and target, one blocking group': 1.0, 'stop and target, independent': 2.0,
          'stop and target, a group that does not block (type 3)': 2.0,
          "an added bracket's children, its entry working": 1.0,
          'a stop, and one whose quantity cannot be read': 1.0},
}
BOOKS = sorted(exits('SELL', 1.0))


@pytest.mark.parametrize('book', BOOKS)
@pytest.mark.parametrize('held_fraction', sorted(OVER))
@pytest.mark.parametrize('sign', [1, -1], ids=['long', 'short'])
def test_the_table_of_positions_and_books(sign, held_fraction, book):
    size = 140.0
    side = 'SELL' if sign > 0 else 'BUY'
    position = sign * size * held_fraction
    orders = exits(side, size)[book]

    found = exits_exceeding_position([(CON, position)], orders)

    expected = OVER[held_fraction].get(book)
    if expected is None:
        assert found == []
        return
    mismatch, = found
    assert (mismatch.kind, mismatch.con_id, mismatch.position) == (EXITS_EXCEED_POSITION, CON, position)
    assert mismatch.working == expected * size
    named = [orders[index] for index in mismatch.orders + mismatch.unreadable]
    assert all(each.action == side and not each.parent_id for each in named)
    assert [orders[index].order_id for index in mismatch.unreadable] == (
        [32] if book == 'a stop, and one whose quantity cannot be read' else [])


@pytest.mark.parametrize('book', BOOKS)
@pytest.mark.parametrize('side', ['SELL', 'BUY'])
def test_the_same_books_over_no_position(side, book):
    """Nothing is held: every unattached STOP is reported, whichever side it
    is on, and nothing else is - a limit order there cannot be told from an
    opening order."""
    orders = exits(side, 5.0)[book]
    found = exits_exceeding_position([(CON, 0.0)], orders)
    mismatch, = found
    assert (mismatch.kind, mismatch.position) == (STOP_WITHOUT_POSITION, 0.0)
    named = [orders[index] for index in mismatch.orders + mismatch.unreadable]
    assert named == [each for each in orders if each.stop and not each.parent_id]
    assert exits_exceeding_position([], orders) == found, 'an instrument with no position row is flat'


def test_the_three_reproduced_cases_of_bug_79():
    # an operator stop for 140 over 40 shares after 100 are called away
    assert exits_exceeding_position([(CON, 40.0)], [order(31, 'SELL', 140.0)]) == [
        ExitMismatch(EXITS_EXCEED_POSITION, CON, 40.0, 140.0, (0,), ())]
    # a BUY stop over three written puts after two are assigned
    assert exits_exceeding_position([(CON, -1.0)], [order(31, 'BUY', 3.0)]) == [
        ExitMismatch(EXITS_EXCEED_POSITION, CON, -1.0, 3.0, (0,), ())]
    # a stop over an option that expired
    assert exits_exceeding_position([], [order(31, 'SELL', 5.0)]) == [
        ExitMismatch(STOP_WITHOUT_POSITION, CON, 0.0, 5.0, (0,), ())]


def test_a_blocking_group_is_counted_once_as_coordination_counts_it():
    """A filled bracket's stop and target are alternatives: 100 and 100 in one
    blocking group over 100 held is NOT a finding. Summed, every position
    protected by a bracket would be one for good."""
    for oca in (1, 2):
        legs = [order(31, 'SELL', 100.0, group='g', oca=oca), order(32, 'SELL', 100.0, stop=False, group='g', oca=oca)]
        assert exits_exceeding_position([(CON, 100.0)], legs) == []
        assert exits_exceeding_position([(CON, 99.0)], legs) != []


def test_the_attached_child_of_an_order_that_is_still_listed_is_in_neither_finding():
    """An operator's bracket ADD to a held, protected position: the entry is
    working and its children cannot execute before it does."""
    entry = order(40, 'BUY', 50.0, stop=False)
    children = [order(41, 'SELL', 50.0, group='add', oca=1, parent=40),
                order(42, 'SELL', 50.0, stop=False, group='add', oca=1, parent=40)]
    protected = [order(31, 'SELL', 100.0)]
    assert exits_exceeding_position([(CON, 100.0)], protected + [entry] + children) == []
    assert exits_exceeding_position([], [entry] + children) == [], 'a bracket entering a flat instrument'
    # the entry is no longer listed (it filled, or was cancelled): the children are ordinary orders
    over, = exits_exceeding_position([(CON, 100.0)], protected + children)
    assert (over.kind, over.working) == (EXITS_EXCEED_POSITION, 150.0)
    flat, = exits_exceeding_position([], children)
    assert (flat.kind, [children[index].order_id for index in flat.orders]) == (STOP_WITHOUT_POSITION, [41])
    # an order of the same number on ANOTHER instrument is not its parent, and 0 names no order
    elsewhere = order(40, 'BUY', 50.0, stop=False, con_id=CON + 1)
    assert exits_exceeding_position([(CON, 100.0)], protected + [elsewhere] + children) != []
    by_hand = [order(0, 'BUY', 50.0, stop=False), order(0, 'SELL', 50.0, parent=0)]
    assert exits_exceeding_position([], by_hand) != []


@pytest.mark.parametrize('quantity', [None, float('nan'), float('inf'), -1.0, 1.7976931348623157e308])
def test_an_order_whose_quantity_cannot_be_read_is_named_and_counted_as_nothing(quantity):
    unread = order(32, 'SELL', quantity)
    # alone it makes no finding over a position, however large it may be ...
    assert exits_exceeding_position([(CON, 40.0)], [unread]) == []
    # ... beside orders that exceed the position it is named: the finding reads "at least"
    over, = exits_exceeding_position([(CON, 40.0)], [order(31, 'SELL', 140.0), unread])
    assert (over.working, over.orders, over.unreadable) == (140.0, (0,), (1,))
    # ... and over no position it is a stop without a position like any other
    flat, = exits_exceeding_position([], [unread])
    assert (flat.kind, flat.working, flat.orders, flat.unreadable) == (STOP_WITHOUT_POSITION, 0.0, (), (0,))


def test_what_the_report_cannot_see_is_not_reported():
    # a limit order over no position cannot be told from an opening order
    assert exits_exceeding_position([], [order(31, 'SELL', 100.0, stop=False)]) == []
    # a stop on the position's own side is not an exit (a SELL stop over a short)
    assert exits_exceeding_position([(CON, -100.0)], [order(31, 'SELL', 500.0)]) == []
    assert exits_exceeding_position([(CON, 100.0)], [order(31, 'BUY', 500.0)]) == []
    # a position that is not a number is not judged, flat or held
    assert exits_exceeding_position([(CON, float('nan'))], [order(31, 'SELL', 500.0)]) == []
    assert exits_exceeding_position([(CON, float('inf'))], [order(31, 'SELL', 500.0)]) == []


def test_instruments_are_judged_one_by_one_and_reported_in_conid_order():
    orders = [order(31, 'SELL', 140.0, con_id=300), order(32, 'SELL', 5.0, con_id=200),
              order(33, 'SELL', 10.0, con_id=100), order(34, 'BUY', 3.0, con_id=400)]
    found = exits_exceeding_position([(300, 40.0), (100, 10.0), (400, -2.0), (400, 1.0)], orders)
    assert [(each.con_id, each.kind, each.position, each.working) for each in found] == [
        (200, STOP_WITHOUT_POSITION, 0.0, 5.0),
        (300, EXITS_EXCEED_POSITION, 40.0, 140.0),
        (400, EXITS_EXCEED_POSITION, -1.0, 3.0)]            # two rows of one instrument add up


_QUANTITY = st.one_of(st.none(), st.sampled_from([0.0, 0.5, 1.0, 40.0, 100.0, 140.0]),
                      st.floats(min_value=0, max_value=1e6, allow_nan=False))
_ORDERS = st.lists(st.builds(
    WorkingOrder, con_id=st.sampled_from([100, 200]), order_id=st.integers(0, 6),
    action=st.sampled_from(['BUY', 'SELL']), quantity=_QUANTITY, oca_group=st.sampled_from(['', 'a', 'b']),
    oca_type=st.sampled_from([0, 1, 2, 3]), stop=st.booleans(), parent_id=st.integers(0, 6)), max_size=7)
_POSITIONS = st.lists(st.tuples(st.sampled_from([100, 200, 300]),
                                st.sampled_from([-140.0, -40.0, -1.0, 0.0, 0.5, 40.0, 100.0, 140.0])), max_size=3)


def _is_attached(each, orders):
    return each.parent_id > 0 and any(
        parent.order_id == each.parent_id and parent.con_id == each.con_id for parent in orders)


@settings(max_examples=400, deadline=None)
@given(positions=_POSITIONS, orders=_ORDERS)
def test_an_instrument_is_reported_exactly_when_coordination_would_count_more_than_is_held(positions, orders):
    before = (list(positions), list(orders))
    found = exits_exceeding_position(positions, orders)
    assert (positions, orders) == before, 'the report changed what it was handed'

    held: dict = {}
    for con_id, quantity in positions:
        held[con_id] = held.get(con_id, 0.0) + quantity
    reported = {each.con_id: each for each in found}
    assert len(reported) == len(found) and [each.con_id for each in found] == sorted(reported)
    for con_id in {each.con_id for each in orders} | set(held):
        position = held.get(con_id, 0.0)
        free = [each for each in orders if each.con_id == con_id and not _is_attached(each, orders)]
        if position == 0:
            expected = STOP_WITHOUT_POSITION if any(each.stop for each in free) else None
        else:
            side = 'SELL' if position > 0 else 'BUY'
            capacity = reserved_capacity([
                (float(each.quantity), each.oca_group, each.oca_type if each.oca_group else 0)
                for each in free if each.action == side and each.quantity is not None])
            expected = EXITS_EXCEED_POSITION if capacity > abs(position) else None
            if expected:
                assert reported[con_id].working == capacity and math.isfinite(capacity)
        assert (reported[con_id].kind if con_id in reported else None) == expected, (con_id, position, orders)
