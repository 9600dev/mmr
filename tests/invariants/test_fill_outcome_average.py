"""Invariants of record: what an EXECUTED proposal says it filled, and at what price.

`mmr proposals show` prints "filled 60 @ 4". The operator reads the price as
what the position cost. Two harms:

  * a price nobody traded at. The average of fills at 12.00 is 12.00, whatever
    else the journal does not know. A number below the lowest fill, or above
    the highest, is not an average of anything;
  * a fill that goes unreported, or is reported twice over, because of how the
    broker's cumulative fill was sliced into journal rows, or because an early
    row fell outside the window the journal is read through.

The properties name those harms and are silent on how `fill_outcome` gets
there. One of them does not hold today and is marked: BUG-45.
"""
import datetime as dt
import sys
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from trader.trading.proposal_outcome import fill_outcome

_SETTINGS = settings(max_examples=300, deadline=None)
T0 = dt.datetime(2026, 11, 5, 10, 0)

# Quantities in quarter shares and prices in cents: sums of them are exact, so
# every tolerance below is about `fill_outcome`'s arithmetic and nothing else.
_QUANTITY = st.integers(min_value=1, max_value=40_000).map(lambda quarters: quarters / 4.0)
_PRICE = st.integers(min_value=1, max_value=50_000_000).map(lambda cents: cents / 100.0)
# What a fill row holds when nobody knows the price: IB's "no price" zero and
# -1, the unset sentinel, a non-number, or a number the tracker marked unproven.
_NO_PRICE = st.sampled_from([0.0, -1.0, float('nan'), float('inf'), sys.float_info.max, 'unproven'])


def _order_fills(priced=_PRICE):
    return st.lists(st.tuples(_QUANTITY, priced), min_size=1, max_size=6)


def _events(orders, *, action='BUY', first_id=1, with_cumulative=True, halve=False):
    """Journal rows as the order tracker writes them: one ORDER_FILLED per
    cumulative-fill delta, each carrying the cumulative quantity so far."""
    events, clock = [], 0
    for index, fills in enumerate(orders):
        order_id, cumulative = first_id + index, 0.0
        for quantity, price in fills:
            for part in ([quantity / 2.0, quantity / 2.0] if halve else [quantity]):
                cumulative += part
                clock += 1
                metadata = {'cumulative_filled': cumulative} if with_cumulative else {}
                column = price
                if price == 'unproven':
                    column, metadata['price_evaluable'] = 99.0, False
                events.append(SimpleNamespace(
                    event_type='ORDER_FILLED', order_id=order_id, action=action, quantity=part,
                    price=column, timestamp=T0 + dt.timedelta(seconds=clock), id=clock,
                    metadata=metadata))
    return events


def _proven(price):
    return isinstance(price, float) and 0.0 < price < sys.float_info.max


def _between(average, prices):
    return min(prices) * (1 - 1e-12) <= average <= max(prices) * (1 + 1e-12)


class TestTheAverageIsAPriceThatWasTraded:

    @_SETTINGS
    @given(orders=st.lists(_order_fills(), min_size=1, max_size=3))
    def test_the_average_of_priced_fills_lies_between_the_lowest_and_the_highest(self, orders):
        result = fill_outcome(_events(orders), range(1, len(orders) + 1), action='BUY')
        prices = [price for fills in orders for _quantity, price in fills]
        assert result['avg_fill_price'] is not None
        assert _between(result['avg_fill_price'], prices)

    @_SETTINGS
    @given(orders=st.lists(_order_fills(), min_size=1, max_size=3))
    def test_the_average_times_the_shares_is_what_was_paid(self, orders):
        result = fill_outcome(_events(orders), range(1, len(orders) + 1), action='BUY')
        paid = sum(quantity * price for fills in orders for quantity, price in fills)
        assert result['avg_fill_price'] * result['filled_quantity'] == pytest.approx(paid, rel=1e-12)

    @_SETTINGS
    @given(entry=_order_fills(st.integers(100, 9_999).map(lambda cents: cents / 100.0)),
           exits=st.lists(_order_fills(st.integers(20_000, 90_000).map(lambda cents: cents / 100.0)),
                          min_size=1, max_size=2))
    def test_the_exit_legs_never_move_the_entry_s_average_nor_the_entry_theirs(self, entry, exits):
        """The entry traded below 100 and the legs above 200. A blend of the
        two sides is neither the price paid nor the price received."""
        events = _events([entry], action='BUY') + _events(exits, action='SELL', first_id=2)
        result = fill_outcome(events, range(1, len(exits) + 2), action='BUY')
        assert _between(result['avg_fill_price'], [price for _q, price in entry])
        assert _between(result['exit_avg_fill_price'],
                        [price for fills in exits for _q, price in fills])
        assert result['filled_quantity'] == sum(quantity for quantity, _p in entry)
        assert result['exit_filled_quantity'] == sum(q for fills in exits for q, _p in fills)

    @_SETTINGS
    @given(orders=st.lists(_order_fills(st.sampled_from([0.0, -1.0, -0.0, float('nan'), None])),
                           min_size=1, max_size=3))
    def test_fills_with_no_price_at_all_have_no_average_and_are_still_fills(self, orders):
        """Zero, a negative number and NaN are what the journal holds when the
        broker gave no price. The shares count; the average is not a number."""
        result = fill_outcome(_events(orders), range(1, len(orders) + 1), action='BUY')
        assert result['filled_quantity'] == sum(quantity for fills in orders for quantity, _p in fills)
        assert result['avg_fill_price'] is None

    @pytest.mark.xfail(strict=True, reason=(
        'BUG-45: fill_outcome divides the notional of the PRICED fills by ALL the shares filled, '
        'and takes any positive price column as a price: 40 unpriced + 20 @ 12.00 reads 4.00'))
    @_SETTINGS
    @given(orders=st.lists(_order_fills(st.one_of(_PRICE, _NO_PRICE)), min_size=1, max_size=3))
    @example(orders=[[(40.0, 0.0), (20.0, 12.0)]])                 # the tracker's own rows: 4.00
    @example(orders=[[(10.0, 'unproven')]])                        # a price marked unproven: 99.00
    @example(orders=[[(10.0, sys.float_info.max)]])                # IB's unset sentinel
    @example(orders=[[(10.0, float('inf')), (10.0, 12.0)]])
    def test_the_average_is_unknown_or_a_price_between_the_proven_fills(self, orders):
        """For every sequence of fills, with and without price evidence: the
        reported average is None, or it lies between the lowest and the
        highest fill price that had evidence."""
        result = fill_outcome(_events(orders), range(1, len(orders) + 1), action='BUY')
        proven = [price for fills in orders for _q, price in fills if _proven(price)]
        average = result['avg_fill_price']
        if not proven:
            assert average is None
        else:
            assert average is None or _between(average, proven)

    @pytest.mark.xfail(strict=True, reason=(
        'BUG-45: 40 shares proven filled with no price, then 20 @ 12.00, is reported '
        '"filled 60 @ 4" - the only shares with a price traded at 12.00'))
    def test_forty_unpriced_and_twenty_at_twelve_is_not_sixty_at_four(self):
        result = fill_outcome(_events([[(40.0, 0.0), (20.0, 12.0)]]), [1], 100, action='BUY')
        assert result['filled_quantity'] == 60.0
        assert result['avg_fill_price'] in (None, 12.0), result['avg_fill_price']


class TestEveryShareFilledIsReportedOnce:

    @_SETTINGS
    @given(orders=st.lists(_order_fills(), min_size=1, max_size=3), with_cumulative=st.booleans())
    def test_the_shares_and_the_average_do_not_depend_on_how_a_fill_was_sliced(self, orders,
                                                                                with_cumulative):
        ids = range(1, len(orders) + 1)
        whole = fill_outcome(_events(orders, with_cumulative=with_cumulative), ids, action='BUY')
        halved = fill_outcome(_events(orders, with_cumulative=with_cumulative, halve=True), ids,
                              action='BUY')
        total = sum(quantity for fills in orders for quantity, _p in fills)
        assert whole['filled_quantity'] == halved['filled_quantity'] == total
        assert halved['avg_fill_price'] == pytest.approx(whole['avg_fill_price'], rel=1e-12)
        assert {order: detail['filled_quantity'] for order, detail in whole['orders'].items()} == {
            index + 1: sum(quantity for quantity, _p in fills) for index, fills in enumerate(orders)}

    @_SETTINGS
    @given(fills=_order_fills(), data=st.data())
    def test_a_fill_is_reported_in_full_when_an_early_row_is_missing_from_the_read(self, fills, data):
        """The journal is read through a time window. Whichever rows of an
        order fall outside it, the order is never reported as having filled
        more than it did, never less than the rows that are read add up to,
        and never less than the cumulative figure the latest of them carries."""
        events = _events([fills])
        keep = data.draw(st.lists(st.booleans(), min_size=len(events), max_size=len(events)))
        read = [event for event, kept in zip(events, keep) if kept]
        result = fill_outcome(read, [1], action='BUY')
        total = sum(quantity for quantity, _p in fills)
        assert result['filled_quantity'] <= total
        assert result['filled_quantity'] >= sum(event.quantity for event in read)
        if read:
            assert result['filled_quantity'] >= max(e.metadata['cumulative_filled'] for e in read)
        if keep[-1]:
            assert result['filled_quantity'] == total

    @_SETTINGS
    @given(orders=st.lists(_order_fills(), min_size=1, max_size=3),
           target=st.one_of(st.none(), _QUANTITY))
    def test_a_proposal_never_reads_filled_with_shares_still_owed(self, orders, target):
        ids = range(1, len(orders) + 1)
        events = _events(orders)
        for event in events:
            event.metadata['remaining'] = 1.0             # every order still has a share to go
        result = fill_outcome(events, ids, target, action='BUY')
        total = sum(quantity for fills in orders for quantity, _p in fills)
        if target is not None and total >= target:
            assert result['outcome'] == 'filled'
        else:
            assert result['outcome'] == 'partially_filled'


class TestAReadWithRowsMissingStillReportsAPriceThatTraded:
    """The two harms at once. When rows of an order are missing from the read,
    the shares come from the cumulative figure the rows that are read carry -
    and those extra shares have no price. They must not be spread over."""

    @_SETTINGS
    @given(entries=st.lists(_order_fills(), min_size=1, max_size=3),
           legs=st.lists(_order_fills(), max_size=2), data=st.data())
    def test_the_average_lies_between_the_prices_of_the_rows_read_whichever_rows_are_missing(
            self, entries, legs, data):
        """For every journal and every subset of its rows that the read holds:
        the entry's average, and the exit legs', is None or lies between the
        lowest and the highest price of the rows READ for that side - and is
        None when no row of that side is read. Never a number below every
        fill, which is what a notional divided by shares it does not cover is."""
        events = _events(entries, action='BUY') + _events(legs, action='SELL', first_id=len(entries) + 1)
        keep = data.draw(st.lists(st.booleans(), min_size=len(events), max_size=len(events)))
        read = [event for event, kept in zip(events, keep) if kept]
        result = fill_outcome(read, range(1, len(entries) + len(legs) + 1), action='BUY')
        for side, figure in (('BUY', 'avg_fill_price'), ('SELL', 'exit_avg_fill_price')):
            prices = [event.price for event in read if event.action == side]
            if not prices:
                assert result[figure] is None
            else:
                assert result[figure] is None or _between(result[figure], prices), (side, result[figure])

    def test_three_shares_at_eleven_of_an_order_that_filled_five_are_not_five_at_six_sixty(self):
        """Pinned. The first fill of the order, 2 @ 10.00, fell outside the
        window; the row that is read says 3 more filled at 11.00 and 5 in all.
        The proposal filled 5. What the 3 cost divided by all 5 is 6.60: a
        price below every fill of the order, read or not."""
        read = _events([[(2.0, 10.0), (3.0, 11.0)]])[1:]
        assert [(event.quantity, event.price, event.metadata) for event in read] == [
            (3.0, 11.0, {'cumulative_filled': 5.0})]
        result = fill_outcome(read, [1], 5.0, action='BUY')
        assert result['filled_quantity'] == 5.0
        assert result['avg_fill_price'] in (None, 11.0), result['avg_fill_price']


# What every fill row of an order holds when the broker gave no price for it at
# all: the values of the all-unpriced property above. (A positive number that
# is not a price - infinity, the unset sentinel, a price marked unproven - is
# BUG-45 and stays with the marked property.)
_UNPRICED = st.sampled_from([0.0, -1.0, -0.0, float('nan'), None])


def _priced_and_unpriced_orders():
    """The orders of one side of a proposal: each wholly priced or wholly
    unpriced, at least one of each, in any order."""
    priced = st.lists(_order_fills(), min_size=1, max_size=2)
    unpriced = st.lists(_order_fills(_UNPRICED), min_size=1, max_size=2)
    return st.tuples(priced, unpriced).flatmap(lambda both: st.permutations(both[0] + both[1]))


def _has_prices(fills):
    return _proven(fills[0][1])


def _journal(entries, legs, action, unproven_marked):
    """The rows of a proposal's entry orders (ids from 1) and of its exit legs
    (the ids after them, the other side). `unproven_marked`: every row without
    a price also carries the order tracker's own mark, price_evaluable False."""
    other = 'SELL' if action == 'BUY' else 'BUY'
    events = _events(entries, action=action) + _events(legs, action=other, first_id=len(entries) + 1)
    if unproven_marked:
        for event in events:
            if not _proven(event.price):
                event.metadata['price_evaluable'] = False
    return events


class TestAnOrderWithNoPriceAtAllDoesNotMoveTheAverage:
    """A proposal is often more than one order on a side: a position-crossing
    order is placed as a reduction and an opening remainder, a bracket has a
    take-profit and a stop. One of them can be known to have filled with no
    price at all (a completedOrder replay proves the shares and nothing else)
    while another has every price. The shares of the first are fills of the
    proposal. Its missing price is not a price of zero: spread over, it drags
    the average below every fill - the harm this file names - and nothing
    else in the file put such an order beside a priced one and passed."""

    @_SETTINGS
    @given(entries=_priced_and_unpriced_orders(), legs=_priced_and_unpriced_orders(),
           action=st.sampled_from(['BUY', 'SELL']), unproven_marked=st.booleans())
    def test_the_average_of_each_side_lies_between_the_prices_of_its_orders_that_have_one(
            self, entries, legs, action, unproven_marked):
        """For the entry side and for the exit legs, each holding at least one
        order with prices and one without: every share is reported, and the
        side's average is None or lies between the lowest and the highest
        price of ITS priced orders."""
        events = _journal(entries, legs, action, unproven_marked)
        result = fill_outcome(events, range(1, len(entries) + len(legs) + 1), action=action)
        for orders, shares, figure in ((entries, 'filled_quantity', 'avg_fill_price'),
                                       (legs, 'exit_filled_quantity', 'exit_avg_fill_price')):
            prices = [price for fills in orders if _has_prices(fills) for _q, price in fills]
            assert result[shares] == sum(quantity for fills in orders for quantity, _p in fills)
            assert result[figure] is None or _between(result[figure], prices), (figure, result[figure])

    @_SETTINGS
    @given(entries=_priced_and_unpriced_orders(), legs=_priced_and_unpriced_orders(),
           action=st.sampled_from(['BUY', 'SELL']), unproven_marked=st.booleans())
    def test_taking_the_orders_with_no_price_out_of_the_journal_changes_neither_average(
            self, entries, legs, action, unproven_marked):
        """Between the prices is not yet the average. An order with no price
        valued at what the order before it traded at, or at any other price
        of the proposal, leaves the figure between the fills and makes it a
        price nobody proved. So: each side's average is None, or it is the
        average the same journal reports once the orders with no price are
        taken out of it - on either side, wherever they stood among the
        others."""
        ids = range(1, len(entries) + len(legs) + 1)
        events = _journal(entries, legs, action, unproven_marked)
        unpriced = {order for order, fills in zip(ids, entries + legs) if not _has_prices(fills)}
        result = fill_outcome(events, ids, action=action)
        without = fill_outcome([event for event in events if event.order_id not in unpriced],
                               [order for order in ids if order not in unpriced], action=action)
        for figure in ('avg_fill_price', 'exit_avg_fill_price'):
            assert without[figure] is not None
            assert result[figure] is None or result[figure] == pytest.approx(without[figure], rel=1e-12), (
                figure, result[figure], without[figure])

    @pytest.mark.parametrize('no_price, unproven_marked', [
        (0.0, True),                    # what the order tracker writes: zero, marked unproven
        (0.0, False), (-1.0, False), (float('nan'), False), (None, False),
    ], ids=repr)
    def test_ten_shares_with_no_price_and_ten_at_twelve_in_two_orders_are_not_twenty_at_six(
            self, no_price, unproven_marked):
        """Pinned. A proposal placed as two orders on its side: one proven to
        have filled 10 shares with no price, the other filled 10 @ 12.00. The
        proposal filled 20. What the second cost divided by all twenty is
        6.00, a price below every fill; the only shares with a price traded
        at 12.00."""
        events = _journal([[(10.0, no_price)], [(10.0, 12.0)]], [], 'BUY', unproven_marked)
        result = fill_outcome(events, [1, 2], 20.0, action='BUY')
        assert result['filled_quantity'] == 20.0
        assert result['avg_fill_price'] in (None, 12.0), result['avg_fill_price']
        # ... whichever of the two orders was placed first.
        events = _journal([[(10.0, 12.0)], [(10.0, no_price)]], [], 'BUY', unproven_marked)
        result = fill_outcome(events, [1, 2], 20.0, action='BUY')
        assert result['filled_quantity'] == 20.0
        assert result['avg_fill_price'] in (None, 12.0), result['avg_fill_price']

    def test_an_exit_leg_with_no_price_and_one_at_fourteen_are_not_ten_at_seven(self):
        """Pinned. A bracket: the entry bought 12 @ 9.50; one leg is proven to
        have sold 5 with no price, the other sold 5 @ 14.00. The legs sold 10,
        and 7.00 is a price neither of them traded at. The entry's own average
        is the 9.50 every share of it cost: the leg with no price is not the
        entry's either."""
        events = _journal([[(12.0, 9.5)]], [[(5.0, 0.0)], [(5.0, 14.0)]], 'BUY', True)
        result = fill_outcome(events, [1, 2, 3], 12.0, action='BUY')
        assert (result['filled_quantity'], result['exit_filled_quantity']) == (12.0, 10.0)
        assert result['exit_avg_fill_price'] in (None, 14.0), result['exit_avg_fill_price']
        assert result['avg_fill_price'] == 9.5

    def test_thirty_shares_with_no_price_between_eight_at_twelve_and_four_at_eighteen(self):
        """Pinned. Three orders on the proposal's side: 8 @ 12.00, then 30
        with no price, then 4 @ 18.00. The twelve shares that have a price
        cost 168.00: 14.00 a share. Spread over all 42 that is 4.00, below
        every fill. With the 30 valued at the order before them it is 12.57,
        at the order after them 16.86: both between the fills, and neither is
        a price anything is known to have traded at."""
        events = _journal([[(8.0, 12.0)], [(30.0, None)], [(4.0, 18.0)]], [], 'SELL', False)
        result = fill_outcome(events, [1, 2, 3], 42.0, action='SELL')
        assert result['filled_quantity'] == 42.0
        assert result['avg_fill_price'] in (None, 14.0), result['avg_fill_price']
