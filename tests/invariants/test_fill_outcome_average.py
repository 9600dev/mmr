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
