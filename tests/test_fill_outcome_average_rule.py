"""A proposal's average fill price is the price of every share it counts, or it is unknown (BUG-45).

`mmr proposals show` prints "filled 60 @ 4" from ``fill_outcome``. The order
tracker can prove that shares filled without proving what they cost (a
completed-order replay: quantity, no price), and it writes such a row with a
price of 0 and ``price_evaluable: False``. ``fill_outcome`` added those shares
to the quantity, left them out of the notional, and divided:

    40 shares unpriced, then 20 @ 12.00   ->   "filled 60 @ 4"

and it took any positive number in the price column for a price: 99.00 marked
unproven read 99, IB's unset sentinel (1.8e308) read as a price.

The rule now, which is the ledger's (``fill_pairing``: "a price without
evidence is never a number", and ``fill_price_or_none`` for what evidence is):

    the average of a side is the volume-weighted price of the fill rows read
    for it - when EVERY one of them has a proven price. Otherwise it is None,
    and the shares are still counted.

12.00, the average of the priced part, would also be "a price that traded"
(tests/invariants/test_fill_outcome_average.py accepts it) - printed beside
"filled 60" it is the price of twenty shares under the quantity of sixty.

Stated here, for the entry and for the exit legs alike:

  1. for every journal, and every subset of its rows that a read holds: the
     average is a number exactly when there are fill rows and all are priced,
     and then it is sum(q x px) / sum(q) of those rows;
  2. every shape a price column and its evidence flag can take, one by one -
     the shapes ``fill_price_or_none``'s own tests list;
  3. the shares do not depend on the price: an unpriced row counts in
     ``filled_quantity``, in the outcome and in the order's detail as before;
  4. the one thing left as it was, for decision 13e: shares the broker's
     cumulative figure reports BEYOND the rows read.
"""
import datetime as dt
import math
import sys
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from trader.trading.proposal_outcome import FILLED, PARTIAL, fill_outcome

_SETTINGS = settings(max_examples=300, deadline=None)
T0 = dt.datetime(2026, 11, 5, 10, 0)
ABSENT = 'no price_evaluable key'

# Quarter shares and cents, as in the spec file: sums are exact, so a tolerance
# below is about the division and nothing else.
_QUANTITY = st.integers(min_value=1, max_value=40_000).map(lambda quarters: quarters / 4.0)
_CENTS = st.integers(min_value=1, max_value=50_000_000).map(lambda cents: cents / 100.0)
# (price column, evidence flag): a proven price ...
_PROVEN = st.tuples(_CENTS, st.sampled_from([ABSENT, True]))
# ... and every way a row can lack one: IB's "no price" zero and -1, the unset
# sentinel, a non-number, nothing, a boolean - or a number the tracker marked.
_UNPROVEN = st.one_of(
    st.tuples(st.sampled_from([0.0, -0.0, -1.0, float('nan'), float('inf'), float('-inf'),
                               sys.float_info.max, None, True, False]),
              st.sampled_from([ABSENT, True])),
    st.tuples(_CENTS, st.sampled_from([False, None, 0, 1, 'true', 1.0])))
_FILL = st.tuples(_QUANTITY, st.one_of(_PROVEN, _PROVEN, _UNPROVEN))
_ALL_PROVEN = st.tuples(_QUANTITY, _PROVEN)


def _rows(orders, *, first_id=1, action='BUY', with_cumulative=True):
    """ORDER_FILLED rows as the tracker writes them, one per fill delta."""
    rows, clock = [], 0
    for index, fills in enumerate(orders):
        cumulative = 0.0
        for quantity, (price, flag) in fills:
            cumulative += quantity
            clock += 1
            metadata = {'cumulative_filled': cumulative} if with_cumulative else {}
            if flag is not ABSENT:
                metadata['price_evaluable'] = flag
            rows.append(SimpleNamespace(
                event_type='ORDER_FILLED', order_id=first_id + index, action=action, quantity=quantity,
                price=price, timestamp=T0 + dt.timedelta(seconds=first_id * 100 + clock),
                id=first_id * 100 + clock, metadata=metadata))
    return rows


def _proven(row) -> bool:
    """The ledger's rule, restated for the shapes generated here: the row does
    not mark its price unproven, and the price is a positive finite number
    below IB's unset sentinel (and not a boolean)."""
    flag = row.metadata.get('price_evaluable', True)
    price = row.price
    return (flag is True and isinstance(price, float) and math.isfinite(price)
            and 0.0 < price < sys.float_info.max)


def _expected_average(rows):
    """The rule: no rows, or one without a proven price -> None; else the VWAP."""
    if not rows or not all(_proven(row) for row in rows):
        return None
    return sum(row.quantity * row.price for row in rows) / sum(row.quantity for row in rows)


def _same(average, expected):
    if expected is None:
        return average is None
    return average is not None and average == pytest.approx(expected, rel=1e-12)


# --------------------------------------------------------------------------- 1. every journal, every read

@_SETTINGS
@given(entries=st.lists(st.lists(_FILL, min_size=1, max_size=5), min_size=1, max_size=3),
       legs=st.lists(st.lists(_FILL, min_size=1, max_size=4), max_size=2),
       with_cumulative=st.booleans(), data=st.data())
@example(entries=[[(40.0, (0.0, False)), (20.0, (12.0, True))]], legs=[], with_cumulative=True,
         data=None)                                                        # the tracker's own rows: was 4.00
@example(entries=[[(10.0, (99.0, False))]], legs=[], with_cumulative=True, data=None)        # was 99.00
@example(entries=[[(10.0, (sys.float_info.max, ABSENT))]], legs=[], with_cumulative=True, data=None)
@example(entries=[[(5.0, (10.0, ABSENT))], [(5.0, (0.0, ABSENT))]], legs=[], with_cumulative=True,
         data=None)                                                        # two entry orders: was 10.00
@example(entries=[[(5.0, (10.0, ABSENT))]], legs=[[(5.0, (12.0, False))]], with_cumulative=False, data=None)
def test_the_average_is_the_price_of_every_fill_row_read_or_it_is_unknown(entries, legs, with_cumulative, data):
    rows = (_rows(entries, with_cumulative=with_cumulative)
            + _rows(legs, first_id=len(entries) + 1, action='SELL', with_cumulative=with_cumulative))
    keep = ([True] * len(rows) if data is None else
            data.draw(st.lists(st.booleans(), min_size=len(rows), max_size=len(rows))))
    read = [row for row, kept in zip(rows, keep) if kept]
    result = fill_outcome(read, range(1, len(entries) + len(legs) + 1), action='BUY')
    for side, figure in (('BUY', 'avg_fill_price'), ('SELL', 'exit_avg_fill_price')):
        of_side = [row for row in read if row.action == side]
        assert _same(result[figure], _expected_average(of_side)), (
            side, result[figure], [(row.quantity, row.price, row.metadata) for row in of_side])


@_SETTINGS
@given(entries=st.lists(st.lists(_ALL_PROVEN, min_size=1, max_size=5), min_size=1, max_size=3),
       where=st.data(), stray=st.tuples(_QUANTITY, _UNPROVEN))
def test_one_row_without_a_price_anywhere_in_the_fill_makes_the_average_unknown(entries, where, stray):
    """The control and the statement in one journal: priced throughout, it has
    an average; with ONE row of ANY order replaced by a row that has no proven
    price - first, last or in between - it has none, and counts the same
    number of rows as fills."""
    result = fill_outcome(_rows(entries), range(1, len(entries) + 1), action='BUY')
    assert result['avg_fill_price'] is not None

    order = where.draw(st.integers(0, len(entries) - 1))
    at = where.draw(st.integers(0, len(entries[order]) - 1))
    spoiled = [list(fills) for fills in entries]
    spoiled[order][at] = stray
    result = fill_outcome(_rows(spoiled), range(1, len(entries) + 1), action='BUY')
    assert result['avg_fill_price'] is None
    assert result['filled_quantity'] == sum(quantity for fills in spoiled for quantity, _price in fills)


# --------------------------------------------------------------------------- 2. the shapes, one by one

def _single(price, flag=ABSENT, quantity=1.0):
    return _rows([[(quantity, (price, flag))]])


@pytest.mark.parametrize('price, proven', [
    (10.0, 10.0), (1, 1.0), ('12.5', 12.5), (5e-324, 5e-324),
    (math.nextafter(sys.float_info.max, 0.0), math.nextafter(sys.float_info.max, 0.0)),
])
@pytest.mark.parametrize('flag', [ABSENT, True])
def test_a_positive_finite_price_below_the_sentinel_is_the_price(price, proven, flag):
    result = fill_outcome(_single(price, flag), [1], 1.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 1.0, proven)


@pytest.mark.parametrize('price', [None, 0, 0.0, -0.0, -1.0, math.nan, math.inf, -math.inf,
                                   sys.float_info.max, True, False, 'missing', '', 10 ** 400,
                                   [], pytest.param(object(), id='an object')], ids=repr)
def test_anything_else_in_the_price_column_is_no_price_and_the_shares_still_filled(price):
    """Three of these raised out of ``fill_outcome`` before ('missing', the
    object, the integer too large for a float), and took the listing or the
    reconcile lookup with them; True read as 1.00 and the sentinel as a price."""
    result = fill_outcome(_single(price, quantity=5.0), [1], 8.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (PARTIAL, 5.0, None)
    assert result['orders'][1] == {'filled_quantity': 5.0, 'state': 'working', 'role': 'entry'}
    # ... and beside a priced fill of the same order it leaves no average either
    beside = _rows([[(5.0, (10.0, ABSENT)), (5.0, (price, ABSENT))]])
    result = fill_outcome(beside, [1], 10.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 10.0, None)


@pytest.mark.parametrize('flag', [False, None, 0, 1, 'true', 1.0], ids=repr)
def test_a_price_is_proven_only_when_the_row_does_not_say_otherwise(flag):
    """The tracker writes ``price_evaluable: False`` beside a fill it could not
    price. Exactly True - or no key at all, which is every row written before
    the key existed - leaves the price standing."""
    assert fill_outcome(_single(12.0, flag), [1], action='BUY')['avg_fill_price'] is None
    assert fill_outcome(_single(12.0, True), [1], action='BUY')['avg_fill_price'] == 12.0
    assert fill_outcome(_single(12.0), [1], action='BUY')['avg_fill_price'] == 12.0


# --------------------------------------------------------------------------- the registered cases, as examples

def test_forty_unpriced_and_twenty_at_twelve_is_sixty_at_no_price():
    rows = _rows([[(40.0, (0.0, False)), (20.0, (12.0, True))]])
    result = fill_outcome(rows, [1], 100, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (PARTIAL, 60.0, None)
    assert result['orders'][1]['filled_quantity'] == 60.0


def test_an_order_without_a_price_takes_the_average_from_the_whole_entry_not_only_from_itself():
    """A position-crossing proposal is two orders on one side. The reduction
    filled 5 @ 10.00; the opening half's 5 shares came from a replay with no
    price. "filled 10 @ 10" was the average of one order under the shares of
    two."""
    rows = _rows([[(5.0, (10.0, ABSENT))], [(5.0, (0.0, False))]])
    result = fill_outcome(rows, [1, 2], 10.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 10.0, None)
    priced = fill_outcome(_rows([[(5.0, (10.0, ABSENT))], [(5.0, (11.0, ABSENT))]]), [1, 2], 10.0, action='BUY')
    assert priced['avg_fill_price'] == pytest.approx(10.5)


def test_the_entry_and_its_exit_legs_each_answer_for_their_own_rows():
    entry = _rows([[(5.0, (10.0, ABSENT))]])
    unpriced_leg = _rows([[(5.0, (0.0, False))]], first_id=2, action='SELL')
    result = fill_outcome(entry + unpriced_leg, [1, 2], 5.0, action='BUY')
    assert (result['avg_fill_price'], result['exit_filled_quantity'], result['exit_avg_fill_price']) == (
        10.0, 5.0, None)

    unpriced_entry = _rows([[(5.0, (0.0, False))]])
    leg = _rows([[(2.0, (12.0, ABSENT)), (3.0, (13.0, ABSENT))]], first_id=2, action='SELL')
    result = fill_outcome(unpriced_entry + leg, [1, 2], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 5.0, None)
    assert (result['exit_filled_quantity'], result['exit_avg_fill_price']) == (5.0, pytest.approx(12.6))

    half_priced_leg = _rows([[(2.0, (12.0, ABSENT)), (3.0, (math.inf, ABSENT))]], first_id=2, action='SELL')
    result = fill_outcome(entry + half_priced_leg, [1, 2], 5.0, action='BUY')
    assert (result['avg_fill_price'], result['exit_filled_quantity'], result['exit_avg_fill_price']) == (
        10.0, 5.0, None)


def test_mmr_proposals_show_prints_the_shares_and_no_price(tmp_path, capsys, monkeypatch):
    """The registered case where an operator reads it: journal rows in a real
    EventStore, through ``MMR.proposal_detail`` and `mmr proposals show`. It
    printed "(filled 60 @ 4)"."""
    import argparse

    from trader import mmr_cli
    from trader.data.event_store import EventStore, EventType, TradingEvent
    from trader.data.proposal_store import ProposalStore
    from trader.sdk import MMR
    from trader.trading.proposal import ExecutionSpec, TradeProposal

    db = str(tmp_path / 'mmr.duckdb')
    proposals, events = ProposalStore(db), EventStore(db)
    proposal_id = proposals.add(TradeProposal(symbol='OWN', action='BUY', quantity=100.0,
                                              execution=ExecutionSpec(order_type='MARKET')))
    assert proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
    assert proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=[17])
    now = dt.datetime.now()
    for seconds, quantity, price, metadata in (
            (1, 40.0, 0.0, {'cumulative_filled': 40.0, 'remaining': 60.0, 'price_evaluable': False}),
            (2, 20.0, 12.0, {'cumulative_filled': 60.0, 'remaining': 40.0, 'price_evaluable': True})):
        events.append(TradingEvent(EventType.ORDER_FILLED, now + dt.timedelta(seconds=seconds), 'owner',
                                   order_id=17, symbol='OWN', action='BUY', quantity=quantity, price=price,
                                   metadata=metadata))
    mmr = object.__new__(MMR)
    mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': db})
    mmr._prop_store = proposals
    mmr._proposal_ttl = lambda: None

    fill = mmr.proposal_detail(proposal_id)['fill']
    assert (fill['outcome'], fill['filled_quantity'], fill['avg_fill_price']) == (PARTIAL, 60.0, None)

    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    capsys.readouterr()
    mmr_cli._handle_proposals(mmr, argparse.Namespace(proposals_action='show', proposal_id=proposal_id))
    out = capsys.readouterr().out
    assert '(filled 60)' in out and '@ 4' not in out and '@ 12' not in out


# --------------------------------------------------------------------------- 3. the shares do not depend on the price

@_SETTINGS
@given(entries=st.lists(st.lists(_FILL, min_size=1, max_size=5), min_size=1, max_size=3),
       legs=st.lists(st.lists(_FILL, min_size=1, max_size=4), max_size=2),
       target=st.one_of(st.none(), _QUANTITY))
def test_what_filled_is_the_same_whatever_the_price_columns_hold(entries, legs, target):
    """The same journal with every row priced at 10.00: the outcome, the
    shares of each side and each order's detail are identical. Only the two
    averages can differ."""
    def read(orders_of_entries, orders_of_legs):
        rows = _rows(orders_of_entries) + _rows(orders_of_legs, first_id=len(entries) + 1, action='SELL')
        return fill_outcome(rows, range(1, len(entries) + len(legs) + 1), target, action='BUY')

    def priced(orders):
        return [[(quantity, (10.0, ABSENT)) for quantity, _price in fills] for fills in orders]

    as_written, all_priced = read(entries, legs), read(priced(entries), priced(legs))
    for figure in ('outcome', 'filled_quantity', 'exit_filled_quantity', 'orders'):
        assert as_written[figure] == all_priced[figure], figure
    assert all_priced['avg_fill_price'] == pytest.approx(10.0)


# --------------------------------------------------------------------------- one threshold

def test_a_billionth_of_a_share_without_a_price_is_nothing_and_more_than_that_is_a_share():
    """The module's one threshold, 1e-9 of a share, where the average uses it
    for the second time: an unpriced row of a billionth of a share leaves the
    average standing, as a billionth of a share is nowhere a fill; two
    billionths do not. (The quantities are chosen so that the sums are exact.)"""
    billionth = 1e-9
    priced = math.nextafter(math.nextafter(billionth, 1.0), 1.0)
    assert (priced + billionth) - priced == billionth, 'control: the sum is exact'

    def average(unpriced):
        rows = _rows([[(priced, (10.0, ABSENT)), (unpriced, (0.0, False))]])
        return fill_outcome(rows, [1], action='BUY')['avg_fill_price']

    assert average(billionth) == pytest.approx(10.0)
    assert average(2 * billionth) is None


# --------------------------------------------------------------------------- 4. left as it was (decision 13e)

def test_shares_reported_beyond_the_rows_read_still_leave_the_average_of_the_rows_read():
    """Not decided, and not changed: the first fill of the order (2 @ 10.00)
    fell outside the window the journal is read through; the row that is read
    says 3 @ 11.00 and "5 in all". The proposal filled 5, and the average is
    that of the row read - the two shares beyond it have no price either, and
    whether that makes the average unknown is the owner's question 13e.
    tests/test_proposal_outcome_table.py pins the same figure."""
    read = _rows([[(2.0, (10.0, ABSENT)), (3.0, (11.0, ABSENT))]])[1:]
    assert read[0].metadata == {'cumulative_filled': 5.0}
    result = fill_outcome(read, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 5.0, 11.0)


def test_a_row_read_without_a_price_is_no_average_there_either():
    read = _rows([[(2.0, (10.0, ABSENT)), (3.0, (0.0, False))]])[1:]
    result = fill_outcome(read, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 5.0, None)
