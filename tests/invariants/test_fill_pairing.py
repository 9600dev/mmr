"""Invariants of record: the PnL ledger neither loses nor invents a share or a
dollar, and never reports a figure it has no evidence for.

`mmr strategies pnl` pairs the fills attributed to each strategy into closed
trades and open lots. It is the live-versus-backtest ledger: the number a
person compares with a backtest before trusting a strategy with more. The
pairing arithmetic (trader.data.fill_pairing) is pure, so the properties here
quantify over fill sequences and say nothing about how the answer is reached:

  * SHARES - every share bought is in a closed trade or in the open lot, once;
    no trade closes a share nobody sold.
  * MONEY - for any mark, realized PnL plus the marked value of what is still
    open is exactly what the exits brought in, plus the open shares at the
    mark, less what the entries cost.
  * SLICING - how the broker cut a fill into partial fills changes nothing.
  * EVIDENCE - a price nobody proved never becomes a number: the figures that
    depend on it are withheld, the shares still move, and every figure that is
    reported is the one full evidence would give.
  * ATTRIBUTION - strategies and instruments never share inventory.
  * NOT A FILL - a row with no side or no positive finite quantity moves nothing.
  * WHEN - a trade is dated by the last fill it is made of, so its PnL is
    reported under the day the shares were actually sold.
  * UNMATCHED - a sell that finds its book empty is counted, once, whatever
    came before it; it is never a trade and never dropped.
  * NOTHING SOLD - a sell that finds its book empty closed no share, so it
    changes no trade: not its shares, its prices or its PnL, not the number
    of fills it is made of, not the instant it is dated by. That holds for
    the rest of an exit order that arrives after the order's earlier fill
    sold the last share, as for a stranger's sell.

Before these, swapping the cost-basis weights, or replacing them with a plain
mean, passed every test in the repository (every example added equal
quantities at each price).

Not stated here, on purpose: shares sold beyond the attributed lot are capped
and dropped without a count, and so are rows that are not fills. Whether the
ledger should count them is the owner's decision (register gap G63).
"""
import datetime as dt
import math
import sys

import pytest
from hypothesis import example, given, settings, strategies as st

from trader.data.fill_pairing import (FLAT_SHARES, fill_order_key, fill_price_or_none,
                                      pair_fills_long_only)

_SETTINGS = settings(max_examples=400, deadline=None)
T0 = dt.datetime(2026, 11, 13, 10, 0)

# Two strategies and two instruments: three books that can be confused.
_KEY = st.sampled_from([('orb_a', 1), ('orb_a', 2), ('vwap_b', 1)])
_SIDE = st.sampled_from(['BUY', 'SELL'])
_ORDER = st.sampled_from([None, 'o1', 'o2', 'o3'])
# Whole shares, thousandths (forex, crypto), and sizes a retail book never
# sees but a float does: dust and millions.
_QUANTITY = st.one_of(
    st.integers(min_value=1, max_value=5_000).map(float),
    st.integers(min_value=1, max_value=5_000_000).map(lambda thousandths: thousandths / 1_000.0),
    st.sampled_from([1e-9, 2e-9, 3e-9, 0.5, 1e6, 123_456.789]))
_PRICE = st.one_of(
    st.integers(min_value=1, max_value=50_000_000).map(lambda cents: cents / 100.0),
    st.sampled_from([1e-4, 0.0625, 3.3333333333333335, 1e6]))
# What a fill row holds when there is no price evidence.
_NO_PRICE = st.sampled_from([None, 0.0, -1.0, float('nan'), float('inf'), sys.float_info.max, True,
                             'missing'])
_FILL = st.tuples(_KEY, _SIDE, _QUANTITY, _PRICE, _ORDER)
_FILLS = st.lists(_FILL, min_size=0, max_size=14)


def _rows(fills):
    return [(key[0], key[1], side, quantity, price, T0 + dt.timedelta(seconds=index), order)
            for index, (key, side, quantity, price, order) in enumerate(fills)]


def _keys(fills):
    return sorted({key for key, *_rest in fills})


def _of(key, things):
    return [thing for thing in things if (thing['strategy'], thing['conid']) == key]


def _proven(price):
    return (isinstance(price, float) and math.isfinite(price) and 0 < price < sys.float_info.max)


def _never_oversold(fills):
    """The same fills with every SELL cut down to what its book then holds
    (and dropped when it holds nothing): a ledger with no excess sell. A book
    left with at most FLAT_SHARES is flat, as the ledger has it."""
    held, kept = {}, []
    for key, side, quantity, price, order in fills:
        if side == 'BUY':
            held[key] = held.get(key, 0.0) + quantity
        else:
            quantity = min(quantity, held.get(key, 0.0))
            if quantity <= 0:
                continue
            held[key] -= quantity
            if held[key] <= FLAT_SHARES:
                held[key] = 0.0
        kept.append((key, side, quantity, price, order))
    return kept


class TestNoShareIsLostOrCountedTwice:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, _QUANTITY, st.one_of(_PRICE, _NO_PRICE), _ORDER),
                          max_size=14))
    def test_every_share_bought_is_in_a_closed_trade_or_in_the_open_lot(self, fills):
        """With or without prices, whatever the order keys: per (strategy,
        instrument), bought == closed + open. A lot left with at most a
        billionth of a share is flat, so each exit may drop that much."""
        closed, open_lots, _unmatched = pair_fills_long_only(_rows(fills))
        for key in _keys(fills):
            bought = math.fsum(q for k, side, q, _p, _o in fills if k == key and side == 'BUY')
            sells = sum(1 for k, side, *_rest in fills if k == key and side == 'SELL')
            accounted = math.fsum([t['quantity'] for t in _of(key, closed)]
                                  + [lot['quantity'] for lot in _of(key, open_lots)])
            assert abs(accounted - bought) <= FLAT_SHARES * sells + 1e-12 * bought
            assert len(_of(key, open_lots)) <= 1

    def test_the_share_that_rounding_and_the_flat_rule_drop_together(self):
        """Pinned: found by Hypothesis while this file was written. 1e-9 + 0.5
        rounds to 0.5 + 9.99999972e-10, so selling 0.5 leaves less than a
        billionth and the lot is flat. A billionth of a share bought is then
        in no trade and no lot: 1.00000008e-9 short, of which 1e-9 is the
        flat rule and the rest is the addition. Both allowances are needed."""
        fills = [(('vwap_b', 1), 'BUY', 1e-09, 0.01, None), (('vwap_b', 1), 'BUY', 0.5, 0.01, None),
                 (('vwap_b', 1), 'SELL', 0.5, 0.01, None), (('vwap_b', 1), 'BUY', 1.0, 0.01, None)]
        closed, open_lots, unmatched = pair_fills_long_only(_rows(fills))
        assert [trade['quantity'] for trade in closed] == [0.5]
        assert [lot['quantity'] for lot in open_lots] == [1.0] and unmatched == 0
        missing = math.fsum([1e-09, 0.5, 1.0]) - 1.5
        assert FLAT_SHARES < missing <= FLAT_SHARES + 1e-12 * 1.5

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, _QUANTITY, st.one_of(_PRICE, _NO_PRICE), _ORDER),
                          max_size=14))
    def test_no_trade_closes_a_share_that_was_not_sold_or_not_bought(self, fills):
        closed, open_lots, unmatched = pair_fills_long_only(_rows(fills))
        for key in _keys(fills):
            bought = math.fsum(q for k, side, q, _p, _o in fills if k == key and side == 'BUY')
            sold = math.fsum(q for k, side, q, _p, _o in fills if k == key and side == 'SELL')
            closed_shares = math.fsum(t['quantity'] for t in _of(key, closed))
            assert closed_shares <= sold * (1 + 1e-12)
            assert closed_shares <= bought * (1 + 1e-12)
        assert all(trade['quantity'] > 0 and trade['fills'] >= 1 for trade in closed)
        assert all(lot['quantity'] > 0 for lot in open_lots)
        assert 0 <= unmatched <= sum(1 for _k, side, *_rest in fills if side == 'SELL')

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, st.just('SELL'), _QUANTITY, _PRICE, _ORDER), max_size=10))
    def test_a_sell_with_nothing_attributed_is_counted_never_guessed_into_a_trade(self, fills):
        """Long-only: selling what the strategy was never attributed is not a
        short and not a trade. Each such row is counted."""
        closed, open_lots, unmatched = pair_fills_long_only(_rows(fills))
        assert closed == [] and open_lots == []
        assert unmatched == len(fills)


class TestTheMoneyAddsUp:

    @_SETTINGS
    @given(fills=_FILLS, mark=_PRICE)
    @example(fills=[(('orb_a', 1), 'BUY', 100.0, 10.0, 'o1'), (('orb_a', 1), 'BUY', 10.0, 20.0, 'o2')],
             mark=12.0)
    def test_for_any_mark_realized_plus_marked_open_is_proceeds_plus_open_at_mark_less_cost(
            self, fills, mark):
        """realized + sum(open x (mark - basis)) == proceeds + mark x open - cost,
        per (strategy, instrument), for every fully priced ledger without an
        excess sell. Swapped weights, a plain mean, a flipped sign or a dropped
        fill each break it."""
        fills = _never_oversold(fills)
        closed, open_lots, unmatched = pair_fills_long_only(_rows(fills))
        assert unmatched == 0
        for key in _keys(fills):
            mine = [(side, q, p) for k, side, q, p, _o in fills if k == key]
            cost = math.fsum(q * p for side, q, p in mine if side == 'BUY')
            proceeds = math.fsum(q * p for side, q, p in mine if side == 'SELL')
            still_open = (math.fsum(q for side, q, _p in mine if side == 'BUY')
                          - math.fsum(q for side, q, _p in mine if side == 'SELL'))
            realized = math.fsum(trade['pnl'] for trade in _of(key, closed))
            marked = math.fsum(lot['quantity'] * (mark - lot['entry_price'])
                               for lot in _of(key, open_lots))
            turnover = cost + proceeds + mark * still_open
            sells = sum(1 for side, _q, _p in mine if side == 'SELL')
            highest = max([p for _side, _q, p in mine] + [mark])
            assert realized + marked == pytest.approx(
                proceeds + mark * still_open - cost,
                rel=1e-12, abs=1e-9 * turnover + 2 * FLAT_SHARES * sells * highest)

    @_SETTINGS
    @given(fills=_FILLS)
    def test_the_exits_of_a_fully_matched_ledger_are_the_proceeds_of_its_sells(self, fills):
        """Volume-weighting the partial fills of an exit must not lose a cent
        of what they brought in."""
        fills = _never_oversold(fills)
        closed, _open_lots, _unmatched = pair_fills_long_only(_rows(fills))
        for key in _keys(fills):
            proceeds = math.fsum(q * p for k, side, q, p, _o in fills if k == key and side == 'SELL')
            exits = math.fsum(t['exit_price'] * t['quantity'] for t in _of(key, closed))
            assert exits == pytest.approx(proceeds, rel=1e-9, abs=1e-9)
            for trade in _of(key, closed):
                assert trade['pnl'] == pytest.approx(
                    (trade['exit_price'] - trade['entry_price']) * trade['quantity'],
                    rel=1e-9, abs=1e-9 * trade['exit_price'] * trade['quantity'])

    def test_one_hundred_at_ten_then_ten_at_twenty_costs_twelve_hundred(self):
        """The pinned case: unequal adds. Swapped weights give 19.09 and a
        plain mean 15.00; the basis is 1,200 / 110."""
        closed, open_lots, unmatched = pair_fills_long_only(_rows([
            (('orb_a', 1), 'BUY', 100.0, 10.0, 'o1'),
            (('orb_a', 1), 'BUY', 10.0, 20.0, 'o2'),
            (('orb_a', 1), 'SELL', 110.0, 12.0, 'o3'),
        ]))
        assert closed[0]['entry_price'] == pytest.approx(1200.0 / 110)
        assert closed[0]['pnl'] == pytest.approx(110 * 12.0 - 1200.0)       # proceeds - cost = 120
        assert open_lots == [] and unmatched == 0


class TestSlicingAFillChangesNothing:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, st.integers(1, 2_000).map(lambda n: 6.0 * n), _PRICE,
                                    st.sampled_from(['o1', 'o2', 'o3'])), max_size=12),
           cuts=st.lists(st.sampled_from([(1,), (3, 3), (2, 2, 2), (1, 5), (4, 1, 1)]),
                         min_size=12, max_size=12))
    def test_partial_fills_of_one_order_at_one_price_are_the_fill_they_add_up_to(self, fills, cuts):
        """Each fill is delivered whole, or as two or three partial fills of
        the same order at the same price. Realized PnL, what is open and at
        what basis, the number of closed trades and the unmatched count are
        the same either way."""
        fills = _never_oversold(fills)
        sliced = []
        for (key, side, quantity, price, order), cut in zip(fills, cuts):
            sliced += [(key, side, quantity * part / sum(cut), price, order) for part in cut]
        whole = pair_fills_long_only(_rows(fills))
        parts = pair_fills_long_only(_rows(sliced))

        assert parts[2] == whole[2] == 0
        assert len(parts[0]) == len(whole[0])
        for trade, other in zip(whole[0], parts[0]):
            assert (other['strategy'], other['conid']) == (trade['strategy'], trade['conid'])
            assert other['quantity'] == trade['quantity']
            assert other['pnl'] == pytest.approx(trade['pnl'], rel=1e-9,
                                                 abs=1e-9 * trade['exit_price'] * trade['quantity'])
            assert other['exit_price'] == pytest.approx(trade['exit_price'], rel=1e-12)
            assert other['entry_price'] == pytest.approx(trade['entry_price'], rel=1e-12)
        assert [(lot['strategy'], lot['conid'], lot['quantity']) for lot in parts[1]] == [
            (lot['strategy'], lot['conid'], lot['quantity']) for lot in whole[1]]
        for lot, other in zip(whole[1], parts[1]):
            assert other['entry_price'] == pytest.approx(lot['entry_price'], rel=1e-12)

    @_SETTINGS
    @given(lot=st.integers(1, 5_000), over=st.integers(1, 5_000), price=_PRICE,
           cut=st.integers(1, 9))
    def test_an_oversized_exit_closes_the_lot_and_no_more_however_it_fills(self, lot, over, price, cut):
        """SELL lot + over against a lot: the cap is the order's, so the part
        of the same order that arrives after the lot is flat is not a second
        trade and not an unmatched sell."""
        sold = float(lot + over)
        first = sold * cut / 10.0
        buy = (('orb_a', 1), 'BUY', float(lot), 10.0, 'entry')
        whole = pair_fills_long_only(_rows([buy, (('orb_a', 1), 'SELL', sold, price, 'exit')]))
        parts = pair_fills_long_only(_rows([buy, (('orb_a', 1), 'SELL', first, price, 'exit'),
                                            (('orb_a', 1), 'SELL', sold - first, price, 'exit')]))
        for closed, open_lots, unmatched in (whole, parts):
            assert len(closed) == 1 and closed[0]['quantity'] == pytest.approx(float(lot))
            assert closed[0]['pnl'] == pytest.approx((price - 10.0) * lot)
            assert open_lots == [] and unmatched == 0


class TestAPriceWithoutEvidenceIsNeverANumber:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, st.integers(1, 500).map(float), _PRICE, _ORDER),
                          max_size=14),
           unknown=st.lists(st.one_of(st.none(), _NO_PRICE.filter(lambda p: p is not None)),
                            min_size=14, max_size=14))
    def test_unproven_prices_withhold_figures_and_never_change_one(self, fills, unknown):
        """Take a fully priced ledger and withdraw the evidence for some
        prices. The shares do not move: the same trades close the same
        quantities and the same lots stay open. Every figure still reported is,
        bit for bit, the figure the full evidence gives."""
        degraded = [(key, side, quantity, price if replacement is None else replacement, order)
                    for (key, side, quantity, price, order), replacement in zip(fills, unknown)]
        full = pair_fills_long_only(_rows(fills))
        partial = pair_fills_long_only(_rows(degraded))

        assert partial[2] == full[2]
        assert [(t['strategy'], t['conid'], t['quantity'], t['fills'], t['closed_at']) for t in partial[0]] == [
            (t['strategy'], t['conid'], t['quantity'], t['fills'], t['closed_at']) for t in full[0]]
        assert [(lot['strategy'], lot['conid'], lot['quantity']) for lot in partial[1]] == [
            (lot['strategy'], lot['conid'], lot['quantity']) for lot in full[1]]
        for known, reported in zip(full[0] + full[1], partial[0] + partial[1]):
            for figure in ('entry_price', 'exit_price', 'pnl'):
                if figure in reported:
                    assert reported[figure] is None or reported[figure] == known[figure], figure

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, st.integers(1, 500).map(float),
                                    st.one_of(_PRICE, _NO_PRICE), st.sampled_from([None, 'o1', 'o2'])),
                          max_size=14))
    def test_a_trade_has_a_pnl_exactly_when_every_price_behind_it_has_evidence(self, fills):
        """Behind a closed trade are the prices of its exit fills and of every
        buy into the lot since the lot was last flat. One of them unproven and
        the PnL is None, never zero and never a guess; all of them proven and
        it is a number."""
        held, tainted, expected, last = {}, {}, [], {}
        for key, side, quantity, price, order in fills:
            if side == 'BUY':
                if held.get(key, 0.0) == 0:
                    tainted[key] = False
                tainted[key] = tainted[key] or not _proven(price)
                held[key] = held.get(key, 0.0) + quantity
                last.pop(key, None)
            elif held.get(key, 0.0) > 0:
                known = _proven(price) and not tainted[key]
                if order is not None and last.get(key, (None, None))[0] == order:
                    expected[last[key][1]] = expected[last[key][1]] and known
                else:
                    expected.append(known)
                    last[key] = (order, len(expected) - 1)
                held[key] = max(0.0, held[key] - quantity)
        closed, open_lots, _unmatched = pair_fills_long_only(_rows(fills))
        assert [trade['pnl'] is not None for trade in closed] == expected
        assert all(trade['pnl'] is None or math.isfinite(trade['pnl']) for trade in closed)
        for lot in open_lots:
            assert (lot['entry_price'] is not None) == (not tainted[(lot['strategy'], lot['conid'])])

    @_SETTINGS
    @given(price=st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                           st.integers(-10 ** 6, 10 ** 18), st.none(),
                           st.booleans(), st.text(max_size=6),
                           st.sampled_from([sys.float_info.max, 0.0, -0.0, 5e-324, 1e308,
                                            math.nextafter(sys.float_info.max, 0.0)])),
           evaluable=st.sampled_from([True, True, False, None, 1, 'yes']))
    def test_a_fill_price_is_proven_positive_finite_and_below_the_unset_sentinel_or_unknown(
            self, price, evaluable):
        """IB writes "no price" as 0, as -1, and as the largest finite double -
        which is finite and positive. None of them is a price, nor is a price
        the tracker marked unproven, nor a boolean."""
        result = fill_price_or_none(price, price_evaluable=evaluable)
        if result is not None:
            assert evaluable is True and not isinstance(price, bool)
            assert 0.0 < result < sys.float_info.max and result == float(price)
        elif evaluable is True and isinstance(price, (int, float)) and not isinstance(price, bool):
            assert not (0 < price < sys.float_info.max)


class TestStrategiesAndInstrumentsNeverShareInventory:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, _QUANTITY, st.one_of(_PRICE, _NO_PRICE), _ORDER),
                          max_size=14))
    def test_each_book_is_what_its_own_fills_alone_would_make_it(self, fills):
        """Interleave the fills of three books any way: each book's trades and
        lot are exactly those of its own fills on their own."""
        rows = _rows(fills)
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        alone_unmatched = 0
        for key in _keys(fills):
            own_closed, own_lots, own_unmatched = pair_fills_long_only(
                [row for row in rows if (row[0], row[1]) == key])
            assert _of(key, closed) == own_closed
            assert _of(key, open_lots) == own_lots
            alone_unmatched += own_unmatched
        assert unmatched == alone_unmatched

    @_SETTINGS
    @given(first=st.tuples(st.one_of(st.none(), st.text(max_size=4)), st.integers(-2, 6)),
           second=st.tuples(st.one_of(st.none(), st.text(max_size=4)), st.integers(-2, 6)))
    def test_two_rows_are_one_order_only_if_they_share_a_broker_identity_or_an_order_id(
            self, first, second):
        """Rows that are merged into one exit must be the same broker order.
        The broker identity decides; the numeric order id is used only when a
        row has no identity, because IB has issued the same id twice; zero is
        "not recorded" and joins nothing."""
        (identity_a, id_a), (identity_b, id_b) = first, second
        key_a = fill_order_key({'broker_identity': identity_a} if identity_a is not None else {}, id_a)
        key_b = fill_order_key({'broker_identity': identity_b} if identity_b is not None else {}, id_b)
        if key_a is not None and key_a == key_b:
            if identity_a or identity_b:
                assert identity_a == identity_b
            else:
                assert id_a == id_b and id_a > 0
        if not identity_a and id_a <= 0:
            assert key_a is None


class TestARowThatIsNotAFillMovesNothing:

    _NOT_A_QUANTITY = st.sampled_from([0, 0.0, -0.0, -1, -250.5, float('nan'), float('inf'),
                                       float('-inf'), True, False, None, '', 'ten'])
    _NOT_A_SIDE = st.sampled_from(['', None, 'HOLD', 'SELL ', ' BUY', 'B', 'S'])

    @_SETTINGS
    @given(fills=_FILLS,
           strays=st.lists(st.tuples(st.integers(0, 14), _KEY,
                                     st.one_of(st.tuples(_SIDE, _NOT_A_QUANTITY),
                                               st.tuples(_NOT_A_SIDE, _QUANTITY)),
                                     st.one_of(_PRICE, _NO_PRICE), _ORDER), min_size=1, max_size=5))
    def test_rows_without_a_side_or_a_positive_finite_quantity_change_nothing(self, fills, strays):
        """Wherever they fall among the fills, whichever book they name."""
        rows = _rows(fills)
        mixed = list(rows)
        for position, key, (side, quantity), price, order in strays:
            mixed.insert(min(position, len(mixed)), (key[0], key[1], side, quantity, price, T0, order))
        assert pair_fills_long_only(mixed) == pair_fills_long_only(rows)

    @_SETTINGS
    @given(fills=_FILLS, cases=st.lists(st.sampled_from(['upper', 'lower', 'title']),
                                        min_size=14, max_size=14))
    def test_the_side_of_a_fill_is_read_whatever_its_case(self, fills, cases):
        spelled = [(key, getattr(side, case)(), quantity, price, order)
                   for (key, side, quantity, price, order), case in zip(fills, cases)]
        assert pair_fills_long_only(_rows(spelled)) == pair_fills_long_only(_rows(fills))


# Ledgers in which exits are usually filled in parts: two books, two order
# keys, buys in the hundreds and sells in the tens, so that a lot outlives
# several sells. Among the fills above an exit made of two rows is rare (some
# runs of 400 draw one or two), and only such an exit can show a wrong instant.
_BOOK = st.sampled_from([('orb_a', 1), ('vwap_b', 1)])
_EXITS_IN_PARTS = st.lists(st.one_of(
    st.tuples(_BOOK, st.just('BUY'), st.integers(100, 5_000).map(float), _PRICE,
              st.sampled_from(['o1', 'o2'])),
    st.tuples(_BOOK, st.just('SELL'), st.integers(1, 50).map(float), _PRICE,
              st.sampled_from(['o1', 'o2', None]))), max_size=14)


class TestATradeIsDatedByTheLastFillItIsMadeOf:

    @_SETTINGS
    @given(fills=st.one_of(_FILLS, _EXITS_IN_PARTS))
    def test_a_closed_trade_carries_the_instant_of_its_last_fill(self, fills):
        """`mmr strategies pnl` reports a trade under the day it was closed.
        An exit filled in parts is closed when its last part fills: dated by
        its first, a position sold across midnight is yesterday's trade and
        today's column shows nothing.

        With no excess sell every SELL row is part of exactly one trade, so
        the trades of a book, in order, split its SELL rows into consecutive
        runs - each trade as many rows as it says it has fills - and the
        instant of a trade is the instant of the last row of its run."""
        fills = _never_oversold(fills)
        rows = _rows(fills)
        closed, _open_lots, unmatched = pair_fills_long_only(rows)
        assert unmatched == 0
        for key in _keys(fills):
            sold_at = [row[5] for row in rows if (row[0], row[1]) == key and row[2] == 'SELL']
            trades = _of(key, closed)
            assert sum(trade['fills'] for trade in trades) == len(sold_at)
            last = 0
            for trade in trades:
                last += trade['fills']
                assert trade['closed_at'] == sold_at[last - 1]

    def test_an_exit_sold_in_two_parts_is_closed_at_the_second(self):
        closed, _open_lots, _unmatched = pair_fills_long_only(_rows([
            (('orb_a', 1), 'BUY', 80.0, 10.0, 'entry'),
            (('orb_a', 1), 'SELL', 30.0, 12.0, 'exit'),
            (('orb_a', 1), 'SELL', 50.0, 12.5, 'exit'),
        ]))
        assert [(trade['quantity'], trade['fills'], trade['closed_at']) for trade in closed] == [
            (80.0, 2, T0 + dt.timedelta(seconds=2))]


class TestASellWithNothingToSellIsCountedOnce:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, st.integers(1, 500).map(float),
                                    st.one_of(_PRICE, _NO_PRICE), _ORDER), max_size=14))
    def test_every_sell_row_that_finds_its_book_empty_is_counted_whatever_came_before(self, fills):
        """Long-only: a SELL that arrives when its book holds nothing is not a
        short and not a trade, and it must not vanish either. In any ledger -
        not only one made of nothing but such sells - each of those rows is
        counted, once. The one exception is the documented cap: the rest of
        the order whose fill was the book's last exit is that order's excess,
        not a sell of its own.

        The count is the one figure the ledger's own books cannot check (they
        only hold it between zero and the number of SELL rows), so it is
        stated here in full."""
        held, last_exit, expected = {}, {}, 0
        for key, side, quantity, _price, order in fills:
            if side == 'BUY':
                held[key] = held.get(key, 0.0) + quantity
                last_exit.pop(key, None)
            elif held.get(key, 0.0) > 0:
                held[key] = max(0.0, held[key] - quantity)
                last_exit[key] = order
            elif order is None or last_exit.get(key) != order:
                expected += 1
        assert pair_fills_long_only(_rows(fills))[2] == expected

    def test_a_sell_after_the_book_went_flat_is_counted_and_the_rest_of_the_closing_order_is_not(self):
        rows = [(('orb_a', 1), 'BUY', 10.0, 100.0, 'entry'),
                (('orb_a', 1), 'SELL', 10.0, 110.0, 'exit'),            # flat
                (('orb_a', 1), 'SELL', 5.0, 110.0, 'exit'),             # the same order: its excess
                (('orb_a', 1), 'SELL', 5.0, 111.0, 'another'),          # nothing to sell: counted
                (('orb_a', 1), 'SELL', 5.0, 111.0, None),               # no order named: counted
                (('vwap_b', 1), 'SELL', 5.0, 110.0, 'exit')]            # another book never held any
        closed, open_lots, unmatched = pair_fills_long_only(_rows(rows))
        assert unmatched == 3
        assert [trade['quantity'] for trade in closed] == [10.0] and open_lots == []


# A sell that arrives where its book is flat: after how many of the fills,
# for which book, how many shares, at what price, and under which order - any
# order, or the one whose fill last closed shares of that book.
_THE_CLOSING_ORDER = 'the order that last closed shares of the book'
_SELL_WITH_NOTHING_TO_SELL = st.tuples(
    st.integers(0, 14), _KEY, st.integers(1, 500).map(float), st.one_of(_PRICE, _NO_PRICE),
    st.sampled_from([_THE_CLOSING_ORDER, _THE_CLOSING_ORDER, None, 'o1', 'o2', 'o3']))


class TestASellThatClosedNoShareChangesNoTrade:

    @_SETTINGS
    @given(fills=st.lists(st.tuples(_KEY, _SIDE, st.integers(1, 500).map(float),
                                    st.one_of(_PRICE, _NO_PRICE), _ORDER), max_size=14),
           strays=st.lists(_SELL_WITH_NOTHING_TO_SELL, min_size=1, max_size=6))
    @example(fills=[(('orb_a', 1), 'BUY', 10.0, 100.0, 'o1'), (('orb_a', 1), 'SELL', 10.0, 110.0, 'o2')],
             strays=[(2, ('orb_a', 1), 5.0, 110.0, _THE_CLOSING_ORDER)])
    def test_a_sell_that_arrives_when_its_book_is_flat_changes_no_trade_and_no_lot(self, fills, strays):
        """A trade is the shares it closed. A SELL that finds its book flat
        closed none - whether it is a stranger's, or the rest of the very
        order whose earlier fill sold the last share. Wherever such sells are
        put into a ledger, every trade is what it was without them: the same
        shares, prices and PnL, the same number of fills, the same instant.
        Re-dated by such a row, a trade closed at 23:59:59 is reported under
        the next day; counted among its fills, the row makes one fill two.

        Each of those rows is the rest of the order that last closed shares
        of its book, or it is an unmatched sell - never a third thing."""
        rows, with_strays, held, closing_order, counted = [], [], {}, {}, 0
        for index in range(len(fills) + 1):
            for position, key, quantity, price, order in strays:
                if min(position, len(fills)) != index or held.get(key, 0.0) > 0:
                    continue
                if order == _THE_CLOSING_ORDER:
                    order = closing_order.get(key)
                if order is None or order != closing_order.get(key):
                    counted += 1
                # Between two fills: an instant no fill of the ledger carries.
                with_strays.append((key[0], key[1], 'SELL', quantity, price,
                                    T0 + dt.timedelta(seconds=2 * index - 1), order))
            if index == len(fills):
                break
            key, side, quantity, price, order = fills[index]
            row = (key[0], key[1], side, quantity, price, T0 + dt.timedelta(seconds=2 * index), order)
            rows.append(row)
            with_strays.append(row)
            if side == 'BUY':
                held[key] = held.get(key, 0.0) + quantity
                closing_order.pop(key, None)
            elif held.get(key, 0.0) > 0:
                held[key] = max(0.0, held[key] - quantity)
                closing_order[key] = order
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        closed_beside, open_lots_beside, unmatched_beside = pair_fills_long_only(with_strays)
        assert closed_beside == closed
        assert open_lots_beside == open_lots
        assert unmatched_beside == unmatched + counted

    def test_the_rest_of_an_exit_order_that_finds_the_lot_flat_is_no_part_of_its_trade(self):
        """Pinned. An exit order for 15 against a lot of 10, filled 10 then 5.
        One trade: the 10 shares, in ONE fill, at the price they sold for,
        dated by the fill that sold them. The 5 are the order's capped excess:
        not a trade, not a fill of the trade, not an unmatched sell."""
        closed, open_lots, unmatched = pair_fills_long_only(_rows([
            (('orb_a', 1), 'BUY', 10.0, 100.0, 'entry'),
            (('orb_a', 1), 'SELL', 10.0, 110.0, 'exit'),
            (('orb_a', 1), 'SELL', 5.0, 120.0, 'exit'),
        ]))
        assert closed == [{'strategy': 'orb_a', 'conid': 1, 'quantity': 10.0, 'entry_price': 100.0,
                           'exit_price': 110.0, 'pnl': 100.0, 'closed_at': T0 + dt.timedelta(seconds=1),
                           'fills': 1}]
        assert open_lots == [] and unmatched == 0


class TestTheNumbersTheAllowancesAreWrittenWith:

    def test_a_lot_is_flat_at_a_billionth_of_a_share(self):
        """The share and money allowances above are written with the ledger's
        own flat rule (`FLAT_SHARES`), because the allowance and the rule have
        to be the same number. Its size is stated here, so that changing the
        rule cannot quietly widen what this file accepts."""
        assert FLAT_SHARES == 1e-9
