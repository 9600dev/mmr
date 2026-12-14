"""Totals per currency: the two pure functions, and what the header prints from them.

Owner decision 51 (BUG-58): "Per currency: long and short apart; no FX in the
ledger; fill currency recorded from now on; $ only for USD".

    book_totals         the `portfolio` header: one line per currency
    ledger_by_currency  `strategies pnl`: one bucket per (strategy, currency)
    fill_currency       which currency an instrument's fills are in
    strategy_figures    one strategy's entry in the ledger document

The properties, over generated books and ledgers:

  * a book or a ledger in ONE currency gives the figures of the code before
    the change, which is transcribed here (`_header_before`, `_ledger_before`);
  * adding a position, or a trade, in a second currency changes no figure of
    the first;
  * a line's long and short values are the sums of its positive and of its
    negative market values, and a side with no position is None - the header
    prints no figure for it, never 0.00;
  * `$` is printed on a line only when its currency is USD;
  * `unknown` is a currency of its own: it is never added to another;
  * a strategy in one currency keeps every key it had and gains `currency`
    (one whose currency is `unknown` gains nothing: it reads as it always
    did); one in several has no total.
"""
import datetime as dt
import io
import math
import re

import pandas as pd
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from rich.console import Console

from trader.data.currency_totals import (
    UNKNOWN,
    BookRow,
    CurrencyLine,
    book_totals,
    currency_code,
    fill_currency,
    ledger_by_currency,
    strategy_figures,
)

TODAY = dt.date(2026, 12, 14)
CODES = ['USD', 'AUD', 'CAD', 'JPY', 'unknown']

amounts = st.one_of(
    st.floats(min_value=-1e7, max_value=1e7, allow_nan=False).map(lambda value: round(value, 2)),
    st.just(float('nan')), st.just(0.0))
book_rows = st.builds(BookRow, st.sampled_from(CODES), amounts, amounts, amounts)
books = st.lists(book_rows, max_size=12)


def _same(a, b):
    if a is None or b is None:
        return a is None and b is None
    return a == b or (a != a and b != b)


# ---------------------------------------------------------------------------
# The header's arithmetic
# ---------------------------------------------------------------------------

def _header_before(rows):
    """The three totals as `_build_portfolio_cards` added them before the change."""
    total_daily = total_unrealized = total_value = 0.0
    for row in rows:
        daily, unrealized, mkt_value = row.daily, row.unrealized, row.market_value
        total_daily += daily if isinstance(daily, (int, float)) and daily == daily else 0
        total_unrealized += unrealized if isinstance(unrealized, (int, float)) and unrealized == unrealized else 0
        total_value += mkt_value if isinstance(mkt_value, (int, float)) and mkt_value == mkt_value else 0
    return total_daily, total_unrealized, total_value


@given(st.lists(st.builds(BookRow, st.just('USD'), amounts, amounts,
                          amounts.filter(lambda value: not value < 0)), min_size=1, max_size=12))
def test_a_book_in_one_currency_and_all_long_gives_the_figures_of_the_code_before(rows):
    line, = book_totals(rows)
    daily, unrealized, value = _header_before(rows)
    assert (line.currency, line.daily, line.unrealized, line.short_value) == ('USD', daily, unrealized, None)
    assert line.long_value == value if value else line.long_value is None


@given(books, st.lists(book_rows, max_size=6))
def test_positions_in_another_currency_change_no_figure_of_a_line(rows, others):
    before = {line.currency: line for line in book_totals(rows)}
    mixed = list(rows)
    for position, other in enumerate(others):                    # put in between, not only at the end
        mixed.insert(position * 2, other)
    after = {line.currency: line for line in book_totals(mixed)}
    added = {currency_code(other.currency) for other in others}
    for currency, line in before.items():
        if currency not in added:
            assert all(_same(a, b) for a, b in zip(line, after[currency])), (line, after[currency])
    assert set(after) == set(before) | added


@given(books)
def test_long_and_short_are_the_positive_and_the_negative_market_values(rows):
    for line in book_totals(rows):
        values = [row.market_value for row in rows if currency_code(row.currency) == line.currency]
        longs = [value for value in values if value > 0]
        shorts = [value for value in values if value < 0]
        assert _same(line.long_value, math.fsum(longs) if longs else None) or (
            longs and line.long_value == pytest.approx(math.fsum(longs)))
        assert _same(line.short_value, math.fsum(shorts) if shorts else None) or (
            shorts and line.short_value == pytest.approx(math.fsum(shorts)))
        assert line.long_value is None or line.long_value > 0
        assert line.short_value is None or line.short_value < 0
        assert line.positions == len(values)


@given(books)
def test_every_row_is_in_exactly_one_line_and_lines_are_in_order(rows):
    lines = book_totals(rows)
    assert sum(line.positions for line in lines) == len(rows)
    names = [line.currency for line in lines]
    assert names == sorted(set(names), key=lambda code: (code == UNKNOWN, code))
    assert sum(line.daily for line in lines) == pytest.approx(
        sum(row.daily for row in rows if row.daily == row.daily), abs=1e-3)


def test_the_book_of_the_defect():
    """A USD long, an AUD long and a USD short in profit: `Positions: $ 0.00` before."""
    lines = book_totals([BookRow('USD', 100.0, 1_000.0, 5_000.0), BookRow('AUD', -50.0, -500.0, 4_000.0),
                         BookRow('USD', 30.0, 1_000.0, -9_000.0)])
    assert lines == [CurrencyLine('AUD', -50.0, -500.0, 4_000.0, None, 1),
                     CurrencyLine('USD', 130.0, 2_000.0, 5_000.0, -9_000.0, 2)]
    assert book_totals([]) == []


@pytest.mark.parametrize('value, code', [
    ('USD', 'USD'), (' aud ', 'AUD'), ('', UNKNOWN), (None, UNKNOWN), (float('nan'), UNKNOWN),
    ('unknown', UNKNOWN), ('UNKNOWN', UNKNOWN), (0, UNKNOWN)])
def test_a_currency_that_is_not_a_code_is_unknown(value, code):
    assert currency_code(value) == code


# ---------------------------------------------------------------------------
# What the header prints from it
# ---------------------------------------------------------------------------

def _printed_header(rows):
    from trader import mmr_cli
    frame = pd.DataFrame([{'symbol': f'S{number:02d}', 'currency': row.currency, 'position': 1.0,
                           'mktPrice': 1.0, 'avgCost': 1.0, 'marketValue': row.market_value,
                           'unrealizedPNL': row.unrealized, 'dailyPNL': row.daily, '%': 0.0, 'conId': number}
                          for number, row in enumerate(rows)])
    out = io.StringIO()
    Console(file=out, width=250, force_terminal=False, color_system=None).print(
        mmr_cli._build_portfolio_cards(frame))
    lines = out.getvalue().splitlines()
    first_card = next(number for number, line in enumerate(lines) if line.lstrip().startswith('╭'))
    return [line for line in lines[:first_card] if line.strip()][1:]          # without the title


def _money(text):
    return [float(number.replace(',', '')) for number in re.findall(r'-?\d[\d,]*\.\d\d', text)]


@settings(max_examples=60, deadline=None)
@given(st.lists(book_rows, min_size=1, max_size=8))
def test_the_header_prints_a_line_per_currency_and_a_dollar_sign_for_usd_only(rows):
    totals = book_totals(rows)
    printed = _printed_header(rows)
    assert len(printed) == len(totals)
    as_before = len(totals) == 1 and totals[0].currency == 'USD' and totals[0].short_value is None
    for line, text in zip(totals, printed):
        assert ('$' in text) == (line.currency == 'USD' and (
            line.long_value is not None or line.short_value is not None))
        if not as_before:
            assert text.split()[0] == line.currency                          # the line is named
        positions = text.split('Positions:')[1]
        # Long and short apart; a side with no position prints no figure - never 0.00.
        expected = [value for value in (line.long_value, line.short_value) if value is not None]
        assert _money(positions) == [pytest.approx(value, abs=0.006) for value in expected], text
        assert ('long' in positions) == (line.long_value is not None and not as_before)
        assert ('short' in positions) == (line.short_value is not None)
        for other in CODES:                                                  # no other currency on this line
            if other not in (line.currency, UNKNOWN):
                assert other not in text


def test_the_one_line_of_an_all_usd_all_long_book_is_the_line_printed_before():
    rows = [BookRow('USD', 100.0, 1_000.0, 5_000.0), BookRow('USD', -40.0, -250.0, 1_000.0)]
    assert _printed_header(rows) == [
        '  Daily P&L:  +       60.00   Unrealized: +      750.00   Positions: $    6,000.00']


def test_a_side_with_no_position_is_not_printed_as_zero():
    short_only, = _printed_header([BookRow('USD', 30.0, 1_000.0, -9_000.0)])
    assert short_only.split('Positions:')[1].split() == ['$', '-9,000.00', 'short']
    aud, = _printed_header([BookRow('AUD', -50.0, -500.0, 4_000.0)])
    assert aud.split('Positions:')[1].split() == ['AUD', '4,000.00', 'long'] and '$' not in aud
    nothing, = _printed_header([BookRow('USD', 5.0, 0.0, float('nan'))])        # no market value at all
    assert nothing.split('Positions:')[1].strip() == '-'
    for text in (short_only, aud, nothing):
        assert 0.0 not in _money(text.split('Positions:')[1])


def test_a_position_whose_currency_is_not_known_is_a_line_of_its_own():
    usd, unknown = _printed_header([BookRow('USD', 10.0, 100.0, 5_000.0), BookRow('', 7.0, 70.0, 300.0)])
    assert usd.split()[0] == 'USD' and _money(usd) == [10.0, 100.0, 5_000.0]
    assert unknown.split()[0] == UNKNOWN and _money(unknown) == [7.0, 70.0, 300.0] and '$' not in unknown


# ---------------------------------------------------------------------------
# The ledger
# ---------------------------------------------------------------------------

def _ledger_before(closed, open_lots, today):
    """`EventStore.realized_pnl_by_strategy`'s buckets as they were built before the change."""
    strategies = {}

    def _bucket(name):
        return strategies.setdefault(name, {
            'realized_total': 0.0, 'realized_today': 0.0,
            'closed_trades': 0, 'wins': 0, 'open_lots': [],
            'unevaluable_trades': 0, 'unevaluable_trades_today': 0,
        })

    for trade in closed:
        b = _bucket(trade['strategy'])
        b['closed_trades'] += 1
        closed_at = trade['closed_at']
        closed_today = (closed_at is not None
                        and getattr(closed_at, 'date', None)
                        and closed_at.date() == today)
        if trade['pnl'] is None:
            b['realized_total'] = None
            b['wins'] = None
            b['unevaluable_trades'] += 1
            if closed_today:
                b['realized_today'] = None
                b['unevaluable_trades_today'] += 1
        else:
            if b['realized_total'] is not None:
                b['realized_total'] += trade['pnl']
            if trade['pnl'] > 0 and b['wins'] is not None:
                b['wins'] += 1
            if closed_today and b['realized_today'] is not None:
                b['realized_today'] += trade['pnl']
    for lot in open_lots:
        _bucket(lot['strategy'])['open_lots'].append(
            {'conid': lot['conid'], 'quantity': lot['quantity'],
             'entry_price': lot['entry_price']})
    return strategies


# conId -> currency: 1-3 USD, 4-5 AUD, 6 nothing known
CURRENCY_OF = {1: 'USD', 2: 'USD', 3: 'USD', 4: 'AUD', 5: 'AUD', 6: ''}
pnls = st.one_of(st.none(), st.floats(min_value=-1e5, max_value=1e5, allow_nan=False))
moments = st.sampled_from([None, dt.datetime(2026, 12, 14, 10, 0), dt.datetime(2026, 12, 11, 15, 59)])


def _trades(conids):
    return st.lists(st.fixed_dictionaries({
        'strategy': st.sampled_from(['orb', 'pairs']), 'conid': st.sampled_from(conids), 'pnl': pnls,
        'closed_at': moments, 'quantity': st.just(10.0)}), max_size=10)


def _lots(conids):
    return st.lists(st.fixed_dictionaries({
        'strategy': st.sampled_from(['orb', 'pairs']), 'conid': st.sampled_from(conids),
        'quantity': st.floats(min_value=1, max_value=1e4),
        'entry_price': st.one_of(st.none(), st.floats(min_value=0.01, max_value=1e4))}), max_size=5)


@given(_trades([1, 2, 3]), _lots([1, 2, 3]))
def test_a_ledger_in_one_currency_gives_the_figures_and_the_keys_of_the_code_before(closed, lots):
    document = {name: strategy_figures(buckets) for name, buckets in
                ledger_by_currency(closed, lots, CURRENCY_OF, today=TODAY).items()}
    before = _ledger_before(closed, lots, TODAY)
    assert list(document) == list(before)                                   # the same strategies, in order
    for name, entry in document.items():
        assert entry == {**before[name], 'currency': 'USD'}                  # every key it had, and one more
        assert list(entry)[:-1] == list(before[name])


@given(_trades([1, 2, 3, 4, 5, 6]), _lots([1, 2, 3, 4, 5, 6]))
def test_a_ledger_nothing_is_known_about_is_the_ledger_of_the_code_before_to_the_key(closed, lots):
    """No currency recorded and no catalogue: one bucket per strategy, `unknown` - and the
    document is the one the code before the change produced, with no key added."""
    document = {name: strategy_figures(buckets) for name, buckets in
                ledger_by_currency(closed, lots, {}, today=TODAY).items()}
    assert document == _ledger_before(closed, lots, TODAY)
    assert [list(entry) for entry in document.values()] == [
        list(entry) for entry in _ledger_before(closed, lots, TODAY).values()]


@given(_trades([1, 2, 3]), _lots([1, 2, 3]), _trades([4, 5, 6]), _lots([4, 5, 6]))
def test_trades_in_another_currency_change_no_figure_of_the_first(closed, lots, other_closed, other_lots):
    alone = ledger_by_currency(closed, lots, CURRENCY_OF, today=TODAY)
    mixed_closed, mixed_lots = list(closed), list(lots)
    for position, trade in enumerate(other_closed):
        mixed_closed.insert(position * 2, trade)
    for position, lot in enumerate(other_lots):
        mixed_lots.insert(position * 2, lot)
    mixed = ledger_by_currency(mixed_closed, mixed_lots, CURRENCY_OF, today=TODAY)
    for name, buckets in alone.items():
        assert mixed[name]['USD'] == buckets['USD']
    # ... and `unknown` is a bucket of its own: conId 6 is in no other currency's figures.
    for name, buckets in mixed.items():
        assert set(buckets) <= {'USD', 'AUD', UNKNOWN}
        for currency, bucket in buckets.items():
            assert bucket['closed_trades'] == sum(
                1 for trade in mixed_closed
                if trade['strategy'] == name and currency_code(CURRENCY_OF[trade['conid']]) == currency)


@given(_trades([1, 4, 6]), _lots([1, 4, 6]))
def test_a_strategy_in_several_currencies_has_no_total(closed, lots):
    for name, buckets in ledger_by_currency(closed, lots, CURRENCY_OF, today=TODAY).items():
        entry = strategy_figures(buckets)
        if len(buckets) == 1:
            assert 'by_currency' not in entry and 'mixed_currencies' not in entry
            currency = next(iter(buckets))
            assert entry.get('currency') == (None if currency == UNKNOWN else currency)
            continue
        assert entry['mixed_currencies'] is True and 'currency' not in entry
        assert entry['realized_total'] is None and entry['realized_today'] is None      # never a sum
        assert entry['by_currency'] == buckets and list(entry['by_currency']) == sorted(buckets)
        assert entry['closed_trades'] == sum(bucket['closed_trades'] for bucket in buckets.values())
        assert len(entry['open_lots']) == sum(len(bucket['open_lots']) for bucket in buckets.values())


def test_unknown_is_never_added_to_another_currency():
    closed = [{'strategy': 'orb', 'conid': 1, 'pnl': 100.0, 'closed_at': None},
              {'strategy': 'orb', 'conid': 6, 'pnl': 40.0, 'closed_at': None}]
    buckets = ledger_by_currency(closed, [], CURRENCY_OF, today=TODAY)['orb']
    assert {currency: bucket['realized_total'] for currency, bucket in buckets.items()} == {
        'USD': 100.0, UNKNOWN: 40.0}
    assert strategy_figures(buckets)['realized_total'] is None


@pytest.mark.parametrize('recorded, catalogue, currency', [
    ({'USD'}, None, 'USD'),
    ({'USD'}, 'AUD', 'USD'),               # what was recorded with the fill wins
    ({'usd', 'USD ', ''}, None, 'USD'),    # an older fill of the same instrument recorded nothing
    ({''}, 'AUD', 'AUD'),                  # an old row resolves by its conId
    (set(), 'AUD', 'AUD'),
    ({''}, None, UNKNOWN),
    ({''}, '', UNKNOWN),                   # the catalogue has it in two currencies, or not at all
    ({'USD', 'AUD'}, None, UNKNOWN),       # recorded in two currencies
    ({'USD', 'AUD'}, 'USD', UNKNOWN),
])
def test_which_currency_the_fills_of_an_instrument_are_in(recorded, catalogue, currency):
    assert fill_currency(frozenset(recorded), catalogue) == currency
