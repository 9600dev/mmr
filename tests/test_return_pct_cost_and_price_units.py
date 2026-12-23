"""No Return % is printed for a position whose cost and price are in different units (BUG-405).

``mmr portfolio`` and ``mmr watch`` show ``(mktPrice - avgCost) / avgCost`` for
every row. For an option or a future IB reports the cost per CONTRACT and the
price per UNIT (IB's documented convention; the unit of its average cost has
not been measured on the gateway), so the column read about -99% for every
such position bought and, since the sign of a short was repaired, about +99%
for every one written: a call bought at 2.00 (cost 200.00) and marked at 2.50
has gained a quarter and read -98.75%.

Now: the SDK's portfolio frame carries the kind of holding (``secType``) and
the contract's multiplier as the contract states it, and for a row whose
multiplier is other than 1 - or a derivative that states none - both commands
show "n/a" with a one-line note, in the cards, in ``--table`` and (as null)
in ``--json``. Stock and forex rows keep, bit for bit, the figure they had.
Computing the figure on one unit waits for the paper measurement of decision
34 (what IB's average cost of a derivative is).

Display only: closing a position by row number takes its size from the SDK's
position map, never from this column (tests/test_portfolio_marks_exits.py).
"""
import io
import json
import math
import re
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st
from rich.console import Console

from command_harness import (AMD, AMD_CALL, SHOP, Desk, _the_cli, a_wide_screen, no_role_and_no_key,
                             rows_on_the_screen, run_cli, sdk_over)
from test_position_return_pct import Marked

NAN = float('nan')


def _return_pct(frame):
    return _the_cli()._position_return_pct(frame)


def _book(rows):
    """rows of (position, avgCost, mktPrice, secType, multiplier)."""
    return pd.DataFrame(rows, columns=['position', 'avgCost', 'mktPrice', 'secType', 'multiplier'])


def _bits(values):
    return np.asarray(values, dtype='float64').tobytes()


# ---------------------------------------------------------------------------
# The column
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('position', [3.0, -3.0])
@pytest.mark.parametrize('kind, multiplier', [
    ('OPT', '100'), ('FOP', '50'), ('FUT', '50'), ('FUT', '1000'), ('OPT', 100), ('OPT', 100.0), ('OPT', '10'),
    ('WAR', '100'),                         # whatever the kind: a stated multiplier other than 1
    ('STK', '100'),
    ('OPT', ''), ('FUT', ''), ('FOP', None), ('OPT', NAN),      # a derivative that states none: not known to be 1
    ('OPT', 'abc'), ('STK', '0'), ('FUT', 'nan'), ('OPT', '-100'),      # stated, and not the number one
])
def test_a_row_whose_cost_and_price_are_in_different_units_has_no_figure(position, kind, multiplier):
    book = _book([(position, 200.0, 2.5, kind, multiplier)])
    assert math.isnan(_return_pct(book).iloc[0])


@pytest.mark.parametrize('kind, multiplier', [
    ('STK', ''), ('STK', None), ('STK', NAN), ('STK', '1'), ('STK', '1.0'), ('STK', 1), ('STK', 1.0), ('STK', ' 1 '),
    ('CASH', ''), ('CASH', '1'), ('CFD', ''), ('', ''), (None, None), ('OPT', '1'), ('FUT', '1.0'),
])
def test_a_stock_or_forex_row_keeps_its_figure_long_and_short(kind, multiplier):
    book = _book([(100.0, 100.0, 110.0, kind, multiplier), (-100.0, 100.0, 90.0, kind, multiplier),
                  (-100.0, 100.0, 100.0, kind, multiplier)])
    shown = list(_return_pct(book))
    assert shown == [10.0, 10.0, 0.0] and math.copysign(1.0, shown[2]) == 1.0


def test_one_row_without_a_figure_costs_its_neighbours_nothing():
    book = _book([(100.0, 100.0, 110.0, 'STK', ''), (3.0, 200.0, 2.5, 'OPT', '100'), (-100.0, 100.0, 90.0, 'STK', ''),
                  (-3.0, 200.0, 2.5, 'OPT', '100'), (20000.0, 1.10, 1.21, 'CASH', '')])
    shown = list(_return_pct(book))
    assert shown[0] == 10.0 and shown[2] == 10.0 and shown[4] == 10.0
    assert math.isnan(shown[1]) and math.isnan(shown[3])


_size = st.floats(min_value=1e-6, max_value=1e7, allow_nan=False, allow_infinity=False)
_position = st.one_of(_size, _size.map(lambda size: -size))
_price = st.floats(min_value=0.0001, max_value=1e6, allow_nan=False, allow_infinity=False)
ONE_UNIT = [('STK', ''), ('STK', '1'), ('CASH', ''), ('CFD', ''), ('STK', None)]
PER_CONTRACT = [('OPT', '100'), ('FUT', '50'), ('FOP', ''), ('OPT', '')]


@settings(max_examples=200, deadline=None)
@given(rows=st.lists(st.tuples(_position, _price, _price, st.sampled_from(ONE_UNIT + PER_CONTRACT)), min_size=1, max_size=12))
def test_for_every_book_a_row_in_one_unit_is_bit_for_bit_what_it_was_and_no_other_row_has_a_figure(rows):
    book = _book([(position, cost, mark, kind, multiplier) for position, cost, mark, (kind, multiplier) in rows])
    shown = _return_pct(book)
    was = _return_pct(book[['position', 'avgCost', 'mktPrice']])             # the frame the SDK gave before
    assert shown.dtype == was.dtype and list(shown.index) == list(was.index)
    for (_position_, _cost, _mark, unit), old, new in zip(rows, was, shown):
        if unit in PER_CONTRACT:
            assert math.isnan(new)
        else:
            assert _bits(new) == _bits(old)


@pytest.mark.parametrize('cells', [[[1, 2]], [{'a': 1}], [pd.NA], [pd.NaT], [object()]], ids=repr)
def test_a_multiplier_cell_that_is_no_text_raises_nothing(cells):
    """The column is display: an exception there would cost the operator the whole
    `portfolio` and end `watch`."""
    book = pd.DataFrame({'position': [100.0], 'avgCost': [100.0], 'mktPrice': [110.0], 'secType': ['STK'],
                         'multiplier': pd.Series(cells, dtype=object)})
    assert len(_return_pct(book)) == 1


def test_two_columns_of_that_name_raise_nothing_and_change_nothing():
    book = pd.DataFrame([[100.0, 100.0, 110.0, '100', '100']],
                        columns=['position', 'avgCost', 'mktPrice', 'multiplier', 'multiplier'])
    assert list(_return_pct(book)) == [10.0]


# ---------------------------------------------------------------------------
# The SDK's frame
# ---------------------------------------------------------------------------

def _desk():
    """A short stock in profit, a long stock in profit, and a long call that has gained a
    quarter: bought at 2.00 (IB's cost: 200.00 per contract), marked at 2.50."""
    return Desk(holdings=[
        Marked(AMD, -100.0, 90.0, daily_pnl=40.0, cost=100.0, unrealized=1_000.0),
        Marked(SHOP, 100.0, 50.0, daily_pnl=30.0, cost=40.0, unrealized=1_000.0),
        Marked(AMD_CALL, 3.0, 2.5, daily_pnl=20.0, cost=200.0, unrealized=150.0),
    ])


CALL = AMD_CALL.local_symbol


@pytest.fixture
def operator():
    with no_role_and_no_key():
        yield sdk_over(_desk())


def test_the_portfolio_frame_carries_the_kind_of_holding_and_the_multiplier(operator):
    mmr, _rpc = operator
    frame = mmr.portfolio()
    assert list(frame.columns[:11]) == ['account', 'conId', 'symbol', 'position', 'mktPrice', 'avgCost',
                                        'marketValue', 'currency', 'unrealizedPNL', 'realizedPNL', 'dailyPNL']
    assert list(zip(frame['symbol'], frame['secType'], frame['multiplier'])) == [
        ('AMD', 'STK', ''), ('SHOP', 'STK', ''), (CALL, 'OPT', '100')]
    assert mmr._position_map == {1: 'AMD', 2: 'SHOP', 3: CALL}               # the row numbers, as they were


# ---------------------------------------------------------------------------
# Both commands
# ---------------------------------------------------------------------------

def test_portfolio_json_has_no_percentage_for_the_option_and_says_why(operator, capsys):
    mmr, rpc = operator
    assert run_cli(mmr, ['portfolio']) is True
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert {row['symbol']: row['%'] for row in payload['data']} == {'AMD': 10.0, 'SHOP': 25.0, CALL: None}
    option = next(row for row in payload['data'] if row['symbol'] == CALL)
    assert (option['secType'], option['multiplier'], option['position']) == ('OPT', '100', 3.0)
    note, = payload['notes']
    assert 'n/a' in note and '1 row' in note and 'per contract' in note and 'per unit' in note
    assert rpc.changes() == []


def test_portfolio_json_of_stocks_alone_has_no_note(capsys):
    with no_role_and_no_key():
        mmr, _rpc = sdk_over(Desk(holdings=_desk().holdings[:2]))
        assert run_cli(mmr, ['portfolio']) is True
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert {row['symbol']: row['%'] for row in payload['data']} == {'AMD': 10.0, 'SHOP': 25.0}
    assert 'notes' not in payload


def test_the_table_prints_n_a_for_the_option_and_the_figures_of_the_stocks(operator, capsys):
    mmr, _rpc = operator
    with a_wide_screen():
        assert run_cli(mmr, ['portfolio', '--table'], json_mode=False) is True
    printed = capsys.readouterr().out
    rows = rows_on_the_screen(printed)
    assert {row['symbol']: row['%'] for row in rows} == {'AMD': '+10.00%', 'SHOP': '+25.00%', CALL: 'n/a'}
    assert '98.75' not in printed and '-99' not in printed
    assert all('multiplier' not in row and 'secType' not in row for row in rows)     # the table it was, otherwise
    flat = re.sub(r'\s+', ' ', printed)
    assert 'Return % is n/a for 1 row' in flat and 'per contract' in flat


def test_the_table_of_stocks_alone_is_the_table_it_was(capsys):
    with no_role_and_no_key(), a_wide_screen():
        mmr, _rpc = sdk_over(Desk(holdings=_desk().holdings[:2]))
        assert run_cli(mmr, ['portfolio', '--table'], json_mode=False) is True
    printed = capsys.readouterr().out
    rows = rows_on_the_screen(printed)
    assert list(rows[0]) == ['#', 'account', 'conId', 'symbol', 'position', 'mktPrice', 'avgCost', 'marketValue',
                             'currency', 'unrealizedPNL', 'realizedPNL', 'dailyPNL', '%']
    assert 'n/a' not in printed


def _last_cells_as_drawn(printed):
    """The last cell of every numbered row of the table, with the blanks it was drawn with."""
    cells = []
    for line in printed.splitlines():
        drawn = re.split('[│┃|]', re.sub(r'\x1b\[[0-9;?]*[A-Za-z]', '', line))[1:-1]
        if drawn and drawn[0].strip().isdigit():
            cells.append(drawn[-1])
    return cells


def test_the_return_column_stays_a_column_of_numbers_when_a_row_has_none(operator, capsys):
    """"n/a" makes the column one of text and figures. It is still drawn as the figures
    always were - against the right edge - so a stock row's figure stands where it stood
    (the control: the table of stocks alone)."""
    def against_the_right_edge(cell):
        return cell == cell.strip().rjust(len(cell) - 1) + ' '

    with no_role_and_no_key(), a_wide_screen():
        stocks, _rpc = sdk_over(Desk(holdings=_desk().holdings[:2]))
        assert run_cli(stocks, ['portfolio', '--table'], json_mode=False) is True
    control = _last_cells_as_drawn(capsys.readouterr().out)
    assert [cell.strip() for cell in control] == ['+10.00%', '+25.00%']
    assert all(against_the_right_edge(cell) for cell in control), control

    mmr, _rpc = operator
    with a_wide_screen():
        assert run_cli(mmr, ['portfolio', '--table'], json_mode=False) is True
    cells = _last_cells_as_drawn(capsys.readouterr().out)
    assert [cell.strip() for cell in cells] == ['+10.00%', '+25.00%', 'n/a']
    assert all(against_the_right_edge(cell) for cell in cells), cells
    # Off a terminal a column is as wide as its widest cell: this is the one that shows the side.
    assert cells[2].startswith('  '), cells


def _card_of(frame, **kwargs):
    cli = _the_cli()
    out = io.StringIO()
    Console(file=out, width=120, force_terminal=False, color_system=None).print(
        cli._build_portfolio_cards(frame, **kwargs))
    return re.sub(r'\s+', ' ', out.getvalue())


@pytest.mark.parametrize('position', [3.0, -3.0])
def test_the_card_of_an_option_prints_n_a(position):
    frame = pd.DataFrame([{'symbol': 'AMD C200', 'conId': 1, 'position': position, 'mktPrice': 2.5, 'avgCost': 200.0,
                           'marketValue': position * 250.0, 'unrealizedPNL': position * 50.0, 'dailyPNL': 0.0,
                           'secType': 'OPT', 'multiplier': '100'}])
    frame['%'] = _return_pct(frame)
    card = _card_of(frame)
    assert 'Return: n/a' in card and '%' not in card.split('Return:')[1].split('cId')[0]


def test_the_cards_are_sorted_by_symbol_and_n_a_stays_with_its_own_row():
    """The cards are drawn in the order of the symbols, not of the frame."""
    frame = pd.DataFrame([
        {'symbol': 'ZZZ C200', 'conId': 1, 'position': 3.0, 'mktPrice': 2.5, 'avgCost': 200.0, 'marketValue': 750.0,
         'unrealizedPNL': 150.0, 'dailyPNL': 0.0, 'secType': 'OPT', 'multiplier': '100'},
        {'symbol': 'AAA', 'conId': 2, 'position': 100.0, 'mktPrice': 50.0, 'avgCost': 40.0, 'marketValue': 5000.0,
         'unrealizedPNL': 1000.0, 'dailyPNL': 0.0, 'secType': 'STK', 'multiplier': ''}])
    frame['%'] = _return_pct(frame)
    card = _card_of(frame)
    first, second = card.split('Return:')[1:]
    assert first.strip().startswith('+25.00%') and second.strip().startswith('n/a')


def test_portfolio_cards_and_watch_show_n_a_for_the_option(operator, monkeypatch, capsys):
    mmr, rpc = operator
    cli = _the_cli()
    shown, build = [], cli._build_portfolio_cards

    def record(frame, **kwargs):
        shown.append((frame.copy(), kwargs))
        return build(frame, **kwargs)

    monkeypatch.setattr(cli, '_build_portfolio_cards', record)
    with a_wide_screen():
        assert run_cli(mmr, ['portfolio'], json_mode=False) is True
        cards = re.sub(r'\s+', ' ', capsys.readouterr().out)

        monkeypatch.setattr(cli, 'time', SimpleNamespace(sleep=lambda seconds: None))
        read, reads = mmr.portfolio, []

        def one_refresh():
            if reads:
                raise KeyboardInterrupt
            reads.append(1)
            return read()

        monkeypatch.setattr(mmr, 'portfolio', one_refresh, raising=False)
        assert run_cli(mmr, ['watch'], json_mode=False) is True
        live = re.sub(r'\s+', ' ', capsys.readouterr().out)

    assert len(shown) == 2
    for frame, _kwargs in shown:
        figures = dict(zip(frame['symbol'], frame['%']))
        assert figures['AMD'] == 10.0 and figures['SHOP'] == 25.0 and math.isnan(figures[CALL])
    assert cards.count('Return: n/a') == 1
    for screen in (cards, live):
        assert 'Return: n/a' in screen and 'Return: +10.00%' in screen and 'Return: +25.00%' in screen
        assert 'Return % is n/a for 1 row' in screen and '98.75' not in screen
    assert rpc.changes() == []
