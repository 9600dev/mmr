"""The Return % of a position is the position's own return (the fix part of BUG-58).

``mmr portfolio`` and ``mmr watch`` showed ``(mktPrice - avgCost) / avgCost``
whatever the side. A short sold at 100 and marked at 90, +1,000 unrealized,
read "Return: -10.00%" - in green, because the colour follows the unrealized
figure. Both commands now take the column from
``mmr_cli._position_return_pct``, which turns the sign for a row whose position
is negative and for no other row.

What is held here:

  * the table - long and short, the mark above, below and at the cost: the sign
    of Return % is the sign of (mktPrice - avgCost) x position, and a short at
    its cost shows 0.00, never -0.00;
  * for every book of stock rows (Hypothesis): a row that is not short has, bit
    for bit, the figure the old expression gave; a short row has that figure
    with the sign turned; the size of the figure is never changed; the sign
    never contradicts the position's gain;
  * what a short is: a position that READS as a negative number. One that is
    missing, NaN or not a number keeps the old figure, and so does every row
    of a frame whose position column is absent or cannot be read at all;
    reading it never raises - the column is display, and an exception there
    would cost the operator the whole `portfolio` and end `watch`;
  * both commands through the production parser, dispatcher and SDK: the
    cards, ``--table``, ``--json``, and ``watch``;
  * what the operator was looking at when they closed: two scenarios of
    tests/test_exits_beside_the_ledger_and_the_portfolio_view.py - closes
    placed from the view, through the real order stack - run once more, with
    the figure every view showed (the last section).

A contract with a multiplier has NO figure (BUG-405, the record at the end
rewritten). IB's average cost of an option or a future includes the multiplier
and its market price does not, so the expression was no return on either
side - a long call that had gained a quarter read -98.75%, and with the sign of
a short turned a written one read +98.75%. That was pinned here "as it is"
when the sign was repaired; both commands now show "n/a" for such a row
(tests/test_return_pct_cost_and_price_units.py), and the record says so.
"""
import decimal
import io
import json
import math
import re
from dataclasses import dataclass
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st
from rich.console import Console

from command_harness import (AMD, AMD_CALL, BHP_ASX, SHOP, Desk, Holding, Listing, _the_cli, no_role_and_no_key,
                             run_cli, sdk_over)
from test_exits_beside_the_ledger_and_the_portfolio_view import MKT, _run
from trader.data.data_access import PortfolioSummary

NAN = float('nan')
# A fourth stock, so that the book has a short that sits exactly at its cost.
FLAT = Listing(900001, 'FLAT', 'SMART', 'NYSE', 'USD')


def _return_pct(frame):
    return _the_cli()._position_return_pct(frame)


def _as_it_was(frame):
    """The expression both commands carried until the fix: the side is not in it."""
    return ((frame['mktPrice'] - frame['avgCost']) / frame['avgCost'] * 100).round(2)


def _book(rows):
    """rows of (position, avgCost, mktPrice)."""
    return pd.DataFrame(rows, columns=['position', 'avgCost', 'mktPrice'])


def _sign(value):
    return int(value > 0) - int(value < 0)


def _bits(values):
    return np.asarray(values, dtype='float64').tobytes()


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

LONG_AND_SHORT = [
    # position, cost, mark, Return %
    (100.0, 100.0, 110.0, 10.0),          # long, the mark above the cost: a gain
    (100.0, 100.0, 90.0, -10.0),          # long, below: a loss
    (100.0, 100.0, 100.0, 0.0),
    (-100.0, 100.0, 90.0, 10.0),          # short, the mark BELOW the cost: a gain   (was -10.00)
    (-100.0, 100.0, 110.0, -10.0),        # short, above: a loss                     (was +10.00)
    (-100.0, 100.0, 100.0, 0.0),
    (100.0, 40.0, 50.0, 25.0),
    (50.0, 25.0, 20.0, -20.0),
    (-50.0, 25.0, 20.0, 20.0),
    (-0.5, 80.0, 100.0, -25.0),           # a fraction of a share short is short
    (-1e-9, 100.0, 90.0, 10.0),
    (-1e12, 3.0, 2.0, 33.33),             # rounded to two places, as it always was
    (1e12, 3.0, 2.0, -33.33),
]


@pytest.mark.parametrize('position, cost, mark, shown', LONG_AND_SHORT)
def test_return_is_the_gain_of_the_position_long_or_short(position, cost, mark, shown):
    value = _return_pct(_book([(position, cost, mark)])).iloc[0]
    assert value == shown
    assert _sign(value) == _sign((mark - cost) * position)
    assert abs(value) == abs(_as_it_was(_book([(position, cost, mark)])).iloc[0])


def test_the_whole_table_in_one_book_gives_each_row_its_own_sign():
    book = _book([(position, cost, mark) for position, cost, mark, _shown in LONG_AND_SHORT])
    assert list(_return_pct(book)) == [shown for *_row, shown in LONG_AND_SHORT]


@pytest.mark.parametrize('position', [-100.0, -0.5, 100.0])
def test_a_position_at_its_cost_shows_zero_and_never_minus_zero(position):
    """`-0.0` formats as "-0.00%" in the cards and the table and as -0.0 in --json."""
    value = _return_pct(_book([(position, 100.0, 100.0)])).iloc[0]
    assert value == 0.0 and math.copysign(1.0, value) == 1.0
    assert f'{value:,.2f}' == '0.00'


@pytest.mark.parametrize('position', [0.0, -0.0])
def test_a_flat_row_is_not_a_short(position):
    """Both commands drop a row with no position before the column is made; a caller that
    keeps one gets the old figure for it - minus zero is not a negative size."""
    assert _return_pct(_book([(position, 100.0, 90.0)])).iloc[0] == -10.0


def test_a_figure_that_is_not_a_number_stays_one_for_a_short():
    book = _book([(-100.0, 0.0, 0.0), (-100.0, 0.0, 5.0), (100.0, 0.0, 5.0), (-100.0, NAN, 5.0), (-100.0, 5.0, NAN)])
    shown = list(_return_pct(book))
    assert math.isnan(shown[0]) and math.isnan(shown[3]) and math.isnan(shown[4])
    assert shown[1] == -math.inf and shown[2] == math.inf            # a cost of zero: the sign still turns


# ---------------------------------------------------------------------------
# Every book of stock rows
# ---------------------------------------------------------------------------

_size = st.one_of(st.integers(1, 1_000_000).map(float),
                  st.floats(min_value=1e-6, max_value=1e7, allow_nan=False, allow_infinity=False))
_position = st.one_of(_size, _size.map(lambda size: -size))
_price = st.one_of(st.integers(1, 100_000).map(lambda cents: cents / 100.0),
                   st.floats(min_value=0.0001, max_value=1e6, allow_nan=False, allow_infinity=False))
_stock_row = st.one_of(st.tuples(_position, _price, _price),
                       _price.flatmap(lambda price: st.tuples(_position, st.just(price), st.just(price))))


@settings(max_examples=300, deadline=None)
@given(rows=st.lists(_stock_row, min_size=1, max_size=12))
def test_for_every_book_a_short_row_has_the_old_figure_with_its_sign_turned_and_no_other_row_changes(rows):
    book = _book(rows)
    was, shown = _as_it_was(book), _return_pct(book)

    assert shown.dtype == was.dtype and list(shown.index) == list(was.index)
    for (position, cost, mark), old, new in zip(rows, was, shown):
        if position > 0:
            assert _bits(new) == _bits(old)                              # bit for bit what it was
        else:
            assert _bits(new) == _bits(0.0 - old)                        # the same figure, the sign turned
            assert new != 0 or math.copysign(1.0, new) == 1.0            # ... and 0.00 for a short, never -0.00
        assert abs(new) == abs(old)                                      # never another size
        gain = (mark - cost) * position
        assert not (new > 0 > gain) and not (new < 0 < gain)             # never the opposite of the gain
        if old != 0:                                                     # ... and its sign unless it rounds to 0.00
            assert _sign(new) == _sign(gain)


@settings(max_examples=100, deadline=None)
@given(rows=st.lists(st.tuples(_size, _price, _price), min_size=1, max_size=12))
def test_a_book_with_no_short_is_bit_for_bit_what_it_was(rows):
    book = _book(rows)
    assert _bits(_return_pct(book)) == _bits(_as_it_was(book))


# ---------------------------------------------------------------------------
# What a short is, and that reading the position never raises
# ---------------------------------------------------------------------------

READS_AS_NEGATIVE = [-100.0, -1, '-5', ' -7 ', decimal.Decimal('-3'), np.float64(-2.5), np.int64(-4),
                     -math.inf, '-inf', -2 ** 70]
DOES_NOT = [None, NAN, 'n/a', '', '-5%', '-1,000', [1, 2], {'a': 1}, (1, 2), pd.NA, pd.NaT, decimal.Decimal('NaN'),
            True, False, 0, -0.0, '-0', 100.0, '1e3', math.inf, 2 ** 70, pd.Timestamp('2026-01-01'),
            pd.Timedelta('-1s')]


def _beside_a_short_and_a_long(cell):
    """The cell in question in the first row; a real short and a real long under it.
    Every row: cost 100, marked at 90 - the old figure is -10.00 for all three."""
    return pd.DataFrame({'position': pd.Series([cell, -100.0, 100.0], dtype=object),
                         'avgCost': [100.0, 100.0, 100.0], 'mktPrice': [90.0, 90.0, 90.0]})


@pytest.mark.parametrize('cell', READS_AS_NEGATIVE, ids=repr)
def test_a_position_that_reads_as_a_negative_number_is_a_short(cell):
    assert list(_return_pct(_beside_a_short_and_a_long(cell))) == [10.0, 10.0, -10.0]


@pytest.mark.parametrize('cell', DOES_NOT, ids=repr)
def test_a_position_that_does_not_keeps_the_old_figure_and_costs_its_neighbours_nothing(cell):
    """One cell that is missing or is no number does not take the sign from the real short
    in the row under it (reading the column with errors='raise' would)."""
    assert list(_return_pct(_beside_a_short_and_a_long(cell))) == [-10.0, 10.0, -10.0]


@pytest.mark.parametrize('dtype, values', [
    ('Int64', [-100, None, 100]), ('Float64', [-1.5, None, 2.0]), ('string', ['-5', None, 'n/a']),
    ('float32', [-1.0, 0.0, 1.0]), ('int64', [-3, 0, 3])])
def test_a_missing_value_of_a_typed_column_is_not_a_short_and_the_others_are_read(dtype, values):
    book = pd.DataFrame({'position': pd.Series(values, dtype=dtype),
                         'avgCost': [100.0] * 3, 'mktPrice': [90.0] * 3})
    assert list(_return_pct(book)) == [10.0, -10.0, -10.0]


UNREADABLE = {
    'no position column': pd.DataFrame({'avgCost': [100.0, 40.0], 'mktPrice': [90.0, 50.0]}),
    'a whole number no float can hold': pd.DataFrame({
        'position': pd.Series([10 ** 400, -100.0], dtype=object), 'avgCost': [100.0, 40.0], 'mktPrice': [90.0, 50.0]}),
    'two columns of that name': pd.DataFrame([[-100.0, 5.0, 100.0, 90.0], [-100.0, 5.0, 40.0, 50.0]],
                                             columns=['position', 'position', 'avgCost', 'mktPrice']),
}


@pytest.mark.parametrize('name', list(UNREADABLE))
def test_a_position_column_that_cannot_be_read_at_all_raises_nothing_and_changes_nothing(name):
    """No row of such a frame is known to be short, so every row keeps the old figure. (The
    second frame would need an integer of 400 digits in a position; no transport MMR has
    can carry one. It is here because `pd.to_numeric(errors='coerce')` raises on it.)"""
    book = UNREADABLE[name]
    assert list(_return_pct(book)) == list(_as_it_was(book)) == [-10.0, 25.0]


def test_an_empty_book_has_an_empty_column():
    empty = pd.DataFrame({'position': [], 'avgCost': [], 'mktPrice': []})
    assert list(_return_pct(empty)) == []


def test_what_the_figure_cannot_be_computed_from_fails_as_it_always_did():
    """Only the POSITION is read tolerantly. A frame without a price or a cost was an error in
    the old expression, and both commands ask for the column only when both are there."""
    with pytest.raises(KeyError):
        _return_pct(pd.DataFrame({'position': [-100.0], 'avgCost': [100.0]}))
    with pytest.raises(KeyError):
        _return_pct(pd.DataFrame({'position': [-100.0], 'mktPrice': [90.0]}))


# ---------------------------------------------------------------------------
# Both commands: production parser, dispatcher and SDK over a recording trader_service
# ---------------------------------------------------------------------------

@dataclass
class Marked(Holding):
    """A holding with a cost that is not its price, as the server reports it."""
    cost: float = 0.0
    unrealized: float = 0.0

    def summary(self) -> PortfolioSummary:
        return PortfolioSummary(
            contract=self.listing.held_contract(), position=self.position, marketPrice=self.price,
            marketValue=self.market_value, averageCost=self.cost, unrealizedPNL=self.unrealized,
            realizedPNL=0.0, account=self.account, dailyPNL=self.daily_pnl)


def _desk():
    """Four stock positions in three currencies; listed by daily P&L, best first."""
    return Desk(holdings=[
        Marked(AMD, -100.0, 90.0, daily_pnl=40.0, cost=100.0, unrealized=1_000.0),        # short, in profit
        Marked(SHOP, 100.0, 50.0, daily_pnl=30.0, cost=40.0, unrealized=1_000.0),         # long, in profit
        Marked(BHP_ASX, -50.0, 22.0, daily_pnl=20.0, cost=20.0, unrealized=-100.0),       # short, losing
        Marked(FLAT, -10.0, 7.5, daily_pnl=10.0, cost=7.5, unrealized=0.0),               # short, at its cost
    ])


SHOWN = {'AMD': 10.0, 'SHOP': 25.0, 'BHP': -10.0, 'FLAT': 0.0}


@pytest.fixture
def operator(monkeypatch):
    with no_role_and_no_key():
        mmr, rpc = sdk_over(_desk())
        yield mmr, rpc


def test_portfolio_json_gives_each_position_its_own_return(operator, capsys):
    mmr, rpc = operator
    assert run_cli(mmr, ['portfolio']) is True
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert payload['title'] == 'Portfolio'
    assert {row['symbol']: row['%'] for row in payload['data']} == SHOWN
    assert [row['#'] for row in payload['data']] == [1, 2, 3, 4]
    flat = next(row for row in payload['data'] if row['symbol'] == 'FLAT')
    assert math.copysign(1.0, flat['%']) == 1.0                              # 0.0 on the wire, not -0.0
    assert rpc.changes() == []                                               # a read: nothing was sent


def test_portfolio_table_shows_the_signed_figure(operator, capsys, monkeypatch):
    mmr, _rpc = operator
    monkeypatch.setenv('COLUMNS', '250')                    # thirteen columns: wide enough to print every cell
    assert run_cli(mmr, ['portfolio', '--table'], json_mode=False) is True
    printed = capsys.readouterr().out
    cells = {symbol: re.search(rf'{symbol}\s.*?(\S+%)', printed).group(1) for symbol in SHOWN}
    assert cells == {'AMD': '+10.00%', 'SHOP': '+25.00%', 'BHP': '-10.00%', 'FLAT': '0.00%'}
    assert '-0.00' not in printed


def _card_of(frame):
    """One position, rendered as `portfolio` renders its card."""
    cli = _the_cli()
    out = io.StringIO()
    Console(file=out, width=120, force_terminal=False, color_system=None).print(cli._build_portfolio_cards(frame))
    return out.getvalue()


@pytest.mark.parametrize('position, cost, mark, text', [
    (-100.0, 100.0, 90.0, '+10.00%'), (-100.0, 100.0, 110.0, '-10.00%'), (-100.0, 100.0, 100.0, '0.00%'),
    (100.0, 100.0, 90.0, '-10.00%'), (100.0, 100.0, 110.0, '+10.00%'), (100.0, 100.0, 100.0, '0.00%')])
def test_the_card_prints_the_signed_figure(position, cost, mark, text):
    frame = pd.DataFrame([{'symbol': 'AAA', 'conId': 1, 'position': position, 'mktPrice': mark, 'avgCost': cost,
                           'marketValue': position * mark, 'unrealizedPNL': (mark - cost) * position,
                           'dailyPNL': 0.0}])
    frame['%'] = _return_pct(frame)
    assert re.search(r'Return:\s+(\S+)', _card_of(frame)).group(1) == text


def _frames_shown_by(monkeypatch, run):
    """The frames a command hands to the card builder."""
    cli = _the_cli()
    shown, build = [], cli._build_portfolio_cards

    def record(frame, **kwargs):
        shown.append(frame.copy())
        return build(frame, **kwargs)

    monkeypatch.setattr(cli, '_build_portfolio_cards', record)
    run()
    return shown


def test_portfolio_cards_and_watch_show_the_same_figure_for_a_short(operator, monkeypatch, capsys):
    """`watch` carried its own copy of the expression; both now ask one function."""
    mmr, rpc = operator
    cli = _the_cli()
    cards, = _frames_shown_by(monkeypatch, lambda: run_cli(mmr, ['portfolio'], json_mode=False))

    monkeypatch.setattr(cli, 'time', SimpleNamespace(sleep=lambda seconds: None))
    read, reads = mmr.portfolio, []

    def one_refresh():
        if reads:
            raise KeyboardInterrupt
        reads.append(1)
        return read()

    monkeypatch.setattr(mmr, 'portfolio', one_refresh, raising=False)
    live, = _frames_shown_by(monkeypatch, lambda: run_cli(mmr, ['watch'], json_mode=False))

    for frame in (cards, live):
        assert dict(zip(frame['symbol'], frame['%'])) == SHOWN
        assert list(frame['#']) == [1, 2, 3, 4]
    assert 'Return: +10.00%' in re.sub(r'\s+', ' ', capsys.readouterr().out)
    assert rpc.changes() == []


def test_the_column_is_made_by_one_function_for_both_commands(operator, monkeypatch):
    """A second copy of the expression is how `watch` came to be wrong on its own: both
    commands ask `_position_return_pct`, with the frame they are about to show."""
    mmr, _rpc = operator
    cli = _the_cli()
    asked, real = [], cli._position_return_pct

    def spy(frame):
        asked.append(list(frame['symbol']))
        return real(frame)

    monkeypatch.setattr(cli, '_position_return_pct', spy)
    monkeypatch.setattr(cli, 'time', SimpleNamespace(sleep=lambda seconds: None))
    run_cli(mmr, ['portfolio'])
    read, reads = mmr.portfolio, []

    def one_refresh():
        if reads:
            raise KeyboardInterrupt
        reads.append(1)
        return read()

    monkeypatch.setattr(mmr, 'portfolio', one_refresh, raising=False)
    run_cli(mmr, ['watch'], json_mode=False)
    assert asked == [['AMD', 'SHOP', 'BHP', 'FLAT']] * 2


# ---------------------------------------------------------------------------
# A contract with a multiplier has no figure
# ---------------------------------------------------------------------------

def test_what_the_figure_reads_for_an_option_on_either_side_is_not_a_return():
    """A call bought (or written) at 2.00 and marked at 2.50. IB's average cost is per
    CONTRACT, 200.00; the market price is per share. The long has gained a quarter and the
    expression gives -98.75%; the short has lost a quarter and it gives +98.75% (-98.75%
    before the sign of a short was fixed). Neither is the position's return. This test
    recorded those two figures as what both commands showed ("pinned as it is"); since
    BUG-405 a row the SDK's frame calls an option has no figure - "n/a" on the screen."""
    option = _book([(3.0, 200.0, 2.5), (-3.0, 200.0, 2.5)])
    assert list(_as_it_was(option)) == [-98.75, -98.75]               # the expression, as it was
    # A frame that says nothing about the kind of holding is read as it always was ...
    assert list(_return_pct(option)) == [-98.75, 98.75]
    # ... and the frame the SDK builds says it: the option row has no figure, on either side.
    told = option.assign(secType='OPT', multiplier='100')
    assert all(math.isnan(figure) for figure in _return_pct(told))

    desk = Desk(holdings=[Marked(AMD_CALL, -3.0, 2.5, cost=200.0, unrealized=-150.0)])
    with no_role_and_no_key():
        mmr, _rpc = sdk_over(desk)
        frame = mmr.portfolio()
    assert list(frame['secType']) == ['OPT'] and list(frame['multiplier']) == ['100']
    frame['%'] = _return_pct(frame)
    assert math.isnan(frame['%'].iloc[0]) and list(frame['unrealizedPNL']) == [-150.0]


# ---------------------------------------------------------------------------
# What the operator was looking at when they closed
# ---------------------------------------------------------------------------
# tests/test_exits_beside_the_ledger_and_the_portfolio_view.py states what reaches the broker
# when a position is closed from the portfolio view, through the real order stack. Its
# scenarios pass with and without this repair: the orders are the same either way. The two
# tests below run two of those scenarios once more and show the state they were in - the
# state the repair changed. They arrived with the repair and fail on the tree before it.
# They are here, and not in that file under the test BUG-57's repair brought to it, and
# they use nothing that test brought, so that either repair can be taken back without the
# other.

def test_the_view_the_operator_closed_from_showed_each_position_its_own_return(tmp_path, monkeypatch, capsys):
    """BUG-58 (the fix part). In all four views the short in profit read +10.00% (it read
    -10.00%), the long was unchanged - and the cover that followed was the short's own size."""
    floor, *_ = _run('view: every view, then close the short by symbol', tmp_path, monkeypatch)
    printed = capsys.readouterr().out

    assert len(floor.shown) == 4                                         # cards, --table, --json, watch
    for frame in floor.shown:
        assert dict(zip(frame['symbol'], frame['%'])) == {'AUDIT': 25.0, 'OTHER': 10.0}
        assert dict(zip(frame['symbol'], frame['position'])) == {'AUDIT': 100.0, 'OTHER': -40.0}
    as_json = next(json.loads(line) for line in printed.splitlines() if line.startswith('{"data"'))
    assert {row['symbol']: row['%'] for row in as_json['data']} == {'AUDIT': 25.0, 'OTHER': 10.0}
    assert floor.sent() == [MKT('OTHER', 'BUY', 40)]


def test_the_view_of_a_short_option_changed_too_and_its_close_did_not(tmp_path, monkeypatch, capsys):
    """The figure of a contract with a multiplier is no return on either side: for a call
    written at 2.00 and marked 2.50 every view read -98.75, then +98.75 when the sign of a
    short was turned (the record this test carried), and since BUG-405 shows no figure - NaN
    in the frame of the cards, of --json and of `watch`, "n/a" in the frame --table draws.
    The close is the same BUY 2."""
    floor, *_ = _run('view: a short option position, closed by conId', tmp_path, monkeypatch)
    printed = capsys.readouterr().out

    assert len(floor.shown) == 4
    for frame in floor.shown:
        figure, = frame['%']
        assert list(frame['position']) == [-2.0]
        assert figure == 'n/a' or math.isnan(figure)
    assert sorted(str(frame['%'].iloc[0]) for frame in floor.shown) == ['n/a', 'nan', 'nan', 'nan']
    assert '98.75' not in printed
    as_json = next(json.loads(line) for line in printed.splitlines() if line.startswith('{"data"'))
    assert [row['%'] for row in as_json['data']] == [None]
    assert floor.sent() == [MKT('AUDIT', 'BUY', 2)]
