"""One book in two currencies, shown to every report that prints a total.

Register gap G63 (S15-D34, D35; S15 property 5): for every book holding
instruments in more than one currency, no reported total adds amounts of
different currencies without saying so - it is converted to the account's base
currency (None when a rate is missing), or it names the currencies it mixes.

The book is not a unit fixture: a CAD-based account (USD at 1.40, AUD at 0.90)
holding a USD long, an AUD long and a USD SHORT that is in profit.

    status              names the currencies and gives the figure per currency
    session             names the currencies of its daily PnL
    portfolio-snapshot  converts to base
    portfolio-risk      converts to base              (never executed by a test before)
    portfolio (header)  a line per currency, long and short apart, `$` for USD only
    strategies pnl      a row per (strategy, currency), no total across currencies

The last two added USD to AUD (BUG-58) until the owner's decision 51 of
2026-12-13: per currency, long and short apart, no FX in the ledger, `$` only
for USD. They were held under xfail(strict) markers that expired on any
treatment the property allows - the currencies named, the total converted, or
the total withheld - and on nothing less; what decides that is tested below,
with the outputs written out, and stays as the judge of both reports. The
header prints three totals and may print them on more than one line: every
line is read and each total is judged on its own, so a header that treats one
total honestly and leaves the others as they are does not pass.

The `portfolio` header and its Return % had no test at all: with the three
totals subtracted instead of added, and with the Return % inverted, the whole
CLI suite stayed green. The single-currency tests at the end pin both.
"""
import argparse
import datetime as dt
import io
import json
import re
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import Contract
from rich.console import Console

from trader.data.data_access import PortfolioSummary
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.sdk import MMR
from trader.trading.position_sizing import PositionSizingConfig

T0 = dt.datetime(2026, 11, 13, 10, 0)
FX = {'CAD': 1.0, 'USD': 1.4, 'AUD': 0.9}
NET_LIQUIDATION = 100_000.0


def _position(conid, symbol, currency, position, price, cost, *, unrealized, daily, realized=0.0):
    contract = Contract(conId=conid, symbol=symbol, localSymbol=symbol, secType='STK',
                        exchange='SMART', primaryExchange='', currency=currency)
    return PortfolioSummary(contract, position, price, position * price, cost, unrealized,
                            realized, 'U1', daily)


USD_LONG = _position(1, 'AAA', 'USD', 100.0, 50.0, 40.0, unrealized=1_000.0, daily=100.0)
AUD_LONG = _position(2, 'BHP', 'AUD', 100.0, 40.0, 45.0, unrealized=-500.0, daily=-50.0)
USD_SHORT = _position(3, 'SHRT', 'USD', -100.0, 90.0, 100.0, unrealized=1_000.0, daily=30.0)
TWO_CURRENCIES = [USD_LONG, AUD_LONG, USD_SHORT]

# The same book in the account's currency.
BASE_VALUE = 5_000 * 1.4 + 4_000 * 0.9 + 9_000 * 1.4                 # gross: 23,200 CAD
BASE_DAILY = (100.0 + 30.0) * 1.4 - 50.0 * 0.9                       # 137 CAD
BASE_UNREALIZED = 2_000.0 * 1.4 - 500.0 * 0.9                        # 2,350 CAD
# What adding the columns gives: USD + AUD, and a long value plus a short one.
RAW_DAILY, RAW_UNREALIZED = 80.0, 1_500.0
# The market values added as they come: signed (5,000 + 4,000 - 9,000) and gross.
RAW_POSITIONS = (0.0, 18_000.0)
# The ledger's fills (`_strategies_pnl`): +100 USD and +100 AUD under one figure.
RAW_REALIZED = 200.0


@pytest.fixture(autouse=True)
def _no_operator_configuration(monkeypatch):
    monkeypatch.setattr(PositionSizingConfig, 'load', classmethod(lambda cls, *a, **k: cls()))
    monkeypatch.setattr('trader.sdk._gate_daily_loss_limit', lambda: None)
    monkeypatch.delenv('MMR_ROLE', raising=False)


def _mmr(summaries, tmp_path, *, fx=None):
    client = MagicMock()
    client.is_setup = True
    rpc = client.rpc.return_value
    rpc.get_account_values.return_value = {
        'NetLiquidation': {'value': NET_LIQUIDATION, 'currency': 'CAD'},
        'GrossPositionValue': {'value': BASE_VALUE, 'currency': 'CAD'},
        'AvailableFunds': {'value': 60_000.0, 'currency': 'CAD'},
    }
    rpc.get_portfolio_summary.return_value = list(summaries)
    rpc.get_fx_rates.return_value = dict(FX if fx is None else fx)
    rpc.get_ib_account.return_value = 'U1'
    rpc.get_status.return_value = {'ib_upstream_connected': True}
    rpc.get_trades.return_value = {}
    rpc.get_published_contracts.return_value = []
    mmr = MMR.__new__(MMR)
    mmr._client = client
    mmr._position_map, mmr._contract_map = {}, {}
    mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': str(tmp_path / 'mmr.duckdb')})
    store = MagicMock()
    store.query.return_value = []
    mmr._prop_store = store
    return mmr


def _says_what_it_adds(payload) -> bool:
    """The report names both currencies somewhere, or says it mixes them."""
    text = payload if isinstance(payload, str) else json.dumps(payload, default=str)
    return ('AUD' in text and 'USD' in text) or 'MIXED' in text.upper()


def _money(text):
    return [float(number.replace(',', '')) for number in re.findall(r'-?\d[\d,]*\.\d\d', text)]


# ---------------------------------------------------------------------------
# The portfolio command, rendered
# ---------------------------------------------------------------------------

def _portfolio_command(monkeypatch, mmr, *, table=False):
    """Run `mmr portfolio` through the real dispatcher; returns (text, frame)."""
    from trader import mmr_cli
    buffer = io.StringIO()
    monkeypatch.setattr(mmr_cli, 'console',
                        Console(file=buffer, width=200, force_terminal=False, color_system=None))
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    frames = []
    if table:
        monkeypatch.setattr(mmr_cli, 'print_df', lambda frame, **kwargs: frames.append(frame))
    assert mmr_cli._dispatch(mmr, argparse.Namespace(command='portfolio', json=False, table=table)) is True
    return buffer.getvalue(), (frames[0] if frames else None)


def _header(text):
    """Everything `mmr portfolio` prints above the first position card: the
    title and every line of totals under it. A header that gives each currency
    a line of its own has no one line to pick, so all of it is judged."""
    lines = text.splitlines()
    first_card = next((number for number, line in enumerate(lines) if line.lstrip().startswith('╭')),
                      len(lines))
    return '\n'.join(line for line in lines[:first_card] if line.strip())


def _strategies_pnl(monkeypatch, tmp_path, marks):
    """Run `mmr strategies pnl` over a strategy that traded both currencies."""
    from trader import mmr_cli, sdk
    from trader.container import Container

    path = str(tmp_path / 'ledger.duckdb')
    store = EventStore(path)
    for seconds, (conid, symbol, currency, action, price) in enumerate([
            (1, 'AAA', 'USD', 'BUY', 50.0), (1, 'AAA', 'USD', 'SELL', 51.0),      # +100 USD
            (2, 'BHP', 'AUD', 'BUY', 40.0), (2, 'BHP', 'AUD', 'SELL', 41.0)]):    # +100 AUD
        store.append(TradingEvent(
            EventType.ORDER_FILLED, T0 + dt.timedelta(seconds=seconds), 'pairs', conid=conid,
            symbol=symbol, action=action, quantity=100, price=price, order_id=seconds + 1,
            metadata={'price_evaluable': True, 'currency': currency}))
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
    rpc = SimpleNamespace(rpc=lambda **kwargs: SimpleNamespace(get_portfolio=lambda: marks))
    monkeypatch.setattr(sdk, 'MMR', lambda **kwargs: SimpleNamespace(
        connect=lambda: SimpleNamespace(_rpc=rpc)))
    rendered = []
    monkeypatch.setattr(mmr_cli, 'print_dict', lambda obj, **kwargs: rendered.append(obj))
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    mmr_cli._handle_strategy_pnl(SimpleNamespace(all=False))
    return rendered[0]


# ---------------------------------------------------------------------------
# The table: one book, every report
# ---------------------------------------------------------------------------

def _status(mmr, monkeypatch, tmp_path):
    return mmr.status()['pnl']


def _session(mmr, monkeypatch, tmp_path):
    return mmr.session_status()['portfolio']


def _snapshot(mmr, monkeypatch, tmp_path):
    return mmr.portfolio_snapshot()


def _risk(mmr, monkeypatch, tmp_path):
    return mmr.risk_report()


def _portfolio_header(mmr, monkeypatch, tmp_path):
    return _header(_portfolio_command(monkeypatch, mmr)[0])


def _ledger(mmr, monkeypatch, tmp_path):
    return _strategies_pnl(monkeypatch, tmp_path, marks=[])


# What each report must do with the two-currency book. The four that are right
# today are held to what they do; the two that are wrong are held to the
# property, and so accept every treatment it allows - a strict xfail that a
# permitted fix cannot turn green would stay red for a reason that is not the
# defect.

def _is_in_base_currency(payload) -> bool:
    return isinstance(payload, dict) and payload.get('currency') == 'CAD'


def _daily_pnl_is_in_base_currency(payload) -> bool:
    return (_is_in_base_currency(payload) and payload['daily_pnl_currency'] == 'CAD'
            and payload['daily_pnl'] == pytest.approx(BASE_DAILY))


# The header's three totals, as the book has them: per currency, in the
# account's currency, and added as they come (what BUG-58 prints).
PER_CURRENCY = {'Daily P&L': {'USD': 130.0, 'AUD': -50.0},
                'Unrealized': {'USD': 2_000.0, 'AUD': -500.0}}
IN_BASE = {'Daily P&L': BASE_DAILY, 'Unrealized': BASE_UNREALIZED}
ADDED_AS_THEY_COME = {'Daily P&L': (RAW_DAILY,), 'Unrealized': (RAW_UNREALIZED,),
                      'Positions': RAW_POSITIONS}

_TOTAL = re.compile(r'(Daily P&L|Unrealized|Positions)')
_REMARK = re.compile(r'[(\[][^()\[\]\d]*[)\]]\s*$')    # in brackets at the end of a line, no amount in it


def _said(text):
    """The currencies a piece of the header names, and whether it says it mixes them."""
    return ({code for code in ('AUD', 'USD', 'CAD') if code in text}
            | ({'MIXED'} if 'MIXED' in text.upper() else set()))


def _header_totals(header):
    """Every total the header prints, wherever its label appears, on any line:
    (label, the amounts printed for it, what is said about them).

    What is printed for a total runs from its label to the next label on the
    line. Whatever else the line carries - a row heading before its first
    label, a remark in brackets at its end with no amount in it - is said
    about every total on that line; a line with no total on it, about every
    total in the header."""
    lines = [_TOTAL.split(line) for line in header.splitlines()]
    everywhere = set()
    for pieces in lines:
        if len(pieces) == 1:
            everywhere |= _said(pieces[0])
    totals = []
    for pieces in lines:
        if len(pieces) == 1:
            continue
        on_the_line = _said(pieces[0])
        remark = _REMARK.search(pieces[-1])
        if remark:
            on_the_line |= _said(remark.group())
            pieces[-1] = pieces[-1][:remark.start()]
        for label, text in zip(pieces[1::2], pieces[2::2]):
            totals.append((label, _money(text), _said(text) | on_the_line | everywhere))
    return totals


def _is_among(figure, amounts):
    return any(amount == pytest.approx(figure, abs=0.004) for amount in amounts)


def _total_does_not_add_usd_to_aud(label, amounts, said) -> bool:
    """One total of the header, on its own. It is withheld; or it says what
    it mixes (the currencies named, a figure for each or one for both); or it
    is named for one currency and is that currency's figure; or it is unnamed
    and is the book's in CAD, the account's currency. Never USD plus AUD as
    one amount under no name or under one.

    Whether Positions should be a net or a gross figure is not judged here."""
    if not amounts:
        return True
    if 'MIXED' in said or {'AUD', 'USD'} <= said:
        return True
    if any(_is_among(added, amounts) for added in ADDED_AS_THEY_COME[label]):
        return False
    if label == 'Positions':
        return True
    named = said & {'AUD', 'USD'}
    if named:
        return _is_among(PER_CURRENCY[label][next(iter(named))], amounts)
    return _is_among(IN_BASE[label], amounts)


def _header_does_not_add_usd_to_aud(header) -> bool:
    """Every total of the `portfolio` header, each judged on its own, on every
    line the header prints. One honest total does not excuse the one beside
    it: a header that gives Daily P&L per currency and leaves Unrealized as
    USD plus AUD still adds two currencies into one figure and says nothing."""
    return all(_total_does_not_add_usd_to_aud(label, amounts, said)
               for label, amounts, said in _header_totals(header))


def _row_figures(row):
    """Every number a row of `strategies pnl` shows, stored as a number or as text."""
    for value in row.values():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            yield float(value)
        elif isinstance(value, str):
            yield from (float(number.replace(',', ''))
                        for number in re.findall(r'-?\d[\d,]*(?:\.\d+)?', value))


def _ledger_does_not_add_usd_to_aud(output) -> bool:
    """The realized total of a strategy that traded both currencies: the
    output names them; or the total is converted; or it is withheld (fill
    events carry no currency and the ledger needs no service, so a rate is
    usually missing). Never 100 USD + 100 AUD = 200.00 with nothing said,
    under whatever name the row gives it."""
    if _says_what_it_adds(output):
        return True
    return all(figure != pytest.approx(RAW_REALIZED)
               for row in output['rows'] for figure in _row_figures(row))


REPORTS = [
    pytest.param(_status, _says_what_it_adds, id='status'),
    pytest.param(_session, _daily_pnl_is_in_base_currency, id='session'),
    pytest.param(_snapshot, _is_in_base_currency, id='portfolio-snapshot'),
    pytest.param(_risk, _is_in_base_currency, id='portfolio-risk'),
    pytest.param(_portfolio_header, _header_does_not_add_usd_to_aud, id='portfolio header'),
    pytest.param(_ledger, _ledger_does_not_add_usd_to_aud, id='strategies pnl'),
]


@pytest.mark.parametrize('report, is_honest_about_currencies', REPORTS)
def test_no_report_adds_two_currencies_into_one_figure_without_saying_so(
        monkeypatch, tmp_path, report, is_honest_about_currencies):
    payload = report(_mmr(TWO_CURRENCIES, tmp_path), monkeypatch, tmp_path)
    assert is_honest_about_currencies(payload), payload


# The two judges above decide when the BUG-58 markers expire, so they are
# tested themselves: every treatment the property allows is accepted, what is
# printed today is refused, and so is a fix that is only half one.

TODAY = '  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: $        0.00'

HEADERS = [
    # --- allowed -------------------------------------------------------------
    # converted, and saying so (137 = 130 USD x 1.40 - 50 AUD x 0.90)
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: 23,200.00   (all in CAD)', True),
    ('  Daily P&L (CAD): +137.00   Unrealized (CAD): +2,350.00   Positions (CAD): 23,200.00', True),
    # converted and silent about it: the figures are the book's in base currency
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   23,200.00', True),
    # ... with Positions net of the short: net or gross is not this file's question
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   -2,000.00', True),
    # a line for each currency, every total named for its own: nothing is added
    ('  Daily P&L (AUD):       -50.00   Unrealized (AUD):      -500.00   Positions (AUD):     4,000.00\n'
     '  Daily P&L (USD):       130.00   Unrealized (USD):     2,000.00   Positions (USD):    -4,000.00', True),
    # ... the same with the currency as a row heading, or as a remark at the end of its line
    ('  AUD   Daily P&L:  -50.00   Unrealized:   -500.00   Positions:  4,000.00\n'
     '  USD   Daily P&L:  130.00   Unrealized:  2,000.00   Positions: 14,000.00', True),
    ('  Daily P&L:  -50.00   Unrealized:   -500.00   Positions:  4,000.00   (AUD)\n'
     '  Daily P&L:  130.00   Unrealized:  2,000.00   Positions: -4,000.00   (USD)', True),
    # the currencies named inside each total, a figure for each
    ('  Daily P&L:  USD +130.00, AUD -50.00   Unrealized: USD +2,000.00, AUD -500.00', True),
    ('  Daily P&L:  AUD -50.00, USD 130.00   Unrealized: AUD -500.00, USD 2,000.00'
     '   Positions: AUD 4,000.00, USD -4,000.00', True),
    # ... and the converted figure beside them
    ('  Daily P&L:  AUD -50.00 + USD 130.00 = CAD 137.00   Unrealized: -   Positions: -', True),
    # today's sums, labelled as what they are: at the end of the line, on a
    # line of their own, in the title, or total by total
    (TODAY + '   (MIXED: AUD, USD)', True),
    (TODAY + '\n  (not converted: positions in AUD and USD)', True),
    ('Portfolio (mixed currencies)\n' + TODAY, True),
    ('  Daily P&L (AUD+USD): +80.00   Unrealized (AUD+USD): +1,500.00   Positions (AUD+USD): 0.00', True),
    # withheld
    ('  Daily P&L:             -   Unrealized:            -   Positions:            -', True),
    ('  Daily P&L:             -   Unrealized:            -   Positions: $   23,200.00', True),
    # one total converted, the other withheld (its rate was missing)
    ('  Daily P&L:  +      137.00   Unrealized:            -   Positions: $   23,200.00', True),
    # each total treated its own way, every one of them honestly
    ('  Daily P&L:  AUD -50.00, USD 130.00   Unrealized: +    2,350.00   Positions:            -', True),
    # --- refused -------------------------------------------------------------
    # what is printed today
    (TODAY, False),
    ('Portfolio\n' + TODAY, False),
    # half a fix: one PnL total converted, the other still USD + AUD
    ('  Daily P&L:  +      137.00   Unrealized: +    1,500.00   Positions: $   23,200.00', False),
    ('  Daily P&L:  +       80.00   Unrealized: +    2,350.00   Positions: $   23,200.00', False),
    # ... or both converted, or both withheld, and Positions still the two
    # currencies added as they come, signed or gross
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $        0.00', False),
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   18,000.00', False),
    ('  Daily P&L:             -   Unrealized:            -   Positions: $        0.00', False),
    # half a fix: one total given per currency, the others left as today.
    # That both currencies are named somewhere in the header excuses nothing.
    ('  Daily P&L:  AUD -50.00, USD 130.00   Unrealized: +    1,500.00   Positions: $        0.00', False),
    ('  Daily P&L:  +       80.00   Unrealized: AUD -500.00, USD 2,000.00   Positions: $        0.00', False),
    ('  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: AUD 4,000.00, USD -4,000.00', False),
    ('  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: 4,000.00 (AUD), -4,000.00 (USD)',
     False),
    ('  Daily P&L (AUD+USD): +80.00   Unrealized: +    1,500.00   Positions: $        0.00', False),
    # ... on two lines: Daily P&L has a line for each currency, the rest is today's
    ('  Daily P&L (AUD):       -50.00   Unrealized: +    1,500.00   Positions: $        0.00\n'
     '  Daily P&L (USD):       130.00', False),
    # a line for each currency, and one of them carries the sum of both
    ('  Daily P&L (AUD):       -50.00   Unrealized (AUD):      -500.00   Positions (AUD):     4,000.00\n'
     '  Daily P&L (USD):        80.00   Unrealized (USD):     2,000.00   Positions (USD):    -4,000.00', False),
    # the first line is honest and the second is today's
    ('  Daily P&L (CAD): +137.00   Unrealized (CAD): +2,350.00   Positions (CAD): 23,200.00\n' + TODAY, False),
    # one currency named for a figure that adds two
    (TODAY + '   (USD)', False),
    ('  USD ' + TODAY, False),
    # a figure named for one currency that is the other's, or the book's in CAD
    ('  Daily P&L (USD):  -50.00   Unrealized (USD):  -500.00', False),
    ('  Daily P&L (USD): +137.00   Unrealized (USD): +2,350.00', False),
    # another number, unlabelled, that is not the book in base currency
    ('  Daily P&L:  +      160.00   Unrealized: +    3,000.00   Positions: $   23,200.00', False),
]


@pytest.mark.parametrize('header, allowed', HEADERS)
def test_what_the_header_of_a_two_currency_book_may_and_may_not_print(header, allowed):
    assert _header_does_not_add_usd_to_aud(header) is allowed


def test_the_header_examples_cover_both_verdicts_and_today_s_header_is_among_them():
    assert sum(1 for _header_text, allowed in HEADERS if allowed) >= 15
    assert sum(1 for _header_text, allowed in HEADERS if not allowed) >= 15
    assert (TODAY, False) in HEADERS
    assert _money(TODAY) == [RAW_DAILY, RAW_UNREALIZED, RAW_POSITIONS[0]]


def test_no_figure_of_the_book_can_be_taken_for_another():
    """The judge tells the treatments apart by their amounts: what adding the
    columns gives, each currency's own figure, and the book in CAD. No two of
    them coincide in this book, or one treatment could pass for another."""
    for label in ('Daily P&L', 'Unrealized'):
        figures = [*ADDED_AS_THEY_COME[label], *PER_CURRENCY[label].values(), IN_BASE[label]]
        assert len({round(figure, 2) for figure in figures}) == len(figures) == 4, label
    assert PER_CURRENCY['Daily P&L'] == {
        'USD': USD_LONG.dailyPNL + USD_SHORT.dailyPNL, 'AUD': AUD_LONG.dailyPNL}
    assert PER_CURRENCY['Unrealized'] == {
        'USD': USD_LONG.unrealizedPNL + USD_SHORT.unrealizedPNL, 'AUD': AUD_LONG.unrealizedPNL}
    assert sum(PER_CURRENCY['Daily P&L'].values()) == RAW_DAILY
    assert sum(PER_CURRENCY['Unrealized'].values()) == RAW_UNREALIZED
    # Positions: per currency 4,000 AUD and -4,000 (net) or 14,000 (gross) USD;
    # in CAD 23,200 gross or -2,000 net. None of them is 0 or 18,000.
    for honest in (4_000.0, -4_000.0, 14_000.0, BASE_VALUE, -2_000.0):
        assert honest not in RAW_POSITIONS


def test_each_total_is_read_with_what_is_said_about_it_and_nothing_else():
    """How the header is taken apart, written out: a total's own text, a row
    heading, a remark at the end of its line, a line with no total on it."""
    header = ('Portfolio (live)\n'
              '  AUD   Daily P&L:  -50.00   Unrealized (est.):   -500.00   Positions:  4,000.00\n'
              '  Daily P&L:  USD 130.00   Unrealized:  2,000.00   Positions: 14,000.00   (gross)\n'
              '  Daily P&L:  137.00   Unrealized:  -   Positions:  23,200.00   [CAD]')
    assert _header_totals(header) == [
        ('Daily P&L', [-50.0], {'AUD'}), ('Unrealized', [-500.0], {'AUD'}), ('Positions', [4_000.0], {'AUD'}),
        ('Daily P&L', [130.0], {'USD'}), ('Unrealized', [2_000.0], set()), ('Positions', [14_000.0], set()),
        ('Daily P&L', [137.0], {'CAD'}), ('Unrealized', [], {'CAD'}), ('Positions', [23_200.0], {'CAD'})]
    # A remark with an amount in it is not a remark about the line: it stays with its total.
    assert _header_totals('  Daily P&L:  80.00   Positions: 0.00 (USD 5,000.00 long)') == [
        ('Daily P&L', [80.0], set()), ('Positions', [0.0, 5_000.0], {'USD'})]
    # A line with no total on it is about every total in the header.
    assert _header_totals('all figures MIXED\n  Daily P&L:  80.00') == [('Daily P&L', [80.0], {'MIXED'})]
    assert _header_totals('nothing here') == []


def test_the_whole_header_is_handed_to_the_judge_not_its_first_line():
    """A header of two lines of totals above the cards, as a fix that gives
    each currency its own line would print it."""
    rendered = ('\nPortfolio\n'
                '  Daily P&L (AUD):       -50.00   Unrealized (AUD):      -500.00   Positions (AUD):     4,000.00\n'
                '  Daily P&L (USD):       130.00   Unrealized (USD):     2,000.00   Positions (USD):    -4,000.00\n'
                '\n'
                '╭──────────────── AAA ─────────────────╮\n'
                '│   P&L:   1,000.00  Daily:    100.00  │\n'
                '╰──────────────────────────────────────╯\n')
    header = _header(rendered)
    assert header.splitlines() == rendered.splitlines()[1:4]
    assert _header_does_not_add_usd_to_aud(header) is True
    # ... and with today's line under an honest one, the second line is seen.
    assert _header_does_not_add_usd_to_aud(_header(rendered.replace(
        rendered.splitlines()[3], TODAY))) is False
    # Without a card to stop at, everything printed is the header.
    assert _header('\nPortfolio\n' + TODAY + '\n') == 'Portfolio\n' + TODAY


@pytest.mark.parametrize('rows, allowed', [
    ([{'strategy': 'pairs', 'realized_total': None}], True),                              # withheld
    ([{'strategy': 'pairs'}], True),                                                      # no total at all
    ([{'strategy': 'pairs', 'realized_total': 230.0}], True),                             # 140 + 90 CAD
    ([{'strategy': 'pairs', 'realized_total': 230.0, 'currency': 'CAD'}], True),
    ([{'strategy': 'pairs', 'realized_total': 200.0, 'currency': 'MIXED'}], True),        # labelled
    ([{'strategy': 'pairs', 'realized_total': 200.0, 'currencies': ['AUD', 'USD']}], True),
    ([{'strategy': 'pairs', 'currency': 'USD', 'realized_total': 100.0},                  # a row per currency
      {'strategy': 'pairs', 'currency': 'AUD', 'realized_total': 100.0}], True),
    ([{'strategy': 'pairs', 'realized_total': 200.0}], False),                            # today
    ([{'strategy': 'pairs', 'realized_total': 200.0, 'currency': 'USD'}], False),         # one named for two
    ([{'strategy': 'other', 'realized_total': None},
      {'strategy': 'pairs', 'realized_total': 200.0}], False),
    ([{'strategy': 'pairs', 'realized': 200.0}], False),                                  # renamed only
    ([{'strategy': 'pairs', 'realized_total': '$200.00'}], False),                        # formatted only
    ([{'strategy': 'pairs', 'realized_total': 200, 'trades': 2, 'win_rate': '100%'}], False),
])
def test_what_strategies_pnl_may_and_may_not_report_for_two_currencies(rows, allowed):
    assert _ledger_does_not_add_usd_to_aud({'rows': rows, 'pnl_basis': 'gross'}) is allowed


# ---------------------------------------------------------------------------
# What each report that passes actually says
# ---------------------------------------------------------------------------

def test_status_gives_the_figure_per_currency(tmp_path):
    pnl = _mmr(TWO_CURRENCIES, tmp_path).status()['pnl']
    assert pnl['mixed_currencies'] is True and pnl['currency'] == 'MIXED'
    assert pnl['currencies'] == ['AUD', 'USD']
    assert pnl['by_currency']['USD'] == {
        'daily': pytest.approx(130.0), 'unrealized': pytest.approx(2_000.0),
        'realized': pytest.approx(0.0), 'total': pytest.approx(2_000.0)}
    assert pnl['by_currency']['AUD'] == {
        'daily': pytest.approx(-50.0), 'unrealized': pytest.approx(-500.0),
        'realized': pytest.approx(0.0), 'total': pytest.approx(-500.0)}
    assert 'not converted' in pnl['note'] and 'AUD' in pnl['note'] and 'USD' in pnl['note']


def test_status_rendered_never_shows_the_cross_currency_sum(tmp_path):
    from trader.mmr_cli import _status_pnl_display
    display = _status_pnl_display(_mmr(TWO_CURRENCIES, tmp_path).status()['pnl'])
    assert '$130.00' in display['DailyPnL'] and '$50.00' in display['DailyPnL']
    assert f'${RAW_DAILY:,.2f}' not in display['DailyPnL']
    assert f'${RAW_UNREALIZED:,.2f}' not in display['UnrealizedPnL']
    for row in display.values():
        assert 'AUD' in row and 'USD' in row


def test_session_states_its_daily_pnl_in_base_currency(tmp_path):
    summary = _mmr(TWO_CURRENCIES, tmp_path).session_status()
    assert summary['base_currency'] == 'CAD'
    assert summary['portfolio']['daily_pnl_currency'] == 'CAD'
    assert summary['portfolio']['daily_pnl'] == pytest.approx(BASE_DAILY)


def test_session_without_a_rate_names_the_currencies_of_its_daily_pnl(tmp_path):
    summary = _mmr(TWO_CURRENCIES, tmp_path, fx={'CAD': 1.0, 'USD': 1.4}).session_status()
    assert summary['portfolio']['daily_pnl_currency'] == 'MIXED'
    assert summary['portfolio']['daily_pnl_currencies'] == ['AUD', 'USD']
    assert summary['portfolio']['daily_pnl'] == pytest.approx(RAW_DAILY)      # labelled, not converted


def test_the_snapshot_totals_are_the_book_in_base_currency(tmp_path):
    snapshot = _mmr(TWO_CURRENCIES, tmp_path).portfolio_snapshot()
    assert snapshot['currency'] == 'CAD'
    assert snapshot['total_value'] == pytest.approx(BASE_VALUE)
    assert snapshot['daily_pnl'] == pytest.approx(BASE_DAILY)
    assert snapshot['exposure_pct'] == pytest.approx(BASE_VALUE / NET_LIQUIDATION)
    assert {m['symbol']: m['currency'] for m in snapshot['movers']} == {
        'AAA': 'USD', 'BHP': 'AUD', 'SHRT': 'USD'}


def test_the_snapshot_without_a_rate_has_no_total(tmp_path):
    snapshot = _mmr(TWO_CURRENCIES, tmp_path, fx={'CAD': 1.0, 'USD': 1.4}).portfolio_snapshot()
    assert snapshot['total_value'] is None and snapshot['daily_pnl'] is None
    assert snapshot['exposure_pct'] is None
    assert any('BHP' in warning and 'AUD' in warning for warning in snapshot['warnings'])


def test_the_risk_report_weighs_every_position_in_base_currency(tmp_path):
    """Unconverted, the USD short reads 9.0% of a CAD account where it is 12.6%,
    and gross exposure 18.0% where it is 23.2%."""
    report = _mmr(TWO_CURRENCIES, tmp_path).risk_report()
    assert report['currency'] == 'CAD'
    assert report['net_liquidation'] == NET_LIQUIDATION
    assert report['gross_exposure_pct'] == pytest.approx(BASE_VALUE / NET_LIQUIDATION)          # 0.232
    assert report['long_exposure_pct'] == pytest.approx((7_000 + 3_600) / NET_LIQUIDATION)      # 0.106
    assert report['short_exposure_pct'] == pytest.approx(12_600 / NET_LIQUIDATION)              # 0.126
    assert report['net_exposure_pct'] == pytest.approx((7_000 + 3_600 - 12_600) / NET_LIQUIDATION)
    positions = {p['symbol']: p for p in report['top_positions']}
    assert positions['SHRT'] == {'symbol': 'SHRT', 'conId': 3, 'secType': 'STK', 'pct': 0.126, 'signed_pct': -0.126,
                                 'value': 12_600.0, 'is_short': True}
    assert positions['AAA']['value'] == 7_000.0 and positions['BHP']['value'] == 3_600.0
    assert [p['symbol'] for p in report['top_positions']] == ['SHRT', 'AAA', 'BHP']
    assert report['total_positions'] == 3


@pytest.mark.parametrize('fx', [{'CAD': 1.0, 'USD': 1.4}, {'CAD': 1.0, 'USD': 1.4, 'AUD': 0.0},
                                {'CAD': 1.0, 'USD': 1.4, 'AUD': float('nan')}],
                         ids=['no AUD rate', 'zero rate', 'NaN rate'])
def test_the_risk_report_refuses_a_book_it_cannot_convert(tmp_path, fx):
    with pytest.raises(ValueError, match='AUD'):
        _mmr(TWO_CURRENCIES, tmp_path, fx=fx).risk_report()


# ---------------------------------------------------------------------------
# BUG-58, each face of it
# ---------------------------------------------------------------------------

def test_the_portfolio_header_does_not_print_usd_plus_aud_as_one_amount(monkeypatch, tmp_path):
    header = _header(_portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path))[0])
    assert _header_does_not_add_usd_to_aud(header), header


def test_strategies_pnl_does_not_report_usd_plus_aud_as_one_realized_total(monkeypatch, tmp_path):
    """With the service up and both instruments marked (the table above runs it
    with no live position to mark against)."""
    marks = [SimpleNamespace(contract=USD_LONG.contract, marketPrice=50.0),
             SimpleNamespace(contract=AUD_LONG.contract, marketPrice=40.0)]
    output = _strategies_pnl(monkeypatch, tmp_path, marks)
    assert _ledger_does_not_add_usd_to_aud(output), output['rows']


def test_what_strategies_pnl_reports_for_the_two_currency_ledger_today(monkeypatch, tmp_path):
    """Decision 51. It was one row, 100 USD + 100 AUD = 200.00, and no
    currency anywhere in the output. It is a row per (strategy, currency),
    each with its own figures; the strategy's entry has `by_currency` and
    `mixed_currencies`, and its total is withheld - never a sum."""
    output = _strategies_pnl(monkeypatch, tmp_path, marks=[])
    assert [(row['strategy'], row['currency'], row['realized_total'], row['trades'])
            for row in output['rows']] == [('pairs', 'AUD', 100.0, 1), ('pairs', 'USD', 100.0, 1)]
    assert all(figure != RAW_REALIZED for row in output['rows'] for figure in _row_figures(row))
    pairs = output['strategies']['pairs']
    assert pairs['mixed_currencies'] is True
    assert pairs['realized_total'] is None and pairs['realized_today'] is None
    assert (pairs['closed_trades'], pairs['wins']) == (2, 2)          # counts, not money
    assert list(pairs['by_currency']) == ['AUD', 'USD']
    for currency in ('AUD', 'USD'):
        bucket = pairs['by_currency'][currency]
        assert (bucket['realized_total'], bucket['closed_trades'], bucket['wins']) == (100.0, 1, 1)
        assert bucket['open_lots'] == []
    assert _says_what_it_adds(output)


def test_a_short_in_profit_does_not_show_a_negative_return(monkeypatch, tmp_path):
    _text, frame = _portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path), table=True)
    short = frame[frame['symbol'] == 'SHRT'].iloc[0]
    assert short['unrealizedPNL'] == 1_000.0
    assert short['%'] > 0, f"sold at 100, marked 90, +1,000 unrealized, shown as {short['%']}%"


def test_what_the_two_currency_portfolio_header_prints_today(monkeypatch, tmp_path):
    """Decision 51. The three totals were the column sums - USD plus AUD, and
    a long value plus a short one: `+ 80.00`, `+ 1,500.00`, `$ 0.00`. They
    are a line per currency: that currency's Daily P&L and Unrealized, the
    market value of its long positions and, apart from it, of its short ones;
    a side with no position is not printed; `$` for USD only."""
    header = _header(_portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path))[0])
    title, aud, usd = header.splitlines()
    assert title.strip() == 'Portfolio'
    assert aud.split() == ['AUD', 'Daily', 'P&L:', '-50.00', 'Unrealized:', '-500.00',
                           'Positions:', 'AUD', '4,000.00', 'long']
    assert usd.split() == ['USD', 'Daily', 'P&L:', '+', '130.00', 'Unrealized:', '+', '2,000.00',
                           'Positions:', '$', '5,000.00', 'long', '$', '-9,000.00', 'short']
    assert '$' not in aud and 'short' not in aud                     # no dollar sign, no empty side
    assert _money(header) == [-50.0, -500.0, 4_000.0, 130.0, 2_000.0, 5_000.0, -9_000.0]
    for added in (RAW_DAILY, RAW_UNREALIZED, *RAW_POSITIONS, BASE_DAILY, BASE_UNREALIZED, BASE_VALUE):
        assert added not in _money(header)                           # nothing added, nothing converted
    assert _says_what_it_adds(header)


# ---------------------------------------------------------------------------
# One currency: the arithmetic of the `portfolio` header and of Return %
# ---------------------------------------------------------------------------

ONE_CURRENCY = [
    _position(1, 'AAA', 'USD', 100.0, 50.0, 40.0, unrealized=1_000.0, daily=100.0),
    _position(4, 'BBB', 'USD', 50.0, 20.0, 25.0, unrealized=-250.0, daily=-40.0),
    _position(5, 'CCC', 'USD', 10.0, 30.0, 30.0, unrealized=0.0, daily=float('nan')),
    _position(6, 'GONE', 'USD', 0.0, 77.0, 70.0, unrealized=0.0, daily=5.0),     # closed in-session
]


def test_the_portfolio_header_adds_the_positions(monkeypatch, tmp_path):
    text, _frame = _portfolio_command(monkeypatch, _mmr(ONE_CURRENCY, tmp_path))
    header = _header(text)
    assert re.search(r'Daily P&L:\s+\+\s*60\.00\b', header), header            # 100 - 40; NaN is not a number
    assert re.search(r'Unrealized:\s+\+\s*750\.00\b', header), header          # 1,000 - 250 + 0
    assert re.search(r'Positions: \$\s*6,300\.00\b', header), header           # 5,000 + 1,000 + 300
    assert 'GONE' not in text                                                  # a closed position is not listed


def test_the_portfolio_header_shows_a_losing_book_as_negative(monkeypatch, tmp_path):
    losing = [_position(1, 'AAA', 'USD', 100.0, 30.0, 40.0, unrealized=-1_000.0, daily=-100.0),
              _position(4, 'BBB', 'USD', 50.0, 20.0, 25.0, unrealized=-250.0, daily=-40.0)]
    header = _header(_portfolio_command(monkeypatch, _mmr(losing, tmp_path))[0])
    assert _money(header) == [-140.0, -1_250.0, 4_000.0]
    assert '+' not in header


def test_return_is_the_gain_of_the_mark_over_the_cost_for_a_long(monkeypatch, tmp_path):
    text, _frame = _portfolio_command(monkeypatch, _mmr(ONE_CURRENCY, tmp_path))
    cards = {symbol: text[text.index(symbol):] for symbol in ('AAA', 'BBB', 'CCC')}
    assert re.search(r'Return:\s+\+25\.00%', cards['AAA']), cards['AAA'][:400]   # 50 over 40
    assert re.search(r'Return:\s+-20\.00%', cards['BBB']), cards['BBB'][:400]    # 20 over 25
    assert re.search(r'Return:\s+0\.00%', cards['CCC']), cards['CCC'][:400]


def test_the_portfolio_table_numbers_the_open_positions_and_gives_their_return(monkeypatch, tmp_path):
    _text, frame = _portfolio_command(monkeypatch, _mmr(ONE_CURRENCY, tmp_path), table=True)
    assert list(frame['symbol']) == ['AAA', 'BBB', 'CCC']                     # by daily PnL; NaN last
    assert list(frame['#']) == [1, 2, 3]
    assert list(frame['%']) == [25.0, -20.0, 0.0]
    assert 'GONE' not in set(frame['symbol'])


def test_watch_shows_the_same_return_as_portfolio(monkeypatch, tmp_path):
    """`mmr watch` computes Return % in its own copy of the line.

    (It did when this was written. Since the sign of a short's Return % was
    fixed, both commands call ``mmr_cli._position_return_pct``; the test stands
    as it was, and tests/test_position_return_pct.py shows a short to both.)"""
    from trader import mmr_cli
    monkeypatch.setattr(mmr_cli, 'console',
                        Console(file=io.StringIO(), width=200, force_terminal=False, color_system=None))
    monkeypatch.setattr(mmr_cli, 'time', SimpleNamespace(sleep=lambda seconds: None))
    shown = []
    build = mmr_cli._build_portfolio_cards

    def record(frame, **kwargs):
        shown.append((frame.copy(), kwargs))
        return build(frame, **kwargs)

    monkeypatch.setattr(mmr_cli, '_build_portfolio_cards', record)
    mmr = _mmr(ONE_CURRENCY, tmp_path)
    frames = iter([mmr.portfolio()])

    def portfolio():
        try:
            return next(frames)
        except StopIteration:
            raise KeyboardInterrupt from None

    mmr_cli._handle_watch(SimpleNamespace(
        portfolio=portfolio, _rpc=mmr._rpc), None)

    (frame, kwargs), = shown
    assert list(frame['symbol']) == ['AAA', 'BBB', 'CCC']
    assert list(frame['%']) == [25.0, -20.0, 0.0]
    assert list(frame['#']) == [1, 2, 3]
    assert kwargs['title'] == 'Portfolio (live)'
    assert kwargs['account_summary'] == {'available': 'CAD 60,000.00', 'net_liq': 'CAD 100,000.00'}
