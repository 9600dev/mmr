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
    portfolio (header)  adds USD to AUD under a `$`   BUG-58, xfail(strict)
    strategies pnl      adds USD to AUD, no label     BUG-58, xfail(strict)

The two BUG-58 markers expire on any treatment the property allows - the
currencies named, the total converted, or the total withheld - and on nothing
less; what decides that is tested below, with the outputs written out.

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
    return next(line for line in text.splitlines() if 'Daily P&L' in line)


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


BUG_58 = pytest.mark.xfail(strict=True, reason=(
    'BUG-58: `strategies pnl` and the `portfolio` header add amounts in different currencies '
    'into one figure and do not say so'))


# What each report must do with the two-currency book. The four that are right
# today are held to what they do; the two that are wrong are held to the
# property, and so accept every treatment it allows - a strict xfail that a
# permitted fix cannot turn green would stay red for a reason that is not the
# defect.

def _is_in_base_currency(payload) -> bool:
    return isinstance(payload, dict) and payload.get('currency') == 'CAD'


def _header_totals(header):
    """The amounts the header prints after each of its labels."""
    pieces = re.split(r'(Daily P&L|Unrealized|Positions)', header)
    return {label: _money(text) for label, text in zip(pieces[1::2], pieces[2::2])}


def _header_does_not_add_usd_to_aud(header) -> bool:
    """The totals of the `portfolio` header: their currencies are named; or
    each PnL total is the book's in CAD, or withheld, and the Positions total
    is not the market values of both currencies added as they come. Never
    what is printed today - USD plus AUD as one amount, with nothing said.

    Whether Positions should be a net or a gross figure is not judged here."""
    if _says_what_it_adds(header):
        return True
    amounts = _money(header)
    if RAW_DAILY in amounts or RAW_UNREALIZED in amounts:
        return False
    totals = _header_totals(header)
    if any(raw in totals.get('Positions', []) for raw in RAW_POSITIONS):
        return False
    return all(not shown or in_base in shown
               for shown, in_base in ((totals.get('Daily P&L', []), BASE_DAILY),
                                      (totals.get('Unrealized', []), BASE_UNREALIZED)))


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
    pytest.param(_session, _says_what_it_adds, id='session'),
    pytest.param(_snapshot, _is_in_base_currency, id='portfolio-snapshot'),
    pytest.param(_risk, _is_in_base_currency, id='portfolio-risk'),
    pytest.param(_portfolio_header, _header_does_not_add_usd_to_aud, id='portfolio header', marks=BUG_58),
    pytest.param(_ledger, _ledger_does_not_add_usd_to_aud, id='strategies pnl', marks=BUG_58),
]


@pytest.mark.parametrize('report, is_honest_about_currencies', REPORTS)
def test_no_report_adds_two_currencies_into_one_figure_without_saying_so(
        monkeypatch, tmp_path, report, is_honest_about_currencies):
    payload = report(_mmr(TWO_CURRENCIES, tmp_path), monkeypatch, tmp_path)
    assert is_honest_about_currencies(payload), payload


# The two judges above decide when the BUG-58 markers expire, so they are
# tested themselves: every treatment the property allows is accepted, what is
# printed today is refused, and so is a fix that is only half one.

@pytest.mark.parametrize('header, allowed', [
    # converted, and saying so (137 = 130 USD x 1.40 - 50 AUD x 0.90)
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: 23,200.00   (all in CAD)', True),
    ('  Daily P&L (CAD): +137.00   Unrealized (CAD): +2,350.00   Positions (CAD): 23,200.00', True),
    # converted and silent about it: the figures are the book's in base currency
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   23,200.00', True),
    # ... with Positions net of the short: net or gross is not this file's question
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   -2,000.00', True),
    # the currencies named, a figure for each
    ('  Daily P&L:  USD +130.00, AUD -50.00   Unrealized: USD +2,000.00, AUD -500.00', True),
    # today's sums, labelled as what they are
    ('  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: $ 0.00   (MIXED: AUD, USD)', True),
    # withheld
    ('  Daily P&L:             -   Unrealized:            -   Positions:            -', True),
    ('  Daily P&L:             -   Unrealized:            -   Positions: $   23,200.00', True),
    # one total converted, the other withheld (its rate was missing)
    ('  Daily P&L:  +      137.00   Unrealized:            -   Positions: $   23,200.00', True),
    # what is printed today
    ('  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: $        0.00', False),
    # half a fix: one PnL total converted, the other still USD + AUD
    ('  Daily P&L:  +      137.00   Unrealized: +    1,500.00   Positions: $   23,200.00', False),
    ('  Daily P&L:  +       80.00   Unrealized: +    2,350.00   Positions: $   23,200.00', False),
    # ... or both converted, or both withheld, and Positions still the two
    # currencies added as they come, signed or gross
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $        0.00', False),
    ('  Daily P&L:  +      137.00   Unrealized: +    2,350.00   Positions: $   18,000.00', False),
    ('  Daily P&L:             -   Unrealized:            -   Positions: $        0.00', False),
    # one currency named for a figure that adds two
    ('  Daily P&L:  +       80.00   Unrealized: +    1,500.00   Positions: $        0.00   (USD)', False),
    # another number, unlabelled, that is not the book in base currency
    ('  Daily P&L:  +      160.00   Unrealized: +    3,000.00   Positions: $   23,200.00', False),
])
def test_what_the_header_of_a_two_currency_book_may_and_may_not_print(header, allowed):
    assert _header_does_not_add_usd_to_aud(header) is allowed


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


def test_session_names_the_currencies_of_its_daily_pnl(tmp_path):
    summary = _mmr(TWO_CURRENCIES, tmp_path).session_status()
    assert summary['base_currency'] == 'CAD'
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
    assert positions['SHRT'] == {'symbol': 'SHRT', 'pct': 0.126, 'signed_pct': -0.126,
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

@BUG_58
def test_the_portfolio_header_does_not_print_usd_plus_aud_as_one_amount(monkeypatch, tmp_path):
    header = _header(_portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path))[0])
    assert _header_does_not_add_usd_to_aud(header), header


@BUG_58
def test_strategies_pnl_does_not_report_usd_plus_aud_as_one_realized_total(monkeypatch, tmp_path):
    """With the service up and both instruments marked (the table above runs it
    with no live position to mark against)."""
    marks = [SimpleNamespace(contract=USD_LONG.contract, marketPrice=50.0),
             SimpleNamespace(contract=AUD_LONG.contract, marketPrice=40.0)]
    output = _strategies_pnl(monkeypatch, tmp_path, marks)
    assert _ledger_does_not_add_usd_to_aud(output), output['rows']


def test_what_strategies_pnl_reports_for_the_two_currency_ledger_today(monkeypatch, tmp_path):
    """Pinned so BUG-58's fix is a visible change, and so the marker above
    cannot stay red for another reason: one row, 100 USD + 100 AUD = 200.00,
    and no currency anywhere in the output."""
    output = _strategies_pnl(monkeypatch, tmp_path, marks=[])
    row, = output['rows']
    assert (row['strategy'], row['realized_total'], row['trades']) == ('pairs', RAW_REALIZED, 2)
    assert not _says_what_it_adds(output)


@pytest.mark.xfail(strict=True, reason='BUG-58: the `portfolio` Return % is (price - cost) / cost '
                                       'whatever the side, so a short in profit shows a loss')
def test_a_short_in_profit_does_not_show_a_negative_return(monkeypatch, tmp_path):
    _text, frame = _portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path), table=True)
    short = frame[frame['symbol'] == 'SHRT'].iloc[0]
    assert short['unrealizedPNL'] == 1_000.0
    assert short['%'] > 0, f"sold at 100, marked 90, +1,000 unrealized, shown as {short['%']}%"


def test_what_the_two_currency_portfolio_header_prints_today(monkeypatch, tmp_path):
    """Pinned so BUG-58's fix is a visible change: the three totals are the
    column sums - USD plus AUD, and a long value plus a short one."""
    header = _header(_portfolio_command(monkeypatch, _mmr(TWO_CURRENCIES, tmp_path))[0])
    assert _money(header) == [RAW_DAILY, RAW_UNREALIZED, 0.0]
    assert not _says_what_it_adds(header)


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
    """`mmr watch` computes Return % in its own copy of the line."""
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
    assert kwargs['account_summary'] == {'available': '$60,000.00', 'net_liq': '$100,000.00'}
