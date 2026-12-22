"""A name the vendor did not answer for is not "no idea".

TwelveData is asked for quotes a hundred at a time. A refused request (out of
API credits, usually) was a WARNING in a log and nothing else: with every
request refused `mmr ideas` printed "No ideas found", and with one refused it
ranked the rest as if they were the whole universe.
"""

import json
from types import SimpleNamespace

import pandas as pd
import pytest

from trader import mmr_cli as cli
from trader.sdk import MMR
from trader.tools.idea_scanner import IBIdeaScanner, IdeaScanner, IdeaScannerError, TwelveDataIdeaScanner

CREDITS = 'You have run out of API credits for the current minute'
NAMES = [f'AA{i}' for i in range(250)]


def _row(symbol):
    return {'symbol': symbol, 'close': '10.3', 'open': '10.1', 'high': '10.4', 'low': '10',
            'previous_close': '10', 'volume': '2000000', 'average_volume': '1000000',
            'percent_change': '3'}


class TwelveData:
    """``refuse`` is how the n-th quote request is refused: raised, or answered
    as the error document a batch request gets."""

    def __init__(self, refuse=None, unknown=(), bars=True):
        self.refuse, self.unknown, self.bars, self.calls = refuse or {}, set(unknown), bars, 0

    def quote(self, symbol):
        self.calls += 1
        how = self.refuse.get(self.calls)
        if isinstance(how, Exception):
            raise how
        names = symbol.split(',')
        rows = how or {s: ({'code': 404, 'message': f'**symbol** not found: {s}', 'status': 'error'}
                           if s in self.unknown else _row(s)) for s in names}
        return SimpleNamespace(as_json=lambda: rows[names[0]] if len(names) == 1 and not how else rows)

    def time_series(self, **kwargs):
        if not self.bars:
            raise RuntimeError(CREDITS)
        return SimpleNamespace(as_pandas=lambda: pd.DataFrame(
            {'close': [float(100 + i) for i in range(60)]}, index=pd.bdate_range('2026-01-01', periods=60)))

    def get_market_movers(self, market, direction, **asked):
        if direction == 'losers':
            raise RuntimeError(CREDITS)
        return SimpleNamespace(as_json=lambda: [{**_row('UP'), 'last': 10.3}])


def _scan(client, names=NAMES, source='universe', **kwargs):
    scanner = TwelveDataIdeaScanner(client)
    df = scanner.scan('momentum', source, tickers=names, universe_symbols=names, top_n=100,
                      etp_mode='none', **kwargs)
    return df, {row['ticker']: row['reason'] for row in scanner.incomplete}


@pytest.mark.parametrize('refusal', [
    RuntimeError(CREDITS), RuntimeError(json.dumps({'code': 429, 'message': CREDITS})),
    {'code': 429, 'message': CREDITS, 'status': 'error'}])
def test_a_refused_request_names_every_name_it_was_for(refusal):
    df, incomplete = _scan(TwelveData({2: refusal}))
    assert set(incomplete) == set(NAMES[100:200]) and not set(df.ticker) & set(incomplete)
    assert set(incomplete.values()) == {f'not scored: twelvedata refused the quote request ({CREDITS})'}


@pytest.mark.parametrize('names', [NAMES, ['AMD']])
def test_every_request_refused_is_an_error(names):
    refused = {n: RuntimeError(CREDITS) for n in (1, 2, 3)}
    with pytest.raises(IdeaScannerError) as error:
        _scan(TwelveData(refused), names)
    assert CREDITS in str(error.value) and names[0] in str(error.value) and str(len(names)) in str(error.value)


def test_a_ticker_the_vendor_does_not_know_is_named():
    df, incomplete = _scan(TwelveData(unknown=['AA1']), ['AA0', 'AA1'], source='tickers')
    assert list(df.ticker) == ['AA0'] and list(incomplete) == ['AA1'] and 'not found' in incomplete['AA1']


def test_a_name_scored_without_its_indicators_says_so():
    df, incomplete = _scan(TwelveData(bars=False), ['AA0', 'AA1'])
    assert set(df.ticker) == set(incomplete) == {'AA0', 'AA1'}
    assert incomplete['AA0'] == f'scored without indicators: {CREDITS}'


def test_a_movers_list_that_was_refused_is_named():
    scanner = TwelveDataIdeaScanner(TwelveData())
    df = scanner.scan('volatile', 'movers', etp_mode='none')        # the preset that wants both lists
    incomplete = {row['ticker']: row['reason'] for row in scanner.incomplete}
    assert list(df.ticker) == ['UP'] and CREDITS in incomplete['(losers list)']


def test_the_api_key_in_a_failed_requests_url_is_not_repeated():
    url = 'Max retries exceeded with url: /quote?symbol=AMD&apikey=SECRET123&source=python'
    with pytest.raises(IdeaScannerError) as error:
        _scan(TwelveData({1: ConnectionError(url)}), ['AMD', 'NVDA'])
    assert 'SECRET123' not in str(error.value) and 'Max retries' in str(error.value)


class Massive:
    def __init__(self, known, bars=True):
        self.known, self.bars = known, bars

    def get_snapshot_all(self, market_type, tickers=None):
        day = SimpleNamespace(open=10.1, high=10.4, low=10.0, close=10.3, volume=2e6, vwap=10.2)
        prev = SimpleNamespace(close=10.0, volume=1e6)
        return [SimpleNamespace(ticker=t, day=day, prev_day=prev, todays_change_percent=3.0, last_quote=None)
                for t in tickers if t in self.known]

    def _indicator(self, ticker, **kwargs):
        if not self.bars:
            raise RuntimeError('429 too many requests')
        return SimpleNamespace(values=[SimpleNamespace(value=50.0)])

    get_rsi = get_ema = get_sma = _indicator


def test_the_massive_path_names_them_too():
    scanner = IdeaScanner(Massive(['AMD'], bars=False))
    df = scanner.scan('momentum', 'tickers', tickers=['AMD', 'NOPE'], etp_mode='none')
    incomplete = {row['ticker']: row['reason'] for row in scanner.incomplete}
    assert list(df.ticker) == ['AMD']
    assert 'gave no usable quote' in incomplete['NOPE'] and '429' in incomplete['AMD']
    with pytest.raises(IdeaScannerError, match='NOPE'):
        IdeaScanner(Massive([])).scan('momentum', 'tickers', tickers=['NOPE'], etp_mode='none')


def test_an_ib_scan_with_no_price_for_any_name_is_an_error(monkeypatch):
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)
    ib = SimpleNamespace(
        resolve_contract=lambda c: [{'conId': 1, 'symbol': c.symbol, 'currency': 'AUD', 'primaryExchange': 'ASX'}],
        get_snapshots_batch=lambda contracts, delayed: [])
    ib.rpc = lambda return_type=None: ib
    with pytest.raises(IdeaScannerError, match='BHP'):
        IBIdeaScanner(ib).scan('momentum', 'STK.AU.ASX', tickers=['BHP'], etp_mode='none')


def test_a_universe_with_no_members_is_an_error(tmp_path):
    mmr = object.__new__(MMR)
    mmr._container = SimpleNamespace(config=lambda: {
        'duckdb_path': str(tmp_path / 'main.duckdb'), 'universe_library': 'Universes'})
    for location in (None, 'STK.AU.ASX'):
        with pytest.raises(IdeaScannerError, match='asx_plya'):
            mmr.scan_ideas('momentum', 'universe', universe='asx_plya', location=location)


def test_the_command_prints_the_names_once_with_their_reason(monkeypatch, capsys):
    monkeypatch.setattr('trader.tools.idea_scanner.default_etp_cache_path', lambda: '')
    monkeypatch.setattr(MMR, '_twelvedata_client', TwelveData(unknown=['AA1', 'AA2']), raising=False)
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_ideas(object.__new__(MMR), cli.build_parser().parse_args(
        ['ideas', 'momentum', '--include-etp', '--source', 'twelvedata', '--tickers', 'AA0', 'AA1', 'AA2']))
    out = ' '.join(capsys.readouterr().out.split())
    assert 'AA1: not scored: twelvedata: **symbol** not found: AA1' in out and '(1 results)' in out
