"""`mmr stream` and `mmr watch SYMBOL`: what the live screens show, and what they say when they cannot.

Used on 2026-12-23 before the open. Every trade was printed at 00:29:58.030 (a stamp in
milliseconds read as nanoseconds); the previous close was the one before it (NVDA 141.44 for
134.93); a currency pair counted its updates and showed none; two feeds on one key ended the older
one with a traceback, and the screen stood still for ever after.
"""
import datetime as dt
import json
import threading
from types import SimpleNamespace

import pytest

from test_ideas_before_the_open import _before_the_open
from test_idea_scanner import _make_snapshot
from trader import mmr_cli as cli
from trader.listeners.massive_reactive import MassiveReactive
from trader.listeners.twelvedata_reactive import TwelveDataReactive

NOON = dt.datetime(2026, 12, 23, 12, 55, 27, 105000, tzinfo=dt.timezone.utc)


# ── the time of an event ─────────────────────────────────────────────────────

def test_a_trade_and_a_quote_are_of_the_moment_they_were_made():
    """The numbers are the vendor's own: 1798029998030 was printed as 00:29:58.030."""
    from massive.websocket.models.models import EquityTrade, ForexQuote
    reactive = MassiveReactive(massive_api_key='k')
    moment = dt.datetime(2026, 12, 23, 12, 46, 38, 30000, tzinfo=dt.timezone.utc)
    assert reactive._trade_to_ticker(EquityTrade(symbol='NVDA', price=135.6, size=21, timestamp=1798029998030)).time == moment
    quote = ForexQuote(pair='EUR/USD', bid_price=1.06, ask_price=1.07, timestamp=1798029998030)
    assert reactive._forex_quote_to_ticker(quote).time == moment


@pytest.mark.parametrize('moment, digits, shown', [(NOON, 0, '07:55:27'), (NOON, 3, '07:55:27.105'), (None, 3, '')])
def test_the_clock_is_new_yorks(moment, digits, shown):
    assert cli._new_york_clock(moment, digits) == shown


# ── what a change is measured against ────────────────────────────────────────

QUOTE = {'datetime': '2026-12-22', 'close': '134.93', 'previous_close': '141.44', 'high': '136.45', 'low': '133.89'}


@pytest.mark.parametrize('today, before, so_far', [
    ('2026-12-23', 134.93, {}), ('2026-12-22', 141.44, {'last': 134.93, 'high': 136.45, 'low': 133.89})])
def test_before_the_open_the_last_close_is_what_the_change_is_against(today, before, so_far):
    assert cli._watch_start_twelvedata(QUOTE, today) == (before, so_far)


def test_a_quote_with_nothing_in_it_starts_with_nothing():
    assert cli._watch_start_twelvedata({}, '2026-12-23') == (None, {})
    assert cli._watch_start_twelvedata({**QUOTE, 'previous_close': 'n/a'}, '2026-12-22')[0] is None


def test_massives_row_starts_with_the_day_so_far():
    assert cli._watch_start_massive(_before_the_open('MP')) == (40.83, {'last': 43.41, 'volume': 1_686_064})
    before, so_far = cli._watch_start_massive(_make_snapshot('MP', price=50.0, prev_close=48.0, day_high=51.0, day_low=47.0))
    assert before == 48.0 and so_far == {'last': 50.0, 'high': 51.0, 'low': 47.0, 'volume': 1_000_000}


@pytest.mark.parametrize('pick, values, found', [
    (max, (None, float('nan'), 0, 3.0, 5.0), 5.0), (min, (None, float('nan'), 0, 3.0, 5.0), 3.0), (max, (None, float('nan')), None)])
def test_the_range_is_the_widest_there_is(pick, values, found):
    assert cli._outermost(pick, *values) == found


# ── the screens themselves ───────────────────────────────────────────────────

class Feed:
    """The vendor's feed: hands its events over, then lasts until it is stopped or ends by itself."""

    def __init__(self, listener, events, ends=None):
        self.listener, self.events, self.ends, self.asked = listener, events, ends, None

    def start(self, symbols, data_type):
        self.asked = symbols
        subject = {'T': 'trade_subject', 'C': 'quote_subject'}.get(data_type, 'agg_subject')
        for event in self.events:
            getattr(self.listener, subject).on_next(event)
        self.listener.failure = self.ends


@pytest.fixture
def live(monkeypatch, capsys):
    """Run one live command on the given events; it is interrupted as soon as it has drawn."""
    def run(words, events=(), ends=None, config=None, refused=()):
        from trader.container import Container
        settings = {'massive_api_key': 'k', 'twelvedata_api_key': 'k', **(config or {})}
        monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: settings)))
        for listener in (MassiveReactive, TwelveDataReactive):
            def start(self, symbols=None, data_type='A'):
                self.refused = list(refused)
                run.feed = Feed(self, events, ends)
                run.feed.start(symbols, data_type)
            monkeypatch.setattr(listener, 'start', start)
        monkeypatch.setattr(MassiveReactive, 'ended', property(lambda self: ends is not None))
        monkeypatch.setattr('massive.RESTClient', lambda api_key: SimpleNamespace(
            get_snapshot_all=lambda market_type, tickers: [_before_the_open(name) for name in tickers]))
        monkeypatch.setattr('twelvedata.TDClient', lambda apikey: SimpleNamespace(
            quote=lambda symbol: SimpleNamespace(as_json=lambda: {name: {**QUOTE, 'symbol': name} for name in symbol.split(',')})))

        def interrupted(_seconds):
            raise KeyboardInterrupt
        monkeypatch.setattr(cli.time, 'sleep', interrupted)
        monkeypatch.setattr(cli, '_json_mode', False)
        args = cli.build_parser().parse_args(words.split())
        (cli._handle_stream if args.command == 'stream' else cli._handle_watch_dashboard)(args)
        out = capsys.readouterr()
        return ' '.join((out.out + out.err).split())
    return run


def _event(symbol, currency='USD', sec_type='STK', **values):
    from ib_async import Contract
    from trader.common.ib_compat import new_ticker
    ticker = new_ticker()
    ticker.contract, ticker.time = Contract(symbol=symbol, secType=sec_type, currency=currency), NOON
    for name, value in values.items():
        setattr(ticker, name, value)
    return ticker


def test_a_pair_is_shown_in_the_row_that_asked_for_it(live):
    shown = live('watch EURUSD --feed forex --source twelvedata', [_event('EUR', sec_type='CASH', last=1.06768, close=1.06768),
                                                                  _event('EUR', sec_type='CASH', last=1.07835, close=1.07835)])
    assert '07:55:27 │ EURUSD │ 1.07835 │ +1.00% │ 1.06768 │ 1.07835 │ 1.06768' in shown and 'nan' not in shown


def test_the_days_range_is_not_the_last_seconds(live):
    shown = live('watch MP --source massive', [_event('MP', last=price, close=price, high=price, low=price, volume=2_000_000.0)
                                               for price in (43.5, 44.9, 42.1)])
    assert '│ MP │ 42.10 │ +3.11% │ 40.83 │ 44.90 │ 42.10 │ 2.00M │' in shown


def test_a_name_that_is_quiet_shows_what_has_traded_today(live):
    assert '– │ MP │ 43.41 │ +6.32% │ 40.83' in live('watch mp --source massive')


def test_a_screen_without_prices_says_where_they_are(live):
    shown = live('watch NVDA ZZZZQQ --source twelvedata', refused=['ZZZZQQ'])
    assert 'TwelveData does not stream: ZZZZQQ' in shown and '--source massive' in shown and '134.93' in shown
    assert 'streams prices' in live('watch EURUSD --feed forex --quotes --source twelvedata')


@pytest.mark.parametrize('words', ['stream NVDA --trades', 'watch NVDA --source massive'])
def test_a_feed_that_ends_by_itself_is_a_failure_with_its_reason(words, live, monkeypatch):
    monkeypatch.setattr(cli, '_exit_code', 0)
    said = live(words, ends=RuntimeError('received 1008 (policy violation)'))
    assert 'The Massive stream has ended: RuntimeError: received 1008 (policy violation). Massive closes' in said
    assert 'its key is used by another one' in said and cli._exit_code == 1


def test_a_trade_is_printed_with_new_yorks_time_and_a_whole_size(live):
    said = live('stream nvda --trades', [_event('NVDA', last=135.6, lastSize=2116.0)])
    assert '07:55:27.105 NVDA last=135.60 size=2,116' in said and live.feed.asked == ['NVDA']


@pytest.mark.parametrize('typed, asked', [('nvda', 'NVDA'), ('NVDA', 'NVDA'), ('KKRpD', 'KKRpD'), ('eur/usd', 'EUR/USD')])
def test_a_ticker_in_lower_case_is_the_ticker(typed, asked):
    assert cli._as_a_ticker(typed) == asked


@pytest.mark.parametrize('words', ['watch NVDA --source massive', 'watch NVDA --source twelvedata', 'stream NVDA'])
def test_a_missing_key_is_a_failure(words, live, monkeypatch):
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.delenv('TWELVEDATA_API_KEY', raising=False)
    assert 'not configured' in live(words, config={'massive_api_key': '', 'twelvedata_api_key': ''}) and cli._exit_code == 1


# ── the listeners ────────────────────────────────────────────────────────────

def test_a_stream_the_client_gave_up_on_is_over_and_says_why(monkeypatch):
    from trader.listeners import massive_reactive

    class Client:
        def __init__(self, **kwargs): pass
        async def connect(self, processor): raise ConnectionError('received 1008 (policy violation)')
        async def close(self): pass
    monkeypatch.setattr(massive_reactive, 'WebSocketClient', Client)
    monkeypatch.setattr(threading, 'excepthook', lambda args: pytest.fail('the thread died of it'))
    reactive = MassiveReactive(massive_api_key='k')
    assert not reactive.ended
    reactive.start(['NVDA'])
    reactive._thread.join(5)
    assert reactive.ended and 'policy violation' in str(reactive.failure)
    reactive.stop()
    assert not reactive.ended                       # stopped is not ended


@pytest.mark.parametrize('fails, refused', [([{'symbol': 'ZZZZQQ'}], ['ZZZZQQ']), (['ZZZZQQ'], ['ZZZZQQ']), (None, [])])
def test_a_symbol_the_vendor_does_not_stream_is_kept_by_name(fails, refused):
    reactive = TwelveDataReactive(twelvedata_api_key='k')
    reactive._on_event({'event': 'subscribe-status', 'status': 'ok', 'success': [], 'fails': fails})
    assert reactive.refused == refused


# ── a word too many ──────────────────────────────────────────────────────────

@pytest.mark.parametrize('line, command, left', [
    ('listen F AMD', 'mmr listen', 'AMD'), ('orders x', 'mmr orders', 'x'), ('buy F --bogus', 'mmr buy', '--bogus'),
    ('strategies enable a b', 'mmr strategies enable', 'b')])
def test_a_word_too_many_is_refused_by_the_command_it_was_given_to(line, command, left, capsys):
    """It was answered with `usage: mmr [-h] [--json] [--debug] COMMAND ...`, which helps with no command."""
    with pytest.raises(SystemExit) as ended:
        cli.build_parser().parse_args(line.split())
    said = capsys.readouterr().err
    assert ended.value.code == 2
    assert said == f'{command}: error: unrecognized arguments: {left} (`{command} --help` shows what it takes)\n'


@pytest.mark.parametrize('line, same', [
    ('strategies list', 'strategies'), ('strat list', 'strat'), ('proposals list --all', 'proposals --all'), ('proposals list', 'proposals')])
def test_list_is_a_word_every_family_takes(line, same):
    assert cli.build_parser().parse_args(line.split()) == cli.build_parser().parse_args(same.split())


# ── ratios ───────────────────────────────────────────────────────────────────

def test_a_small_ratio_keeps_its_figures_and_a_program_gets_numbers(monkeypatch, capsys):
    """A return on assets of 0.34% read 0.00, and `--json` answered "187.74B"."""
    import pandas as pd
    row = pd.DataFrame([{'symbol': 'F', 'return_on_assets_ttm': 0.0034, 'enterprise_value': 187_740_000_000, 'peg_ratio': None}])
    mmr = SimpleNamespace(ratios=lambda symbol, source: row)
    asked = cli.build_parser().parse_args(['financials', 'ratios', 'F', '--source', 'twelvedata'])
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_financials(mmr, asked)
    out = capsys.readouterr()
    assert '0.0034' in out.out + out.err and '187.74B' in out.out + out.err
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_financials(mmr, asked)
    data = json.loads(capsys.readouterr().out)['data']
    assert data == {'Return On Assets Ttm': 0.0034, 'Enterprise Value': 187_740_000_000, 'Peg Ratio': None}


def test_a_cell_of_a_table_is_a_number_in_a_document():
    import numpy as np
    cells = {'whole': np.int64(49995082674), 'single': np.float32(0.5), 'no': np.bool_(False), 'none': np.float32('nan'),
             'nested': [{'n': np.uint8(7)}]}
    assert json.loads(cli._json_dumps(cells)) == {'whole': 49995082674, 'single': 0.5, 'no': False, 'none': None, 'nested': [{'n': 7}]}
