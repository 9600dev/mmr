"""What a tour of the REPL on a fresh install found on 2026-12-22, command by command.

A mistyped command printed the whole command list twice; a long table in the container began
with a bare ``--More--(END)`` and waited for a key; ``mmr logs`` listed every record once per
file it is written to; ``scan --num 5`` answered with 2 rows; a price of 0.0034 read 0.00;
``history list`` and ``data summary`` gave the same bars two different times; and the
documented ``ideas --location ... --detail`` was refused. None of it touches an order.
"""
import asyncio
import io
import json
import logging
from types import SimpleNamespace

import pandas as pd
import pytest
from rich.console import Console

from trader import mmr_cli as cli
from trader.common.logging_helper import TRACE
from trader.sdk import MMR
from trader.tools import chain
from trader.trading.trading_runtime import Trader


@pytest.fixture
def screen(monkeypatch):
    out = io.StringIO()
    monkeypatch.setattr(cli, 'console', Console(file=out, width=200, no_color=True))
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0, raising=False)
    return out


# ── a command line that is not understood ────────────────────────────────────

def _refusal(argv, capsys):
    with pytest.raises(SystemExit) as stopped:
        cli.build_parser().parse_args(argv)
    assert stopped.value.code == 2
    return capsys.readouterr().err


@pytest.mark.parametrize('argv, meant', [
    (['portfolo'], '`portfolio`'), (['PORTFOLIO'], 'did you mean `portfolio`? `help` lists them'),
    (['strategies', 'relaod'], '`reload`')])
def test_a_mistyped_command_is_one_line_that_says_what_was_meant(argv, meant, capsys):
    said = _refusal(argv, capsys)
    assert len(said.strip().splitlines()) == 1 and len(said) < 250, said
    assert f"invalid choice: '{argv[-1]}'" in said and meant in said


def test_a_word_near_nothing_names_the_list_and_guesses_nothing(capsys):
    said = _refusal(['zzzzzz'], capsys)
    assert 'did you mean' not in said and '`help` lists them' in said


def test_a_short_list_and_every_other_refusal_are_said_as_before(capsys):
    assert 'choose from' in _refusal(['propose', 'F', 'HOLD', '--market'], capsys)
    said = _refusal(['snapshot'], capsys)
    assert 'usage: mmr snapshot' in said and 'required: symbol' in said


def test_the_usage_line_does_not_write_every_command_out():
    assert cli.build_parser().format_usage().strip() == 'usage: mmr [-h] [--json] [--debug] COMMAND ...'


@pytest.mark.parametrize('topic, shown', [
    ([], 'usage: mmr [-h]'), (['propose'], 'usage: mmr propose'), (['strategies', 'deploy'], 'usage: mmr strategies deploy')])
def test_help_takes_a_command(topic, shown, capsys):
    assert cli.dispatch(None, cli.build_parser().parse_args(['help', *topic])) is True
    assert shown in capsys.readouterr().out


# ── tables ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('value, text', [
    (0.0034, '0.0034'), (-0.0011, '-0.0011'), (1e-8, '0.00000001'), (0.0465, '0.0465'), (0.05, '0.05'), (0.0, '0.00'),
    (0.11, '0.11'), (0.159, '0.16'), (31.9, '31.90'), (-1234.5, '-1,234.50')])
def test_a_small_number_is_not_shown_as_nothing(value, text):
    assert cli._decimal_text(value) == text


@pytest.mark.parametrize('value, text', [
    (1.07052, '1.07052'), (1.070425, '1.070425'), (1.07, '1.07'), (161.9345, '161.9345'), (12.74, '12.74'), (12.7399998, '12.74'), (5.0, '5.00'), (100_234.5, '100,234.50'),
    (0.0034, '0.0034'), (0.05241, '0.05241'), (0.1 + 0.2 - 0.25, '0.05'), (0.00000012, '0.00000012'), (0.0, '0.00'), (-37.63, '-37.63')])
def test_a_price_in_a_table_has_the_decimals_that_it_has(monkeypatch, capsys, value, text):
    """`recent EURUSD` said 1.07 for every price of every minute (2026-12-24)."""
    monkeypatch.setattr(cli, '_json_mode', False)
    cli.print_df(pd.DataFrame({'time': ['12:58:00'], 'close': [value], 'spread': [1.23456]}))
    out = capsys.readouterr().out
    assert f' {text} ' in out and ' 1.23 ' in out


@pytest.mark.parametrize('value, text', [(0.0676, '0.0676'), (1e-07, '0.0000001'), (4.1555, '4.16'), (0.0, '0'), (84.0, '84'), (-1.0, '-1'), (1603.8, '1,604'), (23_516_640.0, '23,516,640')])
def test_a_part_of_a_coin_is_a_volume_in_a_table(monkeypatch, capsys, value, text):
    """`recent BTC` said 0 for every minute (2026-12-24)."""
    monkeypatch.setattr(cli, '_json_mode', False)
    cli.print_df(pd.DataFrame({'time': ['16:58:00'], 'volume': [value]}))
    assert f' {text} ' in capsys.readouterr().out


def test_a_value_nobody_stated_is_a_dash(screen):
    cli.print_df(pd.DataFrame({'a': [None, 'x'], 'b': [float('nan'), 1.0]}))
    cli.print_dict({'bid': float('nan')})
    assert 'None' not in screen.getvalue() and 'nan' not in screen.getvalue()


def test_examples_stand_on_their_own_lines(capsys):
    cli.dispatch(None, cli.build_parser().parse_args(['help', 'universe', 'add']))
    assert [line for line in capsys.readouterr().out.splitlines() if line.strip().startswith('universe add hk_watch')]


def test_a_long_table_never_goes_through_more(screen, monkeypatch, capsys):
    import subprocess
    monkeypatch.setattr('shutil.which', lambda name: None)
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: pytest.fail(f'a pager was started: {a}'))
    monkeypatch.setattr('pydoc.pager', lambda text: pytest.fail('pydoc looked for a pager'))
    monkeypatch.setattr('pydoc.getpager', lambda: pytest.fail('pydoc looked for a pager'))
    cli.print_df(pd.DataFrame({'n': range(500)}), title='Long')
    assert '499' in capsys.readouterr().out + screen.getvalue()


def test_less_is_asked_to_leave_when_the_text_fits(monkeypatch):
    import subprocess
    started = []
    monkeypatch.setattr('shutil.which', lambda name: f'/usr/bin/{name}')
    monkeypatch.setattr(cli.sys, 'stdin', SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(cli.sys, 'stdout', SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(subprocess, 'run', lambda argv, input: started.append((argv, input)))
    cli._LessPager().show('text é')
    assert started == [(['/usr/bin/less', '-FRX'], 'text é'.encode())]


SNAPSHOT = {'currency': 'CAD', 'total_value': 10.0, 'exposure_pct': 0.125, 'warnings': ['X is not valued'],
            'movers': [{'symbol': 'AAA', 'change_pct': -0.05, 'daily_pnl': -10.0, 'value': 190.0, 'currency': 'USD'},
                       {'symbol': 'NEW', 'change_pct': None, 'daily_pnl': None, 'value': None, 'currency': 'USD'}]}


def test_the_snapshot_is_a_table_for_people_and_the_same_document_for_programs(screen, monkeypatch, capsys):
    cli._print_portfolio_snapshot(SNAPSHOT)
    said = screen.getvalue()
    assert '-5.00%' in said and '12.50%' in said and "{'symbol'" not in said and 'X is not valued' in said
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_portfolio_snapshot(SNAPSHOT)
    assert json.loads(capsys.readouterr().out) == {'data': SNAPSHOT, 'title': 'Portfolio Snapshot'}


def test_the_diff_has_a_table_for_each_kind_of_change(screen, monkeypatch, capsys):
    diff = {'changed': [], 'new': [{'symbol': 'BBB', 'value': 100.0}], 'removed': [], 'unchanged_count': 3,
            'prev_timestamp': None, 'timestamp': 'now'}
    cli._print_portfolio_diff(diff)
    said = screen.getvalue()
    assert 'BBB' in said and "{'symbol'" not in said and 'every position is new' in said
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_portfolio_diff(diff)
    assert json.loads(capsys.readouterr().out)['data'] == diff


def test_both_inventories_show_new_york_time():
    utc = pd.Timestamp('2026-12-23 00:17:00', tz='UTC')
    assert cli._summary_time(utc) == cli._summary_time(utc.tz_convert('Australia/Sydney')) == '2026-12-22 19:17:00'
    assert cli._summary_time(pd.NaT) == ''


def test_a_statement_names_its_periods(screen):
    cli._print_financial_df(pd.DataFrame([{'fiscal_date': '2026-09-30', 'quarter': 4.0, 'year': 2026.0, 'sales': 5e9}]))
    said = screen.getvalue()
    assert 'Q4 2026' in said and '2,026' not in said and '4.00' not in said and '5.00B' in said


def test_a_quote_time_is_readable_and_the_document_keeps_the_number(screen, monkeypatch):
    quote = {'last': 1.07, 'timestamp': 1797987060}
    assert cli._with_a_readable_time(quote)['timestamp'] == '2026-12-23 00:51:00 UTC'
    monkeypatch.setattr(cli, '_json_mode', True)
    assert cli._with_a_readable_time(quote) is quote


# ── logs ─────────────────────────────────────────────────────────────────────

def test_a_record_in_three_files_is_listed_once_and_one_logged_twice_twice(screen, tmp_path, monkeypatch):
    logs = tmp_path / '.local/share/mmr/logs'
    logs.mkdir(parents=True)
    monkeypatch.setenv('HOME', str(tmp_path))
    once = '2026-12-22 17:47:54,101::trading_runtime::WARNING::said once\n'
    twice = '2026-12-22 17:47:55,200::trading_runtime::WARNING::said twice\n' * 2
    later = '2026-12-22 17:47:54,900::trading_runtime::WARNING::said once\n'        # the same second, another record
    for name in ('trader_service_a.log', 'trader_a.log', 'debug.log'):
        (logs / name).write_text(once + twice + later)
    cli._handle_logs(cli.build_parser().parse_args(['logs']))
    said = screen.getvalue()
    assert (said.count('said once'), said.count('said twice')) == (2, 2)


def _asks(trader, symbol):
    return asyncio.run(trader.resolve_symbol(symbol))


def test_a_missing_symbol_is_a_warning_once_until_it_has_been_there(caplog, monkeypatch):
    held, clock = set(), [1000.0]
    trader = object.__new__(Trader)
    trader.universe_accessor = SimpleNamespace(resolve_symbol=lambda symbol, **_: ['row'] if symbol in held else [])
    monkeypatch.setattr('trader.trading.trading_runtime.time', SimpleNamespace(monotonic=lambda: clock[0]))
    caplog.set_level(TRACE, logger='trading_runtime')
    caplog.set_level(TRACE)
    warnings = lambda: [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]      # noqa: E731
    for _ in range(5):
        assert _asks(trader, 5) == []
    assert warnings() == ['conId 5 not found in local universe DB']
    assert _asks(trader, '5') == [] and len(warnings()) == 2         # the ticker "5" is another question
    held.add(5)
    assert _asks(trader, 5) == ['row']
    held.clear()
    assert _asks(trader, 5) == [] and len(warnings()) == 3           # it was there, and is gone
    clock[0] += 3601
    assert _asks(trader, 5) == [] and len(warnings()) == 4


# ── the scan, the ideas and the options ──────────────────────────────────────

def _scan_sdk(monkeypatch, rows):
    asked = {}

    class Rpc:
        def scanner_data(self, **kwargs):
            asked.update(kwargs)
            return rows[:kwargs['num_rows']]

        def get_snapshots_batch(self, contracts, delayed):
            asked['priced'] = [c.symbol for c in contracts]
            return []

    monkeypatch.setattr(MMR, '_rpc', property(lambda self: SimpleNamespace(rpc=lambda **_: Rpc())))
    return object.__new__(MMR), asked


def _row(rank, kind='COMMON'):
    return {'rank': rank, 'symbol': f'S{rank}', 'conId': rank + 1, 'stockType': kind, 'secType': 'STK',
            'exchange': 'NASDAQ', 'currency': 'USD'}


@pytest.fixture
def no_filter(monkeypatch):
    monkeypatch.setattr('trader.trading.trading_filter.TradingFilter.load',
                        classmethod(lambda cls: SimpleNamespace(is_empty=lambda: True)))


def test_a_scan_answers_with_the_number_asked_for(no_filter, monkeypatch):
    mmr, asked = _scan_sdk(monkeypatch, [_row(0, 'RIGHT'), _row(1), _row(2, 'RIGHT'), _row(3), _row(4), _row(5), _row(6, 'UNIT')])
    found = mmr.scan(num_rows=3)
    assert list(found['symbol']) == asked['priced'] == ['S1', 'S3', 'S4']           # only these were priced
    assert [e['symbol'] for e in found.attrs['excluded']] == ['S0', 'S2']           # S6 stands below them


@pytest.mark.parametrize('wanted, include_all, asked_for', [(5, False, 15), (45, False, 50), (60, False, 60), (5, True, 5)])
def test_a_scan_asks_for_no_more_than_ib_gives(no_filter, monkeypatch, wanted, include_all, asked_for):
    mmr, asked = _scan_sdk(monkeypatch, [_row(1)])
    mmr.scan(num_rows=wanted, include_all=include_all)
    assert asked['num_rows'] == asked_for


@pytest.mark.parametrize('argv, fundamentals', [
    (['--detail', '--location', 'STK.AU.ASX'], False), (['--detail'], True),
    (['--fundamentals', '--location', 'STK.AU.ASX'], True)])      # by name it is still refused, with the reason
def test_detail_on_the_ib_path_asks_for_no_fundamentals(screen, argv, fundamentals):
    asked = {}
    mmr = SimpleNamespace(scan_ideas=lambda **kwargs: asked.update(kwargs) or pd.DataFrame())
    cli._handle_ideas(mmr, cli.build_parser().parse_args(['ideas', 'momentum', '--tickers', 'BHP', *argv]))
    detail = '--detail' in argv
    assert (asked['fundamentals'], asked['news'], asked['names']) == (fundamentals, detail, detail)


def test_the_expirations_are_read_from_the_calls(monkeypatch):
    asked = {}

    def contracts(**kwargs):
        asked.update(kwargs)
        return [SimpleNamespace(expiration_date=d) for d in ('2027-01-15', '2026-12-24', '2026-12-24', None)]
    monkeypatch.setattr(chain, '_get_massive_client', lambda key: SimpleNamespace(list_options_contracts=contracts))
    assert chain.get_option_dates('AAPL') == ['2026-12-24', '2027-01-15']
    assert asked['contract_type'] == 'call' and asked['expired'] is False


# ── what an error says to do ─────────────────────────────────────────────────

def _dispatched(capsys, error):
    def fails(*args, **kwargs):
        raise error
    cli.dispatch(SimpleNamespace(movers=fails), cli.build_parser().parse_args(['movers', '--source', 'massive']))
    return ' '.join(capsys.readouterr().out.split())


def test_a_plan_without_the_data_is_said_in_words(capsys):
    BadResponse = type('BadResponse', (Exception,), {})
    said = _dispatched(capsys, BadResponse('{"status":"NOT_AUTHORIZED","request_id":"abc"}'))
    assert 'your plan does not include this data (NOT_AUTHORIZED)' in said and 'request_id' not in said


def test_a_ticker_with_several_listings_says_how_to_settle_it(capsys):
    said = _dispatched(capsys, ValueError("'AAPL' is more than one listing - ..."))
    assert '`universe add NAME TICKER --currency USD`' in said
