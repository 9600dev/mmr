"""How the CLI answers a request that cannot be met: found on the paper stack
on 2026-12-22, when each of these read as a success or said nothing.
"""

import json
import os
import subprocess
import sys

import pandas as pd
import pytest

import trader.mmr_cli as cli
from trader.trading.proposal import ProposalStatus


def _main(monkeypatch, capsys, *argv):
    monkeypatch.setattr(sys, 'argv', ['mmr', *argv])
    with pytest.raises(SystemExit) as ended:
        cli.main()
    return ended.value.code, capsys.readouterr().out


@pytest.mark.parametrize('argv, said', [
    (['buy', 'F', '--bogus'], 'unrecognized arguments: --bogus'),
    (['nosuchcommand'], 'invalid choice'),
    (['propose', 'F', 'BUY', '--market', '--quantity', 'x'], "invalid float value: 'x'"),
    (['proposals', '--status', 'BOGUS'], "invalid choice: 'BOGUS'"),
])
def test_a_refused_command_line_is_a_document_under_json(monkeypatch, capsys, argv, said):
    code, out = _main(monkeypatch, capsys, '--json', *argv)
    document = json.loads(out)
    assert code == 2 and document['success'] is False and said in document['message']


def test_without_json_nothing_is_printed_for_a_program(monkeypatch, capsys):
    code, out = _main(monkeypatch, capsys, 'buy', 'F', '--bogus')
    assert code == 2 and out == ''


@pytest.mark.parametrize('value', ['7', '-0.1', 'nan', '1.01', 'inf'])
def test_a_confidence_is_from_zero_to_one(value):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['propose', 'F', 'BUY', '--market', f'--confidence={value}'])


@pytest.mark.parametrize('value', ['0', '0.7', '1'])
def test_a_confidence_in_range_is_read(value):
    args = cli.build_parser().parse_args(['propose', 'F', 'SELL', '--market', '--confidence', value])
    assert args.confidence == float(value)


@pytest.mark.parametrize('action', ['create', 'set'])
def test_a_budget_is_a_percentage(action):
    parser = cli.build_parser()
    assert parser.parse_args(['group', action, 'x', '--budget', '20']).budget == 20.0
    for value in ('500', '-1', 'nan'):
        with pytest.raises(SystemExit):
            parser.parse_args(['group', action, 'x', f'--budget={value}'])


def test_every_status_a_proposal_can_have_can_be_asked_for():
    for status in ProposalStatus:
        args = cli.build_parser().parse_args(['proposals', '--status', status.value.lower()])
        assert args.status == status.value


def _answer(monkeypatch, capsys, call):
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    call()
    return json.loads(capsys.readouterr().out), cli._exit_code


def test_an_unknown_scan_preset_is_a_failure(monkeypatch, capsys):
    args = cli.build_parser().parse_args(['scan', 'bogus'])
    document, code = _answer(monkeypatch, capsys, lambda: cli._handle_scan(None, args))
    assert document['success'] is False and 'Unknown preset: bogus' in document['message'] and code == 1


class TestSignalsOfAStrategy:
    @pytest.fixture(autouse=True)
    def _store(self, monkeypatch, tmp_path):
        from trader.container import Container
        from trader.data.event_store import EventStore
        monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: type('C', (), {
            'config': lambda self: {'duckdb_path': str(tmp_path / 'x.duckdb')}})()))
        monkeypatch.setattr(EventStore, '__init__', lambda self, path: None)
        monkeypatch.setattr(EventStore, 'query_by_strategy', lambda self, name, limit: [])
        self.yaml = tmp_path / 'strategy_runtime.yaml'
        self.yaml.write_text('strategies:\n- name: orb_pltr\n- name: global\n')
        monkeypatch.setattr(cli, '_strategy_config_path', lambda: self.yaml)

    def _ask(self, monkeypatch, capsys, name):
        args = cli.build_parser().parse_args(['strategies', 'signals', name])
        return _answer(monkeypatch, capsys, lambda: cli._handle_strategy_signals(args))

    def test_that_is_not_configured(self, monkeypatch, capsys):
        document, code = self._ask(monkeypatch, capsys, 'nope')
        assert document['success'] is False and code == 1
        assert "No strategy named 'nope'" in document['message'] and 'orb_pltr, global' in document['message']

    def test_that_has_given_none_yet(self, monkeypatch, capsys):
        document, code = self._ask(monkeypatch, capsys, 'orb_pltr')
        assert document == {'data': [], 'title': 'Signals: orb_pltr'} and code == 0

    def test_when_the_configuration_cannot_be_read(self, monkeypatch, capsys):
        self.yaml.unlink()
        document, code = self._ask(monkeypatch, capsys, 'nope')
        assert document['data'] == [] and code == 0


def test_a_number_is_not_asked_of_the_us_vendor():
    from trader.sdk import MMR
    with pytest.raises(ValueError, match='4391 is not one'):
        MMR.__new__(MMR).snapshot('4391', source='twelvedata')


@pytest.mark.parametrize('given, expected', [(None, '1'), ('6', '6')])
def test_a_command_starts_numpy_with_one_thread(given, expected):
    environ = {k: v for k, v in os.environ.items() if k != 'OPENBLAS_NUM_THREADS'}
    if given:
        environ['OPENBLAS_NUM_THREADS'] = given
    said = subprocess.run(
        [sys.executable, '-c', 'import os, sys; import trader.cli_front as f; '
                               'assert "numpy" not in sys.modules; f.hand_over_if_plain(["help"]); '
                               'print(os.environ["OPENBLAS_NUM_THREADS"])'],
        capture_output=True, text=True, env=environ, timeout=60)
    assert said.stdout.strip() == expected, said.stderr


class TestNews:
    class Vendor:
        def __init__(self, known, articles=()):
            self.known, self.articles = known, list(articles)

        def news(self, **asked):
            return pd.DataFrame(self.articles)

        def news_detail(self, **asked):
            return self.articles

        def is_vendor_ticker(self, ticker):
            return self.known

    @pytest.mark.parametrize('detail', [[], ['--detail']])
    def test_of_a_ticker_that_is_none(self, monkeypatch, capsys, detail):
        args = cli.build_parser().parse_args(['news', 'NOTATICKER', *detail])
        document, code = _answer(monkeypatch, capsys, lambda: cli._handle_news(self.Vendor(False), args))
        assert document == {'success': False, 'message': 'NOTATICKER is not a ticker the news source knows. `mmr news-search "some words"` searches the press for anything'} and code == 1

    @pytest.mark.parametrize('ticker', [['AMLX'], []])
    def test_nobody_wrote_is_an_empty_answer(self, monkeypatch, capsys, ticker):
        args = cli.build_parser().parse_args(['news', *ticker])
        document, code = _answer(monkeypatch, capsys, lambda: cli._handle_news(self.Vendor(True), args))
        assert document['data'] == [] and code == 0

    def test_details_are_data_under_json(self, monkeypatch, capsys):
        article = {'title': 'A [b]', 'tickers': ['AAPL'], 'insights': [{'ticker': 'AAPL', 'sentiment': 'positive'}]}
        args = cli.build_parser().parse_args(['news', 'aapl', '--detail'])
        document, _ = _answer(monkeypatch, capsys, lambda: cli._handle_news(self.Vendor(True, [article]), args))
        assert document == {'data': [article], 'title': 'News: AAPL'}

    @pytest.mark.parametrize('answer, known', [
        (None, True), ('{"status":"NOT_FOUND","message":"Ticker not found."}', False),
        ('{"status":"ERROR","error":"Unknown API Key"}', None)])
    def test_only_not_found_says_that_there_is_no_such_ticker(self, monkeypatch, answer, known):
        from massive.exceptions import BadResponse
        from trader.sdk import MMR

        class Client:
            def get_ticker_details(self, ticker):
                if answer:
                    raise BadResponse(answer)
        monkeypatch.setattr(MMR, '_massive_client', property(lambda self: Client()))
        mmr = MMR.__new__(MMR)
        if known is None:
            with pytest.raises(BadResponse):
                mmr.is_vendor_ticker('X')
        else:
            assert mmr.is_vendor_ticker('X') is known


def _printed(monkeypatch, call):
    import io
    from rich.console import Console
    out = io.StringIO()
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, 'console', Console(file=out, width=200))
    call()
    return out.getvalue()


@pytest.mark.parametrize('currency, said', [('CAD', 'CAD 12,345'), ('USD', '$12,345'), ('', '12,345')])
def test_the_risk_report_names_the_currency_of_its_amounts(monkeypatch, currency, said):
    report = {'top_positions': [{'symbol': 'AAPL', 'pct': 0.1, 'value': 12345.0}], 'currency': currency,
              'group_allocations': [{'name': 'tech', 'pct': 0.1, 'value': 12345.0, 'budget_pct': 0.2, 'over_budget': False}]}
    mmr = type('M', (), {'risk_report': lambda self: report})()
    text = _printed(monkeypatch, lambda: cli._handle_portfolio_risk(mmr, None))
    lines = [line for line in text.splitlines() if '12,345' in line]
    assert len(lines) == 2 and all(f'10.0%  {said}' in line for line in lines)
    assert currency == 'USD' or '$' not in text


@pytest.mark.parametrize('currency, value, said', [
    ('USD', 14.5, ['limit $14.5', '$14.50', 'bid $14.40 / ask $14.60']),
    ('AUD', 57760.0, ['limit AUD 14.5', 'AUD 57,760', 'bid AUD 14.40 / ask AUD 14.60'])])
def test_an_order_is_listed_in_its_own_currency_and_a_small_value_to_the_cent(monkeypatch, currency, value, said):
    row = dict(orderId=7, symbol='X', action='BUY', orderType='LMT', quantity=1, status='Submitted', lmtPrice=14.5,
               orderValue=value, currency=currency, bid=14.4, ask=14.6)
    mmr = type('M', (), {'orders': lambda self: pd.DataFrame([row]), 'check_ib_upstream': lambda self: None})()
    text = _printed(monkeypatch, lambda: cli._dispatch(mmr, cli.build_parser().parse_args(['orders'])))
    assert all(words in text for words in said), text
    assert currency == 'USD' or '$' not in text


@pytest.mark.parametrize('stated, unit', [('USD', '$'), (' usd', '$'), ('AUD', 'AUD '), (None, '$'), (float('nan'), '$'), ('', '$')])
def test_a_price_is_in_dollars_only_when_it_is(stated, unit):
    assert cli._price_unit(stated) == unit


@pytest.mark.parametrize('action, held, quantity, refused', [
    ('BUY', 0, 1.5, True), ('SELL', 0, 0.5, True), ('BUY', 40, 1.5, True), ('BUY', 0, 2.0, False),
    ('SELL', 40, 1.5, False), ('BUY', -40, 1.5, False)])
def test_a_fraction_of_a_share_is_refused_when_it_is_proposed_and_never_for_a_reduction(
        tmp_path, action, held, quantity, refused):
    from test_sdk_net_liquidation_unreadable import Stage, _account_rows, naming_arguments
    stage = Stage(tmp_path, 'STK', held=held)
    stage.desk.get_account_values = lambda: _account_rows('100000')

    def propose():
        return stage.sdk.propose(stage.contract.symbol, action, quantity=quantity, whole_shares=True,
                                 **naming_arguments(stage.contract, 'by symbol'))
    if refused:
        with pytest.raises(ValueError, match='not a whole number of shares.*10243'):
            propose()
    else:
        assert stage.sdk._prop_store.get(propose()[0]).quantity == quantity


@pytest.mark.parametrize('quantity, asked', [('1.5', True), ('2', None)])
def test_the_typed_command_asks_for_whole_shares(monkeypatch, quantity, asked):
    seen = {}

    def propose(self, **given):
        seen.update(given)
        raise ValueError('stop here')
    mmr = type('M', (), {'propose': propose})()
    args = cli.build_parser().parse_args(['propose', 'F', 'BUY', '--market', '--quantity', quantity])
    with pytest.raises(ValueError, match='stop here'):
        cli._handle_propose(mmr, args)
    assert seen.get('whole_shares') is asked


def test_an_installed_strategy_is_not_counted_as_enabled(monkeypatch):
    import web.app as webapp
    rows = [{'name': 'global', 'state': 'INSTALLED'}, {'name': 'a', 'state': 'RUNNING'},
            {'name': 'b', 'state': 'WAITING_HISTORICAL_DATA'}, {'name': 'c', 'state': 'DISABLED'}]
    monkeypatch.setattr(webapp, '_call', lambda read: pd.DataFrame(rows))
    assert [row['name'] for row in webapp.fetch_strategies() if row['enabled']] == ['a', 'b']
