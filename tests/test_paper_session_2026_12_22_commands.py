"""How the CLI answers a request that cannot be met: found on the paper stack
on 2026-12-22, when each of these read as a success or said nothing.
"""

import json
import os
import subprocess
import sys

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
