"""A sleeve name, a ticker or a source hash that ends in a newline, end to end (BUG-399).

The loader's three patterns ended in ``$`` and were applied with ``match``: in Python ``$`` also matches
just before a trailing newline, so ``"s2p\\n"`` was a valid sleeve name - a sleeve of its own that prints
like s2p. The measured case: sleeve s2p holds its 25 AAPL and 7 MSFT, exactly on target. A targets file
whose ``sleeve`` is ``"s2p\\n"``, given by path, was planned from the journal of the newline-named sleeve
(empty): BUY 25 AAPL and BUY 7 MSFT, proposed into a group named with the newline. The same file with
the plain name plans nothing. The unit-level pins are in tests/test_rebalance_targets.py and
tests/test_lowfreq_live_mutation_kills.py (the files the mutation oracle runs).
"""
from __future__ import annotations

import io
import json

import pytest

from rebalance_fakes import SHA, FakeGateway, held, make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.plan import PositionLimits

PRICES = {'AAPL': 200.0, 'MSFT': 400.0}
TODAY = ['--today', '2026-09-29']


@pytest.fixture(autouse=True)
def _no_operator_directories(monkeypatch, tmp_path):
    monkeypatch.setenv('MMR_TARGETS_DIR', str(tmp_path / 'default-targets-dir'))
    monkeypatch.setenv('TRADER_CONFIG', str(tmp_path / 'no-trader.yaml'))
    monkeypatch.delenv('MMR_REBALANCE_DEBUG', raising=False)


def _run(argv, gateway=None, *, factory=None):
    out = io.StringIO()
    code = main(argv, gateway_factory=factory or (lambda: gateway), limits=PositionLimits(), out=out)
    return code, out.getvalue()


def _never():
    raise AssertionError('this command must not build a gateway')


def _on_target():
    """Sleeve s2p holds 25 AAPL and 7 MSFT - what the file's weights ask for - and the account shows them."""
    return FakeGateway(prices=PRICES, fills=held('s2p', AAPL=25, MSFT=7), positions={'AAPL': 25.0, 'MSFT': 7.0})


def _file(tmp_path, **over):
    path = tmp_path / 'given' / 'targets.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(make_doc(**over)), encoding='utf-8')
    return path


FIELDS = [
    ({'sleeve': 's2p\n'}, "sleeve 's2p\\n' must match"),
    ({'weights': {'AAPL\n': 0.5, 'MSFT': 0.3}}, "weights key 'AAPL\\n' is not a US common-stock symbol"),
    ({'strategy': {**make_doc()['strategy'], 'source_sha256': SHA + '\n'}},
     f"strategy: source_sha256 must be 64 lowercase hex chars, got '{SHA}\\n'"),
]


@pytest.mark.parametrize('over, complaint', FIELDS, ids=['the sleeve', 'a ticker', 'the source hash'])
@pytest.mark.parametrize('argv', [['plan'], ['propose'], ['plan', '--json'], ['propose', '--json'], ['plan', '--offline']])
def test_plan_and_propose_refuse_such_a_file_given_by_path_and_build_no_gateway(tmp_path, capsys, argv, over, complaint):
    path = _file(tmp_path, **over)
    code, out = _run([*argv, str(path), *TODAY], factory=_never)
    assert (code, out) == (2, '')
    err = capsys.readouterr().err
    assert err.startswith(f'targets refused: {path}: ') and complaint in err


@pytest.mark.parametrize('over, complaint', FIELDS, ids=['the sleeve', 'a ticker', 'the source hash'])
def test_status_refuses_such_a_file_and_writes_nothing(tmp_path, capsys, over, complaint):
    path, gateway = _file(tmp_path, **over), _on_target()
    code, out = _run(['status', 's2p', '--targets-file', str(path)], gateway)
    assert (code, out) == (2, '')
    err = capsys.readouterr().err
    assert err.startswith(f'targets refused: {path}: ') and complaint in err
    assert gateway.method_names.isdisjoint({'propose', 'record_fills', 'ensure_group'})


def test_the_same_file_with_the_plain_name_plans_as_before(tmp_path, capsys):
    """The control, and the measured case's other half: on target, nothing to do."""
    path, gateway = _file(tmp_path), _on_target()
    code, out = _run(['plan', str(path), *TODAY, '--json'], gateway)
    plan = json.loads(out)
    assert code == 0 and (plan['sleeve'], plan['group']) == ('s2p', 'sleeve_s2p')
    assert plan['holdings_before'] == {'AAPL': 25, 'MSFT': 7} and plan['orders'] == []
    code, out = _run(['propose', str(path), *TODAY], gateway)
    assert (code, out) == (1, '') and gateway.propose_calls == []
    assert capsys.readouterr().err == 'refused (NOTHING_TO_DO): the plan has no orders; nothing proposed\n'


@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_sleeve_named_with_a_trailing_newline_is_refused_on_the_command_line(tmp_path, capsys, command):
    write_targets(tmp_path / 'targets', sleeve_dir=True)
    code, out = _run([command, '--sleeve', 's2p\n', '--targets-dir', str(tmp_path / 'targets'), *TODAY], factory=_never)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err.startswith("targets refused: sleeve 's2p\\n' must match ")


def test_status_of_a_sleeve_named_with_a_trailing_newline_is_refused(tmp_path, capsys):
    write_targets(tmp_path / 'targets', sleeve_dir=True)
    gateway = _on_target()
    code, out = _run(['status', 's2p\n', '--targets-dir', str(tmp_path / 'targets')], gateway)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err.startswith("targets refused: sleeve 's2p\\n' must match ")
    assert gateway.method_names.isdisjoint({'propose', 'record_fills', 'ensure_group'})
