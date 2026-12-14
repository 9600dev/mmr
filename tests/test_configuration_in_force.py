"""`mmr status` and `mmr verify` show the configuration in force (fix unit C97).

Four reports, none of which refuses anything. Each is the part of an owner question that
goes ahead without the answer:

  1. the entries under ``risk_limits:`` that could not be read (BUG-195, decision 138);
  2. a limit changed on the running service (BUG-197, decision 139);
  3. the policy files in force (BUG-198, decision 140);
  4. a gate that judges an opening with no trading-filter object (BUG-428, decision 195).

The service in these tests is started for real on ``tests/trader_connect_harness.py`` (the
real Container, constructor, ``connect()``, limits loader, gate and filter); `mmr status` and
`mmr verify` are run as the CLI runs them, over the status that service states.
"""
import json
import logging

from unittest.mock import Mock

import pytest

from test_gateway_recovery_cli import _checks
from trader import mmr_cli
from trader.trading.risk_gate import RiskLimits
from trader_connect_harness import MAX_DAILY_LOSS, MAX_OPEN_ORDERS, Stage


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    yield stage
    stage.close()


def _mmr_status(monkeypatch, capsys, service_status, argv=('status',)):
    """`mmr status` as the CLI runs it - the parser, the dispatcher, the console - over a
    trader_service that states ``service_status``. Returns what it printed, on one line."""
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)      # dispatch leaves --json behind
    mmr = Mock()
    mmr.status.return_value = {'connected': True, 'account': 'DUM000001', 'positions': 0}
    mmr.link_status.return_value = service_status
    capsys.readouterr()                         # what the service under test logged to the console so far
    assert mmr_cli.dispatch(mmr, mmr_cli.build_parser().parse_args(list(argv))) is True
    return ' '.join(capsys.readouterr().out.split())


def _mmr_status_json(monkeypatch, capsys, service_status) -> dict:
    document = json.loads(_mmr_status(monkeypatch, capsys, service_status, argv=('--json', 'status')))
    return document.get('data') if isinstance(document.get('data'), dict) else document


def _verify_rows(monkeypatch, tmp_path, service_status) -> dict:
    return {row['check']: row for row in _checks(monkeypatch, tmp_path, service_status)}


HEALTHY = {'ib_connected': True, 'ib_upstream_connected': True}


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The entries under risk_limits that could not be read (BUG-195)
# ═════════════════════════════════════════════════════════════════════════════════════════════

MISTYPED_NAME = "key 'max_position_size_pc' inside risk_limits is no limit"            # a missing "t"
UNUSABLE_VALUE = "key 'max_signals_per_hour' inside risk_limits is not a usable limit"


def _started_on_a_slip(stage):
    """A service started on a trader.yaml with one mistyped limit name and one unusable value
    beside two limits that are read."""
    path = stage.write_config()
    text = stage.config_path.read_text()
    assert 'risk_limits:\n' in text
    stage.config_path.write_text(text.replace(
        'risk_limits:\n', 'risk_limits:\n  max_position_size_pc: 0.05\n  max_signals_per_hour: plenty\n'))
    trader = stage.build(config=path)
    trader.connect()
    return trader


class TestRiskLimitEntriesThatCouldNotBeRead:
    def test_the_limits_in_force_are_the_defaults_for_both_as_before(self, stage):
        limits, defaults = _started_on_a_slip(stage).risk_gate.limits, RiskLimits()
        assert limits.max_position_size_pct == defaults.max_position_size_pct == 0.10      # not the 5% meant
        assert limits.max_signals_per_hour == defaults.max_signals_per_hour
        assert (limits.max_open_orders, limits.max_daily_loss) == (MAX_OPEN_ORDERS, MAX_DAILY_LOSS)   # read

    def test_the_service_states_both(self, stage):
        """(A control: the service's own status has carried them since decision 15 was built.)"""
        assert _started_on_a_slip(stage).status()['config_findings'] == [MISTYPED_NAME, UNUSABLE_VALUE]

    def test_mmr_verify_names_both(self, stage, monkeypatch, tmp_path):
        """(A control, for the same reason: the `configuration` row.)"""
        row = _verify_rows(monkeypatch, tmp_path, _started_on_a_slip(stage).status())['configuration']
        assert row['status'] == 'FAIL' and MISTYPED_NAME in row['detail'] and UNUSABLE_VALUE in row['detail']

    def test_mmr_status_names_both(self, stage, monkeypatch, capsys):
        """It printed neither: the command showed nothing of what the service does not
        understand in its file, and the only other sign was the ERROR in the trader's log."""
        out = _mmr_status(monkeypatch, capsys, _started_on_a_slip(stage).status())
        assert 'Configuration:' in out and '2 finding(s)' in out
        assert MISTYPED_NAME in out and UNUSABLE_VALUE in out
        assert 'cannot open a position (exits are served)' in out

    def test_mmr_status_json_carries_both(self, stage, monkeypatch, capsys):
        document = _mmr_status_json(monkeypatch, capsys, _started_on_a_slip(stage).status())
        assert document['config_findings'] == [MISTYPED_NAME, UNUSABLE_VALUE]

    def test_mmr_status_says_nothing_of_a_file_that_is_understood(self, stage, monkeypatch, capsys):
        trader = stage.build()
        trader.connect()
        stated = trader.status()
        assert 'config_findings' not in stated
        assert 'Configuration:' not in _mmr_status(monkeypatch, capsys, stated)
        assert 'config_findings' not in _mmr_status_json(monkeypatch, capsys, stated)

    @pytest.mark.parametrize('stated', [None, 'degraded', {}, {'config_findings': []},
                                        {'config_findings': 'a sentence, not a list'}])
    def test_an_answer_that_states_none_is_shown_as_none(self, stated):
        assert mmr_cli.configuration_in_force(stated) == {}
        assert mmr_cli.configuration_status_lines(mmr_cli.configuration_in_force(stated)) == []
