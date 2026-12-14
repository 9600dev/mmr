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
import dataclasses
import json
import logging
import os
import sys

from unittest.mock import Mock

import pytest

import trader.container as container_module
import trader.data_service as data_service
import trader.strategy_service as strategy_service
import trader.trader_service as trader_service
from test_gateway_recovery_cli import _checks
from test_service_entrypoints import Generations
from trader import mmr_cli
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits, gate_status
from trader_connect_harness import MAX_DAILY_LOSS, MAX_OPEN_ORDERS, OTHER_PAPER_ACCOUNT, Stage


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


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. A limit changed on the running service (BUG-197)
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _started(stage):
    """A service started on the stage's own trader.yaml: 3 open orders and a daily loss of 250
    from the file, the code default for every other limit."""
    trader = stage.build()
    trader.connect()
    return trader


class TestALimitChangedOnTheRunningService:
    def test_the_running_limits_are_the_files_until_one_is_changed(self, stage):
        trader = _started(stage)
        assert 'risk_limits_changed' not in trader.status()
        assert trader.risk_gate.limits_changed_while_running() == {}
        assert trader.risk_gate.configured_limits == dataclasses.asdict(trader.risk_gate.limits)

    def test_a_change_is_stated_at_once_with_the_files_value_and_the_running_value(self, stage):
        """One call set the position cap from 10% to 100% and the open-order limit from 3 to
        40, and the only record was one WARNING line: status said nothing. (Asked for twice
        inside the status cache's second: the answer after the change is not the one before.)"""
        trader = _started(stage)
        assert 'risk_limits_changed' not in trader.status()
        reply = TraderServiceApi(trader).set_risk_limits(max_open_orders=40, max_position_size_pct=1.0)
        assert (reply['max_open_orders'], reply['max_position_size_pct']) == (40, 1.0)      # applied, as before
        assert trader.status()['risk_limits_changed'] == {
            'max_open_orders': {'configured': MAX_OPEN_ORDERS, 'running': 40},
            'max_position_size_pct': {'configured': 0.10, 'running': 1.0}}

    def test_a_second_change_is_still_held_against_the_files_value(self, stage):
        trader = _started(stage)
        api = TraderServiceApi(trader)
        api.set_risk_limits(max_open_orders=40)
        assert trader.status()['risk_limits_changed']['max_open_orders']['running'] == 40
        api.set_risk_limits(max_open_orders=41)
        assert trader.status()['risk_limits_changed'] == {
            'max_open_orders': {'configured': MAX_OPEN_ORDERS, 'running': 41}}

    def test_it_is_stated_for_as_long_as_the_running_limit_is_not_the_files(self, stage):
        trader = _started(stage)
        api = TraderServiceApi(trader)
        api.set_risk_limits(max_open_orders=40, max_daily_loss=9_000.0)
        api.set_risk_limits(max_open_orders=MAX_OPEN_ORDERS)                    # put back
        assert sorted(trader.status()['risk_limits_changed']) == ['max_daily_loss']
        api.set_risk_limits(max_daily_loss=MAX_DAILY_LOSS)
        assert 'risk_limits_changed' not in trader.status()

    def test_a_limit_set_to_the_value_it_has_is_no_change(self, stage):
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=MAX_OPEN_ORDERS)
        assert 'risk_limits_changed' not in trader.status()

    def test_a_change_that_is_refused_whole_states_nothing(self, stage):
        trader = _started(stage)
        with pytest.raises(ValueError):
            TraderServiceApi(trader).set_risk_limits(max_open_orders=40, max_leverage=float('nan'))
        assert trader.risk_gate.limits.max_open_orders == MAX_OPEN_ORDERS
        assert 'risk_limits_changed' not in trader.status()

    def test_a_service_started_again_on_the_file_states_none(self, stage, tmp_path_factory, monkeypatch):
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=40)
        assert 'risk_limits_changed' in trader.status()
        stage.close()
        again = Stage(tmp_path_factory.mktemp('again'), monkeypatch)
        try:
            restarted = _started(again)
            assert restarted.risk_gate.limits.max_open_orders == MAX_OPEN_ORDERS       # the file's again
            assert 'risk_limits_changed' not in restarted.status()
        finally:
            again.close()

    def test_the_gate_judges_with_the_changed_limit_exactly_as_before(self, stage):
        """The report reads the limits; it is not a second copy of them that the gate could
        judge with."""
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=40)
        assert trader.risk_gate.limits.max_open_orders == 40
        assert trader.risk_gate.configured_limits['max_open_orders'] == MAX_OPEN_ORDERS

    def test_a_stand_in_gate_states_nothing_and_breaks_nothing(self):
        assert gate_status(None) == {} and gate_status(Mock()) == {}
        gate = RiskGate(Mock(), Mock())                     # limits that are not the dataclass
        assert gate.configured_limits is None and gate_status(gate) == {}

    def test_mmr_status_prints_the_change(self, stage, monkeypatch, capsys):
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=40)
        stated = trader.status()
        out = _mmr_status(monkeypatch, capsys, stated)
        assert 'Risk limits:' in out and '1 limit(s) changed on the running service' in out
        assert f'max_open_orders is 40, the configuration gave {MAX_OPEN_ORDERS}' in out
        assert 'until trader_service restarts' in out

    def test_mmr_status_json_carries_the_change(self, stage, monkeypatch, capsys):
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=40)
        stated = trader.status()
        assert _mmr_status_json(monkeypatch, capsys, stated)['risk_limits_changed'] == stated['risk_limits_changed']

    def test_mmr_status_prints_nothing_while_the_limits_are_the_files(self, stage, monkeypatch, capsys):
        out = _mmr_status(monkeypatch, capsys, _started(stage).status())
        assert 'Risk limits:' not in out

    @pytest.mark.xfail(strict=True, reason=(
        'handed back by fix unit C97 (BUG-197, go-ahead part of decision 139): the change is not written to the '
        'audit trail. The trail is the event store, whose vocabulary is the EventType enum, and '
        'tests/test_ledger_row_selection.py::test_the_list_of_what_is_not_a_fill_is_the_one_written_down and '
        'tests/test_proposal_outcome_bounds.py pin the eight kinds of event the journal can hold today by value: '
        'a ninth kind revises both, and the brief names neither'))
    def test_a_change_is_written_to_the_audit_trail_with_the_old_and_the_new_value(self, stage):
        trader = _started(stage)
        TraderServiceApi(trader).set_risk_limits(max_open_orders=40)
        stage.settle(lambda: False, timeout=0.2)
        records = [event for event in trader.event_store.query_all(limit=50)
                   if 'max_open_orders' in json.dumps(event.metadata, default=str)]
        assert len(records) == 1
        said = json.dumps(records[0].metadata, default=str)
        assert str(MAX_OPEN_ORDERS) in said and '40' in said


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. The policy files in force (BUG-198)
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _policy_lines(caplog) -> list:
    return [record for record in caplog.records if 'policy files in force' in record.getMessage()]


def _in_one_piece(text: str) -> str:
    """Printed text with the console's wrapping taken out: a long path is broken anywhere."""
    return text.replace(' ', '')


class TestThePolicyFilesInForce:
    def test_the_three_are_stated_in_full_and_in_one_directory_for_the_standard_start(self, stage):
        files = _started(stage).status()['policy_files']
        assert files == {
            'trader_config': str(stage.config_path),
            'trading_filter': str(stage.config_dir / 'trading_filters.yaml'),
            'position_sizing': str(stage.config_dir / 'position_sizing.yaml'),
            'one_directory': True}
        assert all(os.path.isabs(files[name]) for name in container_module.POLICY_FILES)

    def test_the_filter_stated_is_the_file_the_attached_filter_reads(self, stage):
        trader = _started(stage)
        assert trader.status()['policy_files']['trading_filter'] == str(trader.risk_gate.trading_filter._path)

    def test_a_service_started_on_another_trader_yaml_says_where_its_filter_and_sizing_come_from(self, stage,
                                                                                                 caplog):
        """`trader_service --config /elsewhere/trader.yaml`: the account and the limits are that
        file's, the deny list and the sizing rules are the configuration directory's - and
        nothing said so, at start or afterwards."""
        stage.write_config(stores='default')                                    # the file at the default path
        elsewhere = stage.tmp_path / 'paper2'
        elsewhere.mkdir()
        chosen = stage.write_config(path=elsewhere / 'trader.yaml', paper=OTHER_PAPER_ACCOUNT, stores='chosen')
        (elsewhere / 'trading_filters.yaml').write_text('denylist: [AMD]\n')      # beside it: NOT in force
        stage.gateway.managed = (OTHER_PAPER_ACCOUNT,)
        stated = {}

        async def read_the_status():
            stated.update(stage.trader.status())
            stated['amd'] = stage.trader.risk_gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange='NASDAQ')

        with caplog.at_level(logging.INFO):
            ended = stage.serve(trader_service, read_the_status, simulation=False, debug=False, config=chosen)
        assert ended.code == 0
        files = stated['policy_files']
        assert files == {
            'trader_config': chosen,
            'trading_filter': str(stage.config_dir / 'trading_filters.yaml'),
            'position_sizing': str(stage.config_dir / 'position_sizing.yaml'),
            'one_directory': False}
        assert stated['amd'].approved is True                # the list beside the named file is not asked
        said, warned = _policy_lines(caplog)
        assert said.levelno == logging.INFO and said.getMessage().startswith('trader_service: policy files in force')
        assert all(files[name] in said.getMessage() for name in container_module.POLICY_FILES)
        assert warned.levelno == logging.WARNING
        assert 'are not in one directory' in warned.getMessage() and 'NOT in force' in warned.getMessage()
        assert str(elsewhere) in warned.getMessage() and str(stage.config_dir) in warned.getMessage()

    def test_the_standard_start_logs_the_three_and_no_warning(self, stage, caplog):
        with caplog.at_level(logging.INFO):
            ended = stage.serve(trader_service, None, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 0
        said, = _policy_lines(caplog)
        assert said.levelno == logging.INFO
        for path in (stage.config_path, stage.config_dir / 'trading_filters.yaml',
                     stage.config_dir / 'position_sizing.yaml'):
            assert str(path) in said.getMessage()

    def test_strategy_service_logs_them_at_start(self, stage, caplog):
        """At DEBUG (its own log file holds DEBUG): tests/test_service_entrypoints.py reads this
        service's INFO lines by the word 'restart', and a path can hold any word."""
        Generations(stage, 'park')
        with caplog.at_level(logging.DEBUG):
            ended = stage.serve(strategy_service, None, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 0 and stage.killed == []
        said, = _policy_lines(caplog)
        assert said.levelno == logging.DEBUG and said.name == 'strategy_service'
        assert said.getMessage().startswith('strategy_service: policy files in force')
        for path in (stage.config_path, stage.config_dir / 'trading_filters.yaml',
                     stage.config_dir / 'position_sizing.yaml'):
            assert str(path) in said.getMessage()

    def test_strategy_service_warns_when_they_are_apart(self, stage, caplog):
        Generations(stage, 'park')
        chosen = stage.write_config(path=stage.tmp_path / 'apart.yaml')
        with caplog.at_level(logging.INFO):
            ended = stage.serve(strategy_service, None, simulation=False, debug=False, config=chosen)
        assert ended.code == 0 and stage.killed == []
        warned, = _policy_lines(caplog)
        assert warned.levelno == logging.WARNING and 'are not in one directory' in warned.getMessage()

    def test_data_service_logs_them_at_start(self, stage, monkeypatch, caplog):
        chosen = stage.write_config(path=stage.tmp_path / 'data.yaml')
        started = []
        service = Mock()
        service.start_server.side_effect = lambda: started.append(len(_policy_lines(caplog)))
        monkeypatch.setattr(data_service, 'prune_old_logs', lambda **_: None)
        monkeypatch.setattr(container_module.Container, 'resolve', lambda container, wanted, **_: service)
        monkeypatch.setattr(sys, 'argv', ['data-service', '--config', chosen])
        with caplog.at_level(logging.INFO):
            data_service.main()
        assert started == [2]                              # said (and warned) before the server starts
        said, warned = _policy_lines(caplog)
        assert said.getMessage().startswith('data_service: policy files in force') and chosen in said.getMessage()
        assert warned.levelno == logging.WARNING

    def test_a_start_line_that_cannot_be_made_never_ends_a_start(self, monkeypatch):
        def broken(trader_config):
            raise PermissionError('the configuration directory could not be made')

        monkeypatch.setattr(container_module, 'policy_files', broken)
        log = Mock()
        container_module.say_policy_files('trader_service', '/somewhere/trader.yaml', log)
        log.log.assert_not_called()
        (message, *arguments), _ = log.warning.call_args
        assert 'could not be listed' in message % tuple(arguments)

    @pytest.mark.parametrize('files, directories', [
        ({'trader_config': '/a/trader.yaml', 'trading_filter': '/a/trading_filters.yaml',
          'position_sizing': '/a/position_sizing.yaml'}, ('/a',)),
        ({'trader_config': '/b/trader.yaml', 'trading_filter': '/a/trading_filters.yaml',
          'position_sizing': '/a/position_sizing.yaml'}, ('/b', '/a')),
        ({'trader_config': '', 'trading_filter': '/a/trading_filters.yaml',
          'position_sizing': '/c/position_sizing.yaml'}, ('/a', '/c')),
        ({}, ()),
    ])
    def test_the_directories_are_the_distinct_ones_in_order(self, files, directories):
        assert container_module.policy_directories(files) == directories

    def test_mmr_status_prints_the_three_and_warns_only_when_they_are_apart(self, stage, monkeypatch, capsys):
        stated = _started(stage).status()
        out = _mmr_status(monkeypatch, capsys, stated)
        assert 'Policy files in force:' in out and 'Policy files: they are not in one directory' not in out
        for name in container_module.POLICY_FILES:
            assert _in_one_piece(stated['policy_files'][name]) in _in_one_piece(out)
        apart = dict(stated, policy_files=dict(stated['policy_files'], trader_config='/srv/paper2/trader.yaml',
                                               one_directory=False))
        out = _mmr_status(monkeypatch, capsys, apart)
        assert 'Policy files: they are not in one directory' in out and 'NOT in force' in out
        assert _in_one_piece('trader configuration /srv/paper2/trader.yaml') in _in_one_piece(out)

    def test_mmr_status_json_carries_the_block(self, stage, monkeypatch, capsys):
        stated = _started(stage).status()
        assert _mmr_status_json(monkeypatch, capsys, stated)['policy_files'] == stated['policy_files']

    def test_mmr_status_prints_no_such_line_for_a_service_that_states_none(self, monkeypatch, capsys):
        assert 'Policy files' not in _mmr_status(monkeypatch, capsys, dict(HEALTHY))
