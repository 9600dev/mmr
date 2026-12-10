"""The rebalancer's command line (trader/rebalance/__main__.py).

``plan`` and ``propose`` are what an operator and the nightly upkeep job type, so every flag, default
and branch here decides which file is planned from, as of which day, against which gateway, and what
the caller is told. Until this file the module sat outside the mutation scope and several of its
branches ran in no test of the mutation oracle (the offline path, the --sleeve lookup, the production
gateway factory, a net liquidation that raises, a gateway whose close fails).

Nothing here may look under ~/.local/share/mmr or ~/.config/mmr: the fixture below points every default
directory at a temporary one, so even a wrong implementation reads nothing of the operator's.
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import logging

import duckdb
import pytest

import trader.rebalance.__main__ as cli
from rebalance_fakes import AS_OF, FakeGateway, evidence, executed, filled_order, held, make_doc, write_targets
from trader.rebalance.__main__ import build_parser, load_limits, main
from trader.rebalance.plan import PositionLimits

PRICES = {'AAPL': 200.0, 'MSFT': 400.0, 'TSLA': 250.0}
TODAY = ['--today', '2026-09-29']
SESSION = dt.date(2026, 9, 29)


@pytest.fixture(autouse=True)
def _no_operator_directories(monkeypatch, tmp_path):
    monkeypatch.setenv('MMR_TARGETS_DIR', str(tmp_path / 'default-targets-dir'))
    monkeypatch.setenv('TRADER_CONFIG', str(tmp_path / 'no-trader.yaml'))
    monkeypatch.delenv('MMR_REBALANCE_DEBUG', raising=False)


def run(argv, gateway=None, *, limits=PositionLimits(), factory=None):
    out = io.StringIO()
    code = main(argv, gateway_factory=factory or (lambda: gateway), limits=limits, out=out)
    return code, out.getvalue()


def _never():
    raise AssertionError('this command must not build a gateway')


# ---------------------------------------------------------------------------
# The surface: every command, flag, default and help line
# ---------------------------------------------------------------------------

PLAN_AND_PROPOSE = [
    # (flags, dest, takes a value, default, required, type, help)
    ((), 'targets', True, None, False, None, 'path to an mmr.targets.v1 JSON file (D08); or give --sleeve'),
    (('--sleeve',), 'sleeve', True, None, False, None,
     "use the newest <as_of>.json under the sleeve's targets directory instead of a path"),
    (('--targets-dir',), 'targets_dir', True, None, False, None,
     'with --sleeve: override ~/.local/share/mmr/data/targets'),
    (('--offline',), 'offline', False, False, False, None,
     'dry run without trader_service: an EMPTY sleeve priced at the stored pit_daily_bars closes of '
     'prices_as_of (plan only; propose --offline is refused)'),
    (('--bars-db',), 'bars_db', True, None, False, None,
     'with --offline: DuckDB holding pit_daily_bars (default: history_duckdb_path of LOWFREQ_RESEARCH_CONFIG)'),
    (('--band-pct',), 'band_pct', True, 0.25, False, 'float',
     'no-trade band per name, %% of sleeve capital (default 0.25)'),
    (('--today',), 'today', True, None, False, '_parse_date',
     'override the session date used for the staleness check (tests)'),
    (('--sells-only',), 'sells_only', False, False, False, None,
     'plan only the SELL side (fund the BUYs in a later batch)'),
    (('--json',), 'json', False, False, False, None, 'machine-readable output'),
    (('--config',), 'config', True, '', False, None, 'trader.yaml path (default: ~/.config/mmr/trader.yaml)'),
]
SURFACE = {
    'plan': PLAN_AND_PROPOSE,
    'propose': PLAN_AND_PROPOSE,
    'status': [
        ((), 'sleeve', True, None, True, None, None),
        (('--targets-dir',), 'targets_dir', True, None, False, None, 'override ~/.local/share/mmr/data/targets'),
        (('--targets-file',), 'targets_file', True, None, False, None,
         'compare against this file instead of the latest'),
        (('--json',), 'json', False, False, False, None, None),
        (('--config',), 'config', True, '', False, None, None),
    ],
    'reconcile': [
        (('--sleeve',), 'sleeve', True, None, True, None, None),
        (('--dry-run',), 'dry_run', False, False, False, None, 'match and print, write nothing'),
        (('--json',), 'json', False, False, False, None, None),
        (('--config',), 'config', True, '', False, None, None),
    ],
}
COMMAND_HELP = {
    'plan': 'dry run: print the full order plan, create nothing',
    'propose': 'create one PENDING proposal per planned order',
    'status': 'holdings, market value, open proposals, drift vs latest targets',
    'reconcile': "journal broker executions of the sleeve's EXECUTED proposals into sleeve_fills (D13)",
}


def _commands(parser):
    return next(action for action in parser._actions if isinstance(action, argparse._SubParsersAction))


def test_the_commands_are_plan_propose_status_and_reconcile_and_one_of_them_is_required():
    parser = build_parser()
    assert parser.prog == 'python -m trader.rebalance'
    assert parser.description == ('Target-weights rebalancer: targets file -> order plan -> PENDING proposals. '
                                  'Never approves or trades (D15).')
    commands = _commands(parser)
    assert commands.dest == 'cmd' and commands.required is True
    assert {choice.dest: choice.help for choice in commands._choices_actions} == COMMAND_HELP
    assert list(commands.choices) == ['plan', 'propose', 'status', 'reconcile']
    with pytest.raises(SystemExit) as stopped:
        main([])
    assert stopped.value.code == 2


@pytest.mark.parametrize('command', sorted(SURFACE))
def test_a_command_takes_exactly_these_arguments(command):
    parser = _commands(build_parser()).choices[command]
    assert parser.prog == f'python -m trader.rebalance {command}'
    surface = [(tuple(action.option_strings), action.dest, action.nargs != 0, action.default, action.required,
                getattr(action.type, '__name__', action.type), action.help)
               for action in parser._actions if not isinstance(action, argparse._HelpAction)]
    assert surface == SURFACE[command]


def test_what_each_command_reads_when_given_the_least():
    parser = build_parser()
    least = {'targets': 'f.json', 'sleeve': None, 'targets_dir': None, 'offline': False, 'bars_db': None,
             'band_pct': 0.25, 'today': None, 'sells_only': False, 'json': False, 'config': ''}
    assert vars(parser.parse_args(['plan', 'f.json'])) == {'cmd': 'plan', **least}
    assert vars(parser.parse_args(['propose', 'f.json'])) == {'cmd': 'propose', **least}
    assert vars(parser.parse_args(['status', 's2p'])) == {
        'cmd': 'status', 'sleeve': 's2p', 'targets_dir': None, 'targets_file': None, 'json': False, 'config': ''}
    assert vars(parser.parse_args(['reconcile', '--sleeve', 's2p'])) == {
        'cmd': 'reconcile', 'sleeve': 's2p', 'dry_run': False, 'json': False, 'config': ''}


def test_every_flag_lands_where_the_command_reads_it():
    args = build_parser().parse_args([
        'propose', '--sleeve', 's2p', '--targets-dir', '/t', '--offline', '--bars-db', '/b.duckdb', '--band-pct', '1.5',
        '--today', '2026-09-29', '--sells-only', '--json', '--config', '/c.yaml'])
    assert vars(args) == {'cmd': 'propose', 'targets': None, 'sleeve': 's2p', 'targets_dir': '/t', 'offline': True,
                          'bars_db': '/b.duckdb', 'band_pct': 1.5, 'today': SESSION, 'sells_only': True,
                          'json': True, 'config': '/c.yaml'}
    args = build_parser().parse_args(['status', 's2p', '--targets-dir', '/t', '--targets-file', '/f.json', '--json',
                                      '--config', '/c.yaml'])
    assert vars(args) == {'cmd': 'status', 'sleeve': 's2p', 'targets_dir': '/t', 'targets_file': '/f.json',
                          'json': True, 'config': '/c.yaml'}
    args = build_parser().parse_args(['reconcile', '--sleeve', 's2p', '--dry-run', '--json', '--config', '/c.yaml'])
    assert vars(args) == {'cmd': 'reconcile', 'sleeve': 's2p', 'dry_run': True, 'json': True, 'config': '/c.yaml'}


@pytest.mark.parametrize('argv, complaint', [
    (['reconcile'], 'the following arguments are required: --sleeve'),
    (['status'], 'the following arguments are required: sleeve'),
    (['plan', 'f.json', '--today', 'tomorrow'], "argument --today: not a YYYY-MM-DD date: 'tomorrow'"),
    (['plan', 'f.json', '--band-pct', 'wide'], "argument --band-pct: invalid float value: 'wide'"),
    (['approve', '3'], "invalid choice: 'approve'"),
])
def test_a_malformed_command_line_is_a_usage_error_before_anything_is_built(argv, complaint, capsys):
    with pytest.raises(SystemExit) as stopped:
        main(argv, gateway_factory=_never)
    assert stopped.value.code == 2 and complaint in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Which targets file: a path, or the sleeve's newest
# ---------------------------------------------------------------------------

def _sleeve_dir(tmp_path, name='targets'):
    base = tmp_path / name
    write_targets(base, make_doc(as_of='2026-08-31', prices_as_of='2026-08-31', weights={'TSLA': 0.5}),
                  name='2026-08-31.json', sleeve_dir=True)
    newest = write_targets(base, make_doc(), sleeve_dir=True)                         # 2026-09-28: AAPL, MSFT
    (base / 's2p' / f'{AS_OF}.benchmark.json').write_text('{}')
    (base / 's2p' / 'notes.json').write_text('{}')
    return base, newest


def test_a_sleeve_is_planned_from_the_newest_dated_file_in_its_directory(tmp_path):
    base, newest = _sleeve_dir(tmp_path)
    gateway = FakeGateway(prices=PRICES)
    code, out = run(['plan', '--sleeve', 's2p', '--targets-dir', str(base), *TODAY, '--json'], gateway)
    plan = json.loads(out)
    assert code == 0 and plan['targets_file'] == str(newest) and plan['as_of'] == AS_OF
    assert [(o['action'], o['symbol'], o['quantity']) for o in plan['orders']] == [('BUY', 'AAPL', 25), ('BUY', 'MSFT', 7)]


def test_without_a_directory_the_sleeve_is_looked_up_in_the_default_one(tmp_path, monkeypatch):
    base, newest = _sleeve_dir(tmp_path, 'elsewhere')
    monkeypatch.setenv('MMR_TARGETS_DIR', str(base))
    code, out = run(['propose', '--sleeve', 's2p', *TODAY, '--json'], FakeGateway(prices=PRICES))
    assert code == 0 and json.loads(out)['targets_file'] == str(newest)


def test_a_sleeve_with_no_targets_file_is_a_usage_error_that_says_where_it_looked(tmp_path, capsys):
    empty = tmp_path / 'empty'
    empty.mkdir()
    code, out = run(['plan', '--sleeve', 's2p', '--targets-dir', str(empty), *TODAY], factory=_never)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err == f"targets refused: no <as_of>.json targets file for sleeve 's2p' under {empty}\n"
    code, out = run(['plan', '--sleeve', 's2p', *TODAY], factory=_never)        # the default directory: empty too
    assert (code, out) == (2, '')
    assert capsys.readouterr().err == "targets refused: no <as_of>.json targets file for sleeve 's2p'\n"


@pytest.mark.parametrize('argv', [['plan'], ['propose'], ['plan', 'f.json', '--sleeve', 's2p'],
                                  ['propose', 'f.json', '--sleeve', 's2p']])
def test_a_path_and_a_sleeve_are_one_or_the_other(argv, capsys):
    code, out = run([*argv, *TODAY], factory=_never)
    assert (code, out) == (2, '')
    assert capsys.readouterr().err == ('targets refused: give a targets file path or --sleeve NAME '
                                       '(not both, not neither)\n')


# ---------------------------------------------------------------------------
# As of which day the staleness gate is asked
# ---------------------------------------------------------------------------

@pytest.fixture
def asked_as_of(monkeypatch):
    """What ``today`` the command line hands the planner (None = "the clock"); the plan itself is then
    made as of the 2026-09-29 session, so no assertion here depends on the day the suite runs."""
    seen: list = []
    planner = cli.make_plan

    def recording(targets, gateway, *, today=None, **kwargs):
        seen.append(today)
        return planner(targets, gateway, today=SESSION if today is None else today, **kwargs)

    monkeypatch.setattr(cli, 'make_plan', recording)
    return seen


def test_a_live_run_is_judged_by_the_clock_unless_told_a_day(tmp_path, asked_as_of):
    """Live, an old file must go stale: the day is the clock's, never the file's own."""
    path = write_targets(tmp_path)
    for command in ('plan', 'propose'):
        assert run([command, str(path)], FakeGateway(prices=PRICES))[0] == 0
        assert run([command, str(path), '--today', '2026-09-30'], FakeGateway(prices=PRICES))[0] == 0
    assert asked_as_of == [None, dt.date(2026, 9, 30), None, dt.date(2026, 9, 30)]


def _bars_db(tmp_path, closes=(('AAPL', 200.0), ('MSFT', 400.0)), day=AS_OF) -> str:
    path = str(tmp_path / 'bars.duckdb')
    connection = duckdb.connect(path)
    try:
        connection.execute('CREATE TABLE pit_daily_bars (ticker VARCHAR, day DATE, close DOUBLE)')
        connection.executemany('INSERT INTO pit_daily_bars VALUES (?, ?, ?)', [(t, day, c) for t, c in closes])
    finally:
        connection.close()
    return path


def test_an_offline_replay_is_judged_as_of_its_own_decision_session_unless_told_a_day(tmp_path, asked_as_of):
    path, bars = write_targets(tmp_path), _bars_db(tmp_path)
    assert run(['plan', str(path), '--offline', '--bars-db', bars], factory=_never)[0] == 0
    assert run(['plan', str(path), '--offline', '--bars-db', bars, '--today', '2026-10-02'], factory=_never)[0] == 0
    assert asked_as_of == [dt.date(2026, 9, 28), dt.date(2026, 10, 2)]


def test_an_offline_replay_told_a_later_day_is_refused_as_stale_like_a_live_one(tmp_path, capsys):
    path, bars = write_targets(tmp_path), _bars_db(tmp_path)
    code, out = run(['plan', str(path), '--offline', '--bars-db', bars, '--today', '2026-10-30'], factory=_never)
    assert (code, out) == (1, '') and capsys.readouterr().err.startswith('refused (STALE_TARGETS): ')


# ---------------------------------------------------------------------------
# Offline: an empty sleeve at stored closes, and nothing else
# ---------------------------------------------------------------------------

def test_the_offline_plan_says_what_it_is_and_never_builds_a_gateway(tmp_path):
    path, bars = write_targets(tmp_path), _bars_db(tmp_path)
    code, out = run(['plan', str(path), '--offline', '--bars-db', bars], factory=_never)
    assert code == 0
    first, _, rest = out.partition('\n')
    assert first == (f'OFFLINE DRY RUN: empty sleeve, prices = stored closes of 2026-09-28 from {bars}; '
                     f'staleness checked as of 2026-09-28; nothing is created')
    assert rest.startswith('REBALANCE PLAN  sleeve=s2p  as_of=2026-09-28  group=sleeve_s2p\n')
    assert 'BUY' in rest and 'AAPL' in rest and 'MSFT' in rest


def test_the_offline_plan_in_json_names_its_database_its_prices_and_its_day(tmp_path):
    path, bars = write_targets(tmp_path), _bars_db(tmp_path)
    code, out = run(['plan', str(path), '--offline', '--bars-db', bars, '--today', '2026-09-30', '--json'],
                    factory=_never)
    plan = json.loads(out)
    assert code == 0 and plan['offline'] == {'bars_db': bars, 'prices_as_of': '2026-09-28', 'today': '2026-09-30'}
    assert [(o['action'], o['symbol'], o['quantity'], o['price']) for o in plan['orders']] == [
        ('BUY', 'AAPL', 25, 200.0), ('BUY', 'MSFT', 7, 400.0)]
    assert plan['holdings_before'] == {} and out.startswith('{\n  "sleeve": "s2p",\n')


def test_a_live_plan_in_json_says_nothing_about_offline(tmp_path):
    code, out = run(['plan', str(write_targets(tmp_path)), *TODAY, '--json'], FakeGateway(prices=PRICES))
    assert code == 0 and 'offline' not in json.loads(out)


def test_without_a_database_named_the_offline_plan_reads_the_research_one(tmp_path, monkeypatch):
    import trader.rebalance.offline as offline
    bars = _bars_db(tmp_path)
    monkeypatch.setattr(offline, 'default_bars_db', lambda: bars)
    code, out = run(['plan', str(write_targets(tmp_path)), '--offline', '--json'], factory=_never)
    assert code == 0 and json.loads(out)['offline']['bars_db'] == bars


def test_the_offline_prices_are_those_of_the_files_price_session_not_of_its_decision_session(tmp_path):
    path = write_targets(tmp_path, make_doc(prices_as_of='2026-09-25'))
    bars = _bars_db(tmp_path, closes=(('AAPL', 100.0), ('MSFT', 500.0)), day='2026-09-25')
    code, out = run(['plan', str(path), '--offline', '--bars-db', bars, '--json'], factory=_never)
    plan = json.loads(out)
    assert code == 0 and plan['offline']['prices_as_of'] == '2026-09-25'
    assert [(o['symbol'], o['quantity'], o['price']) for o in plan['orders']] == [('AAPL', 50, 100.0), ('MSFT', 6, 500.0)]


@pytest.mark.parametrize('targets', ['there.json', 'missing.json'])
def test_propose_offline_is_refused_before_the_file_is_read_or_a_gateway_built(tmp_path, capsys, targets):
    write_targets(tmp_path, name='there.json')
    code, out = run(['propose', str(tmp_path / targets), '--offline', '--bars-db', str(tmp_path / 'no.duckdb')],
                    factory=_never)
    assert (code, out) == (1, '')
    assert capsys.readouterr().err == ('refused (OFFLINE): the offline dry run creates nothing; '
                                       'run propose with trader_service\n')


# ---------------------------------------------------------------------------
# What the caller is told, and through which stream
# ---------------------------------------------------------------------------

def _two_fills():
    aapl, aapl_receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    return FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25), executed(2, 'MSFT', 'BUY', 7)],
                       evidence=evidence([aapl, msft], [aapl_receipt, msft_receipt]),
                       positions={'AAPL': 25, 'MSFT': 7}, prices=PRICES)


def test_json_output_is_one_document_indented_by_two_on_the_stream_it_was_given(tmp_path, capsys):
    path = write_targets(tmp_path)
    write_targets(tmp_path / 'dir', sleeve_dir=True)
    for argv, gateway, first_key in [
        (['plan', str(path), *TODAY, '--json'], FakeGateway(prices=PRICES), '"sleeve": "s2p"'),
        (['propose', str(path), *TODAY, '--json'], FakeGateway(prices=PRICES), '"sleeve": "s2p"'),
        (['reconcile', '--sleeve', 's2p', '--json'], _two_fills(), '"sleeve": "s2p"'),
        (['status', 's2p', '--targets-dir', str(tmp_path / 'dir'), '--json'], FakeGateway(prices=PRICES),
         '"sleeve": "s2p"'),
    ]:
        code, out = run(argv, gateway)
        assert code == 0 and out.startswith('{\n  ' + first_key + ',\n'), argv
        assert isinstance(json.loads(out), dict) and out.endswith('}\n') and out.count('\n}\n') == 1
        assert gateway.closed
    assert capsys.readouterr() == ('', '')                      # nothing on the process's own stdout or stderr


def test_reconcile_in_json_carries_the_execution_dates_as_text(tmp_path):
    code, out = run(['reconcile', '--sleeve', 's2p', '--json'], _two_fills())
    report = json.loads(out)
    assert code == 0 and report['inserted'] == 2
    assert [(row['ticker'], row['trade_date']) for row in report['matched']] == [('AAPL', '2026-09-01'),
                                                                               ('MSFT', '2026-09-01')]


def test_text_output_goes_to_the_stream_it_was_given_and_nothing_else_is_printed(tmp_path, capsys):
    path = write_targets(tmp_path)
    code, out = run(['plan', str(path), *TODAY], FakeGateway(prices=PRICES))
    assert code == 0 and out.startswith('REBALANCE PLAN  sleeve=s2p') and out.endswith('\n')
    code, out = run(['propose', str(path), *TODAY], FakeGateway(prices=PRICES))
    plan_text, _, proposed = out.partition('PROPOSED 2 PENDING proposal(s) complete')
    assert code == 0 and plan_text.startswith('REBALANCE PLAN  sleeve=s2p') and proposed.endswith('`mmr approve <id>`\n')
    code, out = run(['reconcile', '--sleeve', 's2p'], _two_fills())
    assert code == 0 and out.startswith('RECONCILE  sleeve=s2p  executions matched 2  journaled now 2\n')
    assert capsys.readouterr() == ('', '')


def test_a_refusal_is_one_line_on_stderr_exit_one_and_nothing_on_the_output_stream(tmp_path, capsys):
    gateway = FakeGateway(prices=PRICES, fail_positions=True)
    code, out = run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '') and gateway.closed
    assert capsys.readouterr() == ('', 'refused (IB_UNREADABLE): cannot read IB positions to reconcile the sleeve: '
                                       'trader_service unreachable\n')


def test_a_file_that_is_not_targets_is_exit_two_and_names_the_field(tmp_path, capsys):
    path = write_targets(tmp_path, make_doc(capital_usd=0))
    code, out = run(['plan', str(path), *TODAY], factory=_never)
    assert (code, out) == (2, '')
    assert capsys.readouterr() == ('', f"targets refused: {path}: field 'capital_usd' must be a finite number > 0, got 0\n")


class _Broken(FakeGateway):
    def proposals_in_group(self, group):
        raise RuntimeError('proposal store is locked')


@pytest.mark.parametrize('argv', [['plan', '{path}', *TODAY], ['propose', '{path}', *TODAY],
                                  ['reconcile', '--sleeve', 's2p'], ['status', 's2p']])
def test_anything_else_that_goes_wrong_is_reported_with_its_type_exit_one_and_the_gateway_is_closed(
        tmp_path, capsys, argv):
    path = write_targets(tmp_path)
    gateway = _Broken(prices=PRICES)
    code, out = run([part.format(path=path) for part in argv], gateway)
    assert (code, out) == (1, '') and gateway.closed
    assert capsys.readouterr() == ('', 'rebalance failed: RuntimeError: proposal store is locked\n')


def test_a_gateway_that_cannot_be_built_is_a_failure_not_a_crash(tmp_path, capsys):
    def unreachable():
        raise ConnectionError('trader_service is not answering')
    code, out = run(['plan', str(write_targets(tmp_path)), *TODAY], factory=unreachable)
    assert (code, out) == (1, '')
    assert capsys.readouterr().err == 'rebalance failed: ConnectionError: trader_service is not answering\n'


def test_a_gateway_whose_close_fails_does_not_change_the_answer(tmp_path, capsys):
    class WillNotClose(FakeGateway):
        def close(self):
            raise OSError('socket already gone')
    code, out = run(['plan', str(write_targets(tmp_path)), *TODAY, '--json'], WillNotClose(prices=PRICES))
    assert code == 0 and json.loads(out)['sleeve'] == 's2p' and capsys.readouterr() == ('', '')


def test_a_gateway_with_nothing_to_close_is_left_alone(tmp_path):
    class NothingToClose(FakeGateway):
        close = None
    assert run(['plan', str(write_targets(tmp_path)), *TODAY], NothingToClose(prices=PRICES))[0] == 0


def test_a_propose_that_stopped_midway_exits_one_after_printing_what_it_created(tmp_path):
    class Flaky(FakeGateway):
        def propose(self, **kw):
            if kw['symbol'] == 'MSFT':
                raise ConnectionError('store locked')
            return super().propose(**kw)
    code, out = run(['propose', str(write_targets(tmp_path)), *TODAY, '--json'], Flaky(prices=PRICES))
    result = json.loads(out)
    assert code == 1 and result['proposal_ids'] == [101] and result['complete'] is False
    assert result['error'] == 'BUY 7 MSFT: ConnectionError: store locked'


def test_status_reports_a_journal_that_is_behind_and_still_exits_zero(tmp_path):
    write_targets(tmp_path / 'dir', sleeve_dir=True)
    gateway = _two_fills()                                          # filled, never journaled
    code, out = run(['status', 's2p', '--targets-dir', str(tmp_path / 'dir'), '--json'], gateway)
    status = json.loads(out)
    assert code == 0 and status['journal']['current'] is False
    assert status['journal']['detail'].startswith('UNRECONCILED_EXECUTIONS: ')
    code, out = run(['status', 's2p', '--targets-dir', str(tmp_path / 'dir')], gateway)
    assert code == 0 and out.startswith('WARNING: the holdings below are NOT current — UNRECONCILED_EXECUTIONS: ')
    assert '\n\nSLEEVE STATUS  sleeve=s2p' in out


def test_reconcile_dry_run_is_passed_through_and_writes_nothing(tmp_path):
    gateway = _two_fills()
    code, out = run(['reconcile', '--sleeve', 's2p', '--dry-run'], gateway)
    assert code == 0 and out.startswith('DRY RUN  sleeve=s2p') and gateway.recorded == []
    code, out = run(['reconcile', '--sleeve', 's2p'], gateway)
    assert code == 0 and len(gateway.recorded) == 2


def _two_sleeves_one_store():
    """Sleeve `s2p` bought 25 AAPL (proposal 1, order 901) and sleeve `beta` 7 MSFT and 4 TSLA (proposals
    2 and 3, orders 902 and 903): one proposal store, one broker, one journal. Nothing is journaled.
    Each sleeve also has a proposal of an older batch that was never approved (#4 is s2p's, #5 beta's)."""
    aapl, aapl_receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    tsla, tsla_receipt = filled_order(903, 'TSLA', 'BUY', 4, 250.0, exec_id='x3')
    beta = dict(group='sleeve_beta', source='rebalance:beta:2026-08-31')
    return FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25), executed(2, 'MSFT', 'BUY', 7, **beta),
                                  executed(3, 'TSLA', 'BUY', 4, **beta),
                                  executed(4, 'AAPL', 'BUY', 1, status='PENDING'),
                                  executed(5, 'MSFT', 'BUY', 2, status='PENDING', **beta)],
                       evidence=evidence([aapl, msft, tsla], [aapl_receipt, msft_receipt, tsla_receipt]),
                       positions={'AAPL': 25, 'MSFT': 7, 'TSLA': 4}, prices=PRICES)


def test_every_command_is_about_the_sleeve_it_is_given(tmp_path, capsys):
    """Every other test of this file types `s2p`. A command line that reconciled, checked or planned
    `s2p` whatever it was told passed all of them."""
    gateway = _two_sleeves_one_store()
    write_targets(tmp_path / 'dir', make_doc(sleeve='beta', weights={'MSFT': 0.28, 'TSLA': 0.1}), sleeve_dir=True)
    beta = ['--sleeve', 'beta', '--targets-dir', str(tmp_path / 'dir'), *TODAY]

    code, out = run(['plan', *beta], gateway)                      # beta's fills are not journaled: refused
    assert (code, out) == (1, '') and gateway.journal == {}
    code, out = run(['status', 'beta', '--targets-dir', str(tmp_path / 'dir'), '--json'], gateway)
    assert code == 0 and json.loads(out)['journal']['detail'].startswith('UNRECONCILED_EXECUTIONS: ')

    code, out = run(['reconcile', '--sleeve', 'beta', '--dry-run', '--json'], gateway)
    report = json.loads(out)
    assert code == 0 and report['sleeve'] == 'beta' and report['inserted'] == 0 and gateway.recorded == []
    assert [(row['ticker'], row['quantity']) for row in report['matched']] == [('MSFT', 7.0), ('TSLA', 4.0)]
    code, out = run(['reconcile', '--sleeve', 'beta', '--json'], gateway)
    report = json.loads(out)
    assert code == 0 and report['sleeve'] == 'beta' and report['inserted'] == 2
    assert report['holdings'] == {'MSFT': 7.0, 'TSLA': 4.0}
    assert gateway.journal == {'beta': {'MSFT': 7.0, 'TSLA': 4.0}}             # filed under beta; s2p has no journal
    assert [(fill.sleeve, fill.ticker, fill.proposal_id) for fill in gateway.recorded] == [
        ('beta', 'MSFT', 2), ('beta', 'TSLA', 3)]

    code, out = run(['plan', *beta, '--json'], gateway)            # now current: sized from BETA's journal
    plan = json.loads(out)
    assert code == 0 and (plan['sleeve'], plan['group']) == ('beta', 'sleeve_beta')
    assert plan['holdings_before'] == {'MSFT': 7, 'TSLA': 4} and plan['orders'] == []
    code, out = run(['status', 'beta', '--targets-dir', str(tmp_path / 'dir'), '--json'], gateway)
    status = json.loads(out)
    assert code == 0 and (status['sleeve'], status['group']) == ('beta', 'sleeve_beta')
    assert status['journal'] == {'current': True, 'detail': ''}
    assert {line['symbol']: line['shares'] for line in status['holdings']} == {'MSFT': 7, 'TSLA': 4}
    assert [proposal['id'] for proposal in status['open_proposals']] == [5]        # beta's, not s2p's #4
    assert [proposal['id'] for proposal in plan['open_proposals']] == [5]
    capsys.readouterr()
    code, out = run(['propose', *beta], gateway)                   # an older batch of BETA's is open: #5, not #4
    assert code == 1 and gateway.propose_calls == []
    assert capsys.readouterr().err == ('refused (SLEEVE_BUSY): sleeve beta has open proposals from another batch: '
                                       '#5 (rebalance:beta:2026-08-31); resolve them before proposing a new batch\n')

    code, out = run(['status', 's2p', '--json'], gateway)          # ... and s2p is still behind, by its own 25 AAPL
    assert code == 0 and 'AAPL +25' in json.loads(out)['journal']['detail']
    assert [proposal['id'] for proposal in json.loads(out)['open_proposals']] == [4]
    code, out = run(['reconcile', '--sleeve', 's2p', '--json'], gateway)
    assert code == 0 and json.loads(out)['holdings'] == {'AAPL': 25.0}
    assert gateway.journal == {'beta': {'MSFT': 7.0, 'TSLA': 4.0}, 's2p': {'AAPL': 25.0}}


def test_the_band_and_the_sells_only_flag_reach_the_planner(tmp_path):
    path = write_targets(tmp_path, make_doc(weights={'MSFT': 0.9}))                   # 22 MSFT; AAPL has left
    gateway = FakeGateway(prices=PRICES, fills=held(AAPL=10, MSFT=12), positions={'AAPL': 10, 'MSFT': 12})
    code, out = run(['plan', str(path), *TODAY, '--json'], gateway)                  # default band 0.25% = $25
    assert [(o['action'], o['symbol'], o['quantity']) for o in json.loads(out)['orders']] == [
        ('SELL', 'AAPL', 10), ('BUY', 'MSFT', 10)]
    code, out = run(['plan', str(path), *TODAY, '--json', '--band-pct', '50'], gateway)       # $5,000: MSFT inside
    assert [(o['action'], o['symbol'], o['quantity']) for o in json.loads(out)['orders']] == [('SELL', 'AAPL', 10)]
    code, out = run(['plan', str(path), *TODAY, '--json', '--sells-only'], gateway)
    plan = json.loads(out)
    assert [(o['action'], o['symbol']) for o in plan['orders']] == [('SELL', 'AAPL')]
    assert [(s['symbol'], s['reason']) for s in plan['skipped']] == [('MSFT', 'sells-only run')]


# ---------------------------------------------------------------------------
# Library chatter is kept off the output, and the process's logging is put back
# ---------------------------------------------------------------------------

class _Listening(FakeGateway):
    """Notes the process-wide logging threshold at the moment the command first uses its gateway."""

    def proposals_in_group(self, group):
        self.threshold_during_the_run = logging.root.manager.disable
        return super().proposals_in_group(group)


@pytest.fixture
def logging_threshold():
    before = logging.root.manager.disable
    logging.disable(logging.DEBUG)                     # a threshold that is neither "off" nor the CLI's
    yield logging.DEBUG
    logging.disable(before)


def test_info_and_debug_chatter_is_silenced_for_the_run_and_the_threshold_is_put_back(tmp_path, logging_threshold):
    gateway = _Listening(prices=PRICES)
    assert run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)[0] == 0
    assert gateway.threshold_during_the_run == logging.INFO
    assert logging.root.manager.disable == logging_threshold


def test_the_threshold_is_put_back_after_a_refusal_and_after_a_failure(tmp_path, logging_threshold, capsys):
    path = write_targets(tmp_path)
    assert run(['plan', str(path), *TODAY], _Listening(prices=PRICES, fail_positions=True))[0] == 1
    assert logging.root.manager.disable == logging_threshold
    assert run(['plan', str(path), *TODAY], _Broken(prices=PRICES))[0] == 1
    assert logging.root.manager.disable == logging_threshold
    with pytest.raises(SystemExit):
        main(['plan', str(path), '--today', 'never'], gateway_factory=_never)
    assert logging.root.manager.disable == logging_threshold


@pytest.mark.parametrize('value, silenced', [('1', False), ('0', True), ('true', True), ('', True), (' 1', True)])
def test_only_mmr_rebalance_debug_set_to_one_leaves_the_chatter_on(tmp_path, monkeypatch, logging_threshold,
                                                                  value, silenced):
    monkeypatch.setenv('MMR_REBALANCE_DEBUG', value)
    gateway = _Listening(prices=PRICES)
    assert run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)[0] == 0
    assert gateway.threshold_during_the_run == (logging.INFO if silenced else logging_threshold)
    assert logging.root.manager.disable == logging_threshold


# ---------------------------------------------------------------------------
# The production wiring: the gateway and the limits when a test does not inject them
# ---------------------------------------------------------------------------

def test_without_an_injected_factory_the_gateway_is_built_from_the_config_flag(tmp_path, monkeypatch):
    built: list = []
    gateway = FakeGateway(prices=PRICES)
    monkeypatch.setattr(cli, '_default_gateway', lambda config: built.append(config) or gateway)
    out = io.StringIO()
    assert main(['plan', str(write_targets(tmp_path)), *TODAY, '--config', '/etc/mmr/paper.yaml'],
                limits=PositionLimits(), out=out) == 0
    assert main(['reconcile', '--sleeve', 's2p'], out=out) == 0
    assert main(['status', 's2p', '--config', '/etc/mmr/other.yaml'], out=out) == 0
    assert built == ['/etc/mmr/paper.yaml', '', '/etc/mmr/other.yaml']


def test_without_injected_limits_the_cap_is_read_from_the_config_flag_and_the_account(tmp_path):
    config = tmp_path / 'paper.yaml'
    config.write_text('risk_limits:\n  max_position_size_pct: 0.07\n')
    gateway = FakeGateway(prices=PRICES, net_liquidation=40_000)
    out = io.StringIO()
    code = main(['plan', str(write_targets(tmp_path)), *TODAY, '--config', str(config)],
                gateway_factory=lambda: gateway, out=out)
    assert code == 0
    assert 'BUY 25 AAPL: position $5,000 = 12.5% of net liquidation $40,000 > max_position_size_pct 7%' in out.getvalue()
    assert 'BUY 7 MSFT: position $2,800 = 7.0% of net liquidation $40,000' not in out.getvalue()      # 7.0% is the cap


def test_the_limits_come_from_the_named_config_else_from_the_environments(tmp_path, monkeypatch):
    named, ambient = tmp_path / 'named.yaml', tmp_path / 'ambient.yaml'
    named.write_text('risk_limits:\n  max_position_size_pct: 0.07\n')
    ambient.write_text('risk_limits:\n  max_position_size_pct: 0.03\n')
    monkeypatch.setenv('TRADER_CONFIG', str(ambient))
    gateway = FakeGateway(net_liquidation=40_000)
    assert load_limits(gateway, str(named)) == PositionLimits(max_position_size_pct=0.07, net_liquidation=40_000)
    assert load_limits(gateway) == PositionLimits(max_position_size_pct=0.03, net_liquidation=40_000)
    assert load_limits(gateway, '') == PositionLimits(max_position_size_pct=0.03, net_liquidation=40_000)


def test_a_net_liquidation_that_cannot_be_read_is_unknown_never_a_number(tmp_path):
    class NoAccount(FakeGateway):
        def account_net_liquidation(self):
            raise ConnectionError('account feed is not up yet')
    config = tmp_path / 'paper.yaml'
    config.write_text('risk_limits:\n  max_position_size_pct: 0.07\n')
    limits = load_limits(NoAccount(), str(config))
    assert limits == PositionLimits(max_position_size_pct=0.07, net_liquidation=None)
    assert limits.net_liquidation is None and limits.unevaluable_reason() is not None
