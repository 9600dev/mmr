"""The coverage gate fails closed, and judges what is NOT executed - in counts.

Coverage was never measured before 2026-12-10, so nothing noticed that whole
decisions on the order path ran under no test (28 of the 198 statements of
``_place_expressive_order``). The gate records, per order-path file, how many
statements and branches the suite does not execute, and lets that only fall.

Three properties, each a lesson from the gates that came before it:

  * FAIL CLOSED. The ty gate once reported "OK" whenever ty had not run. Here
    no measurement, a partial run, a suite that did not pass, a measurement of
    another tree, a file with no floor and a floor with no file all FAIL - and
    the same conditions refuse to RECORD a baseline.

  * COUNTS, NOT PERCENTAGES. Deleting covered code lowers a percentage while
    nothing gets worse; adding forty untested statements to a 2,600-statement
    file moves its percentage by a point and a half.

  * THE SCOPE IS A RULE. A new module under ``trader/trading/`` is on the
    order path the day it is written.
"""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import subprocess
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent


def _mod():
    spec = importlib.util.spec_from_file_location('coverage_gate', REPO / 'scripts' / 'coverage_gate.py')
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def gate(tmp_path, monkeypatch):
    module = _mod()
    monkeypatch.setattr(module, 'BASELINE', tmp_path / 'coverage_baseline.json')
    return module


def _file(statements, missing_lines, branches=0, missing_branches=0):
    return {'summary': {'num_statements': statements, 'missing_lines': missing_lines,
                        'num_branches': branches, 'missing_branches': missing_branches},
            'missing_lines': [], 'executed_lines': []}


def _data(files, *, branch=True):
    return {'meta': {'branch_coverage': branch}, 'files': files}


def _floor(statements, missing_lines, branches=0, missing_branches=0):
    return {'statements': statements, 'missing_lines': missing_lines,
            'branches': branches, 'missing_branches': missing_branches}


def _meta(**changes):
    meta = {'full_suite': True, 'suite_exit': 0, 'report_exit': 0, 'fingerprint': 'F', 'fingerprint_after': 'F'}
    meta.update(changes)
    return meta


RUNTIME = 'trader/trading/trading_runtime.py'
KERNEL = 'trader/trading/order_math.py'
ELSEWHERE = 'trader/tools/chain.py'


class TestFailsClosed:
    def test_no_baseline(self, gate):
        code, lines = gate.check(_meta(), _data({KERNEL: _file(10, 0)}), None, 'F')
        assert code == 1 and 'no baseline' in lines[0]

    def test_no_measurement(self, gate):
        baseline = {'files': {KERNEL: _floor(10, 0)}}
        assert gate.check(None, None, baseline, 'F')[0] == 1
        assert gate.check(_meta(), None, baseline, 'F')[0] == 1
        assert gate.check(None, _data({KERNEL: _file(10, 0)}), baseline, 'F')[0] == 1

    @pytest.mark.parametrize('change, said', [
        ({'full_suite': False}, 'PARTIAL'),
        ({'suite_exit': 1}, 'did not pass'),
        ({'suite_exit': None}, 'did not pass'),
        ({'report_exit': 1}, 'could not write'),
        ({'fingerprint_after': 'G'}, 'WHILE the suite ran'),
        ({'fingerprint': 'OLD', 'fingerprint_after': 'OLD'}, 'since the measurement'),
    ])
    def test_a_measurement_that_cannot_be_judged(self, gate, change, said):
        baseline = {'files': {KERNEL: _floor(10, 0)}}
        code, lines = gate.check(_meta(**change), _data({KERNEL: _file(10, 0)}), baseline, 'F')
        assert code == 1
        assert said in lines[0]

    def test_a_measurement_without_branch_data(self, gate):
        baseline = {'files': {KERNEL: _floor(10, 0)}}
        code, lines = gate.check(_meta(), _data({KERNEL: _file(10, 0)}, branch=False), baseline, 'F')
        assert code == 1 and 'no branch data' in lines[0]

    def test_an_order_path_file_with_no_floor(self, gate):
        """A module added to the order path is not accepted silently."""
        baseline = {'files': {KERNEL: _floor(10, 0)}}
        data = _data({KERNEL: _file(10, 0), 'trader/trading/new_decision.py': _file(30, 0)})
        code, lines = gate.check(_meta(), data, baseline, 'F')
        assert code == 1
        assert 'trader/trading/new_decision.py' in lines[0] and 'NO recorded floor' in lines[0]

    def test_a_floor_whose_file_was_not_measured(self, gate):
        baseline = {'files': {KERNEL: _floor(10, 0), RUNTIME: _floor(2591, 631)}}
        code, lines = gate.check(_meta(), _data({KERNEL: _file(10, 0)}), baseline, 'F')
        assert code == 1
        assert RUNTIME in lines[0] and 'NOT measured' in lines[0]

    def test_every_failure_is_listed_not_only_the_first(self, gate):
        baseline = {'files': {KERNEL: _floor(10, 0), RUNTIME: _floor(100, 5)}}
        data = _data({KERNEL: _file(10, 4), RUNTIME: _file(100, 50), 'trader/strategy/fresh.py': _file(5, 5)})
        code, lines = gate.check(_meta(), data, baseline, 'F')
        assert code == 1
        text = '\n'.join(lines)
        assert KERNEL in text and RUNTIME in text and 'trader/strategy/fresh.py' in text


class TestJudgesCounts:
    def test_at_the_floor(self, gate):
        baseline = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        code, lines = gate.check(_meta(), _data({RUNTIME: _file(2591, 631, 900, 190)}), baseline, 'F')
        assert code == 0 and 'OK' in lines[0]

    def test_run_to_run_jitter_is_not_a_failure(self, gate):
        baseline = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        data = _data({RUNTIME: _file(2591, 631 + gate.LINE_SLACK, 900, 190 + gate.BRANCH_SLACK)})
        assert gate.check(_meta(), data, baseline, 'F')[0] == 0

    def test_one_statement_past_the_slack_fails(self, gate):
        baseline = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        data = _data({RUNTIME: _file(2591, 631 + gate.LINE_SLACK + 1, 900, 190)})
        code, lines = gate.check(_meta(), data, baseline, 'F')
        assert code == 1
        assert 'statement' in lines[0] and 'the floor is 631' in lines[0]

    def test_one_branch_past_the_slack_fails(self, gate):
        baseline = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        data = _data({RUNTIME: _file(2591, 631, 900, 190 + gate.BRANCH_SLACK + 1)})
        code, lines = gate.check(_meta(), data, baseline, 'F')
        assert code == 1
        assert 'branch' in lines[0] and 'the floor is 190' in lines[0]

    def test_untested_code_added_to_a_large_file_fails_though_its_percentage_rose(self, gate):
        """10 of 100 not executed is 90%; 14 of 400 is 96.5% - and four more
        statements on the order path run under no test."""
        baseline = {'files': {RUNTIME: _floor(100, 10)}}
        code, _ = gate.check(_meta(), _data({RUNTIME: _file(400, 14)}), baseline, 'F')
        assert code == 1

    def test_deleting_covered_code_passes_though_its_percentage_fell(self, gate):
        """10 of 100 is 90%; 10 of 50 is 80% - and nothing got worse."""
        baseline = {'files': {RUNTIME: _floor(100, 10)}}
        assert gate.check(_meta(), _data({RUNTIME: _file(50, 10)}), baseline, 'F')[0] == 0

    def test_an_improvement_is_reported(self, gate):
        baseline = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        code, lines = gate.check(_meta(), _data({RUNTIME: _file(2591, 300, 900, 190)}), baseline, 'F')
        assert code == 0
        assert 'improved' in lines[0]
        assert any('631 -> 300' in line for line in lines[1:])

    def test_a_file_off_the_order_path_is_not_gated(self, gate):
        baseline = {'files': {KERNEL: _floor(10, 0)}}
        data = _data({KERNEL: _file(10, 0), ELSEWHERE: _file(138, 138, 46, 46)})
        assert gate.check(_meta(), data, baseline, 'F')[0] == 0


class TestScope:
    @pytest.mark.parametrize('path', [
        'trader/trading/trading_runtime.py', 'trader/trading/executioner.py', 'trader/trading/order_math.py',
        'trader/trading/a_module_written_tomorrow.py',
        'trader/strategy/auto_executor.py', 'trader/strategy/strategy_runtime.py',
        'trader/messaging/trader_service_api.py', 'trader/messaging/clientserver.py',
        'trader/rebalance/plan.py', 'trader/rebalance/fills.py',
        'trader/sdk.py', 'trader/mmr_cli.py', 'trader/trader_service.py', 'trader/strategy_service.py',
        'trader/listeners/ibreactive.py', 'trader/common/ib_compat.py',
        'trader/data/proposal_store.py', 'trader/data/event_store.py', 'trader/data/server_order_journal.py',
        'trader/container.py', 'trader/config.py',
    ])
    def test_on_the_order_path(self, gate, path):
        assert gate.in_order_path(path)

    @pytest.mark.parametrize('path', [
        'trader/tools/chain.py', 'trader/data/duckdb_store.py', 'trader/simulation/backtester.py',
        'trader/listeners/massive_history.py', 'trader/common/helpers.py', 'trader/research/panel.py',
        'tests/test_sdk.py', 'trader/trading.py', 'scripts/trader/trading/x.py',
    ])
    def test_off_the_order_path(self, gate, path):
        assert not gate.in_order_path(path)

    def test_every_named_file_exists_or_is_a_planned_module(self, gate):
        """A typo in the list would silently leave a file ungated."""
        planned = {'trader/data/fill_pairing.py'}
        missing = [p for p in gate.ORDER_PATH_FILES if not (REPO / p).exists() and p not in planned]
        assert missing == []

    def test_every_order_path_directory_exists(self, gate):
        assert [d for d in gate.ORDER_PATH_DIRS if not (REPO / d).is_dir()] == []


class TestRecord:
    @pytest.mark.parametrize('meta', [
        None,
        _meta(full_suite=False),
        _meta(suite_exit=2),
        _meta(report_exit=1),
        _meta(fingerprint_after='G'),
        _meta(fingerprint='OLD', fingerprint_after='OLD'),
    ])
    def test_refuses_what_check_refuses(self, gate, meta):
        code, lines, document = gate.record(meta, _data({KERNEL: _file(10, 0)}), 'F')
        assert code == 1 and document is None
        assert 'REFUSED' in lines[0]

    def test_refuses_a_measurement_with_no_order_path_file(self, gate):
        code, _, document = gate.record(_meta(), _data({ELSEWHERE: _file(138, 77)}), 'F')
        assert code == 1 and document is None

    def test_records_the_order_path_and_nothing_else(self, gate):
        data = _data({KERNEL: _file(84, 0, 40, 0), RUNTIME: _file(2591, 631, 900, 190), ELSEWHERE: _file(138, 77)})
        code, lines, document = gate.record(_meta(), data, 'F')
        assert code == 0
        assert sorted(document['files']) == [KERNEL, RUNTIME]
        assert document['files'][RUNTIME] == _floor(2591, 631, 900, 190)
        assert document['total'] == {'statements': 2675, 'missing_lines': 631, 'branches': 940, 'missing_branches': 190}
        assert '631 of 2675 statements' in lines[0]

    def test_what_it_records_then_passes_the_check(self, gate):
        data = _data({KERNEL: _file(84, 0, 40, 0), RUNTIME: _file(2591, 631, 900, 190)})
        _, _, document = gate.record(_meta(), data, 'F')
        assert gate.check(_meta(), data, document, 'F')[0] == 0

    def test_a_loosened_floor_is_named(self, gate):
        previous = {'files': {RUNTIME: _floor(2591, 600, 900, 180), KERNEL: _floor(84, 0, 40, 0),
                              'trader/trading/gone.py': _floor(10, 1)}}
        data = _data({KERNEL: _file(84, 0, 40, 0), RUNTIME: _file(2600, 640, 900, 185)})
        code, lines, document = gate.record(_meta(), data, 'F', previous)
        assert code == 0 and document is not None
        text = '\n'.join(lines[1:])
        assert f'LOOSENED  {RUNTIME}: statements not executed 600 -> 640' in text
        assert f'LOOSENED  {RUNTIME}: branches not executed 180 -> 185' in text
        assert 'DROPPED   trader/trading/gone.py' in text
        assert KERNEL not in text

    def test_a_tightened_floor_is_not_called_loosened(self, gate):
        previous = {'files': {RUNTIME: _floor(2591, 631, 900, 190)}}
        _, lines, _ = gate.record(_meta(), _data({RUNTIME: _file(2591, 400, 900, 100)}), 'F', previous)
        assert len(lines) == 1


class TestFingerprint:
    def test_changes_with_a_source_file_a_test_file_and_a_new_file(self, gate, tmp_path):
        (tmp_path / 'trader').mkdir()
        (tmp_path / 'tests').mkdir()
        (tmp_path / 'trader' / 'a.py').write_text('x = 1\n')
        (tmp_path / 'tests' / 'test_a.py').write_text('def test(): pass\n')
        first = gate.fingerprint(tmp_path)
        assert gate.fingerprint(tmp_path) == first
        (tmp_path / 'trader' / 'a.py').write_text('x = 2\n')
        second = gate.fingerprint(tmp_path)
        assert second != first
        (tmp_path / 'tests' / 'test_a.py').write_text('def test(): assert True\n')
        third = gate.fingerprint(tmp_path)
        assert third != second
        (tmp_path / 'tests' / 'test_b.py').write_text('')
        assert gate.fingerprint(tmp_path) != third

    def test_a_rename_changes_it(self, gate, tmp_path):
        (tmp_path / 'trader').mkdir()
        (tmp_path / 'tests').mkdir()
        (tmp_path / 'trader' / 'a.py').write_text('x = 1\n')
        first = gate.fingerprint(tmp_path)
        (tmp_path / 'trader' / 'a.py').rename(tmp_path / 'trader' / 'b.py')
        assert gate.fingerprint(tmp_path) != first

    def test_bytecode_caches_do_not(self, gate, tmp_path):
        (tmp_path / 'trader').mkdir()
        (tmp_path / 'tests').mkdir()
        (tmp_path / 'trader' / 'a.py').write_text('x = 1\n')
        first = gate.fingerprint(tmp_path)
        cache = tmp_path / 'trader' / '__pycache__'
        cache.mkdir()
        (cache / 'a.cpython-312.py').write_text('junk')
        assert gate.fingerprint(tmp_path) == first


class TestFunctionReport:
    SOURCE = (
        'def covered():\n'            # 1
        '    return 1\n'              # 2
        '\n'                          # 3
        'class Trader:\n'             # 4
        '    def place(self, q):\n'   # 5
        '        if q > 0:\n'         # 6
        '            return q\n'      # 7
        '        return 0\n'          # 8
        '\n'                          # 9
        '    async def never(self):\n'  # 10
        '        a = 1\n'             # 11
        '        return a\n'          # 12
    )

    def _tree(self, tmp_path):
        target = tmp_path / 'trader' / 'trading'
        target.mkdir(parents=True)
        (target / 'x.py').write_text(self.SOURCE)
        return {'files': {'trader/trading/x.py': {
            'summary': {'num_statements': 9, 'missing_lines': 3, 'num_branches': 2, 'missing_branches': 1},
            'missing_lines': [8, 11, 12], 'executed_lines': [1, 2, 4, 5, 6, 7, 10]}}}

    def test_names_the_functions_with_statements_no_test_executes(self, gate, tmp_path):
        lines = gate.function_lines(self._tree(tmp_path), [], 10, root=tmp_path)
        assert lines[0] == '== trader/trading/x.py: 3 statements not executed; 1 function(s) never entered'
        assert lines[1].split() == ['2/', '2', 'not', 'executed', 'Trader.never:10', '[11-12]']
        assert lines[2].split() == ['1/', '3', 'not', 'executed', 'Trader.place:5', '[8]']
        assert not any('covered' in line for line in lines)

    def test_a_file_that_is_not_in_the_measurement_says_so(self, gate, tmp_path):
        lines = gate.function_lines(self._tree(tmp_path), ['trader/trading/absent.py'], 10, root=tmp_path)
        assert lines == ['== trader/trading/absent.py: not in the measurement']

    def test_a_fully_executed_file_is_left_out(self, gate, tmp_path):
        data = self._tree(tmp_path)
        data['files']['trader/trading/x.py']['missing_lines'] = []
        assert gate.function_lines(data, [], 10, root=tmp_path) == []


class TestReport:
    def test_totals_packages_and_the_order_path(self, gate):
        data = _data({KERNEL: _file(84, 0, 40, 0), RUNTIME: _file(2591, 631, 900, 190),
                      ELSEWHERE: _file(138, 77, 46, 38), 'trader/sdk.py': _file(2526, 809, 1000, 405)})
        lines = gate.report_lines(data)
        assert lines[0].startswith('TOTAL trader/')
        assert 'stmts   5339' in lines[0]
        text = '\n'.join(lines)
        assert 'ORDER PATH TOTAL' in text
        order_total = next(line for line in lines if line.startswith('ORDER PATH TOTAL'))
        assert 'stmts   5201' in order_total and 'not executed: 1440 statements, 595 branches' in order_total
        # packages are listed largest first
        packages = lines[lines.index('== by package') + 1:lines.index('== the order path, file by file') - 1]
        assert [line.split()[0] for line in packages] == ['trader/trading', 'trader/sdk.py', 'trader/tools']


class TestTheRealTool:
    """One real, partial measurement: the JSON this gate reads is the JSON coverage writes."""

    @pytest.mark.timeout(240)
    def test_a_partial_run_is_readable_and_is_refused_by_check_and_baseline(self, tmp_path):
        env = dict(os.environ, MMR_COVERAGE_DIR=str(tmp_path))
        script = str(REPO / 'scripts' / 'coverage_gate.py')
        run = subprocess.run([sys.executable, script, 'run', 'tests/test_order_math.py', '-q', '-p', 'no:cacheprovider'],
                             cwd=REPO, env=env, capture_output=True, text=True)
        assert run.returncode == 0, run.stdout + run.stderr
        meta = json.loads((tmp_path / 'run.json').read_text())
        assert meta['full_suite'] is False and meta['suite_exit'] == 0 and meta['report_exit'] == 0
        assert meta['fingerprint'] == meta['fingerprint_after']
        data = json.loads((tmp_path / 'coverage.json').read_text())
        assert data['meta']['branch_coverage'] is True
        summary = data['files']['trader/trading/order_math.py']['summary']
        for key in ('num_statements', 'missing_lines', 'num_branches', 'missing_branches'):
            assert isinstance(summary[key], int), key
        assert summary['num_statements'] > 0

        report = subprocess.run([sys.executable, script, 'report'], cwd=REPO, env=env, capture_output=True, text=True)
        assert report.returncode == 0
        assert 'NOTE: this measurement is partial' in report.stdout
        assert 'ORDER PATH TOTAL' in report.stdout

        functions = subprocess.run([sys.executable, script, 'functions', 'trader/trading/trading_runtime.py', '--top', '3'],
                                   cwd=REPO, env=env, capture_output=True, text=True)
        assert functions.returncode == 0
        assert functions.stdout.startswith('NOTE: this measurement is partial')
        assert '\n== trader/trading/trading_runtime.py:' in functions.stdout

        for command in ('check', 'baseline'):
            refused = subprocess.run([sys.executable, script, command], cwd=REPO, env=env, capture_output=True, text=True)
            assert refused.returncode == 1, command
            assert 'PARTIAL' in refused.stderr or 'no baseline' in refused.stderr, refused.stderr

    def test_the_measurement_directory_is_git_ignored(self):
        ignored = (REPO / '.gitignore').read_text().splitlines()
        assert '.coverage_gate/' in ignored
