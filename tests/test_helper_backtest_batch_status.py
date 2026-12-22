"""The batch and sweep helpers say which backtests did not run. (CLIENT-3, review of
2026-12-22)

The JSON helper beneath them does not raise: a command that outlived its budget is
answered `{"data": null, "timed_out": true}` and one the CLI refused `{"success": false}`.
`backtest_batch` waited for an exception, so both came back as "ok"; a parallel sweep counted
them as successful runs with no figures, which score 0 - above every combination that lost
money. A child killed without a word ended the whole sweep.
"""
from __future__ import annotations

import asyncio
import json
import subprocess
from types import SimpleNamespace

from agent_surface_harness import (load_helpers, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process)

LOSING, TIMES_OUT, REFUSED, KILLED = 10, 20, 30, 40


def _answer(run):
    period = json.loads(run.cli_argv[run.cli_argv.index('--params') + 1])['PERIOD']
    if period == TIMES_OUT:
        raise subprocess.TimeoutExpired(run.cli_argv, 1)
    if period == REFUSED:
        return SimpleNamespace(stdout=json.dumps({'success': False, 'message': 'No data for conId 1'}), stderr='',
                               returncode=1)
    if period == KILLED:
        return SimpleNamespace(stdout='', stderr='Killed', returncode=137)
    summary = {'run_id': 7, 'applied_params': {'PERIOD': period}, 'total_return': -0.08, 'sortino_ratio': -1.4,
               'profit_factor': 0.7, 'total_trades': 41, 'max_drawdown': -0.12}
    return SimpleNamespace(stdout=json.dumps({'data': {'summary': summary}, 'title': 'Backtest'}), stderr='',
                           returncode=0)


def _helpers():
    module, _ = load_helpers(respond=_answer)
    return module.MMRHelpers


def test_a_batch_tells_a_run_from_a_timeout_and_from_a_refusal():
    jobs = [dict(strategy_path='/s.py', class_name='C', conids=[1], params={'PERIOD': p})
            for p in (LOSING, TIMES_OUT, REFUSED, KILLED)]
    entries = json.loads(asyncio.run(_helpers().backtest_batch(jobs)))['data']
    assert [entry['status'] for entry in entries] == ['ok', 'timeout', 'error', 'error']
    assert [entry['input'] for entry in entries] == jobs
    assert entries[0]['result']['data']['summary']['run_id'] == 7
    assert 'timed out after 300s' in entries[1]['error']
    assert 'No data for conId 1' in entries[2]['error'] and 'Killed' in entries[3]['error']


def test_a_sweep_ranks_only_the_runs_that_ran():
    sweep = json.loads(asyncio.run(_helpers().backtest_sweep(
        '/s.py', 'C', {'PERIOD': [LOSING, TIMES_OUT, REFUSED, KILLED]}, conids=[1], concurrency=4)))['data']
    assert (sweep['total_combinations'], sweep['successful'], sweep['failed']) == (4, 1, 3)
    assert [(row['params'], row['run_id']) for row in sweep['leaderboard']] == [({'PERIOD': LOSING}, 7)]
    assert [error['params']['PERIOD'] for error in sweep['errors']] == [TIMES_OUT, REFUSED, KILLED]
    assert 'No data for conId 1' in sweep['errors'][1]['error']
