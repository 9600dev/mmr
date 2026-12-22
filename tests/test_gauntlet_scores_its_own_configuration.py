"""The gauntlet's PSR and DSR are those of the configuration it was asked about.

Both stages took the last run saved for the source file, whatever its
parameters: after a sweep, the grid cell that finished last. A configuration
that loses money passed `--min-dsr` on the Sharpe of another cell
(docs/AUDIT_2026-12-22.md, RESEARCH-2).
"""
import datetime as dt
import json
from pathlib import Path

import numpy as np
import pytest

from trader import mmr_cli as cli
from trader.data.backtest_store import BacktestRecord, BacktestStore, compute_strategy_hash

ORB = Path(__file__).resolve().parent.parent / 'strategies' / 'opening_range_breakout.py'
START = dt.datetime(2026, 1, 2)
LIVE = {'_execution_mode': 'live', '_trade_notional': 2000.0}


def _add(db, params, drift, *, seed=1, class_name='OpeningRangeBreakout', bar_size='1 min',
         code_hash=None, conids=(1,)):
    returns = np.random.default_rng(seed).normal(0, 0.005, 250)
    returns += drift - returns.mean()
    equity = 1e5 * np.cumprod(1 + returns)
    return BacktestStore(db).add(BacktestRecord(
        strategy_path=str(ORB), class_name=class_name, conids=list(conids), universe='',
        start_date=START, end_date=START, bar_size=bar_size, initial_capital=1e5,
        fill_policy='next_open', slippage_bps=1.0, commission_per_share=0.005, params=params,
        code_hash=code_hash or compute_strategy_hash(str(ORB)),
        sharpe_ratio=float(returns.mean() / returns.std() * 252 ** 0.5), total_trades=80,
        equity_curve_json=json.dumps([
            {'timestamp': (START + dt.timedelta(days=i)).isoformat(), 'value': float(v)}
            for i, v in enumerate(equity)])))


@pytest.fixture(autouse=True)
def safety_stages_pass(monkeypatch):
    """S2 and S3 have tests of their own and take most of a minute."""
    monkeypatch.setattr(cli, '_gauntlet_check_lookahead', lambda *a, **k: {'status': 'pass'})
    monkeypatch.setattr(cli, '_gauntlet_run_battery', lambda *a, **k: {'status': 'pass'})


def _run(db, params=None, **kwargs):
    kwargs.setdefault('min_psr', 0.95)
    kwargs.setdefault('min_dsr', 0.9)
    return cli._gauntlet_run(ORB, 'OpeningRangeBreakout', db, params=params, **kwargs)


def _statuses(result):
    return result['checks']['s4_psr']['status'], result['checks']['s5_dsr']['status']


def test_a_losing_configuration_does_not_pass_on_another_cells_sharpe(tmp_duckdb_path):
    losing = _add(tmp_duckdb_path, {'RANGE_MINUTES': 15, **LIVE}, -0.0006)
    winning = _add(tmp_duckdb_path, {'RANGE_MINUTES': 45, **LIVE}, 0.0012, seed=2)

    result = _run(tmp_duckdb_path, {'RANGE_MINUTES': 15})
    assert result['checks']['s4_psr']['run_id'] == losing
    assert result['checks']['s5_dsr']['run_id'] == losing
    assert _statuses(result) == ('fail', 'fail')
    assert result['verdict'] == 'FAIL'
    assert result['edge_credible'] is False

    result = _run(tmp_duckdb_path, {'RANGE_MINUTES': 45})
    assert result['checks']['s5_dsr']['run_id'] == winning
    assert result['verdict'] == 'PASS'


def test_a_default_stated_in_full_is_the_same_configuration(tmp_duckdb_path):
    run = _add(tmp_duckdb_path, {'RANGE_MINUTES': 30, 'VOLUME_MULT': 1.5, **LIVE}, 0.0012)
    result = _run(tmp_duckdb_path)                      # 30 and 1.5 are the class's own values
    assert result['checks']['s5_dsr']['run_id'] == run
    assert result['verdict'] == 'PASS'


def test_the_session_a_run_did_not_state_is_the_default_one(tmp_duckdb_path):
    _add(tmp_duckdb_path, dict(LIVE), 0.0012)
    result = _run(tmp_duckdb_path, {'SESSION_TZ': 'Australia/Sydney', 'RTH_OPEN_MIN': 600,
                                    'RTH_CLOSE_MIN': 960})
    assert _statuses(result) == ('fail', 'fail')


@pytest.mark.parametrize('stored, says', [
    (dict(params={'RANGE_MINUTES': 45, **LIVE}), '1 with other parameters'),
    (dict(params=dict(LIVE), bar_size='1 day'), '1 at another bar size'),
    (dict(params={}), '1 not run under --live-semantics'),
])
def test_no_run_of_the_configuration_is_said_and_fails_a_gate(tmp_duckdb_path, stored, says):
    _add(tmp_duckdb_path, drift=0.0012, **stored)
    result = _run(tmp_duckdb_path, bar_size='1 min')
    assert _statuses(result) == ('fail', 'fail')
    assert result['verdict'] == 'FAIL'
    for stage in ('s4_psr', 's5_dsr'):
        note = result['checks'][stage]['note']
        assert says in note and '--live-semantics' in note
        assert 'run_id' not in result['checks'][stage]

    recorded = _run(tmp_duckdb_path, bar_size='1 min', min_psr=None, min_dsr=None)
    assert _statuses(recorded) == ('not_evaluated', 'not_evaluated')
    assert recorded['verdict'] == 'PASS'
    assert recorded['edge_credible'] is None


def test_another_class_of_the_same_file_is_not_a_match(tmp_duckdb_path):
    _add(tmp_duckdb_path, dict(LIVE), 0.0012, class_name='AnotherClassInTheFile')
    assert _statuses(_run(tmp_duckdb_path)) == ('fail', 'fail')


def test_two_bar_sizes_are_not_chosen_between(tmp_duckdb_path):
    _add(tmp_duckdb_path, dict(LIVE), 0.0012, bar_size='1 day')
    minute = _add(tmp_duckdb_path, dict(LIVE), 0.0012, bar_size='1 min')
    result = _run(tmp_duckdb_path)
    assert _statuses(result) == ('fail', 'fail')
    assert '--bar-size' in result['checks']['s5_dsr']['note']
    assert _run(tmp_duckdb_path, bar_size='1 min')['checks']['s5_dsr']['run_id'] == minute


def test_a_single_lot_run_is_preferred_and_the_check_says_what_it_scored(tmp_duckdb_path):
    pyramided = _add(tmp_duckdb_path, {'_execution_mode': 'pyramid_fixed'}, 0.0012)
    assert _run(tmp_duckdb_path)['checks']['s5_dsr']['run_id'] == pyramided
    single = _add(tmp_duckdb_path, dict(LIVE), 0.0012, conids=(7,))
    _add(tmp_duckdb_path, {'_execution_mode': 'pyramid_fixed'}, 0.0012)
    check = _run(tmp_duckdb_path)['checks']['s4_psr']
    assert (check['run_id'], check['conids'], check['bar_size'], check['execution_mode']) == (
        single, [7], '1 min', 'live')


def test_the_newest_of_several_matching_runs_is_scored(tmp_duckdb_path):
    _add(tmp_duckdb_path, dict(LIVE), 0.0012)
    newest = _add(tmp_duckdb_path, dict(LIVE), -0.0006)
    result = _run(tmp_duckdb_path)
    assert result['checks']['s5_dsr']['run_id'] == newest
    assert result['verdict'] == 'FAIL'


def test_a_psr_that_cannot_be_computed_fails_its_gate(tmp_duckdb_path):
    BacktestStore(tmp_duckdb_path).add(BacktestRecord(
        strategy_path=str(ORB), class_name='OpeningRangeBreakout', conids=[1], universe='',
        start_date=START, end_date=START, bar_size='1 min', initial_capital=1e5,
        fill_policy='next_open', slippage_bps=1.0, commission_per_share=0.005,
        params=dict(LIVE), code_hash=compute_strategy_hash(str(ORB))))      # --no-save-trades
    assert _statuses(_run(tmp_duckdb_path)) == ('fail', 'fail')
