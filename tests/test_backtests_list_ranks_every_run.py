"""`mmr backtests` ranks every run and then cuts to `--limit`.

It ranked the newest 100 (or four times the limit) and cut that. A sweep
persists its runs in the order they finish, so the best cell of a 495-run
sweep was missing from `backtests list --sweep N`, the command the sweep's own
digest names, whenever it was not among the last hundred to finish.
"""

import argparse
import dataclasses
import datetime as dt
import json

import pytest

from trader import container, mmr_cli
from trader.data.backtest_store import BacktestRecord, BacktestStore

RUNS = 130

DULL = BacktestRecord(
    strategy_path='strategies/orb.py', class_name='Orb', conids=[265598], universe='',
    start_date=dt.datetime(2026, 1, 1), end_date=dt.datetime(2026, 12, 1), bar_size='1 min',
    initial_capital=100_000.0, fill_policy='next_open', slippage_bps=1.0,
    commission_per_share=0.005, params={}, code_hash='abc', total_trades=120, total_return=0.0,
    sharpe_ratio=0.1, max_drawdown=-0.1, win_rate=0.5, final_equity=100_000.0, sortino_ratio=0.1,
    profit_factor=1.0, expectancy_bps=0.0, note='', sweep_id=7,
    trades_json='[{"conid": 1}]', equity_curve_json='[{"value": 1.0}]')
BEST = dataclasses.replace(DULL, total_return=0.2, sharpe_ratio=2.5, sortino_ratio=3.0,
                           max_drawdown=-0.02, profit_factor=2.5, expectancy_bps=40.0)


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = str(tmp_path / 'bt.duckdb')
    store = BacktestStore(path)
    assert store.add(BEST) == 1                      # the first cell to finish
    for _ in range(RUNS - 1):
        store.add(DULL)
    monkeypatch.setattr(container.Container, 'instance', classmethod(
        lambda cls: argparse.Namespace(config=lambda: {'duckdb_path': path})))
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    return store


def _listed(capsys, *argv):
    mmr_cli._handle_backtests(mmr_cli.build_parser().parse_args(['backtests', *argv]))
    line, = [x for x in capsys.readouterr().out.splitlines() if x.startswith('{')]
    return [run['id'] for run in json.loads(line)['data']]


@pytest.mark.parametrize('argv', [['list', '--sweep', '7'], ['--sweep', '7'], []])
def test_the_best_run_leads_the_list_however_early_it_finished(store, capsys, argv):
    ids = _listed(capsys, *argv)
    assert ids[0] == 1 and len(ids) == 25


def test_the_worst_run_leads_an_ascending_list(store, capsys):
    store.add(dataclasses.replace(DULL, sweep_id=None))
    assert 1 not in _listed(capsys, '--sweep', '7', '--asc', '--limit', str(RUNS - 1))


def test_a_list_without_detail_is_the_same_runs_without_their_two_large_columns(store):
    whole, light = store.list(limit=None), store.list(limit=None, with_detail=False)
    assert len(whole) == RUNS and all(r.trades_json and r.equity_curve_json for r in whole)
    assert light == [dataclasses.replace(r, trades_json='', equity_curve_json='') for r in whole]
