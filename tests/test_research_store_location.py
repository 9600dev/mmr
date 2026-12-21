"""Where the research stores keep their rows: today, the trading database.

`config_defaults/trader.yaml` gives two database files and one reason for
having two: `history_duckdb_path` is "separate ... avoids lock contention with
trading services". The other, `duckdb_path`, is the file the risk gate reads
on the trader's event loop for every opening order and the executor reads
before every exit (tests/test_order_path_read_during_backup.py).

Backtest results, sweep bookkeeping and gauntlet verdicts are research
output. A sweep persists one row per run from up to 16 concurrent child
processes; each holds the file while it writes. Every one of those stores is
constructed on `duckdb_path` - the TRADING file (gap G109 / X05-D29): measured
with four writers, the gate's read went from 8 ms to a median of 81 ms and a
maximum of 1.4 s, on the event loop.

Nothing said where these stores may live. This file does, in two parts:

  * a PIN of today's wiring: every place a research store is constructed, and
    the configuration key its path comes from - so that a change of location
    is a decision, and a new call site is seen;
  * the property the assessment asks for - no research store can hold a lock
    an order-path read needs - which today's wiring violates. Moving the
    stores is owner decision 20; until it is taken the property is a strict
    expected failure.
"""
import argparse
import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

import trader
from trader import mmr_cli as cli
from trader.container import Container
from trader.data import backtest_store

PACKAGE = Path(trader.__file__).resolve().parent
RESEARCH_STORES = {'BacktestStore', 'GauntletStore'}
TRADING_DATABASE_KEY, HISTORY_DATABASE_KEY = 'duckdb_path', 'history_duckdb_path'


def _constructions() -> list:
    """(module, function, store, where the path argument comes from) for every
    construction of a research store in the package, outside the stores' own
    modules."""
    found = []
    for path in sorted(PACKAGE.rglob('*.py')):
        module = str(path.relative_to(PACKAGE.parent))
        if module in ('trader/data/backtest_store.py', 'trader/data/gauntlet_store.py'):
            continue
        tree = ast.parse(path.read_text())
        parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in RESEARCH_STORES):
                continue
            function = node
            while function in parent and not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                function = parent[function]
            assert isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)), f'{module}:{node.lineno}'
            argument, = node.args
            source = ast.unparse(argument)
            if isinstance(argument, ast.Name):
                if argument.id in [a.arg for a in function.args.args + function.args.kwonlyargs]:
                    source = 'parameter ' + argument.id
                else:
                    bound = [ast.unparse(statement.value) for statement in ast.walk(function)
                             if isinstance(statement, ast.Assign)
                             and any(isinstance(target, ast.Name) and target.id == argument.id
                                     for target in statement.targets)]
                    assert len(set(bound)) == 1, f'{module}:{node.lineno}: {argument.id} is bound {len(bound)} ways'
                    source = bound[0]
            found.append((module, function.name, node.func.id, source))
    return sorted(found)


# Every construction of a research store, and the expression its path is.
TODAY = sorted([
    ('trader/mmr_cli.py', '_gauntlet_check_dsr', 'BacktestStore', 'parameter duckdb_path'),
    ('trader/mmr_cli.py', '_gauntlet_check_psr', 'BacktestStore', 'parameter duckdb_path'),
    ('trader/mmr_cli.py', '_gauntlet_edge_for', 'GauntletStore', '_gauntlet_db_path()'),
    ('trader/mmr_cli.py', '_gauntlet_edges_for_names', 'GauntletStore', '_gauntlet_db_path()'),
    ('trader/mmr_cli.py', '_gauntlet_pass_refusal', 'GauntletStore', '_gauntlet_db_path()'),
    ('trader/mmr_cli.py', '_handle_backtest', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_backtest_sweep', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_backtests', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_strategies_gauntlet', 'GauntletStore', '_gauntlet_db_path()'),
    ('trader/mmr_cli.py', '_handle_sweep_list', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_sweep_overfit', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_sweep_run', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_sweep_show', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/mmr_cli.py', '_handle_sweep_watch', 'BacktestStore', "cfg.get('duckdb_path', '')"),
    ('trader/strategy/strategy_runtime.py', '_gauntlet_allows_arming', 'GauntletStore',
     "getattr(self, 'duckdb_path', '') or ''"),
])


def test_today_every_research_store_is_opened_on_the_trading_database():
    """PIN of today's wiring (owner decision 20), not a requirement. A new
    call site, or one that moved to another file, fails here on purpose."""
    assert _constructions() == TODAY


@pytest.fixture
def two_databases(tmp_path, monkeypatch):
    config = {TRADING_DATABASE_KEY: str(tmp_path / 'mmr.duckdb'),
              HISTORY_DATABASE_KEY: str(tmp_path / 'mmr_history.duckdb')}
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    return config


def test_today_the_gauntlet_and_the_sweep_handlers_resolve_that_key_to_the_trading_file(two_databases, monkeypatch,
                                                                                     capsys):
    """The same pin, behaviourally, for the two forms the table above cannot
    follow by reading: the helper, and a handler run for real."""
    assert cli._gauntlet_db_path() == two_databases[TRADING_DATABASE_KEY]

    opened = []
    real = backtest_store.BacktestStore.__init__
    monkeypatch.setattr(backtest_store.BacktestStore, '__init__',
                        lambda self, path: opened.append(path) or real(self, path))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_sweep_list(argparse.Namespace(limit=5))
    capsys.readouterr()

    assert opened == [two_databases[TRADING_DATABASE_KEY]]
    assert Path(two_databases[TRADING_DATABASE_KEY]).exists(), 'the sweep table was not created in the trading file'
    assert not Path(two_databases[HISTORY_DATABASE_KEY]).exists()


def test_the_strategy_runtime_reads_gauntlet_verdicts_from_the_file_the_cli_writes_them_to():
    """Arming is 'no hash, no live': a verdict written somewhere the runtime
    does not look would disarm every strategy (or, read from a stale copy,
    arm one). Wherever the store lives, writer and reader must agree."""
    by_function = {function: source for _, function, store, source in _constructions() if store == 'GauntletStore'}
    assert by_function['_handle_strategies_gauntlet'] == by_function['_gauntlet_pass_refusal'] == '_gauntlet_db_path()'
    assert f"'{TRADING_DATABASE_KEY}'" in by_function['_gauntlet_allows_arming']
    assert HISTORY_DATABASE_KEY not in by_function['_gauntlet_allows_arming']


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='decision needed: 20 - where the research stores live. Every BacktestStore / GauntletStore '
                          'is constructed on duckdb_path, the trading database the risk gate and the executor read '
                          '(X05 missing property 7: research cannot delay trading)')
def test_no_research_store_can_hold_the_file_an_order_path_read_needs(two_databases, monkeypatch, capsys, tmp_path):
    """Stated as behaviour, so that it passes once the stores have moved,
    however their paths are handed around by then: with a trading file and
    another file configured, a sweep listing, a backtest listing and a
    gauntlet run (its PSR and DSR stages read the backtest table through a
    path handed down as a parameter) open no backtest store on the trading
    file."""
    opened = []
    real = backtest_store.BacktestStore.__init__
    monkeypatch.setattr(backtest_store.BacktestStore, '__init__',
                        lambda self, path: opened.append(Path(path).resolve()) or real(self, path))
    monkeypatch.setattr(cli, '_json_mode', True)
    strategy = tmp_path / 'refused_before_it_is_imported.py'
    strategy.write_text('import os\n\n\nclass Refused:\n    pass\n')      # S1 denies it: no stage imports or runs it

    cli._handle_sweep_list(argparse.Namespace(limit=5))
    cli._handle_backtests(argparse.Namespace(bts_action='list', limit=5))
    cli._handle_strategies_gauntlet(argparse.Namespace(module_path=str(strategy), class_name='Refused'))
    capsys.readouterr()

    if len(opened) < 4:                      # not an AssertionError: the expected failure must not absorb it
        raise RuntimeError(f'the handlers opened {len(opened)} backtest stores: this test has stopped looking')
    trading = Path(two_databases[TRADING_DATABASE_KEY]).resolve()
    on_the_trading_file = [path for path in opened if path == trading]
    assert on_the_trading_file == [], (
        f'{len(on_the_trading_file)} of {len(opened)} backtest stores were opened on the trading database')
