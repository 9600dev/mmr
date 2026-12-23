"""`mmr backtests` in text mode still draws every one of its screens (BUG-353).

The file-wide change that draws a table cell as text put calls to the
module's one-argument ``_cell`` into the `show` and `confidence` branches of
``_handle_backtests`` - a function whose `list` branch defined a helper of the
same name. A name a function defines anywhere is local to all of it, so both
screens raised before printing a row (`show`: NameError; `confidence`:
UnboundLocalError, for a run that exists and for one that does not), and no
test ran either screen in text mode.

Here the real handler draws each screen over a scratch ``BacktestStore``.
"""
from __future__ import annotations

import argparse
import datetime as dt
import symtable

import pytest
from rich.console import Console

from trader import container, mmr_cli
from trader.data.backtest_store import BacktestRecord, BacktestStore


def _record(class_name: str = 'RSIStrategy') -> BacktestRecord:
    return BacktestRecord(
        strategy_path='strategies/rsi.py', class_name=class_name, conids=[265598], universe='',
        start_date=dt.datetime(2024, 1, 1), end_date=dt.datetime(2024, 12, 31), bar_size='1 day',
        initial_capital=100_000.0, fill_policy='next_open', slippage_bps=1.0,
        commission_per_share=0.005, params={'period': 14}, code_hash='abc123', total_trades=42,
        total_return=0.05, sharpe_ratio=1.2, max_drawdown=-0.08, win_rate=0.55,
        final_equity=105_000.0, note='')


class _Container:
    def __init__(self, path: str):
        self._path = path

    def config(self):
        return {'duckdb_path': self._path}


@pytest.fixture
def two_runs(tmp_path, monkeypatch):
    path = str(tmp_path / 'bt.duckdb')
    store = BacktestStore(path)
    store.add(_record())
    store.add(_record('Odd [/x] [b]'))
    monkeypatch.setattr(container.Container, 'instance', classmethod(lambda cls: _Container(path)))
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    return store


def _draw(capsys, **action) -> str:
    args = argparse.Namespace(strategy=None, limit=25, sort_by='score', all=False, card=False,
                              sweep=None, class_name=None, **action)
    mmr_cli._handle_backtests(args)
    return ' '.join(capsys.readouterr().out.split())


def test_show_draws_a_run_in_text_mode(two_runs, capsys):
    out = _draw(capsys, bts_action='show', run_id=1, include_raw=False)
    assert 'RSIStrategy' in out and 'strategies/rsi.py' in out


def test_confidence_draws_its_rows_in_text_mode(two_runs, capsys):
    out = _draw(capsys, bts_action='confidence', run_ids=[1, 2])
    assert 'Confidence — 2 run(s)' in out and 'RSIStrategy' in out and 'period=14' in out
    assert 'Odd [/x] [b]' in out          # a stored class name is a cell of text


def test_confidence_draws_the_row_of_a_run_it_did_not_find(two_runs, capsys):
    out = _draw(capsys, bts_action='confidence', run_ids=[999])
    assert 'Confidence — 1 run(s)' in out and 'not found' in out


@pytest.mark.parametrize('action, shown', [(dict(bts_action='list'), 'RSIStrategy'),
                                           (dict(bts_action=None), 'RSIStrategy'),
                                           (dict(bts_action='compare', run_ids=[1, 2]), 'Backtest Comparison')],
                         ids=['list', 'bare', 'compare'])
def test_the_other_screens_draw_as_they_did(two_runs, capsys, action, shown):
    """Controls: these three passed before and after."""
    assert shown in _draw(capsys, **action)


def test_a_comparison_names_every_run_on_a_narrow_screen(two_runs, capsys, monkeypatch):
    """The run's own number was the column that was squeezed to nothing."""
    monkeypatch.setattr(mmr_cli, 'console', Console(width=60, no_color=True))
    out = _draw(capsys, bts_action='compare', run_ids=[2, 1])
    assert '┃ run ┃ #2 ┃ #1 ┃' in out and '│ class │ Odd [/x] [b] │ RSIStrategy │' in out
    assert '│ note │' not in out          # a figure no run has takes no row


def test_no_function_of_the_command_line_redefines_the_text_cell():
    """The shape of the defect, over the whole module: ``_cell`` and ``escape``
    are the module's own in every function, so a call to either anywhere means
    the one that draws text."""
    with open(mmr_cli.__file__) as source:
        top = symtable.symtable(source.read(), mmr_cli.__file__, 'exec')
    shadowed = []

    def walk(table, trail):
        for child in table.get_children():
            here = trail + [child.get_name()]
            if child.get_type() == 'function':
                shadowed.extend(('.'.join(here), symbol.get_name()) for symbol in child.get_symbols()
                                if symbol.get_name() in ('_cell', 'escape')
                                and (symbol.is_local() or symbol.is_free()))
            walk(child, here)

    walk(top, [])
    assert shadowed == []
