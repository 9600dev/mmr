"""scripts/repair_running_totals.py: the stored bars of a vendor that carry the
day's running total get their own volume, and nothing else changes."""

import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

from trader.data.duckdb_store import DuckDBConnection

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts' / 'repair_running_totals.py'
spec = importlib.util.spec_from_file_location('repair_running_totals', SCRIPT)
tool = importlib.util.module_from_spec(spec)
sys.modules['repair_running_totals'] = tool
spec.loader.exec_module(tool)

TRUE = [30_000.0 + 137 * (i * 7919 % 101) for i in range(390)]
TOTAL_AT = 200


@pytest.fixture
def path(tmp_path, monkeypatch):
    path = str(tmp_path / 'history.duckdb')
    db = DuckDBConnection(path)
    db.execute('CREATE TABLE tick_data(symbol VARCHAR, date TIMESTAMPTZ, open DOUBLE, high DOUBLE, low DOUBLE, '
               'close DOUBLE, volume DOUBLE, average DOUBLE, bar_count INTEGER, bar_size VARCHAR, what_to_show INTEGER)',
               fetch='none')
    volumes = list(TRUE)
    volumes[TOTAL_AT] = sum(TRUE[:TOTAL_AT + 1])
    minutes = pd.date_range('2026-12-21 09:30', periods=390, freq='1min', tz='America/New_York')
    rows = [(symbol, str(when), volume, count, size)
            for symbol, count, size in (('9599491', 0, '1 min'), ('4391', None, '1 min'),     # the vendor's
                                        ('5437', 12, '1 min'), ('9599491', 0, '5 mins'))      # IB's; another size
            for when, volume in zip(minutes, volumes)]
    db.execute_atomic(lambda conn: conn.executemany(
        'INSERT INTO tick_data VALUES (?, ?, 1, 1, 1, 1, ?, NULL, ?, ?, 1)', rows))
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: type('C', (), {
        'config': lambda self: {'history_duckdb_path': path}})()))
    return path


def _volumes(path):
    rows = DuckDBConnection(path).execute(
        'SELECT symbol, bar_size, date, volume FROM tick_data ORDER BY symbol, bar_size, date', fetch='all')
    return {(symbol, size, when): volume for symbol, size, when, volume in rows}


def test_a_dry_run_counts_them_and_writes_nothing(path, capsys):
    before = _volumes(path)
    assert tool.main([]) == 0
    said = capsys.readouterr().out
    assert '2026-12        2 bar(s) of    2 instrument(s)' in said and '2 bar(s) with a running total (dry run' in said
    assert _volumes(path) == before
    assert DuckDBConnection(path).execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'repaired_running_totals'", fetch='all') == [(0,)]


def test_the_repair_changes_those_bars_keeps_what_they_held_and_finds_none_again(path, capsys):
    before = _volumes(path)
    tool.main(['--apply'])
    changed = {key: (before[key], volume) for key, volume in _volumes(path).items() if volume != before[key]}
    assert sorted((symbol, size) for symbol, size, _ in changed) == [('4391', '1 min'), ('9599491', '1 min')]
    assert all(own == pytest.approx(TRUE[TOTAL_AT]) for _, own in changed.values())
    kept = DuckDBConnection(path).execute('SELECT symbol, date, reported, own FROM repaired_running_totals', fetch='all')
    assert {(symbol, '1 min', when): (reported, own) for symbol, when, reported, own in kept} == changed
    capsys.readouterr()
    tool.main(['--apply'])
    assert capsys.readouterr().out.startswith('0 bar(s)')
    assert len(DuckDBConnection(path).execute('SELECT * FROM repaired_running_totals', fetch='all')) == 2


def test_nothing_is_written_when_a_bar_is_not_what_it_was(path):
    before = _volumes(path)

    db = DuckDBConnection(path)
    totals = tool.find(db, '2026-01-01')
    totals.loc[0, 'reported'] += 1
    with pytest.raises(RuntimeError, match='2 bar.s. to repair and 1 changed'):
        db.execute_atomic(lambda conn: tool.repair(conn, totals))
    assert _volumes(path) == before


def test_since_leaves_earlier_bars_alone(path, capsys):
    tool.main(['--since', '2026-12-22'])
    assert capsys.readouterr().out.startswith('0 bar(s)')
