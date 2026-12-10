"""A restore is the snapshot: the first open of every restored file reads its rows.

`restore_snapshot` verifies each database against the checksum recorded when
the snapshot was taken, twice, and publishes it into a target it has checked
is empty. What a service then reads is decided by one more thing: what else
is lying beside the file. SQLite and DuckDB both keep a write-ahead log in a
SIDECAR (`<name>-wal` / `<name>-shm`, `<name>.wal`) and replay it on the next
open.

The emptiness rule looks for `*.duckdb`, `*.sqlite3` and the marker. A data
directory that lost its databases but kept their sidecars - what is left when
the files are deleted by exactly that pattern after an unclean stop - is
"empty", and (BUG-84, reproduced):

  * the stale SQLite log is replayed over the verified journal on its first
    open: intents, claims and reserved order ids that are in NO snapshot, with
    `integrity_check` saying ok;
  * the stale DuckDB log makes the verified trading database unopenable.

Both are pinned here as strict expected failures stating the correct
behaviour, beside the half of the property that holds today: into a clean
target, every restored file opens to exactly the snapshot's rows.
"""
import shutil
import signal
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from trader.data.db_backup import RESTORE_MARKER, restore_snapshot, run_backup
from trader.data.execution_journal import ExecutionJournal

BUG_84 = ('BUG-84: restore_snapshot accepts a target that still holds the lost database\'s WAL sidecars; the stale '
          'log is replayed over (SQLite) or breaks (DuckDB) the verified restored file on its first open')


def _positions(path) -> list:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute('SELECT strategy, conid, quantity, status FROM auto_exec_positions ORDER BY conid').fetchall()
    finally:
        con.close()


def _intents(database) -> list:
    """Through the class the services use - which is what replays a log."""
    journal = ExecutionJournal(str(database))
    try:
        with journal.transaction() as conn:
            assert conn.execute('PRAGMA integrity_check').fetchall()[0][0] == 'ok'
            return [(row['intent_id'], row['kind'], row['status']) for row in
                    conn.execute('SELECT intent_id, kind, status FROM execution_intents ORDER BY intent_id')]
    finally:
        journal.close()


class Lost:
    """A data directory as it was when the snapshot was taken, the snapshot,
    and what an unclean stop left of the databases AFTER it."""

    def __init__(self, root: Path):
        self.data = root / 'data'
        self.data.mkdir()
        self.database = self.data / 'mmr.duckdb'
        con = duckdb.connect(str(self.database))
        con.execute('CREATE TABLE auto_exec_positions(strategy VARCHAR, conid BIGINT, quantity DOUBLE, status VARCHAR)')
        con.execute("INSERT INTO auto_exec_positions VALUES ('orb_amd', 4391, 140, 'OPEN')")
        con.close()
        self.journal = ExecutionJournal(str(self.database))
        with self.journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('in-the-snapshot', 'orb_amd', 4391, 'OPEN', 'FILLED', "
                         "'{}', 1.0)")
        summary = run_backup(self.data, root / 'backups', name='nightly')
        assert summary['complete']
        self.snapshot = Path(summary['dir'])
        self.snapshot_positions = [('orb_amd', 4391, 140.0, 'OPEN')]
        self.snapshot_intents = [('in-the-snapshot', 'OPEN', 'FILLED')]
        self.sidecars = root / 'left-behind'
        self.sidecars.mkdir()

    def life_after_the_snapshot_in_the_journal(self):
        """400 commits that live in the journal's -wal, and the sidecars as a
        crash leaves them (copied while the connection is still open)."""
        with self.journal.transaction() as conn:
            for index in range(400):
                conn.execute('INSERT INTO execution_intents VALUES (?, ?, ?, ?, ?, ?, ?)',
                             (f'after-the-snapshot-{index:03d}', 'orb_amd', 4391, 'CLOSE', 'WORKING',
                              '{"order_ids": [%d]}' % (1900 + index), 2.0))
        for suffix in ('-wal', '-shm'):
            shutil.copyfile(self.journal.path + suffix, self.sidecars / (Path(self.journal.path).name + suffix))
        assert (self.sidecars / 'mmr.duckdb.execution.sqlite3-wal').stat().st_size > 0

    def life_after_the_snapshot_in_the_database(self):
        """A writer killed with its changes still in mmr.duckdb.wal."""
        self.journal.close()
        child = subprocess.Popen([sys.executable, '-c', (
            'import duckdb, sys, time\n'
            'con = duckdb.connect(sys.argv[1])\n'
            'con.execute("PRAGMA disable_checkpoint_on_shutdown")\n'
            'con.execute("UPDATE auto_exec_positions SET status = \'CLOSED\', quantity = 0")\n'
            'con.execute("INSERT INTO auto_exec_positions VALUES (\'orb_bhp\', 4036812, 7, \'OPEN\')")\n'
            'print("written", flush=True)\n'
            'time.sleep(600)\n'), str(self.database)], stdout=subprocess.PIPE, text=True)
        try:
            assert child.stdout.readline().strip() == 'written'
        finally:
            child.send_signal(signal.SIGKILL)
            child.wait(30)
            child.stdout.close()
        wal = Path(str(self.database) + '.wal')
        assert wal.exists() and wal.stat().st_size > 0, 'the killed writer left no write-ahead log'
        shutil.copyfile(wal, self.sidecars / 'mmr.duckdb.wal')

    def target_holding(self, root: Path, *names: str) -> Path:
        target = root / 'volume'
        target.mkdir()
        for name in names:
            shutil.copyfile(self.sidecars / name, target / name)
        return target


@pytest.fixture
def lost(tmp_path):
    scenario = Lost(tmp_path)
    yield scenario
    scenario.journal.close()


# ── what holds today ─────────────────────────────────────────────────────────

def test_into_a_clean_target_every_restored_file_opens_to_exactly_the_snapshots_rows(lost, tmp_path):
    lost.life_after_the_snapshot_in_the_journal()            # the live files moved on; the snapshot did not
    target = tmp_path / 'volume'

    restore_snapshot(lost.snapshot, target)

    assert sorted(path.name for path in target.iterdir()) == [
        RESTORE_MARKER, 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3']
    assert _positions(target / 'mmr.duckdb') == lost.snapshot_positions
    assert _intents(target / 'mmr.duckdb') == lost.snapshot_intents
    assert len(_intents(lost.database)) == 401, 'the fixture did not move on after the snapshot'


def test_a_snapshot_carries_no_sidecar_of_its_own(lost):
    """So the only sidecars a restore can meet are ones already in the target."""
    lost.life_after_the_snapshot_in_the_journal()
    again = run_backup(lost.data, lost.snapshot.parent, name='again')

    assert again['complete']
    assert sorted(path.name for path in Path(again['dir']).iterdir()) == [
        'manifest.json', 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3']
    with sqlite3.connect(Path(again['dir']) / 'mmr.duckdb.execution.sqlite3') as copy:
        assert copy.execute('SELECT count(*) FROM execution_intents').fetchone() == (401,), (
            'commits still in the live -wal are missing from the snapshot')


# ── BUG-84 ───────────────────────────────────────────────────────────────────

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_84)
@pytest.mark.parametrize('left', [
    ('mmr.duckdb.execution.sqlite3-wal',),
    ('mmr.duckdb.execution.sqlite3-wal', 'mmr.duckdb.execution.sqlite3-shm'),
])
def test_a_journal_restored_beside_the_lost_journals_log_is_still_the_snapshot(lost, tmp_path, left):
    """Either the target is refused, or the journal's first open reads the
    snapshot's rows and nothing else."""
    lost.life_after_the_snapshot_in_the_journal()
    target = lost.target_holding(tmp_path, *left)

    try:
        restore_snapshot(lost.snapshot, target)
    except FileExistsError:
        assert not (target / 'mmr.duckdb.execution.sqlite3').exists()
        return
    read = _intents(target / 'mmr.duckdb')
    stale = [row for row in read if row not in lost.snapshot_intents]
    assert read == lost.snapshot_intents, (
        f'{len(stale)} rows that are in no snapshot were replayed onto the verified journal, e.g. {stale[:2]}')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_84)
def test_a_database_restored_beside_the_lost_databases_log_is_still_the_snapshot(lost, tmp_path):
    lost.life_after_the_snapshot_in_the_database()
    target = lost.target_holding(tmp_path, 'mmr.duckdb.wal')

    try:
        restore_snapshot(lost.snapshot, target)
    except FileExistsError:
        assert not (target / 'mmr.duckdb').exists()
        return
    try:
        read, failure = _positions(target / 'mmr.duckdb'), None
    except duckdb.Error as ex:
        read, failure = None, str(ex).splitlines()[0]
    assert failure is None, f'the verified restored database cannot be opened: {failure}'
    assert read == lost.snapshot_positions


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_84)
@pytest.mark.parametrize('sidecar', ['mmr.duckdb.execution.sqlite3-wal', 'mmr.duckdb.execution.sqlite3-shm',
                                     'mmr.duckdb.wal', 'mmr_history.duckdb.wal', 'other.sqlite3-wal'])
def test_a_target_holding_a_database_sidecar_is_not_empty(lost, tmp_path, sidecar):
    """The refusal itself, for each kind of sidecar: a log with no database
    beside it belongs to a database that is gone, and is not ours to replay."""
    target = tmp_path / 'volume'
    target.mkdir()
    (target / sidecar).write_bytes(b'left by an unclean stop')

    refused = False
    try:
        restore_snapshot(lost.snapshot, target)
    except FileExistsError:
        refused = True
    assert refused, f'a target holding {sidecar} was treated as empty and restored into'
