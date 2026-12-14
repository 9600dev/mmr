"""A restore is the snapshot: the first open of every restored file reads its rows.

`restore_snapshot` verifies each database against the checksum recorded when
the snapshot was taken, twice, and publishes it into a target it has checked
is empty. What a service then reads is decided by one more thing: what else
is lying beside the file. SQLite and DuckDB both keep a write-ahead log in a
SIDECAR (`<name>-wal` / `<name>-shm`, `<name>.wal`) and replay it on the next
open.

The emptiness rule looked for `*.duckdb`, `*.sqlite3` and the marker. A data
directory that lost its databases but kept their sidecars - what is left when
the files are deleted by exactly that pattern after an unclean stop - was
"empty", and (BUG-84, reproduced):

  * the stale SQLite log is replayed over the verified journal on its first
    open: intents, claims and reserved order ids that are in NO snapshot, with
    `integrity_check` saying ok;
  * the stale DuckDB log makes the verified trading database unopenable - or,
    when it was written against an earlier restore of the same snapshot, is
    replayed without a word;
  * a hot rollback journal is rolled back INTO the verified journal (this one
    and the silent replay were found when the defect was triaged).

The first two were pinned here as strict expected failures stating the correct
behaviour, beside the half of the property that held: into a clean target,
every restored file opens to exactly the snapshot's rows. Since the fix
`restore_snapshot` refuses, before it writes anything, a target that holds a
log companion of a database it is about to publish, and names it. The rule is
by NAME, and it is stated in the second half of this file from outside - which
companions, in which shapes, what is still accepted and why that is safe -
together with the property the fix exists for: restore refuses, or the first
open of every restored file reads exactly the snapshot's rows.
"""
import datetime as dt
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from trader.data.db_backup import (ACKNOWLEDGED_MARKER_PREFIX, MANIFEST, RESTORE_MARKER, restore_snapshot,
                                   run_backup)
from trader.data.execution_journal import ExecutionJournal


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


# The log of each database this snapshot holds. The test first asked for the
# wider by-suffix rule as well - a -shm, and the logs of databases the snapshot
# does not hold (`mmr.duckdb.execution.sqlite3-shm`, `mmr_history.duckdb.wal`,
# `other.sqlite3-wal`; `lost` has no mmr_history.duckdb). The owner did not take
# that rule (decision 52 (f): keep the by-name list), so those three parameters
# are gone: each state is accepted, and is pinned as accepted below. The
# assertion is unchanged.
@pytest.mark.parametrize('sidecar', [
    'mmr.duckdb.execution.sqlite3-wal',
    'mmr.duckdb.wal',
])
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


def test_the_log_of_a_stack_database_this_snapshot_does_not_hold_is_left_alone(lost, tmp_path):
    """The rule is about the databases THIS restore publishes, not about the
    names a stack uses: `lost` has no mmr_history.duckdb, so the log beside the
    place one would be is not in the way of anything restored here. (It was a
    parameter of the test above, expected to fail, until the owner kept the
    by-name list; the table of accepted leftovers further down holds a history
    database, so this state is in none of its rows.)"""
    target = tmp_path / 'volume'
    target.mkdir()
    (target / 'mmr_history.duckdb.wal').write_bytes(b'left by an unclean stop')

    restore_snapshot(lost.snapshot, target)

    assert sorted(path.name for path in target.iterdir()) == sorted([
        RESTORE_MARKER, 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3', 'mmr_history.duckdb.wal'])
    assert (target / 'mmr_history.duckdb.wal').read_bytes() == b'left by an unclean stop'
    assert _positions(target / 'mmr.duckdb') == lost.snapshot_positions
    assert _intents(target / 'mmr.duckdb') == lost.snapshot_intents


# ── the rule since the fix: by NAME, for the databases this snapshot publishes ─
#
# Stated from outside: the companions are written out here, not read from the
# module. For a database N of the snapshot, SQLite looks for "N-wal" (replayed)
# and "N-journal" (rolled back in), DuckDB for "N.wal" (replayed, or the open
# fails). Those four names, for the three databases of a stack, are what
# restore_snapshot refuses - for being there, whatever they hold. Everything
# else is left alone, and everything else was measured to leave the first open
# of every restored file equal to the snapshot.

JOURNAL = 'mmr.duckdb.execution.sqlite3'
DATABASES = ['mmr.duckdb', JOURNAL, 'mmr_history.duckdb']
REFUSED_BY_NAME = ['mmr.duckdb.wal', JOURNAL + '-wal', JOURNAL + '-journal', 'mmr_history.duckdb.wal']
OVERWRITE = '^restore refuses to overwrite an existing database or recovery marker$'

POSITIONS = 'SELECT strategy, conid, quantity, status FROM auto_exec_positions ORDER BY conid'
BARS = 'SELECT symbol, day, close FROM bars ORDER BY day'

_DUCKDB_WRITER = ('import duckdb, sys, time\n'
                  'con = duckdb.connect(sys.argv[1])\n'
                  'con.execute("PRAGMA disable_checkpoint_on_shutdown")\n'
                  'for statement in sys.argv[2:]:\n'
                  '    con.execute(statement)\n')
# A transaction large enough for SQLite to spill its cache: the pre-images are
# synced into "<name>-journal" and the changed pages written into the database
# before any commit - which is what makes the journal HOT when the writer dies.
_ROLLBACK_MODE_WRITER = ('import sqlite3, sys, time\n'
                         'con = sqlite3.connect(sys.argv[1], isolation_level=None)\n'
                         'con.execute("PRAGMA cache_size=1")\n'
                         'con.execute("BEGIN IMMEDIATE")\n'
                         'con.execute("UPDATE execution_intents SET status = \'NEVERX\'")\n'
                         'con.execute("CREATE TABLE filler (x TEXT)")\n'
                         'con.executemany("INSERT INTO filler VALUES (?)", [("z" * 900,) for _ in range(400)])\n')


def _killed(script: str, *arguments) -> None:
    """Run `script` in another process and kill it once it has done its
    writing: a writer that stops without closing, checkpointing or committing
    anything more."""
    child = subprocess.Popen([sys.executable, '-c', script + 'print("written", flush=True)\ntime.sleep(600)\n',
                              *map(str, arguments)], stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == 'written', 'the writer died before it had written'
    finally:
        child.send_signal(signal.SIGKILL)
        child.wait(30)
        child.stdout.close()


class Recovery:
    """The data directory of a stack - trading database, execution journal,
    history database - its snapshot, and one REAL leftover of every kind,
    each written by the engine it belongs to."""

    def __init__(self, root: Path):
        data = root / 'data'
        data.mkdir()
        con = duckdb.connect(str(data / 'mmr.duckdb'))
        con.execute('CREATE TABLE auto_exec_positions(strategy VARCHAR, conid BIGINT, quantity DOUBLE, status VARCHAR)')
        con.execute("INSERT INTO auto_exec_positions VALUES ('orb_amd', 4391, 140, 'OPEN')")
        con.close()
        con = duckdb.connect(str(data / 'mmr_history.duckdb'))
        con.execute('CREATE TABLE bars(symbol VARCHAR, day DATE, close DOUBLE)')
        con.execute("INSERT INTO bars VALUES ('AMD', DATE '2026-12-08', 211.5), ('AMD', DATE '2026-12-09', 214.25)")
        con.close()
        journal = ExecutionJournal(str(data / 'mmr.duckdb'))
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('in-the-snapshot', 'orb_amd', 4391, 'OPEN', 'FILLED', "
                         "'{}', 1.0)")
        summary = run_backup(data, root / 'backups', name='nightly')
        assert summary['complete'] and [item['db'] for item in summary['databases']] == [
            JOURNAL, 'mmr.duckdb', 'mmr_history.duckdb'], 'copied: the journal, then by name'
        self.snapshot = Path(summary['dir'])
        self.rows = {'mmr.duckdb': [('orb_amd', 4391, 140.0, 'OPEN')],
                     JOURNAL: [('in-the-snapshot', 'OPEN', 'FILLED')],
                     'mmr_history.duckdb': [('AMD', dt.date(2026, 12, 8), 211.5), ('AMD', dt.date(2026, 12, 9), 214.25)]}
        left = root / 'left-behind'
        left.mkdir()

        # The lost journal: 50 commits after the snapshot, still in its -wal.
        with journal.transaction() as conn:
            for index in range(50):
                conn.execute('INSERT INTO execution_intents VALUES (?, ?, ?, ?, ?, ?, ?)',
                             (f'after-the-snapshot-{index:02d}', 'orb_amd', 4391, 'CLOSE', 'WORKING', '{}', 2.0))
        self.stale_wal, self.stale_shm = left / 'journal-wal', left / 'journal-shm'
        shutil.copyfile(journal.path + '-wal', self.stale_wal)
        shutil.copyfile(journal.path + '-shm', self.stale_shm)
        journal.close()

        # The lost trading database: a writer killed with its changes in the
        # log. FOREIGN to the snapshot's copy of that database.
        _killed(_DUCKDB_WRITER, data / 'mmr.duckdb', "UPDATE auto_exec_positions SET status = 'CLOSED', quantity = 0")
        self.foreign_wal = left / 'foreign.wal'
        shutil.copyfile(data / 'mmr.duckdb.wal', self.foreign_wal)

        # The redo of a restore: this snapshot was restored once, the services
        # wrote to what they found and were killed. Those logs MATCH the
        # snapshot's copies - byte for byte the files a second restore publishes.
        earlier = root / 'an-earlier-restore'
        restore_snapshot(self.snapshot, earlier)
        _killed(_DUCKDB_WRITER, earlier / 'mmr.duckdb',
                "UPDATE auto_exec_positions SET status = 'CLOSED', quantity = 0",
                "INSERT INTO auto_exec_positions SELECT 'orb_bhp', 4036812 + i, 7, 'OPEN' FROM range(498) t(i)")
        _killed(_DUCKDB_WRITER, earlier / 'mmr_history.duckdb', 'DELETE FROM bars')
        self.matching_wal = {}
        for name in ('mmr.duckdb', 'mmr_history.duckdb'):
            self.matching_wal[name] = left / f'matching-{name}.wal'
            shutil.copyfile(earlier / (name + '.wal'), self.matching_wal[name])
            assert self.matching_wal[name].stat().st_size > 0

        # A hot rollback journal. A restored journal is in rollback mode until
        # ExecutionJournal opens it; a tool that writes to it as it is, commits
        # ('CLOSED' is the lost journal's last word) and dies inside its next
        # transaction leaves "<name>-journal" with the pages as they were.
        tool = root / 'written-in-rollback-mode'
        tool.mkdir()
        shutil.copyfile(self.snapshot / JOURNAL, tool / JOURNAL)
        with sqlite3.connect(tool / JOURNAL) as writer:
            assert writer.execute('PRAGMA journal_mode').fetchone() == ('delete',)
            writer.execute("UPDATE execution_intents SET status = 'CLOSED'")
        writer.close()
        _killed(_ROLLBACK_MODE_WRITER, tool / JOURNAL)
        self.hot_journal = left / 'hot-journal'
        shutil.copyfile(tool / (JOURNAL + '-journal'), self.hot_journal)

        # A journal that is NOT hot: PERSIST mode zeroes its header at commit.
        persist = sqlite3.connect(root / 'persist.sqlite3')
        persist.execute('PRAGMA journal_mode=PERSIST')
        persist.execute('CREATE TABLE t (x)')
        persist.execute('INSERT INTO t VALUES (1)')
        persist.commit()
        persist.close()
        self.zeroed_journal = root / 'persist.sqlite3-journal'
        assert self.zeroed_journal.read_bytes()[:8] == bytes(8) and self.zeroed_journal.stat().st_size > 8

    def real_bytes(self, name: str) -> Path:
        """The engine-written file a leftover called `name` would most
        plausibly be - for a name an engine applies, one it DOES apply."""
        if name.endswith('-wal'):
            return self.stale_wal
        if name.endswith('-shm'):
            return self.stale_shm
        if name.endswith('-journal'):
            return self.hot_journal
        return self.matching_wal['mmr_history.duckdb' if name.startswith('mmr_history') else 'mmr.duckdb']


@pytest.fixture(scope='module')
def recovery(tmp_path_factory):
    return Recovery(tmp_path_factory.mktemp('recovery'))


SHAPES = ['empty', 'garbage', 'real', 'foreign', 'dangling symlink', 'directory']


def _leave(recovery, directory: Path, name: str, shape: str) -> None:
    path = directory / name
    if shape == 'empty':
        path.write_bytes(b'')
    elif shape == 'garbage':
        path.write_bytes(b'left by an unclean stop')
    elif shape == 'real':
        shutil.copyfile(recovery.real_bytes(name), path)
    elif shape == 'foreign':
        shutil.copyfile(recovery.foreign_wal, path)
    elif shape == 'dangling symlink':
        path.symlink_to(directory / 'gone')
    else:
        assert shape == 'directory', shape
        path.mkdir()


def _listing(directory: Path) -> dict:
    """Every entry of `directory` by name, with what it is and what it holds:
    to say that a refused restore left the target exactly as it found it."""
    found = {}
    for path in sorted(directory.iterdir()):
        if path.is_symlink():
            found[path.name] = ('link', os.readlink(path))
        elif path.is_dir():
            found[path.name] = ('directory', sorted(child.name for child in path.iterdir()))
        else:
            found[path.name] = ('file', path.read_bytes())
    return found


def _first_open(directory: Path) -> dict:
    """What the services read: every database of `directory` opened the way
    they open it - read-write, the journal through ExecutionJournal - which
    is what applies a log."""
    read = {}
    for name, query in (('mmr.duckdb', POSITIONS), ('mmr_history.duckdb', BARS)):
        con = duckdb.connect(str(directory / name))
        try:
            read[name] = con.execute(query).fetchall()
        finally:
            con.close()
    read[JOURNAL] = _intents(directory / 'mmr.duckdb')
    return read


def _written_to_and_stopped_uncleanly(directory: Path, scratch: Path) -> Path:
    """One more commit in every database of `directory`, and the directory as
    a crash at that moment leaves it: copied while the writers are still
    connected - nothing checkpointed, nothing closed. Returns the copy, which
    the next open has to recover."""
    crashed = scratch / 'as-a-crash-left-it'
    writers = []
    journal = ExecutionJournal(str(directory / 'mmr.duckdb'))
    try:
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('written-after-the-restore', 'orb_amd', 4391, "
                         "'CLOSE', 'WORKING', '{}', 2.0)")
        for name, statement in (
                ('mmr.duckdb', "INSERT INTO auto_exec_positions VALUES ('written_after_the_restore', 9999, 1, 'OPEN')"),
                ('mmr_history.duckdb', "INSERT INTO bars VALUES ('AMD', DATE '2026-12-10', 216.0)")):
            writers.append(duckdb.connect(str(directory / name)))
            writers[-1].execute(statement)
        shutil.copytree(directory, crashed, symlinks=True)
    finally:
        for writer in writers:
            writer.close()
        journal.close()
    return crashed


def _with_the_write(rows: dict) -> dict:
    return {'mmr.duckdb': rows['mmr.duckdb'] + [('written_after_the_restore', 9999, 1.0, 'OPEN')],
            JOURNAL: rows[JOURNAL] + [('written-after-the-restore', 'CLOSE', 'WORKING')],
            'mmr_history.duckdb': rows['mmr_history.duckdb'] + [('AMD', dt.date(2026, 12, 10), 216.0)]}


def _published_without_looking(recovery, scratch: Path, name: str, source: Path) -> Path:
    """What restore_snapshot did before the fix, by hand: the leftover `name`
    is in the directory, and the verified files are put beside it."""
    directory = scratch / 'published-without-looking'
    directory.mkdir()
    shutil.copyfile(source, directory / name)
    for database in DATABASES:
        shutil.copyfile(recovery.snapshot / database, directory / database)
    return directory


def _volume(tmp_path) -> Path:
    """A volume that lost its databases and nothing else."""
    target = tmp_path / 'volume'
    target.mkdir()
    (target / 'targets').mkdir()
    (target / 'targets' / 'sleeve.json').write_text('{}')
    return target


# ── refused: one example per companion, per database, per shape ──────────────

@pytest.mark.parametrize('shape', ['garbage', 'dangling symlink'])
@pytest.mark.parametrize('companion', REFUSED_BY_NAME)
def test_a_log_companion_of_a_database_in_the_snapshot_is_refused_by_name_and_nothing_is_written(recovery, tmp_path,
                                                                                               companion, shape):
    """As a file and as a dangling symlink (the engine opens the PATH; a link
    to nowhere under that name is in its way, and DuckDB writes its next log
    through it)."""
    target = _volume(tmp_path)
    _leave(recovery, target, companion, shape)
    before = _listing(target)

    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)

    assert str(target / companion) in str(refused.value), 'the refusal does not name the file to move'
    assert _listing(target) == before, 'a refused restore wrote into the target'
    assert sorted(before) == sorted([companion, 'targets']), 'no database, no marker, no staging directory'


def test_the_refusal_names_every_companion_and_says_what_to_do_with_them(recovery, tmp_path):
    """The whole text, once: it is what the operator has in front of them
    when `./docker.sh -u` has stopped."""
    target = _volume(tmp_path)
    for name in [JOURNAL + '-shm', 'notes.txt', *reversed(REFUSED_BY_NAME)]:
        (target / name).write_bytes(b'left by an unclean stop')

    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)

    assert str(refused.value) == (
        'restore found the log of a database beside the place it would publish that database: '
        f'{target}/mmr.duckdb.wal, {target}/{JOURNAL}-wal, {target}/{JOURNAL}-journal, '
        f'{target}/mmr_history.duckdb.wal. SQLite and DuckDB can apply such a file to the restored database the '
        'first time it is opened, and what is read then is not the snapshot that was verified. Nothing was '
        'restored. Stop any service still running on this directory before moving a file; then move or rename '
        'these aside (keep them: they may hold the last commits of the database that was lost) and restore '
        'again. Through docker.sh this directory is inside the database volume, not on the host.')


def test_moving_the_named_companions_aside_is_all_it_takes_and_they_are_kept(recovery, tmp_path):
    """What the refusal tells the operator to do, done."""
    target = _volume(tmp_path)
    _leave(recovery, target, JOURNAL + '-wal', 'real')
    _leave(recovery, target, 'mmr.duckdb.wal', 'real')
    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)
    aside = tmp_path / 'kept-aside'
    aside.mkdir()
    for name in REFUSED_BY_NAME:
        if str(target / name) in str(refused.value):
            (target / name).rename(aside / name)

    restore_snapshot(recovery.snapshot, target)

    assert _first_open(target) == recovery.rows
    assert sorted(path.name for path in aside.iterdir()) == sorted(['mmr.duckdb.wal', JOURNAL + '-wal'])
    assert (aside / (JOURNAL + '-wal')).read_bytes() == recovery.stale_wal.read_bytes()


# ── the two regressions the register did not have ────────────────────────────

def test_regression_a_hot_rollback_journal_is_rolled_into_the_restored_journal_and_is_refused(recovery, tmp_path):
    """Found in triage, not in the register. No log is replayed here: SQLite
    takes "<name>-journal" for the undo of a transaction that died and writes
    its pages back - into a file they were never taken from."""
    by_hand = _published_without_looking(recovery, tmp_path, JOURNAL + '-journal', recovery.hot_journal)
    read = _intents(by_hand / 'mmr.duckdb')
    assert read == [('in-the-snapshot', 'OPEN', 'CLOSED')], (
        'the fixture is no longer the hazard: this journal was not rolled into the verified file')
    assert read != recovery.rows[JOURNAL] and not (by_hand / (JOURNAL + '-journal')).exists(), (
        'integrity_check said ok and the journal is gone: nothing is left to say it happened')

    target = _volume(tmp_path)
    shutil.copyfile(recovery.hot_journal, target / (JOURNAL + '-journal'))
    before = _listing(target)
    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)
    assert str(target / (JOURNAL + '-journal')) in str(refused.value) and _listing(target) == before


@pytest.mark.parametrize('database, read, replayed', [
    ('mmr.duckdb', POSITIONS, 499),            # the snapshot's one row, CLOSED, and 498 that are in no snapshot
    ('mmr_history.duckdb', BARS, 0),           # the snapshot's two bars, deleted
])
def test_regression_a_log_written_against_an_earlier_restore_is_replayed_without_a_word_and_is_refused(
        recovery, tmp_path, database, read, replayed):
    """The redo of a restore. The operator deletes what the first restore
    published and restores the same snapshot again: the files are byte for
    byte the ones the log was written against, so DuckDB does not fail on it
    (as it does on a foreign one) - it replays it."""
    by_hand = _published_without_looking(recovery, tmp_path, database + '.wal', recovery.matching_wal[database])
    con = duckdb.connect(str(by_hand / database))
    try:
        rows = con.execute(read).fetchall()
    finally:
        con.close()
    assert len(rows) == replayed and rows != recovery.rows[database], (
        f'the fixture is no longer the hazard: {len(rows)} rows read where a silent replay leaves {replayed}')

    target = _volume(tmp_path)
    shutil.copyfile(recovery.matching_wal[database], target / (database + '.wal'))
    before = _listing(target)
    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)
    assert str(target / (database + '.wal')) in str(refused.value) and _listing(target) == before


# ── refused although harmless: the rule is the NAME ──────────────────────────

HARMLESS_TODAY = {
    'a zero-length -wal': (JOURNAL + '-wal', lambda recovery, path: path.write_bytes(b'')),
    'a zero-length -journal': (JOURNAL + '-journal', lambda recovery, path: path.write_bytes(b'')),
    'a -journal whose header a commit zeroed': (
        JOURNAL + '-journal', lambda recovery, path: shutil.copyfile(recovery.zeroed_journal, path)),
    'a zero-length .wal': ('mmr.duckdb.wal', lambda recovery, path: path.write_bytes(b'')),
}


@pytest.mark.parametrize('what', sorted(HARMLESS_TODAY))
def test_a_companion_no_engine_would_apply_is_refused_all_the_same_for_being_there(recovery, tmp_path, what):
    """The rule does not read the companion and does not guess what an engine
    will make of it (as compaction's rule for a leftover log does not). These
    four are ignored by today's SQLite and DuckDB - shown first, by hand - and
    are refused by name."""
    name, make = HARMLESS_TODAY[what]
    by_hand = tmp_path / 'published-without-looking'
    by_hand.mkdir()
    make(recovery, by_hand / name)
    for database in DATABASES:
        shutil.copyfile(recovery.snapshot / database, by_hand / database)
    assert _first_open(by_hand) == recovery.rows, (
        f'{what} is no longer ignored by this engine version: the label is stale, the refusal below is not')

    target = _volume(tmp_path)
    make(recovery, target / name)
    before = _listing(target)
    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(recovery.snapshot, target)
    assert str(target / name) in str(refused.value) and _listing(target) == before


# ── accepted: what else can lie in the target, and the restore is the snapshot ─

ACKNOWLEDGED = ACKNOWLEDGED_MARKER_PREFIX + '20261209T031705Z_0a1b2c3d.json'
ACCEPTED = {
    "the lost journal's -shm, alone": [(JOURNAL + '-shm', 'real')],
    'a log that matches the restored trading database, as .wal.checkpoint': [('mmr.duckdb.wal.checkpoint', 'real')],
    'a log that matches the restored trading database, as .wal.recovery': [('mmr.duckdb.wal.recovery', 'real')],
    'a log that matches the restored history database, as .wal.checkpoint': [
        ('mmr_history.duckdb.wal.checkpoint', 'real')],
    "DuckDB's spill directory": [('mmr.duckdb.tmp', 'directory'), ('mmr_history.duckdb.tmp', 'directory')],
    "the lost journal's log under the name of a database the snapshot does not hold": [('other.sqlite3-wal', 'real')],
    'a hot journal under the name of a database the snapshot does not hold': [('other.sqlite3-journal', 'real')],
    'a matching log under the name of a database the snapshot does not hold': [('other.duckdb.wal', 'real')],
    'a file compaction kept': [('mmr.duckdb.pre_compact_20261114T010203Z', 'garbage')],
    'the record of an acknowledged restore': [(ACKNOWLEDGED, 'garbage')],
    'notes': [('notes.txt', 'garbage')],
    'all of them at once': [
        (JOURNAL + '-shm', 'real'), ('mmr.duckdb.wal.checkpoint', 'real'), ('mmr.duckdb.wal.recovery', 'real'),
        ('mmr_history.duckdb.wal.checkpoint', 'real'), ('mmr_history.duckdb.wal.recovery', 'real'),
        ('mmr.duckdb.tmp', 'directory'), ('other.sqlite3-wal', 'real'), ('other.sqlite3-journal', 'real'),
        ('other.duckdb.wal', 'real'), ('mmr.duckdb.pre_compact_20261114T010203Z', 'garbage'),
        (ACKNOWLEDGED, 'garbage'), ('notes.txt', 'garbage')],
}


@pytest.mark.parametrize('what', sorted(ACCEPTED))
def test_a_leftover_no_engine_applies_does_not_stop_a_restore_and_the_restore_is_the_snapshot(recovery, tmp_path,
                                                                                            what):
    """So the rule can neither widen nor narrow unnoticed. A volume that lost
    only its databases (the sleeves' targets live in it) must stay seedable;
    and what is accepted is accepted because the first open - and the open
    after a write and an unclean stop, when an engine looks for its logs
    again - reads the snapshot and nothing else."""
    target = _volume(tmp_path)
    for name, shape in ACCEPTED[what]:
        _leave(recovery, target, name, shape)

    restore_snapshot(recovery.snapshot, target)

    assert (target / RESTORE_MARKER).exists()
    assert _first_open(target) == recovery.rows
    crashed = _written_to_and_stopped_uncleanly(target, tmp_path)
    assert _first_open(crashed) == _with_the_write(recovery.rows), 'something else was recovered with the write'
    assert (target / 'targets' / 'sleeve.json').read_text() == '{}'


@pytest.mark.parametrize('other_name', ['.wal.checkpoint', '.wal.recovery'])
def test_the_log_that_is_replayed_as_wal_is_not_replayed_under_duckdbs_other_names_even_after_a_killed_writer(
        recovery, tmp_path, other_name):
    """The same bytes as in the regression above - a log that MATCHES the
    restored file - under the two other names DuckDB uses beside a database.
    With a writer really killed (not a copy of its files): the next open
    recovers that writer's log and nothing older."""
    target = _volume(tmp_path)
    for database in ('mmr.duckdb', 'mmr_history.duckdb'):
        shutil.copyfile(recovery.matching_wal[database], target / (database + other_name))

    restore_snapshot(recovery.snapshot, target)

    assert _first_open(target) == recovery.rows
    _killed(_DUCKDB_WRITER, target / 'mmr.duckdb',
            "INSERT INTO auto_exec_positions VALUES ('written_after_the_restore', 9999, 1, 'OPEN')")
    _killed(_DUCKDB_WRITER, target / 'mmr_history.duckdb', "INSERT INTO bars VALUES ('AMD', DATE '2026-12-10', 216.0)")
    assert (target / 'mmr.duckdb.wal').stat().st_size > 0, 'the killed writer left no log to recover'
    recovered = _first_open(target)
    expected = _with_the_write(recovery.rows)
    assert (recovered['mmr.duckdb'], recovered['mmr_history.duckdb']) == (
        expected['mmr.duckdb'], expected['mmr_history.duckdb'])


def _ignores_case(directory: Path) -> bool:
    (directory / 'CaseProbe').write_text('x')
    try:
        return (directory / 'caseprobe').exists()
    finally:
        (directory / 'CaseProbe').unlink()


def test_the_filesystem_decides_what_a_companions_name_matches(recovery, tmp_path):
    """The question asked is whether the path the engine will open exists.
    On a volume that ignores case MMR.DUCKDB.WAL is that path; on one that
    does not, it is another file and DuckDB never looks at it."""
    target = _volume(tmp_path)
    shutil.copyfile(recovery.matching_wal['mmr.duckdb'], target / 'MMR.DUCKDB.WAL')

    if _ignores_case(tmp_path):
        with pytest.raises(FileExistsError) as refused:
            restore_snapshot(recovery.snapshot, target)
        assert str(target / 'mmr.duckdb.wal') in str(refused.value)
        assert sorted(path.name for path in target.iterdir()) == ['MMR.DUCKDB.WAL', 'targets']
    else:
        restore_snapshot(recovery.snapshot, target)
        assert _first_open(target) == recovery.rows


# ── the refusals that were there before still come first ─────────────────────

@pytest.mark.parametrize('present, companion', [
    ('mmr.duckdb', 'mmr.duckdb.wal'),                        # a database and its own log: a database in use
    ('mmr_history.duckdb', JOURNAL + '-wal'),
    (JOURNAL, JOURNAL + '-journal'),
    (RESTORE_MARKER, JOURNAL + '-wal'),                      # an earlier restore, opened since
])
def test_an_existing_database_or_marker_is_still_what_the_refusal_is_about(recovery, tmp_path, present, companion):
    target = _volume(tmp_path)
    (target / present).write_bytes(b'whatever it holds, it is not ours to replace')
    (target / companion).write_bytes(b'left by an unclean stop')
    before = _listing(target)

    with pytest.raises(FileExistsError, match=OVERWRITE):
        restore_snapshot(recovery.snapshot, target)

    assert _listing(target) == before


def _incomplete(snapshot: Path):
    manifest = json.loads((snapshot / MANIFEST).read_text())
    manifest['complete'] = False
    (snapshot / MANIFEST).write_text(json.dumps(manifest))


def _tampered(snapshot: Path):
    with (snapshot / 'mmr_history.duckdb').open('r+b') as damaged:
        damaged.seek(100)
        damaged.write(b'\xff\xfe\xfd')


def _unlisted_database(snapshot: Path):
    shutil.copyfile(snapshot / 'mmr.duckdb', snapshot / 'unlisted.duckdb')


def _named_twice(snapshot: Path):
    manifest = json.loads((snapshot / MANIFEST).read_text())
    manifest['databases'].append(dict(manifest['databases'][0]))
    (snapshot / MANIFEST).write_text(json.dumps(manifest))


@pytest.mark.parametrize('damage, said', [
    (_incomplete, 'restore requires a complete, versioned backup manifest'),
    (_named_twice, 'backup manifest contains an invalid database identity'),
    (_tampered, 'backup checksum mismatch: mmr_history.duckdb'),
    (_unlisted_database, 'backup database inventory does not match its manifest'),
])
def test_what_is_wrong_with_the_snapshot_is_still_said_before_what_lies_in_the_target(recovery, tmp_path, damage,
                                                                                    said):
    """A snapshot that cannot be restored at all is not a reason to send the
    operator moving files: every check of the snapshot keeps its place."""
    edited = tmp_path / 'snapshot'
    shutil.copytree(recovery.snapshot, edited)
    damage(edited)
    target = _volume(tmp_path)
    for companion in REFUSED_BY_NAME:
        (target / companion).write_bytes(b'left by an unclean stop')
    before = _listing(target)

    with pytest.raises(ValueError) as refused:
        restore_snapshot(edited, target)

    assert str(refused.value) == said and _listing(target) == before


# ── the property the fix exists for ──────────────────────────────────────────

# Every name an engine uses beside one of the three databases, the same names
# beside databases the snapshot does not hold, and what else lives in a volume.
LEFTOVER_NAMES = REFUSED_BY_NAME + [
    JOURNAL + '-shm',
    'mmr.duckdb.wal.checkpoint', 'mmr.duckdb.wal.recovery', 'mmr.duckdb.tmp',
    'mmr_history.duckdb.wal.checkpoint', 'mmr_history.duckdb.wal.recovery', 'mmr_history.duckdb.tmp',
    'other.sqlite3-wal', 'other.sqlite3-journal', 'other.sqlite3-shm', 'other.duckdb.wal',
    'mmr.duckdb.pre_compact_20261114T010203Z', ACKNOWLEDGED, 'notes.txt',
]
_leftovers = st.lists(st.tuples(st.sampled_from(LEFTOVER_NAMES), st.sampled_from(SHAPES)),
                      max_size=6, unique_by=lambda leftover: leftover[0])


def _left_in(recovery, target: Path, leftovers) -> None:
    for name, shape in leftovers:
        if name == JOURNAL + '-shm' and shape in ('dangling symlink', 'directory'):
            shape = 'real'           # the one accepted leftover that is not harmless in every shape: pinned below
        _leave(recovery, target, name, shape)


def _refused_or_the_snapshot(recovery, leftovers) -> bool:
    """The statement, for one target. True when the restore refused."""
    with tempfile.TemporaryDirectory() as scratch:
        target = Path(scratch) / 'volume'
        target.mkdir()
        _left_in(recovery, target, leftovers)
        before = _listing(target)
        try:
            restore_snapshot(recovery.snapshot, target)
        except FileExistsError:
            assert _listing(target) == before, f'a refused restore wrote into the target holding {leftovers}'
            return True
        assert _first_open(target) == recovery.rows, f'restored beside {leftovers}'
        crashed = _written_to_and_stopped_uncleanly(target, Path(scratch))
        assert _first_open(crashed) == _with_the_write(recovery.rows), f'restored beside {leftovers}'
        return False


@settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
@example([(JOURNAL + '-wal', 'real')])
@example([('mmr.duckdb.wal', 'real')])
@example([('mmr_history.duckdb.wal', 'foreign')])
@example([(JOURNAL + '-journal', 'real')])
@example([(JOURNAL + '-shm', 'real'), ('mmr.duckdb.wal.checkpoint', 'real'), ('other.sqlite3-wal', 'real')])
@example([])
@given(_leftovers)
def test_for_every_target_restore_refuses_or_every_restored_file_opens_to_exactly_the_snapshot(recovery, leftovers):
    """For ALL targets holding any of the names an engine uses beside a
    database, in any shape - empty, garbage, the real thing, another
    database's, a link to nowhere, a directory - and whatever else a volume
    holds: restore refuses and leaves the target as it found it, or the first
    open of every restored file, and the open after one more write and an
    unclean stop, reads exactly the snapshot's rows (and that write).

    This is the statement, not the list of names: an engine version that
    starts applying another companion fails here."""
    _refused_or_the_snapshot(recovery, leftovers)


def test_every_single_leftover_in_every_shape_is_refused_or_leaves_the_restore_the_snapshot(recovery):
    """The same statement as a table that leaves nothing to sampling: each of
    the eighteen names, alone, in each of the six shapes. And which of them
    are refused is exactly the four names, whatever the shape."""
    refused = {(name, shape): _refused_or_the_snapshot(recovery, [(name, shape)])
               for name in LEFTOVER_NAMES for shape in SHAPES}

    assert len(refused) == 18 * 6
    assert {name for (name, _), was_refused in refused.items() if was_refused} == set(REFUSED_BY_NAME)
    assert all(was_refused for (name, _), was_refused in refused.items() if name in REFUSED_BY_NAME), (
        'a companion was refused in one shape and accepted in another')


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(_leftovers)
def test_for_every_target_the_refusal_is_about_exactly_the_companions_that_are_there(recovery, leftovers):
    """The rule itself, over the same targets: refused when - and only when -
    one of the four names is in the target, in any shape, and the refusal
    names each of them and nothing else."""
    with tempfile.TemporaryDirectory() as scratch:
        target = Path(scratch) / 'volume'
        target.mkdir()
        _left_in(recovery, target, leftovers)
        in_the_way = [name for name in REFUSED_BY_NAME if name in dict(leftovers)]
        try:
            restore_snapshot(recovery.snapshot, target)
            said = None
        except FileExistsError as refused:
            said = str(refused)
        if not in_the_way:
            assert said is None, f'refused a target holding only {leftovers}: {said}'
            assert sorted(path.name for path in target.iterdir()) == sorted(
                [RESTORE_MARKER, *DATABASES, *dict(leftovers)])
            return
        assert said is not None, f'restored beside {in_the_way}'
        named = [name for name in LEFTOVER_NAMES if f'{target}/{name}, ' in said or f'{target}/{name}. ' in said]
        assert named == in_the_way, said


# ── what the by-name rule leaves: an open question for the owner ─────────────

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 52 (f), the state the answer does not cover (found by the BUG-84 fix after the question was '
    'put, no BUG id): the by-name rule accepts a -shm, which is harmless as a FILE of any content; a dangling '
    'symlink or a directory under that name is accepted too, and the restored journal then cannot be opened (loud, '
    'not silent). "Keep the by-name list" keeps it accepted; refusing it would add one name to the list'))
@pytest.mark.parametrize('shape', ['dangling symlink', 'directory'])
def test_a_shm_that_is_not_a_file_does_not_leave_a_restored_journal_that_cannot_be_opened(recovery, tmp_path, shape):
    target = _volume(tmp_path)
    _leave(recovery, target, JOURNAL + '-shm', shape)

    try:
        restore_snapshot(recovery.snapshot, target)
    except FileExistsError:
        return
    try:
        read, failure = _intents(target / 'mmr.duckdb'), None
    except sqlite3.Error as ex:
        read, failure = None, str(ex)
    assert failure is None, f'the verified restored journal cannot be opened: {failure}'
    assert read == recovery.rows[JOURNAL]
