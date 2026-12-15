"""The backup and the compaction take a file's path out of an error however the filesystem spells it (BUG-379).

`db_backup.backup_database` and `db_compact._retry_on_lock` wait for a file
another process holds and raise everything else at once. They tell the two
apart by the word "lock" in DuckDB's error, with the paths they handed to
DuckDB taken out first (tests/test_lock_retry_twins_path.py: a database under
`blocker/`, a backup named `before_unlock`).

The paths were taken out by exact comparison, and the filesystem need not
spell a path the way the caller did. On a case-insensitive one (the macOS
host, where `mmr data backup` and `mmr data compact` run in hybrid mode)
DuckDB quotes the name the directory really has: a damaged database under
`blocker/`, reached as `BLOCKER/` (a `duckdb_path` typed in another case), was
waited for 8 times by the backup and 12 times by the usage report, which then
said "database stayed locked by another process" about a file that is not a
database. Measured on f3ae013e.

What holds now:

  1. the paths are taken out as given AND without regard to case, so a
     permanent failure is raised at the first attempt, as DuckDB's own error,
     also when the path was spelled in another case;
  2. a file another process really holds is still waited for through such a
     path, and the budget is the same;
  3. nothing else is taken out: a word in any other path is read as before.

The first and the third are also stated on the error TEXT alone (a stand-in
for DuckDB), so that they are held on a case-sensitive filesystem too, where
the tests that need the real one are skipped.
"""
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import pytest

from trader.data import db_backup, db_compact
from trader.data.db_backup import backup_database
from trader.data.db_compact import CompactionError, compact_database, database_usage


@pytest.fixture
def directory(tmp_path_factory):
    """A directory whose own path says nothing about locks (pytest's tmp_path
    is named after the test)."""
    path = Path(os.path.realpath(tmp_path_factory.mktemp('files')))
    if 'lock' in str(path).lower():                     # pragma: no cover - depends on the machine
        pytest.skip(f'the temporary directory {path} itself contains "lock"')
    return path


@pytest.fixture
def other_case(directory):
    """`blocker/` as the filesystem has it and `BLOCKER/` as the caller spells
    it: one directory, two spellings. Only a case-insensitive filesystem has
    that."""
    (directory / 'blocker').mkdir()
    if not (directory / 'BLOCKER').is_dir():            # pragma: no cover - a case-sensitive filesystem
        pytest.skip('this filesystem is case-sensitive: BLOCKER is not blocker here')
    return directory / 'blocker', directory / 'BLOCKER'


@pytest.fixture
def waits(monkeypatch):
    """The waits of the backup / the compaction on this thread: counted, not
    slept. `at[n]` runs at the n-th wait."""
    thread, real_sleep = threading.current_thread(), time.sleep

    class Waits(list):
        at = {}

    seen = Waits()

    def sleep(seconds):
        if threading.current_thread() is not thread or \
                sys._getframe(1).f_code.co_name not in ('backup_database', '_retry_on_lock'):
            return real_sleep(seconds)
        seen.append(seconds)
        seen.at.pop(len(seen), lambda: None)()

    monkeypatch.setattr(time, 'sleep', sleep)
    return seen


def _database(path, rows=3):
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE t AS SELECT range AS id FROM range(?)', [rows])
    con.close()
    return path


def _not_a_database(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'this was never a DuckDB file ' * 200)
    return path


_HOLD = ('import duckdb, sys\n'
         'con = duckdb.connect(sys.argv[1])\n'
         'print("HELD", flush=True)\n'
         'sys.stdin.read()\n'
         'con.close()\n')


class Holder:
    """Another process that has the database file until told to let go."""

    def __init__(self, database):
        self.process = subprocess.Popen([sys.executable, '-c', _HOLD, str(database)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', 'the holder never got the file'

    def release(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(60)
        self.process.stdout.close()


@pytest.fixture
def hold():
    holders = []

    def start(database):
        holders.append(Holder(database))
        return holders[-1]

    yield start
    for holder in holders:
        holder.release()


# ═════════════════════════════════════════════════════════════════════════════
# 1. a permanent failure, the path spelled in another case: the real filesystem
# ═════════════════════════════════════════════════════════════════════════════

def test_a_backup_of_a_file_that_is_not_a_database_fails_at_once_through_a_path_in_another_case(
        directory, other_case, waits):
    real, spelled = other_case
    _not_a_database(real / 'mmr.duckdb')

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        backup_database(str(spelled / 'mmr.duckdb'), str(directory / 'out' / 'mmr.duckdb'))

    assert waits == [], f'a file that is not a database was waited for {len(waits)} times'
    assert not (directory / 'out' / 'mmr.duckdb').exists()


def test_a_usage_report_of_a_file_that_is_not_a_database_says_so_at_once_through_a_path_in_another_case(
        other_case, waits):
    """It waited twelve times and then said 'database stayed locked by another
    process' about a file that is not a database."""
    real, spelled = other_case
    _not_a_database(real / 'mmr.duckdb')

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        database_usage(spelled / 'mmr.duckdb')

    assert waits == []


def test_a_compaction_of_a_file_that_is_not_a_database_says_so_at_once_through_a_path_in_another_case(
        other_case, waits):
    real, spelled = other_case
    source = _not_a_database(real / 'mmr.duckdb')
    before = source.read_bytes()

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        compact_database(spelled / 'mmr.duckdb')

    assert waits == []
    assert source.read_bytes() == before
    assert sorted(path.name for path in real.iterdir()) == ['mmr.duckdb'], 'scratch files were left behind'


# ═════════════════════════════════════════════════════════════════════════════
# 1. the same on the error text alone (any filesystem)
# ═════════════════════════════════════════════════════════════════════════════

_HELD = ('IO Error: Could not set lock on file "{path}": Conflicting lock is held in '
         '/usr/bin/python3.12 (PID 4242) by user trader.')
_NOT_A_DATABASE = 'IO Error: The file "{path}" exists, but it is not a valid DuckDB database file!'
_DENIED = 'IO Error: Cannot open file "{path}": Permission denied'

# (the path the tool was given, the path DuckDB quotes, the text, waited for?)
_TEXTS = [
    ('/srv/BLOCKER/mmr.duckdb', '/srv/blocker/mmr.duckdb', _NOT_A_DATABASE, False),
    ('/srv/blocker/mmr.duckdb', '/srv/Blocker/mmr.duckdb', _NOT_A_DATABASE, False),
    ('/Users/Lockwood/data/mmr.duckdb', '/Users/lockwood/data/mmr.duckdb.wal', _DENIED, False),
    ('/srv/BLOCKER/mmr.duckdb', '/srv/blocker/mmr.duckdb', 'IO Error: No space left on device', False),
    # 2. a held file says so outside its path, whatever the path's case.
    ('/srv/BLOCKER/mmr.duckdb', '/srv/blocker/mmr.duckdb', _HELD, True),
    ('/srv/data/mmr.duckdb', '/srv/DATA/mmr.duckdb', _HELD, True),
    # 3. only the paths it was given are taken out: another file is not one of them in any case.
    ('/srv/BLOCKER/mmr.duckdb', '/elsewhere/blocker/other.duckdb', _DENIED, True),
    ('/srv/data/mmr.duckdb', '/srv/data/unlocked.duckdb', _DENIED, True),
]


@pytest.mark.parametrize('given, quoted, text, waited', _TEXTS)
def test_the_compactions_wait_takes_its_paths_out_in_any_case(waits, given, quoted, text, waited):
    error = duckdb.IOException(text.format(path=quoted))

    def action():
        raise error

    with pytest.raises(CompactionError if waited else duckdb.IOException) as raised:
        db_compact._retry_on_lock(action, 4, (Path(given),))

    assert len(waits) == (4 if waited else 0)
    if waited:
        assert 'database stayed locked by another process' in str(raised.value)
    else:
        assert raised.value is error, 'a permanent failure must be raised as what it is'


class _FailingDuckDB:
    """A connection whose every statement fails with one text: what DuckDB
    says, with the path spelled as the filesystem has it."""

    def __init__(self, error, attempts):
        self.error, self.attempts = error, attempts

    def execute(self, statement):
        self.attempts.append(statement)
        raise self.error

    def close(self):
        pass


@pytest.mark.parametrize('given, quoted, text, waited', _TEXTS)
def test_the_backups_wait_takes_its_source_out_in_any_case(directory, monkeypatch, waits, given, quoted, text, waited):
    root = str(directory)
    source = Path(root + given)
    source.parent.mkdir(parents=True)
    source.write_bytes(b'')
    error, attempts = duckdb.IOException(text.format(path=root + quoted)), []
    monkeypatch.setattr(db_backup.duckdb, 'connect', lambda: _FailingDuckDB(error, attempts))

    with pytest.raises(duckdb.IOException) as raised:
        backup_database(str(source), str(directory / 'out' / 'mmr.duckdb'))

    assert raised.value is error
    assert (len(attempts), len(waits)) == ((8, 8) if waited else (1, 0))


@pytest.mark.parametrize('text, waited', [(_DENIED, False), (_HELD, True)])
def test_the_backups_wait_takes_its_destination_out_in_any_case(directory, monkeypatch, waits, text, waited):
    """`./docker.sh -B Before_Unlock`: the operator chooses the name."""
    source = directory / 'data' / 'mmr.duckdb'
    source.parent.mkdir()
    source.write_bytes(b'')
    quoted = str(directory / 'backups' / 'before_unlock' / 'mmr.duckdb')
    error, attempts = duckdb.IOException(text.format(path=quoted)), []
    monkeypatch.setattr(db_backup.duckdb, 'connect', lambda: _FailingDuckDB(error, attempts))

    with pytest.raises(duckdb.IOException) as raised:
        backup_database(str(source), str(directory / 'backups' / 'Before_Unlock' / 'mmr.duckdb'))

    assert raised.value is error
    assert (len(attempts), len(waits)) == ((8, 8) if waited else (1, 0))


# ═════════════════════════════════════════════════════════════════════════════
# 2. a file another process really holds is still waited for through such a path
# ═════════════════════════════════════════════════════════════════════════════

def test_a_backup_still_waits_for_a_held_source_reached_through_a_path_in_another_case(
        directory, other_case, waits, hold):
    real, spelled = other_case
    source = _database(real / 'mmr.duckdb', rows=7)
    waits.at[2] = hold(source).release

    written = backup_database(str(spelled / 'mmr.duckdb'), str(directory / 'out' / 'mmr.duckdb'))

    assert written > 0 and len(waits) == 2, waits
    snapshot = duckdb.connect(str(directory / 'out' / 'mmr.duckdb'), read_only=True)
    try:
        assert snapshot.execute('SELECT count(*) FROM t').fetchone() == (7,)
    finally:
        snapshot.close()


def test_a_usage_report_and_a_compaction_still_wait_for_a_held_file_through_a_path_in_another_case(
        other_case, waits, hold):
    real, spelled = other_case
    source = _database(real / 'mmr.duckdb', rows=11)
    waits.at[2] = hold(source).release

    assert database_usage(spelled / 'mmr.duckdb')['live_rows'] == 11
    assert len(waits) == 2, waits

    del waits[:]
    waits.at[3] = hold(source).release
    summary = compact_database(spelled / 'mmr.duckdb', keep_old=False)

    assert len(waits) == 3 and summary['tables'] == [{'table': 't', 'rows': 11, 'ordered_by': []}]


def test_a_file_held_to_the_end_through_a_path_in_another_case_has_the_whole_budget(
        directory, other_case, waits, hold):
    real, spelled = other_case
    source = _database(real / 'mmr.duckdb')
    hold(source)

    with pytest.raises(duckdb.Error, match='(?i)lock'):
        backup_database(str(spelled / 'mmr.duckdb'), str(directory / 'out' / 'mmr.duckdb'))
    assert len(waits) == 8

    del waits[:]
    with pytest.raises(CompactionError, match='database stayed locked by another process'):
        database_usage(spelled / 'mmr.duckdb')
    assert len(waits) == 12


# ═════════════════════════════════════════════════════════════════════════════
# the two cases the register names for the backup, as it words them
# ═════════════════════════════════════════════════════════════════════════════

def test_a_backup_named_before_unlock_of_a_source_that_is_not_a_database_makes_one_attempt(directory, waits):
    source = _not_a_database(directory / 'data' / 'mmr.duckdb')
    target = directory / 'backups' / 'before_unlock' / 'mmr.duckdb'

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        backup_database(str(source), str(target))

    assert waits == [] and not target.exists()


def test_a_backup_of_a_healthy_source_to_an_unwritable_destination_under_unlocked_makes_one_attempt(directory, waits):
    source = _database(directory / 'data' / 'mmr.duckdb')
    out = directory / 'unlocked' / 'nightly'
    out.mkdir(parents=True)
    out.chmod(0o555)
    if os.access(out, os.W_OK):                         # pragma: no cover - running as root
        pytest.skip('permissions are not enforced for this user')
    try:
        with pytest.raises(duckdb.Error, match='Permission denied|Cannot open file'):
            backup_database(str(source), str(out / 'mmr.duckdb'))
    finally:
        out.chmod(0o755)

    assert waits == []
