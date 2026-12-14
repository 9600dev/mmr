"""The backup and the compaction wait for a held file, not for a word in a file's name.

`db_backup.backup_database` and `db_compact._retry_on_lock` each carry their
own copy of the store's lock retry: on a `duckdb.Error` whose text mentions
"lock" they wait and try again (8 attempts for a backup, 12 for a compaction
or a usage report), and anything else is raised at once. DuckDB quotes the
files it was handed in that text - by the path they RESOLVE to - so until
BUG-127's repair reached them a file under a directory such as `blocker`, or
a backup written to one called `before_unlock`, had every permanent failure
waited for; the compaction then reported a corrupt file as "database stayed
locked by another process".

Both now take the paths they handed to DuckDB out of the text first (as given
and as resolved). What that is, exactly:

  1. a permanent failure - the source is not a database, the destination
     cannot be written - is raised at once, as DuckDB's own error, whatever
     the directories are called;
  2. a file another process really holds is still waited for there, and the
     budget is the same;
  3. only those paths are taken out: a word anywhere else is read as before.

The store's own loop is in tests/test_lock_retry_store_path.py.
"""
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import pytest

from trader.data import db_compact
from trader.data.db_backup import backup_database
from trader.data.db_compact import CompactionError, compact_database, database_usage

FOLDERS = ['blocker', 'unlocked', 'Clock']


@pytest.fixture
def directory(tmp_path_factory):
    """A directory whose own path says nothing about locks (pytest's tmp_path
    is named after the test)."""
    path = Path(os.path.realpath(tmp_path_factory.mktemp('files')))
    if 'lock' in str(path).lower():                     # pragma: no cover - depends on the machine
        pytest.skip(f'the temporary directory {path} itself contains "lock"')
    return path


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
# the backup
# ═════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize('folder', FOLDERS)
def test_a_backup_of_a_file_that_is_not_a_database_fails_at_once_whatever_its_directory_is_called(
        directory, folder, waits):
    source = _not_a_database(directory / folder / 'mmr.duckdb')

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        backup_database(str(source), str(directory / 'out' / 'mmr.duckdb'))

    assert waits == [], f'a file that is not a database was waited for {len(waits)} times'
    assert not (directory / 'out' / 'mmr.duckdb').exists()


def test_a_backup_reached_through_a_link_fails_at_once_too(directory, waits):
    """DuckDB quotes the path the file resolves to, not the one it was given."""
    _not_a_database(directory / 'blocker' / 'mmr.duckdb')
    (directory / 'data').symlink_to(directory / 'blocker', target_is_directory=True)

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        backup_database(str(directory / 'data' / 'mmr.duckdb'), str(directory / 'out' / 'mmr.duckdb'))

    assert waits == []


@pytest.mark.parametrize('name', ['before_unlock', 'blocker'])
def test_a_backup_that_cannot_write_its_destination_fails_at_once_whatever_the_backup_is_called(
        directory, name, waits):
    """`./docker.sh -B before_unlock`: the operator chooses the name."""
    source = _database(directory / 'data' / 'mmr.duckdb')
    out = directory / name
    out.mkdir()
    out.chmod(0o555)
    if os.access(out, os.W_OK):                         # pragma: no cover - running as root
        pytest.skip('permissions are not enforced for this user')
    try:
        with pytest.raises(duckdb.Error, match='Permission denied|Cannot open file'):
            backup_database(str(source), str(out / 'mmr.duckdb'))
    finally:
        out.chmod(0o755)

    assert waits == [], f'a destination that cannot be written was waited for {len(waits)} times'


@pytest.mark.parametrize('folder', FOLDERS + ['plain'])
def test_a_backup_still_waits_for_a_source_another_process_holds(directory, folder, waits, hold):
    source = _database(directory / folder / 'mmr.duckdb', rows=7)
    waits.at[2] = hold(source).release

    written = backup_database(str(source), str(directory / 'out' / 'mmr.duckdb'))

    assert written > 0 and len(waits) == 2, waits
    snapshot = duckdb.connect(str(directory / 'out' / 'mmr.duckdb'), read_only=True)
    try:
        assert snapshot.execute('SELECT count(*) FROM t').fetchone() == (7,)
    finally:
        snapshot.close()


@pytest.mark.parametrize('folder', ['blocker', 'plain'])
def test_a_backup_of_a_source_held_to_the_end_has_its_eight_attempts(directory, folder, waits, hold):
    source = _database(directory / folder / 'mmr.duckdb')
    hold(source)

    with pytest.raises(duckdb.Error, match='(?i)lock'):
        backup_database(str(source), str(directory / 'out' / 'mmr.duckdb'))

    assert len(waits) == 8
    assert not (directory / 'out' / 'mmr.duckdb').exists()


# ═════════════════════════════════════════════════════════════════════════════
# the compaction and the usage report
# ═════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize('folder', FOLDERS)
def test_a_usage_report_of_a_file_that_is_not_a_database_says_so_at_once(directory, folder, waits):
    """It used to wait twelve times and then say 'database stayed locked by
    another process' about a corrupt file."""
    source = _not_a_database(directory / folder / 'mmr.duckdb')

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        database_usage(source)

    assert waits == []


@pytest.mark.parametrize('folder', FOLDERS)
def test_a_compaction_of_a_file_that_is_not_a_database_says_so_at_once_and_leaves_it_alone(directory, folder, waits):
    source = _not_a_database(directory / folder / 'mmr.duckdb')
    before = source.read_bytes()

    with pytest.raises(duckdb.Error, match='not a valid DuckDB database file'):
        compact_database(source)

    assert waits == []
    assert source.read_bytes() == before
    assert sorted(path.name for path in source.parent.iterdir()) == ['mmr.duckdb'], 'scratch files were left behind'


@pytest.mark.parametrize('folder', FOLDERS + ['plain'])
def test_a_usage_report_and_a_compaction_still_wait_for_a_file_another_process_holds(directory, folder, waits, hold):
    source = _database(directory / folder / 'mmr.duckdb', rows=11)
    waits.at[2] = hold(source).release

    assert database_usage(source)['live_rows'] == 11
    assert len(waits) == 2, waits

    del waits[:]
    waits.at[3] = hold(source).release
    summary = compact_database(source, keep_old=False)

    assert len(waits) == 3 and summary['tables'] == [{'table': 't', 'rows': 11, 'ordered_by': []}]


@pytest.mark.parametrize('folder', ['blocker', 'plain'])
def test_a_file_held_to_the_end_is_reported_as_locked_after_the_whole_budget(directory, folder, waits, hold):
    source = _database(directory / folder / 'mmr.duckdb')
    hold(source)

    with pytest.raises(CompactionError, match='database stayed locked by another process'):
        database_usage(source)
    assert len(waits) == 12

    del waits[:]
    with pytest.raises(CompactionError, match='database stayed locked by another process'):
        compact_database(source, max_attempts=5)
    assert len(waits) == 5


def test_every_wait_of_the_compaction_is_told_which_file_it_is_about(directory, monkeypatch):
    """Three places wait: the usage report's open, the checkpoint, and the
    read-only attach that holds writers out. Each must name the source, or a
    word in its path is a held file again at that one."""
    source = _database(directory / 'blocker' / 'mmr.duckdb')
    told = []
    real = db_compact._retry_on_lock

    def recording(action, max_attempts, *args, **kwargs):
        told.append([str(path) for path in (args[0] if args else kwargs.get('paths', ()))])
        return real(action, max_attempts, *args, **kwargs)

    monkeypatch.setattr(db_compact, '_retry_on_lock', recording)
    database_usage(source)
    compact_database(source, keep_old=False)

    assert told == [[str(source)]] * 3


_HELD = ('IO Error: Could not set lock on file "{path}": Conflicting lock is held in '
         '/usr/bin/python3.12 (PID 4242) by user trader.')


@pytest.mark.parametrize('text, waited', [
    ('IO Error: The file "{path}" exists, but it is not a valid DuckDB database file!', False),
    ('IO Error: Cannot open file "{path}.wal": No such file or directory', False),
    (_HELD, True),
    # Only the paths it was told about are taken out.
    ('IO Error: Cannot open file "/elsewhere/blocker/other.duckdb": No such file or directory', True),
    ('IO Error: No space left on device', False),
])
def test_the_compactions_wait_reads_the_text_without_the_paths_it_was_given(waits, text, waited):
    path = '/srv/blocker/mmr.duckdb'
    error = duckdb.IOException(text.format(path=path))

    def action():
        raise error

    with pytest.raises(CompactionError if waited else duckdb.IOException) as raised:
        db_compact._retry_on_lock(action, 4, (Path(path),))

    assert len(waits) == (4 if waited else 0)
    assert waited or raised.value is error
