"""The store's lock retry reads what went wrong, not what the database is called.

`DuckDBConnection.execute_atomic` waits (32 attempts, 55-110 s) when the open
fails because another process holds the file, and raises at once for anything
else. The only signal is the text of DuckDB's IOException ("lock" /
"conflict", `lock_retry.is_lock_contention`), and DuckDB quotes the file's
PATH in that text. Until BUG-127 was repaired the whole text was searched, so
a database under a directory such as `/srv/blocker/` or `/mnt/blockstorage/`
had every permanent open failure - not a database, truncated, a missing
directory, a directory in its place, no permission - re-opened 32 times,
holding the per-file lock, before the same error was raised.

The store now takes ITS OWN path out of the text before it asks. What that is,
exactly, so that it is not read as more:

  1. a permanent failure of a database whose own path carries one of the
     words is raised at the first open, with no wait - DuckDB's own error,
     unchanged;
  2. a file another process really holds is still waited for there: DuckDB
     says "Could not set lock ... Conflicting lock is held in ..." outside
     the path;
  3. the budget for a held file is the same there: 32 opens, then the last
     collision's error;
  4. only the store's own path is taken out. A word anywhere else in the text
     - another file's path included - is read as before.

The pure classifier (`is_lock_contention`) is untouched and still answers for
the whole text it is given (tests/invariants/test_lock_retry.py).
"""
import os
import shutil
import subprocess
import sys
import threading
import time
from unittest import mock

import duckdb
import pytest

from trader.data.duckdb_store import DuckDBConnection
from trader.data.lock_retry import is_lock_contention

STORE_SCHEDULE = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6) + (2.0,) * 26

# Each of these puts a word of the classifier inside the path and nowhere else.
FOLDERS = ['blocker', 'unlocked', 'Conflicts', 'clock', 'blockstorage']


@pytest.fixture
def directory(tmp_path_factory):
    """A directory whose own path says nothing about locks (pytest's tmp_path
    is named after the test)."""
    path = tmp_path_factory.mktemp('store')
    lowered = os.path.realpath(path).lower()
    if 'lock' in lowered or 'conflict' in lowered:      # pragma: no cover - depends on the machine
        pytest.skip(f'the temporary directory {path} itself contains "lock" / "conflict"')
    return path


class Opens:
    """Counts the store's opens and waits; waits for nothing. The opens and
    the errors are DuckDB's own unless a script of error texts is given."""

    def __init__(self, script=None):
        self.script = script
        self.opens, self.waits, self.errors = 0, [], []
        self._connect = duckdb.connect

    def connect(self, *args, **kwargs):
        self.opens += 1
        if self.script is not None:
            self.errors.append(duckdb.IOException(self.script))
            raise self.errors[-1]
        try:
            return self._connect(*args, **kwargs)
        except duckdb.Error as ex:
            self.errors.append(ex)
            raise

    def __enter__(self):
        self._patches = [mock.patch.object(duckdb, 'connect', self.connect),
                         mock.patch.object(time, 'sleep', self.waits.append)]
        for patch in self._patches:
            patch.start()
        return self

    def __exit__(self, *exc):
        for patch in self._patches:
            patch.stop()


# ── 1. a permanent failure is raised at the first open ──────────────────────

def _not_a_database(path):
    path.write_bytes(b'this was never a DuckDB file ' * 200)
    return 'not a valid DuckDB database file'


def _truncated(path):
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE t AS SELECT * FROM range(200000)')
    con.close()
    with path.open('r+b') as handle:
        handle.truncate(path.stat().st_size // 2)
    return None


def _missing_directory(path):
    shutil.rmtree(path.parent)
    return 'No such file or directory'


def _a_directory(path):
    path.mkdir()
    return None


def _unreadable(path):
    duckdb.connect(str(path)).close()
    path.chmod(0o000)
    if os.access(path, os.R_OK):                        # pragma: no cover - running as root
        pytest.skip('permissions are not enforced for this user')
    return None


PERMANENT = [_not_a_database, _truncated, _missing_directory, _a_directory, _unreadable]


@pytest.mark.parametrize('folder', FOLDERS)
@pytest.mark.parametrize('damage', PERMANENT)
def test_a_database_that_cannot_be_used_fails_at_the_first_open_whatever_its_directory_is_called(
        directory, damage, folder):
    database = directory / folder / 'mmr.duckdb'
    store = DuckDBConnection(str(database))             # creates the directory, as every store does
    says = damage(database)

    with Opens() as seen:
        with pytest.raises(duckdb.IOException, match=says) as raised:
            store.execute('SELECT 1', fetch='one')

    assert seen.opens == 1, f'a database that cannot be used was opened {seen.opens} times before the error'
    assert seen.waits == [], 'it waited for a failure that waiting cannot cure'
    assert raised.value is seen.errors[0], "the caller is told something other than DuckDB's own error"
    assert folder in str(raised.value), 'the error no longer names the file'
    assert not store._lock.locked()


def test_the_path_that_is_taken_out_is_the_one_the_store_opens_not_the_one_it_was_given(directory):
    """A store reached through a link: DuckDB is handed - and quotes - the
    real path, so that is the one that carries the word."""
    (directory / 'blocker').mkdir()
    (directory / 'data').symlink_to(directory / 'blocker', target_is_directory=True)
    store = DuckDBConnection(str(directory / 'data' / 'mmr.duckdb'))
    assert 'blocker' in store.db_path
    _not_a_database(directory / 'blocker' / 'mmr.duckdb')

    with Opens() as seen:
        with pytest.raises(duckdb.IOException, match='not a valid DuckDB database file'):
            store.execute('SELECT 1', fetch='one')

    assert (seen.opens, seen.waits) == (1, [])


# ── 2. a file another process holds is still waited for ─────────────────────

_HOLD = ('import duckdb, sys\n'
         'con = duckdb.connect(sys.argv[1])\n'
         'print("HELD", flush=True)\n'
         'sys.stdin.read()\n'
         'con.close()\n')
# What the nightly backup and `data compact` do to the file for a whole copy.
_HOLD_READ_ONLY_ATTACH = ('import duckdb, sys\n'
                          'con = duckdb.connect()\n'
                          'con.execute("ATTACH \'" + sys.argv[1].replace("\'", "\'\'") + "\' AS held (READ_ONLY)")\n'
                          'print("HELD", flush=True)\n'
                          'sys.stdin.read()\n'
                          'con.close()\n')


class Holder:
    """Another process that has the database file until told to let go."""

    def __init__(self, program, database):
        self.process = subprocess.Popen([sys.executable, '-c', program, str(database)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', 'the holder never got the file'

    def release(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(60)
        self.process.stdout.close()


@pytest.mark.parametrize('program', [_HOLD, _HOLD_READ_ONLY_ATTACH],
                         ids=['a writer in another process', 'the backup / compaction attach in another process'])
@pytest.mark.parametrize('folder', FOLDERS)
def test_a_file_another_process_holds_is_still_waited_for_whatever_its_directory_is_called(
        directory, folder, program):
    """The other process is real and so is DuckDB's error. It lets go at the
    reader's third wait; the read then succeeds."""
    database = directory / folder / 'mmr.duckdb'
    store = DuckDBConnection(str(database))
    store.execute('CREATE TABLE answer AS SELECT 42 AS value')
    holder = Holder(program, database)
    thread = threading.current_thread()
    waits, real_sleep = [], time.sleep

    def sleep(seconds):
        # Only the store's own waits: letting the holder go polls with sleeps too.
        if threading.current_thread() is not thread or sys._getframe(1).f_code.co_name != 'execute_atomic':
            return real_sleep(seconds)
        waits.append(seconds)
        if len(waits) == 3:
            holder.release()

    try:
        with mock.patch.object(time, 'sleep', sleep):
            answer = store.execute('SELECT value FROM answer', fetch='one')
    finally:
        holder.release()

    assert answer == (42,)
    assert len(waits) == 3, f'the reader did not wait for the holder: {waits}'
    for wait, delay in zip(waits, STORE_SCHEDULE):
        assert delay <= wait <= 2 * delay


# ── 3. and 4. the budget, and what exactly is taken out ─────────────────────

_HELD = ('IO Error: Could not set lock on file "{own}": Conflicting lock is held in '
         '/usr/bin/python3.12 (PID 4242) by user trader. See also '
         'https://duckdb.org/docs/current/connect/concurrency')
_NOT_A_DATABASE = 'IO Error: The file "{own}" exists, but it is not a valid DuckDB database file!'

TEXTS = {
    # name: (the text DuckDB raises, opens before the caller is told)
    'the file is held': (_HELD, 32),
    'the file is not a database': (_NOT_A_DATABASE, 1),
    'the write-ahead log beside it cannot be opened':
        ('IO Error: Cannot open file "{own}.wal": No such file or directory', 1),
    'the path is quoted twice':
        ('IO Error: Could not rename file "{own}.tmp" to "{own}": Permission denied', 1),
    # Only the store's OWN path is taken out: everything else is read as before.
    'a permanent failure of ANOTHER file under such a directory':
        ('IO Error: Cannot open file "/elsewhere/blocker/other.duckdb": No such file or directory', 32),
    'a word outside the path, in a text that names the file':
        ('IO Error: Could not read from file "{own}": conflicting access', 32),
    'a text with neither word and no path': ('IO Error: No space left on device', 1),
}


@pytest.mark.parametrize('name', list(TEXTS))
@pytest.mark.parametrize('folder', ['blocker', 'Conflicts', 'plain'])
def test_the_text_is_read_with_the_stores_own_path_taken_out_and_nothing_else(directory, folder, name):
    """A held file is waited for through the whole budget and a permanent
    failure is not, the same in a directory called `blocker` as in one called
    `plain`: for every text, the verdict is the classifier's verdict on the
    text without the store's own path."""
    template, opens = TEXTS[name]
    store = DuckDBConnection(str(directory / folder / 'mmr.duckdb'))
    text = template.format(own=store.db_path)
    assert is_lock_contention(text.replace(store.db_path, '')) is (opens == 32), 'the table disagrees with itself'

    with Opens(script=text) as seen:
        with pytest.raises(duckdb.IOException) as raised:
            store.execute('SELECT 1', fetch='one')

    assert seen.opens == opens
    assert len(seen.waits) == (32 if opens == 32 else 0)
    for wait, delay in zip(seen.waits, STORE_SCHEDULE):
        assert delay <= wait <= 2 * delay
    assert raised.value is seen.errors[-1], 'not told what the last attempt met'
    assert str(raised.value) == text, 'the text the caller is given was changed'
    assert not store._lock.locked(), 'the per-file lock outlived the call'
