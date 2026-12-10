"""`compact_database` beside processes that keep writing to the file it replaces.

A rebuild copies the trading database into a new file and renames the new
file over the old one. Whatever a service wrote into the OLD file after the
copy was taken is gone with it - a proposal's transition, a fill checkpoint,
an audit event - and the service was told the write succeeded. The module's
answer is one sentence of its docstring: the source is attached read-only from
before the copy until after the rename, so "there is no moment at which a
write can land in the file that is about to be replaced".

That sentence was pinned by nothing (gap G110 / X06-D25): the source detached
BEFORE the swap, and the source never locked at all (rebuilt from a private
copy), passed the 102 tests of the compaction files - while a concurrent
writer measurably lost acknowledged rows under both. A stress run alone does
not catch the first: its window is one `link` and one `rename` wide.

So the writers here are placed, not raced. Each is a real process using the
store's own retrying connection (`DuckDBConnection.execute`); each is told to
write at one exact moment of the rebuild - before the attach, while rows are
copied, while the copy is verified, as the old file is set aside, as the new
one is swapped in, after the swap - and reports whether it got in at once or
was made to wait. The property is the harm, whatever each writer met:

    every write a writer was told succeeded is in the file at the database
    path afterwards - or the compaction gave up and that file is the
    untouched source, which then has them all.

Also here: what the verification of a rebuild really compares (the content
fingerprint was only ever tested through a replacement of itself), and a real
write-ahead log left by a killed writer.
"""
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader
from trader.data import db_compact
from trader.data.db_compact import CompactionError, _table_fingerprint, compact_database, database_usage

ROOT = str(Path(trader.__file__).resolve().parents[1])

# One write, by a process of its own, through the store's retrying connection.
_WRITER = r'''
import sys
sys.path.insert(0, sys.argv[1])
import duckdb
from trader.data.duckdb_store import DuckDBConnection
real_connect, told = duckdb.connect, []

def connect(*args, **kwargs):
    try:
        return real_connect(*args, **kwargs)
    except duckdb.IOException:
        if not told:
            told.append(1)
            print('made to wait', flush=True)      # the file is held; the store retries
        raise

duckdb.connect = connect
store = DuckDBConnection(sys.argv[2])
print('ready', flush=True)
sys.stdin.readline()
store.execute('INSERT INTO acknowledged VALUES (?)', [sys.argv[3]])
print('written', flush=True)                        # only after the insert returned
'''

MOMENTS = ['before the source is attached', 'while rows are copied', 'while the copy is verified',
           'as the old file is set aside', 'as the new file is swapped in', 'after the swap']


class Writer:
    def __init__(self, database, moment):
        self.moment = moment
        self.first = None
        self.process = subprocess.Popen([sys.executable, '-c', _WRITER, ROOT, str(database), moment],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def ready(self):
        assert self.process.stdout.readline().strip() == 'ready', f'writer for "{self.moment}" did not start'

    def write_now(self):
        """Tell it to write, and wait until it has either got in or been refused once."""
        self.process.stdin.write('go\n')
        self.process.stdin.flush()
        self.first = self.process.stdout.readline().strip()
        assert self.first in ('written', 'made to wait'), f'writer for "{self.moment}" died: {self.first!r}'

    def acknowledged(self):
        """Wait for its write to be acknowledged (it retries until the file is free)."""
        if self.first is None:
            return False
        if self.first == 'made to wait':
            assert self.process.stdout.readline().strip() == 'written', f'writer for "{self.moment}" never got in'
        self.process.wait()
        self.process.stdout.close()
        return True


@pytest.fixture
def database(tmp_path_factory):
    """A trading-database-shaped file: an upserted, indexed table (dead rows),
    a keyed table fed by a sequence, and the table the writers write to. In a
    directory whose name does not mention locks."""
    path = tmp_path_factory.mktemp('data') / 'mmr.duckdb'
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE acknowledged (moment VARCHAR)')
    con.execute('CREATE SEQUENCE proposal_ids START 1')
    con.execute("CREATE TABLE proposals (id INTEGER PRIMARY KEY DEFAULT nextval('proposal_ids'), symbol VARCHAR, "
                'status VARCHAR)')
    con.execute("INSERT INTO proposals(symbol, status) SELECT 'S' || i, 'EXECUTED' FROM range(40) t(i)")
    con.execute('CREATE TABLE events AS SELECT i AS id, i * 1.5 AS price, md5(i::VARCHAR) AS payload '
                'FROM range(30000) t(i)')
    con.execute('CREATE INDEX events_id ON events(id)')
    con.execute('DELETE FROM events WHERE id % 3 = 0')
    con.close()
    return path


def _rows(path, table):
    con = duckdb.connect(str(path), read_only=True)
    try:
        return sorted(con.execute(f'SELECT * FROM {table}').fetchall())
    finally:
        con.close()


class Rebuild:
    """Runs the real `compact_database` and fires each writer at its moment.

    `duckdb.connect`, `os.link`, `os.replace` and `os.fsync` are wrapped on the
    calling thread only; every statement and every file operation is the real
    one, executed after the writer for that moment has been heard from.
    """

    def __init__(self, monkeypatch, database, *, moments=MOMENTS, corrupt=None):
        self.database = database
        self.writers = {moment: Writer(database, moment) for moment in moments}
        for writer in self.writers.values():
            writer.ready()
        self.fired = []
        thread = threading.current_thread()
        real_connect, real_link, real_replace, real_fsync = duckdb.connect, os.link, os.replace, os.fsync
        rebuild = self

        def fire(moment):
            if moment in rebuild.writers and moment not in rebuild.fired:
                rebuild.fired.append(moment)
                rebuild.writers[moment].write_now()

        class Connection:
            def __init__(self, connection):
                self._connection = connection

            def execute(self, sql, *args, **kwargs):
                text = ' '.join(str(sql).split())
                if text.startswith('ATTACH') and ' AS _src' in text:
                    fire('before the source is attached')
                elif text.startswith('INSERT INTO _new.main.'):
                    fire('while rows are copied')
                elif text == 'DETACH _new':
                    fire('while the copy is verified')
                result = self._connection.execute(sql, *args, **kwargs)
                if corrupt is not None and text.startswith('INSERT INTO _new.main.'):
                    corrupt(self._connection, text)
                return result

            def __getattr__(self, name):
                return getattr(self._connection, name)

        def connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            return Connection(connection) if threading.current_thread() is thread else connection

        def link(*args, **kwargs):
            if threading.current_thread() is thread:
                fire('as the old file is set aside')
            return real_link(*args, **kwargs)

        def replace(*args, **kwargs):
            if threading.current_thread() is thread:
                fire('as the new file is swapped in')
            return real_replace(*args, **kwargs)

        def fsync(*args, **kwargs):
            if threading.current_thread() is thread:
                fire('after the swap')
            return real_fsync(*args, **kwargs)

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(db_compact.os, 'link', link)
        monkeypatch.setattr(db_compact.os, 'replace', replace)
        monkeypatch.setattr(db_compact.os, 'fsync', fsync)

    def run(self, **options):
        try:
            return compact_database(self.database, **options)
        finally:
            self.acknowledged = sorted(moment for moment, writer in self.writers.items() if writer.acknowledged())

    def close(self):
        for writer in self.writers.values():
            if writer.process.poll() is None:
                writer.process.kill()
                writer.process.wait()


@pytest.fixture
def rebuild(monkeypatch, database):
    created = []

    def make(**kwargs):
        created.append(Rebuild(monkeypatch, database, **kwargs))
        return created[-1]

    yield make
    for item in created:
        item.close()


@pytest.mark.parametrize('keep_old', [True, False])
def test_every_write_acknowledged_around_a_rebuild_is_in_the_file_afterwards(rebuild, database, keep_old):
    proposals, events = _rows(database, 'proposals'), _rows(database, 'events')
    moments = MOMENTS if keep_old else [moment for moment in MOMENTS if moment != 'as the old file is set aside']
    run = rebuild(moments=moments)

    summary = run.run(keep_old=keep_old)

    assert run.fired == moments, 'the rebuild did not pass through every moment a writer was placed at'
    assert run.acknowledged == sorted(moments)
    assert [row[0] for row in _rows(database, 'acknowledged')] == sorted(moments), (
        'a write that was acknowledged is not in the live file')
    assert _rows(database, 'proposals') == proposals and _rows(database, 'events') == events
    assert summary['path'] == str(database.resolve()) and database_usage(database)['dead_fraction'] == 0.0
    # The scenario really had a writer in before the rebuild and writers arriving at a held file.
    # (The one after the swap may get in at once or meet another writer: either is fine.)
    met = {moment: run.writers[moment].first for moment in moments}
    assert met['before the source is attached'] == 'written'
    assert met['while rows are copied'] == 'made to wait' and met['as the new file is swapped in'] == 'made to wait'


def _spoil_one_value(connection, statement):
    """Same rows, same count, one value different - in the REBUILT table only."""
    if statement.startswith('INSERT INTO _new.main."events"'):
        connection.execute('UPDATE _new.main.events SET price = price + 1 WHERE id = 1')


def _spoil_by_swapping_a_row(connection, statement):
    if statement.startswith('INSERT INTO _new.main."proposals"'):
        connection.execute("UPDATE _new.main.proposals SET status = 'PENDING' WHERE id = 7")


@pytest.mark.parametrize('spoil, table', [(_spoil_one_value, 'events'), (_spoil_by_swapping_a_row, 'proposals')])
def test_a_rebuild_whose_content_differs_is_abandoned_and_the_writers_writes_are_in_the_untouched_source(
        rebuild, database, spoil, table):
    """Row counts equal, one value not: the swap must not happen - and the
    writers that arrived meanwhile must find their rows in the source."""
    before = {name: _rows(database, name) for name in ('proposals', 'events')}
    moments = MOMENTS[:3]                                   # the moments a rebuild that never swaps reaches
    run = rebuild(moments=moments, corrupt=spoil)

    with pytest.raises(CompactionError, match=f"rebuilt table '{table}' does not match its source.*checksum differs"):
        run.run()

    assert sorted(path.name for path in database.parent.iterdir()) == [database.name], 'scratch files were left'
    assert run.acknowledged == sorted(run.fired) and len(run.fired) >= 2
    assert [row[0] for row in _rows(database, 'acknowledged')] == sorted(run.fired)
    assert {name: _rows(database, name) for name in before} == before, 'the source changed'


def test_a_stream_of_writes_through_rebuild_after_rebuild_loses_none(database):
    """The unplaced version: one writer committing row after row while the
    file is rebuilt again and again until the writer is done. Nothing here
    depends on how the two interleave."""
    stream = subprocess.Popen([sys.executable, '-c', (
        'import sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'from trader.data.duckdb_store import DuckDBConnection\n'
        'store = DuckDBConnection(sys.argv[2])\n'
        'print("ready", flush=True)\n'
        'for count in range(1, 61):\n'
        '    store.execute("INSERT INTO acknowledged VALUES (?)", [f"stream-{count:03d}"])\n'
        '    print(f"stream-{count:03d}", flush=True)\n'    # only after the insert returned
        '    if count == 3:\n'
        '        sys.stdin.readline()\n'                    # the rebuilds start once writes are flowing
        ), ROOT, str(database)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    rebuilds = 0
    try:
        assert stream.stdout.readline().strip() == 'ready'
        first = [stream.stdout.readline().strip() for _ in range(3)]
        stream.stdin.write('go\n')
        stream.stdin.flush()
        while stream.poll() is None:
            compact_database(database, keep_old=False, max_attempts=40)
            rebuilds += 1
        output, _ = stream.communicate(timeout=300)
    finally:
        if stream.poll() is None:
            stream.kill()
            stream.wait()
    acknowledged = first + output.split()

    assert stream.returncode == 0 and len(acknowledged) == 60 and rebuilds >= 1
    assert [row[0] for row in _rows(database, 'acknowledged')] == sorted(acknowledged)


# ── what the verification of a rebuild compares ──────────────────────────────

rows = st.lists(st.tuples(st.one_of(st.none(), st.integers(min_value=-5, max_value=5)),
                          st.one_of(st.none(), st.sampled_from(['a', 'b', '', 'A']))), max_size=8)


_memory = duckdb.connect()
_memory_name = _memory.execute('SELECT current_database()').fetchone()[0]


def _fingerprint(table_rows):
    _memory.execute('CREATE OR REPLACE TABLE t (n INTEGER, s VARCHAR)')
    if table_rows:
        _memory.executemany('INSERT INTO t VALUES (?, ?)', table_rows)
    return _table_fingerprint(_memory, _memory_name, 't')


def _multiset(table_rows):
    return sorted(table_rows, key=repr)


@settings(max_examples=100, deadline=None, suppress_health_check=list(HealthCheck))
@given(rows, rows, st.randoms(use_true_random=False))
def test_two_tables_have_one_fingerprint_exactly_when_they_hold_the_same_rows_in_any_order(first, second, shuffler):
    """For ALL small tables: the fingerprint is the multiset of rows - order
    does not matter, every value of every column does, and so does a row
    held twice."""
    shuffled = list(first)
    shuffler.shuffle(shuffled)
    assert _fingerprint(shuffled) == _fingerprint(first)
    assert (_fingerprint(first) == _fingerprint(second)) == (_multiset(first) == _multiset(second))


@pytest.mark.parametrize('first, second', [
    ([(1, 'a'), (2, 'b')], [(1, 'b'), (2, 'a')]),            # the same values, in other rows
    ([(1, 'a'), (1, 'a')], [(2, 'b'), (2, 'b')]),            # pairs: XOR alone cancels both to zero
    ([(1, 'a')], [(1, 'A')]),
    ([(1, None)], [(1, '')]),
    ([(None, 'a')], [(0, 'a')]),
    ([(1, 'a'), (1, 'a')], [(1, 'a')]),
])
def test_tables_that_differ_in_one_respect_have_different_fingerprints(first, second):
    assert _fingerprint(first) != _fingerprint(second)
    assert _fingerprint(first)[0] == len(first)


def test_a_table_without_columns_or_rows_has_a_fingerprint_too():
    con = duckdb.connect()
    try:
        con.execute('CREATE TABLE empty (n INTEGER)')
        database = con.execute('SELECT current_database()').fetchone()[0]
        assert _table_fingerprint(con, database, 'empty')[0] == 0
        assert _table_fingerprint(con, database, 'no_such_table') == (0, None, None)
    finally:
        con.close()


# ── a write-ahead log a killed writer really left ────────────────────────────

def test_rows_a_killed_writer_committed_to_its_log_are_in_the_rebuilt_file(database):
    """The existing test of the leftover-log refusal points `_wal_path` at an
    unrelated file. Here the log is real: a writer is killed with committed
    rows still in mmr.duckdb.wal. The rebuild's first step folds it in, so
    those rows must be in the rebuilt file - and no log beside it."""
    child = subprocess.Popen([sys.executable, '-c', (
        'import duckdb, sys, time\n'
        'con = duckdb.connect(sys.argv[1])\n'
        'con.execute("PRAGMA disable_checkpoint_on_shutdown")\n'
        'con.execute("INSERT INTO acknowledged VALUES (\'committed, then killed\')")\n'
        'print("written", flush=True)\n'
        'time.sleep(600)\n'), str(database)], stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == 'written'
    finally:
        child.send_signal(signal.SIGKILL)
        child.wait(30)
        child.stdout.close()
    log = database.with_name(database.name + '.wal')
    assert log.exists() and log.stat().st_size > 0, 'the killed writer left no write-ahead log'

    compact_database(database, keep_old=False)

    assert _rows(database, 'acknowledged') == [('committed, then killed',)]
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name]
