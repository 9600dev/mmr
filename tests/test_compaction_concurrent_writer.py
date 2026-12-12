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

So the writers here are placed, not raced. They are real processes using the
store's own connection (`DuckDBConnection.execute`), of two kinds:

  * six that WAIT, as a service does. Each is told to write at one moment of
    the rebuild - before the attach, just before the first table is copied
    ('while rows are copied'), just before the rebuilt file is closed ('while
    the copy is verified'), as the old file is set aside, as the new one is
    swapped in, after the swap - retries until the file is free, and reports
    whether it got in at once or was made to wait. They show where a writer
    that was shut out ends up;
  * one that ARRIVES and does not wait: a single attempt before every line
    the rebuild runs and every call it makes, from its first to its last
    (some 670 arrivals, 550 of them while the rebuilt file exists and is not
    yet swapped in). The six leave most of a rebuild unwatched - a writer that
    waits looks again only when its backoff runs out - and a rebuild that let
    go of the source between two tables passed them.

The property is the harm, whatever each writer met:

    every write a writer was told succeeded is in the file at the database
    path afterwards - or the compaction gave up and that file is the
    untouched source, which then has them all.

Also here: what the verification of a rebuild really compares (the content
fingerprint was only ever tested through a replacement of itself), and a real
write-ahead log left by a killed writer.
"""
import logging
import os
import signal
import subprocess
import sys
import threading
import types
from pathlib import Path

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader
from trader.data import db_compact
from trader.data.db_compact import CompactionError, _catalogue, _table_fingerprint, compact_database, database_usage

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
        self.statements = []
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
                rebuild.statements.append(text)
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


def test_the_file_a_rebuild_keeps_is_the_one_it_replaced_as_it_was_when_writers_were_shut_out(rebuild, database):
    """The kept file is the way back if the rebuilt one turns out wrong, so it
    has to be the OLD file: what was acknowledged before the source was
    attached and nothing that came after - not a second name for the file that
    is live now, which every later write would change too."""
    events = _rows(database, 'events')
    run = rebuild()

    summary = run.run(keep_old=True)

    kept = Path(summary['old_file'])
    assert kept.parent == database.parent and not os.path.samefile(kept, database), (
        'the kept file and the live database are one file')
    assert _rows(kept, 'acknowledged') == [('before the source is attached',)]
    assert _rows(kept, 'events') == events
    assert database_usage(kept)['dead_fraction'] > 0 == database_usage(database)['dead_fraction'], (
        'the kept file is not the one that had the dead rows')
    assert len(_rows(database, 'acknowledged')) == len(MOMENTS)


# ── a write that arrives at ANY step of a rebuild ────────────────────────────
#
# The six writers above arrive where the test put them, and a writer that was
# made to wait looks at the file again only when its backoff runs out. Between
# the copy of the first table and the swap that leaves most of a rebuild with
# nobody at the door: a rebuild that let go of the source after each table and
# took it again passed every test of this file, eight runs in eight, while a
# writer at each of its statements lost 18 acknowledged rows of 27.
#
# So here one process is asked to write before EVERY step of the rebuild's own
# code: before each line it runs and before each call it makes - a statement
# to the engine, a file operation, a comparison, whatever it is. Nothing in
# the rebuild is wrapped or replaced: the interpreter reports the step it is
# about to take, and the rebuild goes on when the writer has answered. The
# writer does not wait. It makes one attempt through the store's own
# connection, as a write that arrives at exactly that moment does; where the
# store would start waiting for the file the attempt is over, and nothing was
# written or acknowledged.
#
# What this cannot see: a file let go of and taken again INSIDE one call into
# the engine or the operating system. No step lies between the two; only a
# writer that races the rebuild can meet that (the stream of writes below).

_ARRIVING_WRITER = r'''
import sys, time
sys.path.insert(0, sys.argv[1])
from trader.data.duckdb_store import DuckDBConnection

class TheFileIsHeld(Exception):
    pass

def instead_of_waiting(seconds):
    raise TheFileIsHeld()

store = DuckDBConnection(sys.argv[2])
time.sleep = instead_of_waiting                     # the store's wait between two attempts
print('ready', flush=True)
for request in sys.stdin:
    try:
        store.execute('INSERT INTO acknowledged VALUES (?)', [request.rstrip('\n')])
    except TheFileIsHeld:
        print('held', flush=True)
    else:
        print('written', flush=True)                # only after the insert returned
'''


class ArrivingWriter:
    def __init__(self, database):
        self.asked = []                             # (what was to be written, was it acknowledged?)
        self.process = subprocess.Popen([sys.executable, '-c', _ARRIVING_WRITER, ROOT, str(database)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'ready', 'the arriving writer did not start'

    def write_now(self, where):
        label = f'{len(self.asked):04d} {where}'
        self.process.stdin.write(label + '\n')
        self.process.stdin.flush()
        answer = self.process.stdout.readline().strip()
        assert answer in ('written', 'held'), f'the arriving writer died at {label!r}: {answer!r}'
        self.asked.append((label, answer == 'written'))

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(30)
        self.process.stdout.close()


class BeforeEveryStepOf:
    """Calls `step(where)` before each line that the calling thread runs of
    `module`'s own code, and before each call that code makes. Its own code is
    its functions and what is nested in them (inner functions, lambdas,
    generator expressions) - not the libraries they call, which are one step
    each. Uses the interpreter's monitoring interface under a tool id of its
    own, so a debugger, a profiler or a coverage run is left as it was."""

    def __init__(self, module, step):
        self.step, self.thread, self.tool = step, threading.current_thread(), None
        # (Under the mutation runner the module also holds the runner's own dispatcher, `_mutmut_...`, which
        # every call passes through. It is not the module's code and touches no file: it is left out.)
        pending = [value.__code__ for name, value in vars(module).items()
                   if isinstance(value, types.FunctionType) and value.__module__ == module.__name__
                   and not name.startswith('_mutmut_')]
        self.code = []
        while pending:
            code = pending.pop()
            self.code.append(code)
            pending += [nested for nested in code.co_consts if isinstance(nested, types.CodeType)]

    def _line(self, code, line):
        if threading.current_thread() is self.thread:
            self.step(f'before {code.co_name}:{line}')

    def _call(self, code, offset, callee, _first_argument):
        if threading.current_thread() is self.thread:
            line = next((line for start, end, line in code.co_lines() if start <= offset < end), None)
            name = getattr(callee, '__qualname__', None) or type(callee).__name__
            self.step(f'before {code.co_name}:{line} calls {name}')

    def __enter__(self):
        monitoring = sys.monitoring
        free = [tool for tool in (3, 4) if monitoring.get_tool(tool) is None]     # the ids no standard tool owns
        assert free, 'both spare monitoring tool ids are taken: this test cannot follow the rebuild'
        self.tool = free[0]
        monitoring.use_tool_id(self.tool, 'a writer before every step of a rebuild')
        monitoring.register_callback(self.tool, monitoring.events.LINE, self._line)
        monitoring.register_callback(self.tool, monitoring.events.CALL, self._call)
        for code in self.code:
            monitoring.set_local_events(self.tool, code, monitoring.events.LINE | monitoring.events.CALL)
        return self

    def __exit__(self, *exc):
        monitoring = sys.monitoring
        for code in self.code:
            monitoring.set_local_events(self.tool, code, 0)
        monitoring.register_callback(self.tool, monitoring.events.LINE, None)
        monitoring.register_callback(self.tool, monitoring.events.CALL, None)
        monitoring.free_tool_id(self.tool)


@pytest.mark.parametrize('keep_old', [True, False])
def test_a_write_that_arrives_at_any_step_of_a_rebuild_is_in_the_file_afterwards_if_it_was_acknowledged(
        database, keep_old):
    """For EVERY step a rebuild takes, from its first line to its last - the
    copy of each table, each comparison, the old file set aside, the swap - a
    write that arrives just before it: the ones that were acknowledged are in
    the file at the database path when the rebuild is over, and no other row
    is. (Had the rebuild given up, that file would be the untouched source,
    and the same would have to be true of it.)"""
    proposals, events = _rows(database, 'proposals'), _rows(database, 'events')
    writer = ArrivingWriter(database)
    being_built = []                                # at each arrival: is a rebuilt file there, not yet swapped in?

    def arrive(where):
        being_built.append(any(path.name.endswith('.tmp') for path in database.parent.iterdir()))
        writer.write_now(where)

    gave_up = None
    try:
        with BeforeEveryStepOf(db_compact, arrive):
            try:
                compact_database(database, keep_old=keep_old)
            except CompactionError as error:
                gave_up = error
        arrive('after the rebuild')
    finally:
        writer.close()

    acknowledged = [label for label, got_in in writer.asked if got_in]
    in_the_file = [row[0] for row in _rows(database, 'acknowledged')]
    lost = [label for label in acknowledged if label not in in_the_file]
    assert not lost, (
        f'{len(lost)} of {len(acknowledged)} writes that were acknowledged are not in the live file; '
        f'the first of them arrived {lost[0][5:]}')
    assert in_the_file == acknowledged, 'a row is in the file whose writer was never told it was written'
    assert gave_up is None, f'the rebuild gave up beside a writer that never waits: {gave_up}'
    assert _rows(database, 'proposals') == proposals and _rows(database, 'events') == events
    assert database_usage(database)['dead_fraction'] == 0.0, 'the file at the path is not the rebuilt one'

    # The writer was really there all the way through. It got in before the rebuild had touched the file and
    # after it was over; it arrived inside each function that copies, compares and swaps; and several hundred
    # of its arrivals fell while the rebuilt file existed and had not been swapped in - which is when a write
    # into the old file is a write into a file about to be replaced.
    assert writer.asked[0][1] and writer.asked[-1][1]
    reached = {label.split(' before ')[1].split(':')[0] for label, _ in writer.asked[:-1]}
    for function in ('compact_database', '_checkpoint', '_retry_on_lock', '_tables', '_columns',
                     '_table_fingerprint', '_catalogue', '_wal_path'):
        assert any(function in name for name in reached), f'no write arrived inside {function}'
    assert sum(being_built) > 300, f'only {sum(being_built)} writes arrived while the rebuilt file was being made'
    assert not being_built[0] and not being_built[-1]


def _spoil_one_value(connection, statement):
    """Same rows, same count, one value different - in the REBUILT table only."""
    if statement.startswith('INSERT INTO _new.main."events"'):
        connection.execute('UPDATE _new.main.events SET price = price + 1 WHERE id = 1')


def _spoil_by_swapping_a_row(connection, statement):
    if statement.startswith('INSERT INTO _new.main."proposals"'):
        connection.execute("UPDATE _new.main.proposals SET status = 'PENDING' WHERE id = 7")


def _spoil_by_losing_a_row(connection, statement):
    if statement.startswith('INSERT INTO _new.main."proposals"'):
        connection.execute('DELETE FROM _new.main.proposals WHERE id = 7')


@pytest.mark.parametrize('spoil, table, rows_before, rows_after', [
    (_spoil_one_value, 'events', '20,000', '20,000'),
    (_spoil_by_swapping_a_row, 'proposals', '40', '40'),
    (_spoil_by_losing_a_row, 'proposals', '40', '39'),
])
def test_a_rebuild_whose_content_differs_is_abandoned_and_the_writers_writes_are_in_the_untouched_source(
        rebuild, database, spoil, table, rows_before, rows_after, caplog):
    """Row counts equal and one value not, or one row short: the swap must not
    happen - and the writers that arrived meanwhile must find their rows in
    the source. The refusal says which table and how many rows each side has,
    and giving up is clean: both files are let go of without a warning."""
    before = {name: _rows(database, name) for name in ('proposals', 'events')}
    moments = MOMENTS[:3]                                   # the moments a rebuild that never swaps reaches
    run = rebuild(moments=moments, corrupt=spoil)

    with caplog.at_level(logging.WARNING, logger='trader.data.db_compact'):
        with pytest.raises(CompactionError) as refusal:
            run.run()

    assert str(refusal.value) == (f"rebuilt table '{table}' does not match its source: {rows_before} rows before, "
                                  f'{rows_after} after (content checksum differs)')
    assert [record.getMessage() for record in caplog.records if record.name == 'trader.data.db_compact'] == []

    assert sorted(path.name for path in database.parent.iterdir()) == [database.name], 'scratch files were left'
    assert run.acknowledged == sorted(run.fired) and len(run.fired) >= 2
    assert [row[0] for row in _rows(database, 'acknowledged')] == sorted(run.fired)
    assert {name: _rows(database, name) for name in before} == before, 'the source changed'


def _once(action):
    """Run `action(connection)` after the first table of the rebuild is copied."""
    done = []

    def corrupt(connection, statement):
        if not done:
            done.append(statement)
            action(connection)
    return corrupt


def _under_another_name(con):
    """The sequence comes back with the state it had and a name nothing asks for."""
    used = con.execute("SELECT last_value FROM duckdb_sequences() WHERE database_name = '_src' "
                       "AND sequence_name = 'proposal_ids'").fetchone()[0]
    con.execute('DROP TABLE _new.main.proposals')            # its default names the sequence
    con.execute('DROP SEQUENCE _new.main.proposal_ids')
    con.execute('CREATE SEQUENCE _new.main.proposal_numbers START 1')
    for _ in range(used):
        con.execute("SELECT nextval('_new.main.proposal_numbers')")
    con.execute('CREATE TABLE _new.main.proposals (id INTEGER PRIMARY KEY, symbol VARCHAR, status VARCHAR)')


LOST_IN_THE_REBUILD = {
    # what the catalogue comparison names -> one way a rebuild can lose it, rows intact
    'indexes': lambda con: con.execute('DROP INDEX _new.main.events_id'),
    'views': lambda con: con.execute('DROP VIEW _new.main.executed'),
    'sequences': lambda con: con.execute("SELECT nextval('_new.main.proposal_ids')"),
    'tables': lambda con: con.execute('CREATE TABLE _new.main.stray (x INTEGER)'),
    'indexes, views': lambda con: (con.execute('DROP INDEX _new.main.events_id'),
                                   con.execute('DROP VIEW _new.main.executed')),
}


@pytest.mark.parametrize('what', sorted(LOST_IN_THE_REBUILD))
def test_a_rebuild_that_kept_every_row_and_lost_something_else_is_abandoned(rebuild, database, what):
    """The next proposal id, a view, an index the store still wants, the set
    of tables: none of them is a row, and each must be in the new file."""
    con = duckdb.connect(str(database))
    con.execute("CREATE VIEW executed AS SELECT id, symbol FROM proposals WHERE status = 'EXECUTED'")
    con.close()
    before = {name: _rows(database, name) for name in ('proposals', 'events')}
    run = rebuild(moments=[], corrupt=_once(LOST_IN_THE_REBUILD[what]))

    with pytest.raises(CompactionError, match=f'rebuilt catalogue differs from the source in: {what}$'):
        run.run()

    assert sorted(path.name for path in database.parent.iterdir()) == [database.name]
    assert {name: _rows(database, name) for name in before} == before


KEY_LOST = {
    'the key is gone': 'CREATE OR REPLACE TABLE _new.main.proposals AS SELECT * FROM _src.main.proposals',
    'the key is on another column': (
        'CREATE OR REPLACE TABLE _new.main.proposals (id INTEGER NOT NULL, symbol VARCHAR PRIMARY KEY, '
        'status VARCHAR); INSERT INTO _new.main.proposals SELECT * FROM _src.main.proposals'),
    'the key is only a uniqueness rule': (
        'CREATE OR REPLACE TABLE _new.main.proposals (id INTEGER UNIQUE NOT NULL, symbol VARCHAR, status VARCHAR); '
        'INSERT INTO _new.main.proposals SELECT * FROM _src.main.proposals'),
}


@pytest.mark.parametrize('how', sorted(KEY_LOST))
def test_a_rebuild_that_lost_a_key_is_abandoned(rebuild, database, how):
    """Same rows, same count, same checksum - and `id` is no longer what
    identifies a proposal."""
    def corrupt(connection, statement):
        if statement.startswith('INSERT INTO _new.main."proposals"'):
            for sql in KEY_LOST[how].split('; '):
                connection.execute(sql)

    run = rebuild(moments=[], corrupt=corrupt)

    with pytest.raises(CompactionError, match='^rebuilt catalogue differs from the source in: constraints$'):
        run.run()

    con = duckdb.connect(str(database))
    try:
        with pytest.raises(duckdb.Error):
            con.execute("INSERT INTO proposals(id, symbol) VALUES (1, 'DUPLICATE')")
    finally:
        con.close()


def test_a_sequence_that_came_back_under_another_name_is_a_lost_sequence(rebuild, database):
    """Every row is there and the counter stands where it stood; the next
    `nextval('proposal_ids')` would fail."""
    run = rebuild(moments=[], corrupt=_once(_under_another_name))

    with pytest.raises(CompactionError) as refusal:
        run.run()

    assert 'sequences' in str(refusal.value).split(': ')[1].split(', ')
    con = duckdb.connect(str(database))
    try:
        assert con.execute("SELECT nextval('proposal_ids')").fetchone() == (41,)
    finally:
        con.close()


def _known_database(path):
    con = duckdb.connect(str(path))
    con.execute('CREATE SEQUENCE used_ids START 10 INCREMENT 3')
    con.execute('CREATE SEQUENCE unused_ids START 100 INCREMENT 5')
    assert con.execute("SELECT nextval('used_ids'), nextval('used_ids')").fetchone() == (10, 13)
    con.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, symbol VARCHAR NOT NULL, '
                'qty DOUBLE CHECK (qty > 0), UNIQUE (symbol, qty))')
    con.execute('CREATE TABLE fills (order_id INTEGER, price DOUBLE)')
    con.execute('CREATE INDEX fills_by_order ON fills (order_id)')
    con.execute('CREATE INDEX fills_by_price ON fills (price)')
    con.execute('CREATE VIEW open_orders AS SELECT * FROM orders')
    con.execute("INSERT INTO orders VALUES (1, 'AMD', 5)")
    con.close()


def test_what_a_rebuild_compares_besides_the_rows_for_a_known_database(tmp_path_factory):
    """The whole of it, so that a field dropped from the comparison shows: the
    names of tables and views; each sequence by name with the NEXT value it
    will give (used or not); each constraint by table, kind and columns; each
    index by name and table, less the ones the rebuild was told to drop."""
    path = tmp_path_factory.mktemp('data') / 'mmr.duckdb'
    _known_database(path)
    con = duckdb.connect(str(path), read_only=True)
    try:
        name = con.execute('SELECT current_database()').fetchone()[0]
        whole = _catalogue(con, name)
        without = _catalogue(con, name, ignore_indexes=['fills_by_price', 'not an index'])
    finally:
        con.close()

    assert whole == {
        'tables': ['fills', 'orders'],
        'views': ['open_orders'],
        'sequences': [('unused_ids', 100), ('used_ids', 16)],
        'constraints': [('orders', 'CHECK', ('qty',)), ('orders', 'NOT NULL', ('id',)),
                        ('orders', 'NOT NULL', ('symbol',)), ('orders', 'PRIMARY KEY', ('id',)),
                        ('orders', 'UNIQUE', ('symbol', 'qty'))],
        'indexes': [('fills_by_order', 'fills'), ('fills_by_price', 'fills')],
    }
    assert without == dict(whole, indexes=[('fills_by_order', 'fills')])


def test_sequences_used_and_never_used_continue_where_they_would_have(tmp_path_factory):
    path = tmp_path_factory.mktemp('data') / 'mmr.duckdb'
    _known_database(path)

    compact_database(path, keep_old=False)

    con = duckdb.connect(str(path))
    try:
        assert con.execute("SELECT nextval('used_ids'), nextval('unused_ids')").fetchone() == (16, 100)
        assert con.execute("SELECT nextval('used_ids'), nextval('unused_ids')").fetchone() == (19, 105)
        with pytest.raises(duckdb.ConstraintException):
            con.execute("INSERT INTO orders VALUES (1, 'DUPLICATE', 1)")
    finally:
        con.close()


def test_a_sequence_re_created_at_its_next_value_is_the_same_sequence(tmp_path_factory, monkeypatch):
    """What is compared is the next id, not how the engine stores the counter:
    a copy may carry a used sequence over as a fresh one that starts where the
    original would continue."""
    path = tmp_path_factory.mktemp('data') / 'mmr.duckdb'
    _known_database(path)
    real_connect, me, done = duckdb.connect, threading.current_thread(), []

    class Connection:
        def __init__(self, connection):
            self._connection = connection

        def execute(self, sql, *args, **kwargs):
            result = self._connection.execute(sql, *args, **kwargs)
            if str(sql).startswith('COPY FROM DATABASE') and not done:
                done.append(1)
                self._connection.execute('DROP SEQUENCE _new.main.used_ids')
                self._connection.execute('CREATE SEQUENCE _new.main.used_ids START 16 INCREMENT 3')
            return result

        def __getattr__(self, name):
            return getattr(self._connection, name)

    monkeypatch.setattr(duckdb, 'connect', lambda *args, **kwargs: (
        Connection(real_connect(*args, **kwargs)) if threading.current_thread() is me
        else real_connect(*args, **kwargs)))

    compact_database(path, keep_old=False)

    monkeypatch.undo()
    con = duckdb.connect(str(path))
    try:
        assert done and con.execute("SELECT nextval('used_ids')").fetchone() == (16,)
    finally:
        con.close()


def test_what_a_rebuild_reports_and_what_it_asks_the_engine_for(rebuild, database, monkeypatch, caplog):
    size_before = database.stat().st_size
    rows = {name: len(_rows(database, name)) for name in ('acknowledged', 'events', 'proposals')}

    real = db_compact.dt

    class Clock:
        timezone = real.timezone

        class datetime:
            @staticmethod
            def now(tz=None):
                instant = real.datetime(2026, 12, 9, 3, 17, 5, tzinfo=real.timezone.utc)
                return instant if tz is not None else instant.replace(tzinfo=None, hour=14)   # a local clock

    monkeypatch.setattr(db_compact, 'dt', Clock)
    # ... and a stopwatch that is read, not run: started, the source attached, the swap done, finished.
    ticks, real_monotonic, me = iter([100.0, 100.26, 100.59]), db_compact.time.monotonic, threading.current_thread()
    monkeypatch.setattr(db_compact.time, 'monotonic',
                        lambda: next(ticks, 101.07) if threading.current_thread() is me else real_monotonic())
    run = rebuild(moments=[])

    with caplog.at_level(logging.INFO, logger='trader.data.db_compact'):
        summary = run.run(order_by={'events': ['id']}, drop_indexes=['events_id'], memory_limit='512MB')

    logged = [record for record in caplog.records if record.name == 'trader.data.db_compact']
    assert [record.levelname for record in logged] == ['INFO'], 'a rebuild that went well warns about nothing'
    assert logged[0].getMessage() == (
        f'db-compact: mmr.duckdb {size_before / 1e6:.0f} MB -> {summary["bytes_after"] / 1e6:.0f} MB '
        '(3 tables, writers held out 0.3s)')
    assert (summary['lock_seconds'], summary['seconds']) == (0.3, 1.1), (
        'how long writers were held out (from the attach to the swap) and the whole rebuild, to a tenth of a second')
    assert summary['bytes_before'] == size_before and summary['bytes_after'] == database.stat().st_size
    assert summary['bytes_after'] < size_before, 'the fixture has dead rows and an index to drop'
    assert summary['tables'] == [
        {'table': 'acknowledged', 'rows': rows['acknowledged'], 'ordered_by': []},
        {'table': 'events', 'rows': rows['events'], 'ordered_by': ['id']},
        {'table': 'proposals', 'rows': rows['proposals'], 'ordered_by': []}]
    assert summary['dropped_indexes'] == ['events_id']
    assert summary['old_file'] == str(database) + '.pre_compact_20261209T031705Z', 'the kept file is stamped in UTC'
    assert "SET memory_limit = '512MB'" in run.statements
    spill, = [text for text in run.statements if text.startswith('SET temp_directory')]
    assert str(database.parent) in spill and '.spill' in spill, 'spill files must stay beside the database'
    assert 'INSERT INTO _new.main."events" SELECT * FROM _src.main."events" ORDER BY "id"' in run.statements
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name,
                                                                        Path(summary['old_file']).name]


def test_no_memory_limit_is_set_unless_asked(rebuild, database):
    run = rebuild(moments=[])
    run.run(keep_old=False)
    assert not [text for text in run.statements if 'memory_limit' in text]


def test_a_memory_limit_the_engine_refuses_is_the_engines_own_error_and_nothing_is_left(database, caplog):
    """The rebuild stops before it has attached either file. What the caller
    sees must be the engine's refusal - not an error from tidying up files
    that were never made - and no warning about detaching what was never
    attached."""
    source = database.read_bytes()

    with caplog.at_level(logging.WARNING, logger='trader.data.db_compact'):
        with pytest.raises(duckdb.Error) as refused:
            compact_database(database, memory_limit='as much as it takes')

    assert 'memory' in str(refused.value).lower() and not isinstance(refused.value, CompactionError)
    assert [record.getMessage() for record in caplog.records] == []
    assert database.read_bytes() == source
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name]


def test_a_spill_directory_that_cannot_be_made_is_that_error_and_nothing_is_left(database, monkeypatch):
    """One step earlier still: the data directory cannot be written to. The
    caller must be told so - not handed `No such file or directory` from
    removing the spill directory that was never made."""
    source = database.read_bytes()
    real_mkdir = Path.mkdir

    def mkdir(self, *args, **kwargs):
        if self.name.endswith('.spill'):
            raise PermissionError(13, 'Permission denied', str(self))
        return real_mkdir(self, *args, **kwargs)

    monkeypatch.setattr(db_compact.Path, 'mkdir', mkdir)
    with pytest.raises(PermissionError) as refused:
        compact_database(database)

    assert refused.value.filename.endswith('.spill') and Path(refused.value.filename).parent == database.parent
    assert database.read_bytes() == source
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name]


def test_names_and_paths_with_quotes_in_them_survive_a_rebuild(tmp_path_factory):
    """Every name goes into SQL text: the path as a literal, tables and
    columns as identifiers."""
    directory = tmp_path_factory.mktemp('data') / "o'brien's"
    directory.mkdir()
    path = directory / 'mmr.duckdb'
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE "odd ""table"" name" ("the ""key""" INTEGER, "it\'s" VARCHAR)')
    con.execute('INSERT INTO "odd ""table"" name" SELECT 100 - i, \'v\' || i FROM range(100) t(i)')
    con.execute('DELETE FROM "odd ""table"" name" WHERE "the ""key""" % 2 = 0')
    con.execute('CREATE INDEX "an ""index""" ON "odd ""table"" name"("the ""key""")')
    con.close()
    before = _rows(path, '"odd ""table"" name"')

    summary = compact_database(path, order_by={'odd "table" name': ['the "key"']}, drop_indexes=['an "index"'])

    assert _rows(path, '"odd ""table"" name"') == before and len(before) == 50
    assert summary['tables'] == [{'table': 'odd "table" name', 'rows': 50, 'ordered_by': ['the "key"']}]
    assert summary['dropped_indexes'] == ['an "index"']
    con = duckdb.connect(str(path), read_only=True)
    try:
        stored = [row[0] for row in con.execute('SELECT "the ""key""" FROM "odd ""table"" name" ORDER BY rowid').fetchall()]
        assert con.execute('SELECT count(*) FROM duckdb_indexes()').fetchone() == (0,)
    finally:
        con.close()
    assert stored == sorted(stored), 'the rows were not written in the requested order'
    assert Path(summary['old_file']).parent == directory


# ── the report that decides whether a file is rebuilt ────────────────────────

def test_the_usage_report_states_the_engines_own_numbers_largest_waste_first(tmp_path_factory):
    """`mmr data compact` rebuilds a file when most of what it stores is dead:
    the fraction, and which table it comes from, must be what the engine says."""
    path = tmp_path_factory.mktemp('data') / 'mmr_history.duckdb'
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE tidy AS SELECT i, md5(i::VARCHAR) AS payload FROM range(3000) t(i)')
    con.execute('CREATE TABLE also_tidy AS SELECT i FROM range(500) t(i)')
    con.execute('CREATE TABLE wasteful AS SELECT i, md5(i::VARCHAR) AS payload FROM range(200000) t(i)')
    con.execute('CREATE INDEX wasteful_i ON wasteful(i)')
    con.execute('DELETE FROM wasteful WHERE i % 5 <> 0')
    con.execute('CREATE TABLE dropped AS SELECT i, md5(i::VARCHAR) AS payload FROM range(300000) t(i)')
    con.execute('CHECKPOINT')
    con.execute('DROP TABLE dropped')                        # its blocks stay in the file, free
    con.execute('CHECKPOINT')
    con.close()

    usage = database_usage(path)

    engine = duckdb.connect(str(path), read_only=True)
    try:
        size = engine.execute('PRAGMA database_size').fetchone()
        expected = {}
        for table in ('also_tidy', 'tidy', 'wasteful'):
            live = engine.execute(f'SELECT count(*) FROM {table}').fetchone()[0]
            stored = engine.execute(f"SELECT coalesce(sum(count), 0) FROM pragma_storage_info('{table}') "
                                    "WHERE column_path = '[0]'").fetchone()[0]
            blocks = engine.execute(f"SELECT count(DISTINCT block_id) FROM pragma_storage_info('{table}') "
                                    'WHERE block_id >= 0').fetchone()[0]
            expected[table] = {'table': table, 'live_rows': live, 'stored_rows': max(stored, live),
                               'dead_rows': max(stored, live) - live, 'data_bytes': blocks * size[2]}
    finally:
        engine.close()
    assert expected['wasteful']['dead_rows'] == 160000 and expected['tidy']['dead_rows'] == 0, (
        'the fixture no longer leaves dead rows behind an index: this test needs another way to make them')
    assert expected['wasteful']['data_bytes'] > 0
    assert usage['tables'] == [expected['wasteful'], expected['also_tidy'], expected['tidy']], (
        'largest waste first, then by name')
    assert (usage['block_size'], usage['total_blocks'], usage['used_blocks'], usage['free_blocks']) == (
        size[2], size[3], size[4], size[5])
    assert usage['free_blocks'] > 0 and usage['used_blocks'] > 0, 'the fixture must tell the three counts apart'
    assert usage['path'] == str(path.resolve()) and usage['file_bytes'] == path.stat().st_size
    assert (usage['live_rows'], usage['stored_rows']) == (43500, 203500)
    assert usage['dead_fraction'] == pytest.approx(160000 / 203500)
    assert usage['indexes'] == [{'index': 'wasteful_i', 'table': 'wasteful'}]


def test_the_usage_report_only_reads_so_it_can_run_while_the_backup_has_the_file(database, monkeypatch):
    """The nightly `data audit` carries this report. A read-only open shares
    the file with another reader - the backup's attach - where a read-write
    one would wait for it and then give up."""
    holder = subprocess.Popen([sys.executable, '-c', (
        'import duckdb, sys\n'
        'con = duckdb.connect()\n'
        'con.execute("ATTACH \'" + sys.argv[1] + "\' AS held (READ_ONLY)")\n'
        'print("held", flush=True)\n'
        'sys.stdin.read()\n'), str(database)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == 'held'
        waits = []
        monkeypatch.setattr(db_compact.time, 'sleep', waits.append)
        before = database.read_bytes()

        usage = database_usage(database)

        assert waits == [], 'the report had to wait for a process that was only reading'
        assert usage['live_rows'] > 0 and database.read_bytes() == before
    finally:
        holder.stdin.close()
        holder.wait()
        holder.stdout.close()


# ── waiting for the file, deterministically ──────────────────────────────────

class HeldFile:
    """`duckdb.connect` that refuses to open the database file as a held one
    does, `collisions` times (None = always); waits are recorded, not slept."""

    def __init__(self, monkeypatch, collisions, error=None):
        self.opens, self.waits = 0, []
        real_connect, real_sleep, me = duckdb.connect, db_compact.time.sleep, threading.current_thread()
        held = self

        def connect(*args, **kwargs):
            if threading.current_thread() is me and args:
                held.opens += 1
                if collisions is None or held.opens <= collisions:
                    raise error or duckdb.IOException(
                        f'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held '
                        f'[open {held.opens}]')
            return real_connect(*args, **kwargs)

        def sleep(seconds):
            return held.waits.append(seconds) if threading.current_thread() is me else real_sleep(seconds)

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(db_compact.time, 'sleep', sleep)
        monkeypatch.setattr(db_compact.random, 'random', lambda: 0.0)


COMPACT_WAITS = [0.1, 0.2, 0.4, 0.8, 1.6, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]


@pytest.mark.parametrize('collisions', [0, 1, 4, 11])
def test_the_usage_report_waits_for_a_writer_and_then_reads(database, monkeypatch, collisions):
    held = HeldFile(monkeypatch, collisions)

    usage = database_usage(database)

    assert held.opens == collisions + 1 and held.waits == COMPACT_WAITS[:collisions]
    assert usage['path'] == str(database.resolve()) and usage['live_rows'] > 0


def test_the_usage_report_gives_up_after_twelve_attempts_and_says_the_file_stayed_locked(database, monkeypatch):
    held = HeldFile(monkeypatch, None)

    with pytest.raises(CompactionError, match=r'database stayed locked by another process: .*\[open 12\]'):
        database_usage(database)

    assert held.opens == 12 and held.waits == COMPACT_WAITS


@pytest.mark.parametrize('attempts, expected', [(3, 3), (1, 1), (0, 1), (-5, 1)])
def test_a_rebuild_gives_up_on_a_held_file_after_the_attempts_it_was_given_and_at_least_one(database, monkeypatch,
                                                                                         attempts, expected):
    before = database.read_bytes()
    held = HeldFile(monkeypatch, None)

    with pytest.raises(CompactionError, match='stayed locked'):
        compact_database(database, max_attempts=attempts)

    assert held.opens == expected and held.waits == COMPACT_WAITS[:expected]
    assert database.read_bytes() == before
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name]


def test_a_rebuild_that_is_not_told_how_long_to_wait_tries_twelve_times(database, monkeypatch):
    held = HeldFile(monkeypatch, None)

    with pytest.raises(CompactionError, match=r'stayed locked by another process: .*\[open 12\]'):
        compact_database(database)

    assert held.opens == 12 and held.waits == COMPACT_WAITS


def test_each_wait_for_a_held_file_carries_up_to_a_tenth_of_a_second_more(database, monkeypatch):
    """So that two processes that collided do not come back together: the
    most a wait can be is its step plus 0.1 s - 18.3 s in all (17.1 s of
    steps and twelve tenths) before a report gives up."""
    held = HeldFile(monkeypatch, None)
    monkeypatch.setattr(db_compact.random, 'random', lambda: 1.0)

    with pytest.raises(CompactionError, match='stayed locked'):
        database_usage(database)

    assert held.waits == pytest.approx([wait + 0.1 for wait in COMPACT_WAITS])
    assert sum(held.waits) == pytest.approx(18.3)


@pytest.mark.parametrize('error', [
    duckdb.IOException('IO Error: The file "mmr.duckdb" exists, but it is not a valid DuckDB database file!'),
    duckdb.CatalogException('Catalog Error: something else entirely'),
])
def test_a_failure_that_is_not_a_held_file_is_raised_at_once_as_itself(database, monkeypatch, error):
    held = HeldFile(monkeypatch, None, error=error)

    with pytest.raises(type(error)) as raised:
        compact_database(database)

    assert raised.value is error and held.opens == 1 and held.waits == []
    with pytest.raises(type(error)):
        database_usage(database)
    assert held.opens == 2 and held.waits == []


def test_a_stream_of_writes_through_rebuild_after_rebuild_loses_none(database):
    """The unplaced version: one writer committing row after row while the
    file is rebuilt, and rebuilt again. Nothing here depends on how the two
    interleave."""
    stream = subprocess.Popen([sys.executable, '-c', (
        'import sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'from trader.data.duckdb_store import DuckDBConnection\n'
        'store = DuckDBConnection(sys.argv[2])\n'
        'print("ready", flush=True)\n'
        'for count in range(1, 41):\n'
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
        while stream.poll() is None and rebuilds < 2:
            compact_database(database, keep_old=False, max_attempts=40)
            rebuilds += 1
        output, _ = stream.communicate(timeout=300)
    finally:
        if stream.poll() is None:
            stream.kill()
            stream.wait()
    acknowledged = first + output.split()

    assert stream.returncode == 0 and len(acknowledged) == 40 and rebuilds >= 1
    assert [row[0] for row in _rows(database, 'acknowledged')] == sorted(acknowledged)


# ── a writer that had the file OPEN when it was swapped ──────────────────────
#
# A finding of the third follow-up to this package (NEW-WP-25-2), with no BUG
# id yet. Every writer above ARRIVES: it opens the file and asks for its lock
# in one breath, before or after a step of the rebuild. The engine makes two
# calls of that - open(2) of the path, then fcntl(F_SETLK) for the write
# lock, without waiting (read off DuckDB 2.0.1 call by call) - and a rebuild
# can come to its end between them. The open then names the OLD file, and the
# lock is asked for when the rebuild has renamed the new file over it and let
# go of its source. Nothing holds the old file any more, so the writer is
# given the write lock on a file that is no longer at the path; what it
# writes there it is told was written. Its write-ahead log is `<path>.wal`,
# which is where the NEW file's log goes.
#
# The stream of writes above fails on it: 2 runs in 60 of that test alone, on
# a machine at load 60 on 16 cores - once with an acknowledged row that was
# in no file, once with the rebuilding process aborted inside `_checkpoint`,
# which takes the pytest session with it - and, in a run of the whole
# package, once with `Serialization Error: Failed to deserialize: field id
# mismatch` handed to the writer. The lost row is this finding for certain: a
# writer made to say which file its connection was on said, of the one row
# lost in 150 such streams, "the connection is on inode N1 and the path is
# now inode N2". (The abort and the serialization error were not caught in
# the act; a log written beside the new file for the old one is what they
# look like.) And the store's own writer, held between its two calls by a
# shim loaded into its process (not part of this suite: it has to be
# compiled), was let in: its insert acknowledged, and not in the file at the
# path - in the kept file, when the old one was kept.
#
# Here the two calls are made as the engine makes them, by a process of
# their own, around a whole rebuild - which is what the module's own sentence
# is about: "there is no moment at which a write can land in the file that is
# about to be replaced". A writer that is given that file's write lock is
# about to make one.

_OPENS_THEN_ASKS_FOR_THE_WRITE_LOCK = r'''
import fcntl, os, sys
descriptor = os.open(sys.argv[1], os.O_RDWR | os.O_CLOEXEC)       # the engine's open(2) of the database file
print('opened', os.fstat(descriptor).st_ino, flush=True)
sys.stdin.readline()
try:
    fcntl.lockf(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)        # its fcntl(F_SETLK) for the write lock: no waiting
except OSError:
    print('refused', flush=True)
else:
    print('let in', flush=True)
'''

_A_WRITER_IS_GIVEN_THE_LOCK_ON_THE_FILE_THAT_WAS_REPLACED = (
    'NEW-WP-25-2: a writer whose open(2) of the database came before the swap and whose lock request comes after '
    'the rebuild has let go of its source is given the write lock on the REPLACED file (trader/data/db_compact.py: '
    'the source is detached, and its lock with it, right after the rename); what it writes there is acknowledged '
    'and is in no file at the database path')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_A_WRITER_IS_GIVEN_THE_LOCK_ON_THE_FILE_THAT_WAS_REPLACED)
@pytest.mark.parametrize('keep_old', [True, False])
def test_a_writer_that_opened_the_database_before_the_swap_is_not_given_the_lock_on_the_file_that_was_replaced(
        database, keep_old):
    """A process opens the database - no lock yet, so the rebuild is not kept
    out - and asks for the write lock when the rebuild is over. The file it
    has open is no longer the database: it must not be let in to it. (Kept or
    not: let in to the kept file, its write changes what is there to go back
    to; let in to one that was discarded, it writes into nothing.)"""
    writer = subprocess.Popen([sys.executable, '-c', _OPENS_THEN_ASKS_FOR_THE_WRITE_LOCK, str(database)],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        opened = writer.stdout.readline().split()
        if opened[:1] != ['opened'] or int(opened[1]) != os.stat(database).st_ino:
            pytest.fail(f'the writer did not open the database: {opened}')      # not the finding: a failure

        summary = compact_database(database, keep_old=keep_old)

        if os.stat(database).st_ino == int(opened[1]):
            pytest.fail('the rebuild did not replace the file the writer has open')
        writer.stdin.write('now\n')
        writer.stdin.flush()
        answer = writer.stdout.readline().strip()
    finally:
        if writer.poll() is None:
            writer.kill()
        writer.wait()
        writer.stdout.close()
        writer.stdin.close()
    if answer not in ('refused', 'let in'):
        pytest.fail(f'the writer was not heard from: {answer!r}')
    assert answer == 'refused', (
        f'a writer that had opened the database before a rebuild, and asked for its write lock after it, was '
        f'{answer}: the file it holds is inode {opened[1]}, the database is now inode '
        f'{os.stat(database).st_ino}'
        f'{", and what it writes goes into the file kept as " + Path(summary["old_file"]).name if keep_old else ""}')


# The other thing the stream of writes meets now and then - 4 times in 350
# such streams - and a second finding (NEW-WP-25-3, no BUG id yet): a rebuild
# that gives up with "mmr.duckdb.wal is still present after a checkpoint; not
# compacting". The log it found was not left by a crashed writer, which is
# what that check is for and what its refusal tells the operator to go and
# look at. It was the log of a writer AT WORK, which had connected in the
# moment between the rebuild's checkpoint and its look for a leftover log.
# Nothing is lost by it - the source is untouched, the writer's row is in it
# - but nobody has anything to look at either, and the stream test above
# fails on it (the refusal is an error there).

_A_WRITER_AT_WORK = r'''
import sys, time
import duckdb
print('ready', flush=True)
sys.stdin.readline()
connection = duckdb.connect(sys.argv[1])
connection.execute("INSERT INTO acknowledged VALUES ('a writer at work')")
print('at work', flush=True)                        # its row is committed to its log, and it is still connected
time.sleep(0.5)
connection.close()
print('written', flush=True)
'''

_A_LIVE_WRITERS_LOG_IS_TAKEN_FOR_A_LEFTOVER = (
    'NEW-WP-25-3: a rebuild that meets a writer at work between its checkpoint and its look for a leftover '
    'write-ahead log gives up - "mmr.duckdb.wal is still present after a checkpoint; not compacting" - as if a '
    'crashed writer had left that log (trader/data/db_compact.py: the look comes before the source is attached, '
    'with no lock held); the source is untouched and nothing is lost')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_A_LIVE_WRITERS_LOG_IS_TAKEN_FOR_A_LEFTOVER)
def test_a_rebuild_that_meets_a_writer_at_work_waits_for_it_and_does_not_take_its_log_for_a_leftover(
        database, monkeypatch):
    """A writer connects and commits a row the moment the rebuild has made
    its checkpoint and let go of the file - before it looks for a log beside
    the source - and stays connected for half a second. The log is that
    writer's. The rebuild waits for the writer as it waits for anybody who
    holds the file, and the row is in the rebuilt file."""
    writer = subprocess.Popen([sys.executable, '-c', _A_WRITER_AT_WORK, str(database)],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    real_connect, got_in = duckdb.connect, []

    class TheCheckpoint:
        """The rebuild's first connection to the file. The moment it is
        closed, and the file is nobody's, the writer gets in."""

        def __init__(self, connection):
            self._connection = connection

        def close(self):
            self._connection.close()
            if not got_in:
                writer.stdin.write('now\n')
                writer.stdin.flush()
                got_in.append(writer.stdout.readline().strip())

        def __getattr__(self, name):
            return getattr(self._connection, name)

    def connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        return TheCheckpoint(connection) if args and not got_in else connection

    monkeypatch.setattr(duckdb, 'connect', connect)
    gave_up = None
    try:
        if writer.stdout.readline().strip() != 'ready':
            pytest.fail('the writer did not start')         # not the finding: a failure
        try:
            compact_database(database, keep_old=False, max_attempts=40)
        except CompactionError as error:
            gave_up = error
        acknowledged = writer.stdout.readline().strip()
    finally:
        if writer.poll() is None:
            writer.kill()
        writer.wait()
        writer.stdout.close()
        writer.stdin.close()

    if got_in != ['at work'] or acknowledged != 'written':
        pytest.fail(f'the writer was not at work beside the rebuild: {got_in}, {acknowledged!r}')
    assert gave_up is None, f'the rebuild gave up beside a writer that was at work, and that has since left: {gave_up}'
    assert _rows(database, 'acknowledged') == [('a writer at work',)]
    assert database_usage(database)['dead_fraction'] == 0.0, 'the file at the path is not the rebuilt one'


# ── what the verification of a rebuild compares ──────────────────────────────

rows = st.lists(st.tuples(st.one_of(st.none(), st.integers(min_value=-5, max_value=5)),
                          st.one_of(st.none(), st.sampled_from(['a', 'b', '', 'A']))), max_size=8)


_memory_by_process = {}


def _memory():
    """One in-memory database for the property's many examples - per PROCESS:
    a connection opened before a fork (the mutation runner forks a child per
    mutant after importing this module) hangs when the child uses it."""
    if os.getpid() not in _memory_by_process:
        connection = duckdb.connect()
        _memory_by_process[os.getpid()] = (connection, connection.execute('SELECT current_database()').fetchone()[0])
    return _memory_by_process[os.getpid()]


def _fingerprint(table_rows):
    connection, name = _memory()
    connection.execute('CREATE OR REPLACE TABLE t (n INTEGER, s VARCHAR)')
    if table_rows:
        connection.executemany('INSERT INTO t VALUES (?, ?)', table_rows)
    return _table_fingerprint(connection, name, 't')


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


# The sum is of each row hash modulo 2147483647, so two different rows whose
# hashes leave the same remainder add the same amount to it: between a table
# that holds the one and a table that holds the other, the XOR is all that
# differs. No table above has such rows - there the sum tells every pair apart
# by itself - and a fingerprint that returned the sum a second time in the
# XOR's place passed this file and tests/test_db_compact.py (the mutation
# ledger had it down as equivalent). So such a pair is looked for here, with
# the engine's own hash: another engine version, another pair.
#
# What is NOT claimed: that no two tables share a fingerprint. Two tables that
# each hold such a row TWICE do - the XOR cancels and the sums agree (measured
# 2026-12 with the rows (210, 'x') and (102233, 'x')). For a rebuild to pass
# on that, it would have to turn two copies of one row into two copies of
# another whose hash leaves the same remainder.

_SUM_MODULUS = 2147483647


def _two_rows_that_add_the_same_to_the_sum():
    """Two rows whose hashes leave the same remainder, and bystanders that are
    neither of them: sixty-four rows, and the two whose hashes are the
    smallest and the largest of all that were looked at."""
    connection, _ = _memory()
    connection.execute("CREATE OR REPLACE TABLE candidates AS "
                       "SELECT i::INTEGER AS n, hash(i::INTEGER, 'x') AS h FROM range(400000) t(i)")
    bystanders = list(dict.fromkeys(
        [*range(1000, 1064), *connection.execute('SELECT arg_min(n, h), arg_max(n, h) FROM candidates').fetchone()]))
    pair = connection.execute(
        f'SELECT min(n), max(n) FROM candidates WHERE n NOT IN ({", ".join(map(str, bystanders))}) '
        f'GROUP BY h % {_SUM_MODULUS} HAVING count(*) = 2 ORDER BY 1 LIMIT 1').fetchone()
    assert pair is not None, 'no two of 400,000 rows leave the same remainder: look among more'
    return (pair[0], 'x'), (pair[1], 'x'), [(n, 'x') for n in bystanders]


def _fingerprint_and_what_forgets_which_row_is_which(table_rows):
    """The fingerprint, and beside it the aggregates of the row hashes that
    say the same as the XOR about a table of one row, and less about any
    other: the sum the fingerprint has already, the smallest and the largest
    hash, their OR and their AND."""
    fingerprint = _fingerprint(table_rows)
    connection, _ = _memory()
    return fingerprint, connection.execute(
        f'SELECT count(*), sum(h % {_SUM_MODULUS}), min(h), max(h), bit_or(h), bit_and(h) '
        'FROM (SELECT hash(n, s) AS h FROM t)').fetchone()


def test_a_row_and_another_that_adds_the_same_to_the_sum_are_told_apart():
    one, other, _ = _two_rows_that_add_the_same_to_the_sum()
    first, forgetful_first = _fingerprint_and_what_forgets_which_row_is_which([one])
    second, forgetful_second = _fingerprint_and_what_forgets_which_row_is_which([other])

    assert one != other and forgetful_first[:2] == forgetful_second[:2] and forgetful_first[0] == 1, (
        'the search did not find two rows that add the same to the sum')
    assert first != second, (
        f'a table that holds the row {one} and a table that holds {other} have one fingerprint, {first}: '
        f'a rebuild that had turned the one into the other would be verified and swapped in')


def test_a_row_changed_among_others_into_one_that_adds_the_same_to_the_sum_is_noticed():
    """The same two rows, each among the bystanders, which do not change. Row
    count, sum, smallest hash, largest hash, OR and AND of the hashes are then
    the same before and after: of what could stand where the XOR stands and
    answer the one-row case above alike, only an aggregate that still knows
    WHICH rows it saw tells the two tables apart."""
    one, other, unchanged = _two_rows_that_add_the_same_to_the_sum()

    before, forgetful_before = _fingerprint_and_what_forgets_which_row_is_which([one, *unchanged])
    after, forgetful_after = _fingerprint_and_what_forgets_which_row_is_which([*unchanged, other])

    assert len(unchanged) >= 64 and forgetful_before == forgetful_after and forgetful_before[0] == len(unchanged) + 1, (
        'the two tables were built to agree in everything that forgets which row is which')
    assert before != after, (
        f'the row {one} became {other} among {len(unchanged)} rows that did not change, and the fingerprint is '
        f'{before} both times')


# Both tests above ask the fingerprint by itself. What a REBUILD does with it
# is one comparison in `compact_database`, and no rebuild was made to differ
# from its source in the XOR alone: the spoiled rebuilds further up lose a row
# or change a value, which changes the sum as well, and the fingerprints that
# tests/test_db_compact.py puts in the real one's place change the row count
# or the sum. So a rebuild that computed the whole fingerprint and compared
# row count and sum only passed both files - and verified, and swapped in, a
# table in which one row had become another among sixty-six that had not.
#
# Here each half of the content checksum decides a real rebuild by itself. A
# row becomes the row that adds the same to the sum - by its first column, by
# its last, and as one of two copies in a table that holds the other row too
# - and row count and sum agree: the XOR is all that differs. A row held
# TWICE becomes another row held twice, and row count and XOR agree (a pair
# cancels itself): the sum is all that differs. That the two tables differ
# in that half and in no other is asked of the engine directly, not of the
# fingerprint; and what the rebuilt table held when it was compared is read
# from the rebuilt file.
#
# What these do NOT tell from the XOR: the XOR of half of each hash's bits,
# and a second sum, modulo another number, in the XOR's place. To pass a
# rebuild that the fingerprint refuses, either needs two rows whose hashes
# agree in the remainder and in some thirty bits besides, and no test can
# look through enough rows to find them.

def _count_xor_and_sum(table_rows):
    """What the fingerprint is made of, asked of the engine without it."""
    connection, _ = _memory()
    connection.execute('CREATE OR REPLACE TABLE t (n INTEGER, s VARCHAR)')
    connection.executemany('INSERT INTO t VALUES (?, ?)', table_rows)
    return connection.execute(
        f'SELECT count(*), bit_xor(h), sum(h % {_SUM_MODULUS}) FROM (SELECT hash(n, s) AS h FROM t)').fetchone()


def _two_rows_that_differ_in_their_last_column_and_add_the_same_to_the_sum():
    connection, _ = _memory()
    connection.execute('CREATE OR REPLACE TABLE texts AS '
                       'SELECT i::VARCHAR AS s, hash(7::INTEGER, i::VARCHAR) AS h FROM range(400000) t(i)')
    pair = connection.execute(f'SELECT min(s), max(s) FROM texts GROUP BY h % {_SUM_MODULUS} '
                              'HAVING count(*) = 2 ORDER BY 1 LIMIT 1').fetchone()
    assert pair is not None, 'no two of 400,000 rows leave the same remainder: look among more'
    return (7, pair[0]), (7, pair[1])


_ONE_OF_THE_COPIES = 'rowid = (SELECT min(rowid) FROM _new.main.twins WHERE n = ?)'


@pytest.mark.parametrize('differs_in', ['the XOR alone', 'the XOR alone, by the last column',
                                        'the XOR alone, among copies of both rows', 'the sum alone'])
def test_a_rebuild_that_differs_from_its_source_in_one_half_of_the_content_checksum_is_abandoned(
        rebuild, database, differs_in):
    """A table of the trading database goes through a real rebuild, and in
    the REBUILT file - once its rows are copied - a row is turned into
    another. The swap must not happen: the refusal names the table, the row
    count of each side and that the content differs; the source is as it was
    and the rebuild's own files are gone."""
    one, twin, unchanged = _two_rows_that_add_the_same_to_the_sum()
    if differs_in == 'the XOR alone':
        held, became = [one], [twin]
        change = ('UPDATE _new.main.twins SET n = ? WHERE n = ?', [twin[0], one[0]])
    elif differs_in == 'the XOR alone, by the last column':
        first, second = _two_rows_that_differ_in_their_last_column_and_add_the_same_to_the_sum()
        held, became = [first], [second]
        change = ('UPDATE _new.main.twins SET s = ? WHERE s = ?', [second[1], first[1]])
    elif differs_in == 'the XOR alone, among copies of both rows':
        held, became = [one, one, twin], [one, twin, twin]
        change = (f'UPDATE _new.main.twins SET n = ? WHERE {_ONE_OF_THE_COPIES}', [twin[0], one[0]])
    else:
        another = next((n, 'x') for n in range(2000, 2100) if (n, 'x') not in (one, twin, *unchanged))
        held, became = [one, one], [another, another]
        change = ('UPDATE _new.main.twins SET n = ? WHERE n = ?', [another[0], one[0]])
    source_rows, rebuilt_rows = [*held, *unchanged], [*became, *unchanged]
    count, xor, total = zip(_count_xor_and_sum(source_rows), _count_xor_and_sum(rebuilt_rows))
    assert ({'the row count': count[0] == count[1], 'the XOR': xor[0] == xor[1], 'the sum': total[0] == total[1]}
            == {'the row count': True, 'the XOR': not differs_in.startswith('the XOR alone'),
                'the sum': differs_in != 'the sum alone'}), f'the two tables were built to differ in {differs_in}'
    con = duckdb.connect(str(database))
    con.execute('CREATE TABLE twins (n INTEGER, s VARCHAR)')
    con.executemany('INSERT INTO twins VALUES (?, ?)', source_rows)
    con.close()
    before = {name: _rows(database, name) for name in ('twins', 'proposals', 'events')}
    compared = []                                   # the rebuilt table, when the rebuild went on to compare it

    def spoil(connection, statement):
        if statement.startswith('INSERT INTO _new.main."twins"'):
            connection.execute(*change)
            compared.append(sorted(connection.execute('SELECT * FROM _new.main.twins').fetchall()))

    run = rebuild(moments=[], corrupt=spoil)
    refusal = None
    try:
        run.run()
    except CompactionError as error:
        refusal = error

    assert compared == [sorted(rebuilt_rows)] and before['twins'] == sorted(source_rows), (
        'the rebuilt table was not, when it was compared, the table the premise above is about')
    assert refusal is not None, (
        f'a rebuild in which {held} had become {became} among {len(unchanged)} rows that did not change was '
        f'verified and swapped in: {differs_in} told the two tables apart')
    assert str(refusal) == (f"rebuilt table 'twins' does not match its source: {len(source_rows)} rows before, "
                            f'{len(source_rows)} after (content checksum differs)')
    assert {name: _rows(database, name) for name in before} == before, 'the source changed'
    assert sorted(path.name for path in database.parent.iterdir()) == [database.name], 'scratch files were left'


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


class LogAppears:
    """A file where a write-ahead log would be, put there at one point of a
    real rebuild. The engine could not be made to leave a log that survives a
    clean open (the test above is what a killed writer's log really does), so
    the file is placed - and the path it is placed at is the engine's naming
    rule, `<file>.wal`, not the module's own function. Calling thread only."""

    def __init__(self, monkeypatch, database, when):
        self.placed = []
        real_connect, me, appears = duckdb.connect, threading.current_thread(), self

        def place(path):
            Path(str(path) + '.wal').write_bytes(b'not a log the engine wrote')
            appears.placed.append(Path(str(path) + '.wal'))

        class Connection:
            def __init__(self, connection, opened):
                self._connection, self._opened = connection, opened

            def execute(self, sql, *args, **kwargs):
                result = self._connection.execute(sql, *args, **kwargs)
                text = ' '.join(str(sql).split())
                if when == 'beside the source, during the rebuild' and text.startswith('INSERT INTO _new.main.'):
                    if not appears.placed:
                        place(database)
                if when == 'beside the rebuilt file, after it is closed' and text == 'DETACH _new':
                    staged, = [path for path in database.parent.iterdir() if path.name.endswith('.tmp')]
                    place(staged)
                return result

            def close(self):
                self._connection.close()
                if when == 'beside the source, after its checkpoint' and self._opened and not appears.placed:
                    place(database)

            def __getattr__(self, name):
                return getattr(self._connection, name)

        def connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            return Connection(connection, bool(args)) if threading.current_thread() is me else connection

        monkeypatch.setattr(duckdb, 'connect', connect)


@pytest.mark.parametrize('when, refusal, left_beside', [
    ('beside the source, after its checkpoint',
     'mmr.duckdb.wal is still present after a checkpoint; not compacting', ['mmr.duckdb.wal']),
    ('beside the source, during the rebuild',
     'a write-ahead log appeared beside the source during the rebuild', ['mmr.duckdb.wal']),
    ('beside the rebuilt file, after it is closed',
     'the rebuilt file still has a write-ahead log after detach', []),
])
def test_a_log_that_is_there_when_it_should_not_be_stops_the_rebuild_and_the_source_stays(database, monkeypatch,
                                                                                         when, refusal,
                                                                                         left_beside):
    """A log beside the source would be replayed onto the REBUILT file by the
    next open; one beside the rebuilt file means it is not all in the file
    that is about to be renamed. Either way: no swap, the source as it was,
    the rebuild's own files removed - and a log beside the source left for a
    person to look at."""
    source = database.read_bytes()
    appears = LogAppears(monkeypatch, database, when)

    with pytest.raises(CompactionError) as stopped:
        compact_database(database)

    monkeypatch.undo()
    assert str(stopped.value) == refusal and len(appears.placed) == 1
    assert database.read_bytes() == source, 'the source was replaced or rewritten'
    assert sorted(path.name for path in database.parent.iterdir()) == sorted([database.name] + left_beside)


def test_a_path_that_is_not_there_or_is_not_a_database_file_is_refused_and_nothing_is_created(tmp_path_factory):
    directory = tmp_path_factory.mktemp('data')
    (directory / 'notes.txt').write_text('not a database')

    for missing in ('mmr.duckdb', 'notes.csv'):
        with pytest.raises(FileNotFoundError):
            compact_database(directory / missing)
    with pytest.raises(ValueError) as refusal:
        compact_database(directory / 'notes.txt')

    assert str(refusal.value) == f'not a DuckDB file: {(directory / "notes.txt").resolve()}'
    assert [path.name for path in directory.iterdir()] == ['notes.txt']
    assert (directory / 'notes.txt').read_text() == 'not a database'


# ── a rebuild that is killed ─────────────────────────────────────────────────

_KILLED_REBUILD = r'''
import os, signal, sys
sys.path.insert(0, sys.argv[1])
import duckdb
from trader.data import db_compact
real_connect = duckdb.connect

class Connection:
    def __init__(self, connection):
        self._connection = connection
    def execute(self, sql, *args, **kwargs):
        if str(sql).startswith('INSERT INTO _new.main."proposals"'):
            os.kill(os.getpid(), signal.SIGKILL)            # the host goes down with rows half copied
        return self._connection.execute(sql, *args, **kwargs)
    def __getattr__(self, name):
        return getattr(self._connection, name)

duckdb.connect = lambda *args, **kwargs: Connection(real_connect(*args, **kwargs))
db_compact.compact_database(sys.argv[2])
'''


def _killed_rebuild(database):
    killed = subprocess.run([sys.executable, '-c', _KILLED_REBUILD, ROOT, str(database)],
                            capture_output=True, text=True)
    assert killed.returncode == -signal.SIGKILL, killed.stderr[-2000:]
    return sorted(path.name for path in database.parent.iterdir() if path != database)


def test_a_rebuild_killed_half_way_leaves_the_source_whole_and_does_not_stop_the_next_one(database):
    before = {name: _rows(database, name) for name in ('proposals', 'events')}
    source = database.read_bytes()

    left = _killed_rebuild(database)

    assert database.read_bytes() == source, 'a rebuild that never reached its swap changed the source'
    assert left and all(name.startswith('.mmr.duckdb.compact-') for name in left), left
    summary = compact_database(database, keep_old=False)
    assert {name: _rows(database, name) for name in before} == before
    assert summary['bytes_after'] < summary['bytes_before']
    assert database_usage(database)['dead_fraction'] == 0.0


def test_today_what_a_killed_rebuild_leaves_beside_the_database_is_never_removed(database):
    """PIN of today's behaviour, reported as a finding: the half-written copy
    and its spill directory are hidden files beside the trading database, as
    large as the rebuild had got; neither the next rebuild nor anything else
    removes them."""
    left = _killed_rebuild(database)
    assert any(name.endswith('.tmp') for name in left) and any(name.endswith('.spill') for name in left), left

    compact_database(database, keep_old=False)
    compact_database(database, keep_old=False)

    assert sorted(path.name for path in database.parent.iterdir() if path != database) == left


# ── the command, while a service is writing ──────────────────────────────────

def test_today_the_compact_command_rebuilds_the_trading_database_while_a_process_is_writing_to_it(
        database, monkeypatch, capsys):
    """PIN of today's behaviour (owner decision 23), not a requirement:
    `mmr data compact --apply` does not ask whether the services are stopped.
    It rebuilds mmr.duckdb under a writer - which waits, and loses nothing."""
    import argparse
    import json
    from types import SimpleNamespace

    from trader import mmr_cli as cli
    from trader.container import Container

    con = duckdb.connect(str(database))
    con.execute('DELETE FROM events WHERE id % 3 <> 1')        # most stored rows are now dead: worth a rebuild
    con.close()
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': str(database)})))
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    stream = subprocess.Popen([sys.executable, '-c', (
        'import sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'from trader.data.duckdb_store import DuckDBConnection\n'
        'store = DuckDBConnection(sys.argv[2])\n'
        'print("ready", flush=True)\n'
        'for count in range(1, 21):\n'
        '    store.execute("INSERT INTO acknowledged VALUES (?)", [f"service-{count:03d}"])\n'
        '    print(f"service-{count:03d}", flush=True)\n'
        '    if count == 3:\n'
        '        sys.stdin.readline()\n'), ROOT, str(database)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        text=True)
    try:
        assert stream.stdout.readline().strip() == 'ready'
        first = [stream.stdout.readline().strip() for _ in range(3)]
        stream.stdin.write('go\n')
        stream.stdin.flush()
        logging.disable(logging.CRITICAL)
        try:
            cli._handle_data_compact(argparse.Namespace(apply=True, discard_old=True, db=None))
        finally:
            logging.disable(logging.NOTSET)
        document = json.loads(capsys.readouterr().out)
        output, _ = stream.communicate(timeout=300)
    finally:
        if stream.poll() is None:
            stream.kill()
            stream.wait()

    row, = document['data']
    assert document['success'] is True and document['applied'] is True and cli._exit_code == 0
    assert row['db'] == database.name and row['worth_compacting'] is True and row['compacted'] is True
    acknowledged = first + output.split()
    assert stream.returncode == 0 and len(acknowledged) == 20
    assert [value[0] for value in _rows(database, 'acknowledged')] == sorted(acknowledged)
