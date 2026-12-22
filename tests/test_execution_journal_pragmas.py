"""The shared SQLite sidecar: how it is opened, and what one connection does to another.

`<duckdb_path>.execution.sqlite3` holds what must survive a crash between a
decision and its order: the server's intent claims and broker order ids, the
executor's intents, the order tracker's fill checkpoints and its outbox. Three
connections open it - two in trader_service (`ServerOrderJournal`,
`OrderLifecycleTracker`), one in strategy_service (`IntentStore`) - and every
one of them goes through `ExecutionJournal`.

Four settings decide what that file means under a crash and under contention,
and no test read any of them (gap G120 / X05-D17): a 60 s busy wait together
with `synchronous=OFF` and a rollback journal, and a deferred `BEGIN`, passed
the 1,777 tests of the 77 files that use the journal.

  * WAL: a reader in one service is not blocked by a writer in the other, and
    the backup's online copy sees committed transactions;
  * synchronous=FULL: a commit that returned is on disk - an intent claim that
    is lost after the order went out is a second order;
  * a 5 s busy wait: the bound on every journal step of the order path (the
    claim, the capacity read, the reservation, the finish - each is "5 s, then
    the fallback" in the placement path's own arithmetic);
  * BEGIN IMMEDIATE: a transaction owns the write lock from its first
    statement, so "read, then decide, then write" cannot interleave with the
    other service (tests/invariants/test_sidecar_two_connections.py holds the
    consequence; here is the mechanism, deterministically, on one thread).
"""
import contextlib
import os
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from trader.data.db_backup import _database_files, backup_sqlite_database
from trader.data.event_store import EventStore
from trader.data.execution_journal import ExecutionJournal
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore
from trader.trading.order_lifecycle import OrderLifecycleTracker


def _plain(path):
    return ExecutionJournal(path), lambda journal: journal.close()


def _server(path):
    journal = ServerOrderJournal(path)
    return journal.journal, lambda _: journal.journal.close()


def _intents(path):
    store = IntentStore(path)
    return store.journal, lambda _: store.journal.close()


def _tracker(path):
    tracker = OrderLifecycleTracker(EventStore(path))
    return tracker._journal, lambda _: tracker.close(timeout=5)


OPENERS = {'ExecutionJournal': _plain, 'ServerOrderJournal': _server, 'IntentStore': _intents,
           'OrderLifecycleTracker': _tracker}


@pytest.fixture(params=sorted(OPENERS))
def journal(request, tmp_path):
    opened, close = OPENERS[request.param](str(tmp_path / 'mmr.duckdb'))
    yield opened
    close(opened)


def _settings(journal):
    with journal.transaction() as conn:
        return (conn.execute('PRAGMA journal_mode').fetchone()[0],
                conn.execute('PRAGMA synchronous').fetchone()[0],
                conn.execute('PRAGMA busy_timeout').fetchone()[0])


def test_every_connection_to_the_sidecar_is_wal_fully_synchronous_and_waits_five_seconds(journal):
    """Whichever class opened it: these are per-connection settings, so a
    connection that skipped one would be the weak one of the three."""
    mode, synchronous, busy_ms = _settings(journal)
    assert mode == 'wal'
    assert synchronous == 2, 'FULL: a commit that returned must be on disk'
    assert busy_ms == 5000, 'the journal step of the order path is bounded at 5 s'


def test_the_file_is_left_in_wal_mode_for_every_other_reader(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    try:
        other = sqlite3.connect(journal.path)
        try:
            assert other.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
        finally:
            other.close()
    finally:
        journal.close()


def test_a_journal_restored_from_a_snapshot_is_put_back_into_wal_mode(tmp_path):
    """A snapshot is a standalone rollback-journal file by design (db_backup
    says so); opening it as the journal must turn WAL back on."""
    (tmp_path / 'live').mkdir()
    live = ExecutionJournal(str(tmp_path / 'live' / 'mmr.duckdb'))
    with live.transaction() as conn:
        conn.execute("INSERT INTO execution_intents VALUES ('kept', 's', 1, 'OPEN', 'FILLED', '{}', 1.0)")
    restored_dir = tmp_path / 'restored'
    restored_dir.mkdir()
    backup_sqlite_database(live.path, str(restored_dir / 'mmr.duckdb.execution.sqlite3'))
    live.close()
    check = sqlite3.connect(restored_dir / 'mmr.duckdb.execution.sqlite3')
    assert check.execute('PRAGMA journal_mode').fetchone()[0] == 'delete'
    check.close()

    restored = ExecutionJournal(str(restored_dir / 'mmr.duckdb'))
    try:
        assert _settings(restored) == ('wal', 2, 5000)
        with restored.transaction() as conn:
            assert [row['intent_id'] for row in conn.execute('SELECT intent_id FROM execution_intents')] == ['kept']
    finally:
        restored.close()


def test_the_sidecar_is_named_after_its_trading_database_and_is_what_the_backup_copies(tmp_path):
    database = tmp_path / 'mmr.duckdb'
    journal = ExecutionJournal(str(database))
    try:
        assert journal.path == str(database.resolve()) + '.execution.sqlite3'
        assert Path(journal.path) in _database_files(tmp_path), 'a journal the backup does not pick up is lost with the volume'
    finally:
        journal.close()


def test_a_home_relative_database_path_is_expanded(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    journal = ExecutionJournal('~/mmr.duckdb')
    try:
        assert journal.path == str((tmp_path / 'mmr.duckdb').resolve()) + '.execution.sqlite3'
        assert Path(journal.path).exists()
    finally:
        journal.close()


# What both services, the backup and the operator tools read from this file.
SCHEMA = {
    'execution_intents': ['intent_id', 'strategy', 'conid', 'kind', 'status', 'payload', 'updated'],
    'execution_bar_progress': ['strategy', 'conid', 'entry_bar_ts', 'watermark', 'bars_held'],
    'broker_order_progress': ['identity', 'cumulative', 'notional', 'terminal', 'snapshot'],
    'broker_execution_receipts': ['identity', 'payload'],
    'broker_event_outbox': ['identity', 'payload', 'delivered'],
}
PRIMARY_KEYS = {
    'execution_intents': ['intent_id'],
    'execution_bar_progress': ['strategy', 'conid', 'entry_bar_ts'],
    'broker_order_progress': ['identity'],
    'broker_execution_receipts': ['identity'],
    'broker_event_outbox': ['identity'],
}


def test_a_new_journal_has_exactly_the_tables_the_services_share(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    try:
        with journal.transaction() as conn:
            tables = sorted(row['name'] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"))
            assert tables == sorted(SCHEMA)
            for table, columns in SCHEMA.items():
                info = conn.execute(f'PRAGMA table_info({table})').fetchall()
                assert [row['name'] for row in info] == columns, table
                keyed = sorted((row['pk'], row['name']) for row in info if row['pk'])
                assert [name for _, name in keyed] == PRIMARY_KEYS[table], table
            indexes = {row['name'] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%'")}
            assert indexes == {'intent_owner', 'outbox_owed'}
            assert [row['name'] for row in conn.execute("PRAGMA index_info('intent_owner')")] == [
                'strategy', 'conid', 'kind', 'status']
            assert conn.execute("INSERT INTO broker_event_outbox(identity, payload) VALUES ('e', '{}')").rowcount == 1
            assert conn.execute('SELECT delivered FROM broker_event_outbox').fetchone()['delivered'] == 0, (
                'a new outbox row is undelivered until the audit store has it')
    finally:
        journal.close()


def test_rows_are_addressable_by_column_name(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    try:
        with journal.transaction() as conn:
            conn.execute("INSERT INTO broker_execution_receipts VALUES ('exec-1', '{\"shares\": 40}')")
            row = conn.execute('SELECT identity, payload FROM broker_execution_receipts').fetchone()
        assert row['identity'] == 'exec-1' and row['payload'] == '{"shares": 40}'
    finally:
        journal.close()


# ── one transaction at a time, from its first statement ──────────────────────

def _other_connection(journal):
    """A second connection that does not wait at all: what it is refused, it is
    refused now."""
    other = sqlite3.connect(journal.path, timeout=0, isolation_level=None)
    other.execute('PRAGMA busy_timeout=0')
    return other


def test_a_transaction_owns_the_write_lock_before_it_has_written_anything(tmp_path):
    """Read, decide, write - with the other service kept out from the READ on.
    Under a deferred BEGIN the lock is only taken at the first write, two
    connections both read "not claimed", and the loser of the race is told
    `database is locked` instead of "already claimed"."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    other = _other_connection(journal)
    try:
        with journal.transaction() as conn:
            conn.execute('SELECT count(*) FROM execution_intents').fetchone()      # a read, nothing more
            with pytest.raises(sqlite3.OperationalError, match='locked'):
                other.execute('BEGIN IMMEDIATE')
        other.execute('BEGIN IMMEDIATE')                                          # free again once it ended
        other.execute('ROLLBACK')
    finally:
        other.close()
        journal.close()


def test_a_reader_on_another_connection_is_not_blocked_by_an_open_transaction(tmp_path):
    """The backup and an operator's read-only look do not wait for a service's
    transaction, and see the last COMMITTED state. (True of a rollback journal
    as well, as long as the transaction has not come to its commit: the test
    after this one is the half that needs WAL.)"""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    other = _other_connection(journal)
    try:
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('first', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('uncommitted', 's', 2, 'OPEN', 'CREATED', '{}', 2.0)")
            seen = [row[0] for row in other.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id')]
            assert seen == ['first']
        seen = [row[0] for row in other.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id')]
        assert seen == ['first', 'uncommitted']
    finally:
        other.close()
        journal.close()


def test_a_reader_that_is_still_reading_does_not_keep_a_service_from_committing(tmp_path):
    """WAL, in what it is for. The backup's online copy and an operator's look
    hold a read open for as long as they take. Under a rollback journal a
    commit has to wait until every reader has gone, and gives up as `database
    is locked` when the busy wait runs out: an intent claim, or the record of
    a fill, refused because somebody was reading. (The wait itself is the 5 s
    pinned above; it is shortened here so that a failure does not spend it.)"""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    reader = _other_connection(journal)
    everything = 'SELECT intent_id FROM execution_intents ORDER BY intent_id'
    try:
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
            conn.execute("INSERT INTO execution_intents VALUES ('first', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
        reader.execute('BEGIN')
        assert reader.execute(everything).fetchall() == [('first',)]          # its read is open from here on

        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('second', 's', 2, 'CLOSE', 'CREATED', '{}', 2.0)")

        assert reader.execute(everything).fetchall() == [('first',)], 'a read in progress changed under the reader'
        reader.execute('COMMIT')
        assert reader.execute(everything).fetchall() == [('first',), ('second',)]
    finally:
        reader.close()
        journal.close()


def test_a_transaction_that_raises_leaves_nothing_behind_and_the_journal_usable(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    other = _other_connection(journal)
    try:
        with pytest.raises(KeyError):
            with journal.transaction() as conn:
                conn.execute("INSERT INTO execution_intents VALUES ('half', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
                raise KeyError('decided against it')
        assert other.execute('SELECT count(*) FROM execution_intents').fetchone() == (0,)
        other.execute('BEGIN IMMEDIATE')          # the failed transaction did not keep the write lock
        other.execute('ROLLBACK')
        with journal.transaction() as conn:       # nor its own
            conn.execute("INSERT INTO execution_intents VALUES ('whole', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
        assert other.execute('SELECT intent_id FROM execution_intents').fetchall() == [('whole',)]
    finally:
        other.close()
        journal.close()


def test_a_transaction_that_returns_is_committed_for_every_other_connection(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    try:
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('claimed', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
        fresh = sqlite3.connect(journal.path)
        try:
            assert fresh.execute('SELECT intent_id FROM execution_intents').fetchall() == [('claimed',)]
        finally:
            fresh.close()
    finally:
        journal.close()


def test_a_call_that_cannot_get_the_write_lock_fails_as_locked_and_can_be_made_again(tmp_path):
    """The failure every journal step of the order path is written against:
    `OperationalError: database is locked`, raised - not a hang, and not a
    half-open transaction left on the connection. (The wait itself is the
    5 s pinned above; it is shortened here so the test does not spend it.)"""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    holder = _other_connection(journal)
    try:
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
        holder.execute('BEGIN IMMEDIATE')
        with pytest.raises(sqlite3.OperationalError, match='database is locked'):
            with journal.transaction() as conn:
                pytest.fail('the body ran without the write lock')
        holder.execute('ROLLBACK')
        with journal.transaction() as conn:
            conn.execute("INSERT INTO execution_intents VALUES ('after', 's', 1, 'OPEN', 'CREATED', '{}', 1.0)")
        assert holder.execute('SELECT intent_id FROM execution_intents').fetchall() == [('after',)]
    finally:
        holder.close()
        journal.close()


def test_the_connection_is_shared_between_the_threads_of_one_service(tmp_path):
    """trader_service calls its journal from worker threads (`to_thread`), one
    at a time under the journal's own lock."""
    import threading

    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    errors = []

    def claim(name):
        try:
            with journal.transaction() as conn:
                conn.execute('INSERT INTO execution_intents VALUES (?, ?, 1, ?, ?, ?, 1.0)',
                             (name, 's', 'OPEN', 'CREATED', '{}'))
        except Exception as ex:      # pragma: no cover - the assertion below reports it
            errors.append(ex)

    try:
        workers = [threading.Thread(target=claim, args=(f'intent-{i}',)) for i in range(8)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(30)
        assert errors == []
        with journal.transaction() as conn:
            assert conn.execute('SELECT count(*) FROM execution_intents').fetchone()[0] == 8
    finally:
        journal.close()


# ── one thread at a time, from the BEGIN to the COMMIT ───────────────────────
#
# The eight threads above overlap, or do not, as the scheduler has it. With
# the journal's lock removed this file passed 8 runs in 40 (2 in 40 on a
# busier machine), and with the lock held for the BEGIN only 16 in 40 (7 in
# 40). `transaction` is a context manager, which the mutation runner does not
# mutate, so the lock rested on that race alone. Nothing below is left to the
# scheduler.
#
# What the lock is for: the threads of one service share ONE connection, and
# SQLite knows a transaction per connection, not per thread. A second thread's
# `BEGIN IMMEDIATE` on a connection that has a transaction open is refused as
# `cannot start a transaction within a transaction`, and the rollback that
# follows undoes what the FIRST thread wrote. One caller is handed a storage
# error; the other was told its write succeeded, and it is not in the journal.

def _another_thread_could_take(lock) -> bool:
    """Asked without waiting, and by a thread of its own: the journal's lock is
    re-entrant, so the thread that holds it would simply be given it again."""
    answer = []

    def ask():
        answer.append(lock.acquire(blocking=False))
        if answer[0]:
            lock.release()

    asker = threading.Thread(target=ask)
    asker.start()
    asker.join(60)
    return answer[0]


def _is_inside(thread, function) -> bool:
    """Is `thread`, at this moment, somewhere inside a call of `function`?"""
    frame = sys._current_frames().get(thread.ident)
    while frame is not None:
        if frame.f_code is function.__code__:
            return True
        frame = frame.f_back
    return False


_A_CLAIM = "INSERT INTO execution_intents VALUES (?, 'orb_bhp', 4036812, 'CLOSE', 'CREATED', '{}', 2.0)"


@pytest.mark.parametrize('ending, statements', [
    ('it commits', ['BEGIN', 'INSERT', 'SELECT', 'COMMIT']),
    ('its body raises', ['BEGIN', 'INSERT', 'ROLLBACK']),
])
def test_no_other_thread_can_have_the_journal_at_any_statement_of_a_transaction(tmp_path, ending, statements):
    """Asked at EVERY statement the connection runs for a transaction - its
    BEGIN, each statement of its body, its COMMIT or its ROLLBACK - another
    thread cannot have the journal; when the transaction is over, it can.
    A lock held for the BEGIN alone, taken only after it, let go before the
    commit or before the rollback, or not let go when the body raised, fails
    here every time."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    free_at = []
    journal._connection.set_trace_callback(
        lambda statement: free_at.append((statement.split()[0], _another_thread_could_take(journal._lock))))
    try:
        if ending == 'it commits':
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, ('claimed',))
                conn.execute('SELECT count(*) FROM execution_intents').fetchone()
        else:
            with pytest.raises(KeyError):
                with journal.transaction() as conn:
                    conn.execute(_A_CLAIM, ('decided against',))
                    raise KeyError('decided against it')
        journal._connection.set_trace_callback(None)

        assert [statement for statement, _ in free_at] == statements, (
            'the transaction was not watched from its first statement to its last')
        open_to_others = [statement for statement, free in free_at if free]
        assert open_to_others == [], (
            f'another thread could have had the journal while a transaction was open on its connection: '
            f'at the {" and the ".join(open_to_others)}')
        assert _another_thread_could_take(journal._lock), 'the journal was still held when the transaction was over'
    finally:
        journal.close()


def test_a_thread_that_asks_while_another_is_inside_a_transaction_gets_its_own_afterwards(tmp_path):
    """One thread is held inside its transaction, its row written and not yet
    committed, and a second thread asks for a transaction. The second has
    neither failed nor begun for as long as the first is inside; when the
    first has left, both were told their write succeeded, the connection ran
    one transaction after the other, and both rows are in the file.

    Where the second thread is made to run is scheduling only, as in
    tests/invariants/test_sidecar_two_connections.py: if the journal would let
    it in beside the open transaction it is run there to its end, otherwise it
    is left at the journal's door until the first has gone. What is asserted
    is what each thread was told and what the file holds."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    ran = []                               # (thread, statement) in the order the shared connection ran them
    journal._connection.set_trace_callback(
        lambda statement: ran.append((threading.current_thread().name, statement.split()[0])))
    inside, leave, told = threading.Event(), threading.Event(), {}

    def claim(intent_id, held):
        try:
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, (intent_id,))
                if held:
                    inside.set()
                    assert leave.wait(60), 'the test never let the first thread go on'
            told[intent_id] = 'written'
        except BaseException as ex:        # reported to the test thread, which decides
            told[intent_id] = ex

    first = threading.Thread(target=claim, args=('held', True), name='first', daemon=True)
    second = threading.Thread(target=claim, args=('asked', False), name='second', daemon=True)
    try:
        first.start()
        assert inside.wait(60), f'the first thread never got inside its transaction: {told}'
        nothing_in_its_way = _another_thread_could_take(journal._lock)
        second.start()
        if nothing_in_its_way:
            second.join(60)                # it runs to its end, whatever that is, beside the open transaction
        else:
            waited_from = time.monotonic()
            while (second.is_alive() and not _is_inside(second, ExecutionJournal.transaction.__wrapped__)
                   and time.monotonic() - waited_from < 60):
                time.sleep(0.001)          # until it is at the journal's door

        assert 'asked' not in told and 'second' not in {thread for thread, _ in ran}, (
            f'with the first thread still inside its transaction, the second thread ran '
            f'{[statement for thread, statement in ran if thread == "second"]} on the shared connection '
            f'and was told {told.get("asked", "nothing yet")!r}')
        assert _is_inside(second, ExecutionJournal.transaction.__wrapped__), (
            'the second thread was not asking for its transaction while the first was inside')

        leave.set()
        first.join(60)
        second.join(60)
        assert not first.is_alive() and not second.is_alive()
        journal._connection.set_trace_callback(None)
        assert told == {'held': 'written', 'asked': 'written'}, told
        assert ran == [('first', 'BEGIN'), ('first', 'INSERT'), ('first', 'COMMIT'),
                       ('second', 'BEGIN'), ('second', 'INSERT'), ('second', 'COMMIT')]
        assert committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall() == [
            ('asked',), ('held',)], 'a write the journal acknowledged is not in the file'
    finally:
        leave.set()
        for thread in (first, second):
            if thread.ident is not None:
                thread.join(60)
        committed.close()
        journal.close()


def test_the_connection_is_closed_only_by_a_thread_that_has_the_journal_to_itself(tmp_path):
    """`close` takes the same lock: asked at the moment the connection is
    closed, no other thread can have the journal - so none is inside a
    transaction on it. A close that does not wait takes the connection from
    under a transaction whose caller is then handed `Cannot operate on a
    closed database` for a write it had every right to make."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    close_the_connection, free_when_closed = journal._finalizer, []

    def closing():
        free_when_closed.append(_another_thread_could_take(journal._lock))
        close_the_connection()

    journal._finalizer = closing
    journal.close()

    assert free_when_closed == [False], 'the connection was closed while another thread could have been using it'
    assert _another_thread_could_take(journal._lock), 'the journal was still held after it was closed'
    with pytest.raises(sqlite3.ProgrammingError):
        with journal.transaction():
            pass


# ── ONE hold of the journal, from before the BEGIN until after the COMMIT ────
#
# The tests above ask whether another thread could have the journal AT each
# statement of a transaction, and put a second thread behind a first that is
# held inside its BODY. A lock that is let go before the COMMIT or the
# ROLLBACK and STAYS let go fails them. One that is let go and taken AGAIN
# between two phases of a transaction - held at every statement, never across
# them - passes them: with the lock let go between the body and the COMMIT
# this file passed 49 runs in 50, while eight threads making 300 claims each
# through one journal lost 16 to 44 acknowledged writes a run and were handed
# `cannot start a transaction within a transaction` 18 to 63 times (the
# journal as shipped: none and none). Let go between the BEGIN and the body,
# or before the COMMIT of a body that only read, it passed every run. A lock
# that is waited for 50 ms and then done without passed four runs in six on
# one machine and six in six on another.
#
# So the journal's own lock is watched here. The test is told each time a
# thread has let go of it, and when a thread is about to wait for it; and the
# lock's time is the test's: a thread that asks with a time limit, or without
# waiting, while another thread has the journal is refused there and then.
# Nothing is left to the scheduler, and nothing waits for a clock.
#
# Also here, because they are the same hold seen from its end: a body that is
# interrupted by something that is not an `Exception`, and a COMMIT that
# fails. Rolled back only for an `Exception`, or not rolled back after a
# failed COMMIT, the transaction is still open on the shared connection when
# the journal is let go - both passed this file, three runs in three.

class _WatchedLock:
    """The journal's own lock, with the test looking on.

    `let_go(name)` is called - by the thread that did - each time a thread has
    let go of the lock completely (it is re-entrant: only the outermost
    release counts). `waits(name)` is called by a thread that is about to wait
    for the lock for as long as it takes, because another thread has it. A
    thread that asks WITHOUT waiting, or with a time limit, while another
    thread has the lock is refused at once and counted in `refused`: its time
    has run out. (One that goes on asking so - a thousand times - is waiting
    in its own way, and `waits` is told that too.)"""

    def __init__(self, lock, let_go=None, waits=None):
        self._lock, self._let_go, self._waits = lock, let_go, waits
        self._state = threading.Lock()
        self._holder, self._depth = None, 0
        self.asked, self.refused = [], {}

    def acquire(self, blocking=True, timeout=-1):
        name = threading.current_thread().name
        with self._state:
            self.asked.append(name)
            another_has_it = self._holder not in (None, name)
            refused = another_has_it and (not blocking or timeout >= 0)
            if refused:
                self.refused[name] = self.refused.get(name, 0) + 1
        if another_has_it and self._waits is not None and (not refused or self.refused[name] == 1000):
            self._waits(name)
        if refused:
            return False
        got = self._lock.acquire(blocking, timeout)
        if got:
            with self._state:
                self._holder, self._depth = name, self._depth + 1
        return got

    def release(self):
        name = threading.current_thread().name
        with self._state:
            self._depth -= 1
            outermost = self._depth == 0
            if outermost:
                self._holder = None
        self._lock.release()
        if outermost and self._let_go is not None:
            self._let_go(name)

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *exc):
        self.release()


class _ItsNextCommitFails:
    """The journal's connection, whose next COMMIT fails before anything is
    committed and leaves the transaction open - as SQLite may leave it when
    the disk is full, which is why a failed COMMIT is to be rolled back."""

    def __init__(self, connection):
        self._connection, self._failed = connection, False

    def commit(self):
        if not self._failed:
            self._failed = True
            raise sqlite3.OperationalError('database or disk is full')
        return self._connection.commit()

    def __getattr__(self, name):
        return getattr(self._connection, name)


# How a transaction ends -> the statement that ends it, and what its caller is told.
_A_TRANSACTION_ENDS = {
    'returns': ('COMMIT', 'returned'),
    'raises': ('ROLLBACK', ('KeyError', ('decided against it',))),
    'is interrupted': ('ROLLBACK', ('KeyboardInterrupt', ('the service is being stopped',))),
    'has its commit fail': ('ROLLBACK', ('OperationalError', ('database or disk is full',))),
}


@example(['writes'], 'returns')
@example(['reads'], 'returns')
@example([], 'returns')
@example(['writes'], 'raises')
@example(['writes'], 'is interrupted')
@example(['writes'], 'has its commit fail')
@example(['reads'], 'has its commit fail')
@settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(st.sampled_from(['reads', 'writes']), max_size=3), st.sampled_from(sorted(_A_TRANSACTION_ENDS)))
def test_a_thread_let_in_the_moment_another_lets_go_of_the_journal_finds_no_transaction_open(body, ending):
    """For ALL bodies of up to three reads and writes, or of none, and however
    the transaction ends - it returns, it raises, it is interrupted by
    something that is not an `Exception`, its COMMIT fails: the FIRST time
    the first thread lets go of the journal, wherever in its transaction that
    is, a second thread's whole transaction is run on the shared connection,
    there and then, to its end. By then the connection had run all of the
    first transaction, its COMMIT or its ROLLBACK included; each caller is
    told what happened to its own transaction and to no other; and the file
    holds what they were told.

    A lock let go between the BEGIN and the body, between the body and the
    COMMIT or the ROLLBACK, or before a transaction that is not to be
    committed has been rolled back, lets the second thread in on a connection
    that still has the first one's transaction open: its BEGIN is refused,
    and its rollback undoes what the first thread wrote. (One let go before
    the BEGIN lets it in with nothing yet to keep it from - and keeps nobody
    out of the transaction that follows.)"""
    ends_with, first_is_told = _A_TRANSACTION_ENDS[ending]
    statements = ['BEGIN', *('SELECT' if step == 'reads' else 'INSERT' for step in body), ends_with]
    its_rows = [(f'held-{index}',) for index, step in enumerate(body) if step == 'writes']
    with tempfile.TemporaryDirectory() as directory:
        journal = ExecutionJournal(os.path.join(directory, 'mmr.duckdb'))
        committed = _other_connection(journal)
        ran, told, had_run_when_let_go, second_never_ended = [], {}, [], []
        journal._connection.set_trace_callback(
            lambda statement: ran.append((threading.current_thread().name, statement.split()[0])))
        if ending == 'has its commit fail':
            journal._connection = _ItsNextCommitFails(journal._connection)

        def second_transaction():
            try:
                with journal.transaction() as conn:
                    conn.execute(_A_CLAIM, ('asked',))
                told['second'] = 'written'
            except BaseException as ex:        # reported to the test thread, which decides
                told['second'] = (type(ex).__name__, ex.args)

        def let_go(name):
            if name == 'first' and not had_run_when_let_go:
                had_run_when_let_go.append([statement for _, statement in ran])
                second = threading.Thread(target=second_transaction, name='second', daemon=True)
                second.start()
                second.join(60)
                second_never_ended.append(second.is_alive())

        journal._lock = watched = _WatchedLock(journal._lock, let_go=let_go)

        def first_transaction():
            try:
                with journal.transaction() as conn:
                    for index, step in enumerate(body):
                        if step == 'reads':
                            conn.execute('SELECT count(*) FROM execution_intents').fetchone()
                        else:
                            conn.execute(_A_CLAIM, (f'held-{index}',))
                    if ending == 'raises':
                        raise KeyError('decided against it')
                    if ending == 'is interrupted':
                        raise KeyboardInterrupt('the service is being stopped')
                told['first'] = 'returned'
            except BaseException as ex:        # reported to the test thread, which decides
                told['first'] = (type(ex).__name__, ex.args)

        first = threading.Thread(target=first_transaction, name='first', daemon=True)
        try:
            first.start()
            first.join(120)
            assert not first.is_alive() and second_never_ended in ([], [False]), 'a transaction never came to an end'
            journal._connection.set_trace_callback(None)

            assert 'first' in watched.asked, (
                f'the first thread ran its transaction ({[statement for _, statement in ran]}) without asking for '
                f'the journal: nothing kept another thread off the connection meanwhile')
            assert had_run_when_let_go, (
                f'the first thread never let go of the journal; its caller was told {told.get("first")!r}')
            assert had_run_when_let_go[0] == statements, (
                f'the first thread let go of the journal when the connection had run {had_run_when_let_go[0]} of '
                f'its transaction, which is {statements}: the second thread, let in there, was told '
                f'{told.get("second")!r} and the first {told.get("first")!r}')
            assert told == {'first': first_is_told, 'second': 'written'}, told
            assert ran == [('first', statement) for statement in statements] + [
                ('second', 'BEGIN'), ('second', 'INSERT'), ('second', 'COMMIT')]
            assert committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall() == (
                [('asked',), *its_rows] if ending == 'returns' else [('asked',)]), (
                'the file does not hold what the two callers were told')
        finally:
            committed.close()
            journal._finalizer()           # not `close`: a thread that ended holding the journal would keep it out


def test_a_thread_that_asks_for_the_journal_while_another_is_inside_waits_for_as_long_as_it_takes(tmp_path):
    """The first thread is held inside its transaction, its row written and
    not committed, and a second thread asks for a transaction. However long
    the first one takes, the second neither fails nor begins meanwhile. A
    journal that waits for a while and then goes ahead without the lock is
    told here, at once, that its time has run out - and what it does then is
    on the shared connection, beside the open transaction: a storage error
    for one caller and a lost write for the other.

    Asserted is what each caller was told and what the file holds; the way
    the lock is asked for only decides when the test goes on."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    ran, told = [], {}
    journal._connection.set_trace_callback(
        lambda statement: ran.append((threading.current_thread().name, statement.split()[0])))
    inside, leave, second_waits_or_has_ended = threading.Event(), threading.Event(), threading.Event()
    journal._lock = watched = _WatchedLock(
        journal._lock, waits=lambda name: second_waits_or_has_ended.set() if name == 'second' else None)

    def claim(intent_id, held):
        try:
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, (intent_id,))
                if held:
                    inside.set()
                    assert leave.wait(120), 'the test never let the first thread go on'
            told[intent_id] = 'written'
        except BaseException as ex:        # reported to the test thread, which decides
            told[intent_id] = ex
        finally:
            if not held:
                second_waits_or_has_ended.set()

    first = threading.Thread(target=claim, args=('held', True), name='first', daemon=True)
    second = threading.Thread(target=claim, args=('asked', False), name='second', daemon=True)
    try:
        first.start()
        assert inside.wait(60), f'the first thread never got inside its transaction: {told}'
        second.start()
        assert second_waits_or_has_ended.wait(60), 'the second thread neither waited for the journal nor ended'

        assert 'asked' not in told and 'second' not in {thread for thread, _ in ran}, (
            f'with the first thread still inside its transaction, the second thread ran '
            f'{[statement for thread, statement in ran if thread == "second"]} on the shared connection and was '
            f'told {told.get("asked", "nothing yet")!r} (it had been refused the journal '
            f'{watched.refused.get("second", 0)} time(s) for asking with a time limit or without waiting)')

        leave.set()
        first.join(60)
        second.join(60)
        assert not first.is_alive() and not second.is_alive()
        journal._connection.set_trace_callback(None)
        assert told == {'held': 'written', 'asked': 'written'}, told
        assert ran == [('first', 'BEGIN'), ('first', 'INSERT'), ('first', 'COMMIT'),
                       ('second', 'BEGIN'), ('second', 'INSERT'), ('second', 'COMMIT')]
        assert committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall() == [
            ('asked',), ('held',)], 'a write the journal acknowledged is not in the file'
    finally:
        leave.set()
        for thread in (first, second):
            if thread.ident is not None:
                thread.join(60)
        committed.close()
        journal._finalizer()               # not `close`: a thread that ended holding the journal would keep it out


# `close`, with somebody there. The test of `close` further up asks who could
# have the journal at the moment the connection is closed - with nobody else
# about. A close that asks for the lock without waiting, and closes whether
# it got it or not, passed this file every run.

def test_a_close_asked_for_while_a_thread_is_inside_a_transaction_waits_until_it_is_over(tmp_path):
    """One thread is held inside its transaction, its row written and not
    committed, and another closes the journal. The connection is not closed
    until the transaction is over, however long that takes; then the row is
    in the file and the journal is closed. A close that asks for the lock
    without waiting, or gives up waiting, takes the connection from under the
    transaction, whose caller is handed `Cannot operate on a closed database`
    for a write it had every right to make."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    path, told = journal.path, {}
    inside, leave, closer_waits_or_has_ended = threading.Event(), threading.Event(), threading.Event()
    journal._lock = watched = _WatchedLock(
        journal._lock, waits=lambda name: closer_waits_or_has_ended.set() if name == 'closer' else None)

    def claim():
        try:
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, ('held',))
                inside.set()
                assert leave.wait(120), 'the test never let the first thread go on'
            told['held'] = 'written'
        except BaseException as ex:        # reported to the test thread, which decides
            told['held'] = ex

    def close():
        try:
            journal.close()
            told['close'] = 'closed'
        except BaseException as ex:        # reported to the test thread, which decides
            told['close'] = ex
        finally:
            closer_waits_or_has_ended.set()

    first = threading.Thread(target=claim, name='first', daemon=True)
    closer = threading.Thread(target=close, name='closer', daemon=True)
    try:
        first.start()
        assert inside.wait(60), f'the first thread never got inside its transaction: {told}'
        closer.start()
        assert closer_waits_or_has_ended.wait(60), 'the closing thread neither waited for the journal nor ended'

        assert 'close' not in told, (
            f'the journal was closed ({told["close"]!r}) while a thread was inside a transaction on its connection '
            f'(the closing thread had been refused the lock {watched.refused.get("closer", 0)} time(s) for asking '
            f'with a time limit or without waiting)')

        leave.set()
        first.join(60)
        closer.join(60)
        assert not first.is_alive() and not closer.is_alive()
        assert told == {'held': 'written', 'close': 'closed'}, told
        check = sqlite3.connect(path)
        try:
            assert check.execute('SELECT intent_id FROM execution_intents').fetchall() == [('held',)], (
                'a write the journal acknowledged is not in the file')
        finally:
            check.close()
        with pytest.raises(sqlite3.ProgrammingError):
            with journal.transaction():
                pass
    finally:
        leave.set()
        for thread in (first, closer):
            if thread.ident is not None:
                thread.join(60)
        journal._finalizer()               # not `close`: a thread that ended holding the journal would keep it out


# BUG-133 (found while writing the tests above, as NEW-WP-25-1). The lock is
# re-entrant, so the one thread it does not keep out is the thread that is
# already inside. Asked for a second transaction from inside its first, that
# thread's BEGIN was refused as a second thread's would be, the rollback that
# followed undid what the OUTER transaction had written - and the outer one,
# whose commit had nothing left to commit, returned as if it had succeeded:
# `a transaction returned without an error and the file holds []`. No caller
# in trader/ asks for a transaction from inside one (scanned 2026-12-12: no
# `with ...transaction()` body calls `transaction()`, or a method of its own
# class that opens one), so it was a trap and not a loss that was happening:
# the first change that nests would have lost an intent claim with no error.
#
# The journal now refuses the request itself, before anything is begun, and
# rolls back nothing it did not begin. The first test is the pin as it was
# written (it accepts either right answer for the outer transaction); the
# ones after it say which answer the journal gives, and hold the neighbours
# of the repair: nesting made to WORK, which would permit what was refused; a
# refusal that stays after the transaction it was about is over, which would
# refuse every later journal step of the order path, exits included; one
# decided on what the CONNECTION says, which would keep a journal shut that
# heals itself today; and one shared between journals.

def test_a_transaction_that_returns_is_committed_also_when_another_was_asked_for_from_inside_it(tmp_path):
    """Whatever the inner one is told. For the outer one two answers are
    right: it is told that it did not happen, or what it wrote is in the
    file. Told nothing, with nothing written, is what the journal did."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    try:
        inner_was_told = 'nothing'
        try:
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, ('outer',))
                try:
                    with journal.transaction() as inner:
                        inner.execute(_A_CLAIM, ('inner',))
                except sqlite3.Error as ex:
                    inner_was_told = ex        # refused: right, as long as the outer one is not harmed
            returned = True
        except sqlite3.Error:
            returned = False                   # the outer caller is told: one of the two right answers
        on_file = [row[0] for row in committed.execute('SELECT intent_id FROM execution_intents')]
        assert not returned or 'outer' in on_file, (
            f'a transaction returned without an error and the file holds {on_file}; the transaction asked for '
            f'from inside it was told {inner_was_told!r}')
    finally:
        committed.close()
        journal.close()


def _statements_of_this_thread(journal):
    """Every statement the journal's connection runs from here on for the
    calling thread (the lifecycle tracker has a worker of its own)."""
    ran, this = [], threading.get_ident()
    journal._connection.set_trace_callback(
        lambda statement: ran.append(statement.split()[0]) if threading.get_ident() == this else None)
    return ran


def test_a_transaction_asked_for_from_inside_one_is_refused_before_anything_is_begun(journal):
    """For every owner of a journal. The request is refused as a misuse, in
    words that name it; its body does not run; the connection is asked for
    nothing on its behalf - no BEGIN that SQLite refuses, no ROLLBACK - and
    the transaction it was made from goes on: what it wrote before the
    request and what it writes after it are both committed."""
    ran = _statements_of_this_thread(journal)
    with journal.transaction() as conn:
        conn.execute(_A_CLAIM, ('before',))
        with pytest.raises(sqlite3.ProgrammingError, match='already inside one.*do not nest') as refusal:
            with journal.transaction():
                pytest.fail('the body of a transaction asked for from inside one ran')
        assert journal.path in str(refusal.value)
        assert conn.in_transaction, 'the outer transaction was ended by the refusal of the inner one'
        conn.execute(_A_CLAIM, ('after',))
    journal._connection.set_trace_callback(None)

    assert ran == ['BEGIN', 'INSERT', 'INSERT', 'COMMIT']
    committed = _other_connection(journal)
    try:
        assert committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall() == [
            ('after',), ('before',)]
    finally:
        committed.close()


def test_a_refusal_the_outer_body_does_not_catch_is_told_to_its_caller_and_nothing_of_it_is_written(tmp_path):
    """The other right answer: the outer transaction is told, by the error
    that passes through it, and is rolled back as any transaction that
    raises - once, by the call that began it."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    try:
        ran = _statements_of_this_thread(journal)
        with pytest.raises(sqlite3.ProgrammingError, match='do not nest'):
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, ('outer',))
                with journal.transaction():
                    pytest.fail('the body of a transaction asked for from inside one ran')
        journal._connection.set_trace_callback(None)
        assert ran == ['BEGIN', 'INSERT', 'ROLLBACK']
        assert committed.execute('SELECT intent_id FROM execution_intents').fetchall() == []
    finally:
        committed.close()
        journal.close()


def _refused_and_caught(journal):
    with journal.transaction() as conn:
        conn.execute(_A_CLAIM, ('outer',))
        for _ in range(2):                                     # asked twice: refused twice
            with pytest.raises(sqlite3.ProgrammingError):
                with journal.transaction():
                    pytest.fail('nested')


def _refused_and_not_caught(journal):
    with pytest.raises(sqlite3.ProgrammingError):
        with journal.transaction() as conn:
            conn.execute(_A_CLAIM, ('outer',))
            with journal.transaction():
                pytest.fail('nested')


def _refused_and_then_the_outer_body_raises(journal):
    with pytest.raises(KeyError):
        with journal.transaction() as conn:
            conn.execute(_A_CLAIM, ('outer',))
            with pytest.raises(sqlite3.ProgrammingError):
                with journal.transaction():
                    pytest.fail('nested')
            raise KeyError('decided against it')


def _interrupted_before_it_began(journal):
    real = journal._connection
    journal._connection = _ItsNextBeginIsInterrupted(real)
    try:
        with pytest.raises(KeyboardInterrupt):
            with journal.transaction():
                pytest.fail('the body ran without a transaction')
    finally:
        journal._connection = real


def _refused_the_write_lock(journal):
    holder = _other_connection(journal)
    try:
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
        holder.execute('BEGIN IMMEDIATE')
        with pytest.raises(sqlite3.OperationalError, match='database is locked'):
            with journal.transaction():
                pytest.fail('the body ran without the write lock')
        holder.execute('ROLLBACK')
    finally:
        holder.close()


def _its_commit_fails_and_then_its_rollback(journal):
    real = journal._connection
    journal._connection = _ItsNextRollbackFails(_ItsNextCommitFails(real))
    try:
        with pytest.raises(sqlite3.OperationalError):
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, ('outer',))
    finally:
        journal._connection = real


# What a transaction of the journal went through -> the rows it left in the file.
_BEFORE_THE_NEXT_TRANSACTION = {
    'a nested request, refused and caught': (_refused_and_caught, [('outer',)]),
    'a nested request, refused and not caught': (_refused_and_not_caught, []),
    'a nested request, refused, and then its own body raised': (_refused_and_then_the_outer_body_raises, []),
    'interrupted before it began': (_interrupted_before_it_began, []),
    'refused the write lock': (_refused_the_write_lock, []),
    'its commit failed, and then its rollback': (_its_commit_fails_and_then_its_rollback, []),
}


@pytest.mark.parametrize('before', sorted(_BEFORE_THE_NEXT_TRANSACTION))
def test_the_refusal_is_over_with_the_transaction_it_was_about(tmp_path, before):
    """Whatever a transaction went through - a request from inside it, caught
    or not; a failure of its own before it began or while it ended - the
    NEXT transaction asked of the journal is made: by the same thread, and by
    another. A journal that still believed a thread to be inside would refuse
    every later claim, reservation and checkpoint - the journal steps of
    every order, exits included - until the service is restarted."""
    went_through, left = _BEFORE_THE_NEXT_TRANSACTION[before]
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    try:
        went_through(journal)
        with journal.transaction() as conn:
            conn.execute(_A_CLAIM, ('same-thread',))
        with _a_worker_that_stays(journal, 'another-thread') as told:
            assert told == {'another-thread': 'written'}, told
        assert committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall() == sorted(
            [('another-thread',), ('same-thread',), *left])
    finally:
        committed.close()
        journal._finalizer()               # not `close`: a thread that ended holding the journal would keep it out


def test_a_transaction_of_another_journal_may_be_asked_for_from_inside_one(tmp_path):
    """What is refused is a second transaction of the SAME journal. Two
    journals are two connections: a transaction of one, asked for from inside
    a transaction of the other, is its own and is committed on its own."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    another = ExecutionJournal(str(tmp_path / 'another.duckdb'))
    try:
        with journal.transaction() as conn:
            conn.execute(_A_CLAIM, ('outer',))
            with another.transaction() as other:
                other.execute(_A_CLAIM, ('of-the-other',))
            of_the_other = _other_connection(another)
            try:
                assert of_the_other.execute('SELECT intent_id FROM execution_intents').fetchall() == [
                    ('of-the-other',)]
            finally:
                of_the_other.close()
        committed = _other_connection(journal)
        try:
            assert committed.execute('SELECT intent_id FROM execution_intents').fetchall() == [('outer',)]
        finally:
            committed.close()
    finally:
        journal.close()
        another.close()


def test_a_transaction_left_open_on_the_connection_is_ended_by_the_call_that_finds_it(tmp_path):
    """Not a nested request, and not refused as one: a transaction that
    something left open on the journal's connection, with no thread inside
    `transaction`. As before the repair, the call that finds it has its BEGIN
    refused by SQLite and its rollback ends what was left; the call after
    that is made. Were "inside a transaction" read off the connection, every
    call would be refused from here on and nothing would ever end it."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    committed = _other_connection(journal)
    try:
        journal._connection.execute('BEGIN IMMEDIATE')
        journal._connection.execute(_A_CLAIM, ('left-open',))
        with pytest.raises(sqlite3.OperationalError, match='within a transaction'):
            with journal.transaction():
                pytest.fail('the body ran inside a transaction that was not its own')
        assert not journal._connection.in_transaction
        with journal.transaction() as conn:
            conn.execute(_A_CLAIM, ('after',))
        assert committed.execute('SELECT intent_id FROM execution_intents').fetchall() == [('after',)]
    finally:
        committed.close()
        journal.close()


def test_close_ends_the_connection_and_may_be_called_twice(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    journal.close()
    journal.close()
    with pytest.raises(sqlite3.ProgrammingError):
        with journal.transaction():
            pass


# ── a transaction that does not begin, and one that cannot be undone ─────────
#
# Every ending above is of a transaction that BEGAN and was then committed or
# rolled back. The one the order path is written against is neither: its
# BEGIN is refused - `database is locked`, the other service had the write
# lock for longer than the busy wait. The test of that refusal further up
# makes the call again from the SAME thread, and the journal's lock is
# re-entrant: that thread is let in whether the lock was let go or not. With
# the lock kept when the BEGIN is refused (one hold exactly as shipped, but
# let go after the body alone) this file passed eight runs in eight and its
# package with it; in a service, ONE refused call then leaves every other
# thread waiting for the journal for good - measured on a pool of three, as
# `asyncio.to_thread` uses: five seconds after the other connection had let
# go, the calls made on the two other threads were still waiting. Every later
# journal step of the order path, exits included.
#
# So here the journal is looked at from ANOTHER thread after a transaction
# that never began: refused the write lock; interrupted while it waited for
# it; asked for when the journal had been closed (the BEGIN is refused, and
# so is the ROLLBACK that follows it). And after one that began and could not
# be undone without an error. The neighbours of the lock that is kept, each
# of which passed this file as it was: one let go when the BEGIN fails as an
# `OperationalError` and kept when it fails any other way; one let go BEFORE
# the rollback that follows a refused BEGIN, which then undoes what the next
# thread has written; one kept when the ROLLBACK itself raises.

@contextlib.contextmanager
def _a_worker_that_stays(journal, intent_id):
    """One journal call - a claim of `intent_id` - made on a thread of its
    own, which then stays ALIVE for as long as the block lasts, as a worker of
    the services' thread pool does. Yields what the call was told ({} when it
    has been waiting for the journal for a minute).

    A thread that has ENDED is no use for asking who holds the journal: the
    lock knows its owner by thread identity, an identity is given out again
    once its thread is gone, and the thread that gets it is let in as the
    owner. (Measured while these tests were written: of 2,000 re-entrant
    locks kept by a thread that then ended, the next thread to be started
    was let in to 1,744.)"""
    told, was_told, leave = {}, threading.Event(), threading.Event()

    def call():
        try:
            with journal.transaction() as conn:
                conn.execute(_A_CLAIM, (intent_id,))
            told[intent_id] = 'written'
        except BaseException as ex:        # reported to the test thread, which decides
            told[intent_id] = (type(ex).__name__, ex.args)
        was_told.set()
        leave.wait(120)

    worker = threading.Thread(target=call, name=intent_id, daemon=True)
    worker.start()
    try:
        was_told.wait(60)
        yield told
    finally:
        leave.set()
        worker.join(5)


def test_a_transaction_that_was_refused_the_write_lock_keeps_no_other_thread_out_of_the_journal(tmp_path):
    """One call is refused the write lock, on a thread of its own - as the
    services make their journal calls. Asked from another thread, the journal
    is free afterwards; and once the other service has let go, a transaction
    another thread asks for is made. A lock that is not let go when the BEGIN
    is refused leaves every other thread of the service waiting from the
    first `database is locked` on."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    holder = _other_connection(journal)
    try:
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
        holder.execute('BEGIN IMMEDIATE')
        with _a_worker_that_stays(journal, 'refused') as told:
            assert told == {'refused': ('OperationalError', ('database is locked',))}, told
            assert _another_thread_could_take(journal._lock), (
                'the journal was still held after a transaction that was refused the write lock: every other '
                'thread of the service waits for it from here on')
            holder.execute('ROLLBACK')             # the other service is done
            with _a_worker_that_stays(journal, 'later') as told_later:
                assert told_later == {'later': 'written'}, (
                    f'a transaction asked for by another thread, after one was refused the write lock and the '
                    f'other service had let go of it, was told {told_later.get("later", "nothing: it waits")!r}')
        assert holder.execute('SELECT intent_id FROM execution_intents').fetchall() == [('later',)]
    finally:
        holder.close()
        journal._finalizer()               # not `close`: a thread that ended holding the journal would keep it out


def test_a_transaction_asked_for_on_a_closed_journal_is_refused_and_keeps_no_other_thread_out(tmp_path):
    """After `close` the BEGIN is refused - and so is the ROLLBACK that
    follows a refused BEGIN: `Cannot operate on a closed database`, twice.
    The thread that was told so has let go of the journal, and the next one
    to ask is told the same, there and then. A lock kept when the BEGIN fails
    with anything but `database is locked`, or when the rollback itself
    raises, leaves that next thread waiting for a journal nobody will let go
    of - a service that is being stopped, and does not stop."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    journal.close()
    with _a_worker_that_stays(journal, 'first') as told:
        assert [refusal[0] for refusal in told.values()] == ['ProgrammingError'], told
        assert _another_thread_could_take(journal._lock), (
            'the journal was still held after a transaction that was asked for when it had been closed: the next '
            'thread to ask waits for it instead of being told that it is closed')
        with _a_worker_that_stays(journal, 'second') as told_second:
            assert [refusal[0] for refusal in told_second.values()] == ['ProgrammingError'], (
                f'the next thread to ask a closed journal for a transaction was told '
                f'{told_second.get("second", "nothing: it waits")!r}')


class _ItsNextBeginIsInterrupted:
    """The journal's connection, whose next BEGIN is interrupted before
    SQLite has been asked for anything: the service is being stopped while a
    call waits for the write lock."""

    def __init__(self, connection):
        self._connection, self._interrupted = connection, False

    def execute(self, sql, *parameters):
        if not self._interrupted and sql.lstrip().upper().startswith('BEGIN'):
            self._interrupted = True
            raise KeyboardInterrupt('the service is being stopped')
        return self._connection.execute(sql, *parameters)

    def __getattr__(self, name):
        return getattr(self._connection, name)


class _ItsNextRollbackFails:
    """The journal's connection, whose next ROLLBACK undoes the transaction
    and is then reported as failed - the transaction is over, as it is after
    any ROLLBACK, and its caller is handed an error from the rollback."""

    def __init__(self, connection):
        self._connection, self._failed = connection, False

    def rollback(self):
        self._connection.rollback()
        if not self._failed:
            self._failed = True
            raise sqlite3.OperationalError('disk I/O error')

    def __getattr__(self, name):
        return getattr(self._connection, name)


# How a transaction fails to begin, or to be undone cleanly -> whether its
# body runs at all, and what its caller may be told (for the last two: the
# error that made it fail, or the rollback's - which of them is not the rule).
_A_TRANSACTION_FAILS = {
    'is refused the write lock': (False, [('OperationalError', ('database is locked',))]),
    'is interrupted while it waits for the write lock': (
        False, [('KeyboardInterrupt', ('the service is being stopped',))]),
    'raises, and its rollback fails': (
        True, [('KeyError', ('decided against it',)), ('OperationalError', ('disk I/O error',))]),
    'has its commit fail, and then its rollback': (
        True, [('OperationalError', ('database or disk is full',)), ('OperationalError', ('disk I/O error',))]),
}


@example([], 'is refused the write lock')
@example(['writes'], 'is refused the write lock')
@example(['writes'], 'is interrupted while it waits for the write lock')
@example(['writes'], 'raises, and its rollback fails')
@example(['reads'], 'raises, and its rollback fails')
@example(['writes'], 'has its commit fail, and then its rollback')
@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(st.sampled_from(['reads', 'writes']), max_size=3), st.sampled_from(sorted(_A_TRANSACTION_FAILS)))
def test_a_thread_let_in_the_moment_a_failed_transaction_lets_go_of_the_journal_keeps_what_it_writes(body, ending):
    """For ALL bodies of up to three reads and writes, and each way a
    transaction fails without having been committed or cleanly rolled back -
    it is refused the write lock; it is interrupted while it waits for it;
    its body raises and the ROLLBACK then fails; its COMMIT fails and then
    the ROLLBACK: the first thread LETS GO of the journal. The moment it
    does, the other service lets go of the write lock and a second thread
    begins a transaction on the shared connection and writes its row; it is
    still inside when the first thread's caller has been told, and commits
    afterwards. The second caller is told its write succeeded and the row is
    in the file; the first is told that its transaction did not happen, and
    nothing of it is in the file.

    A lock that is kept leaves the second thread - every other thread of the
    service - waiting for good. One that is let go before the first thread
    is done with the connection has its rollback undo what the second thread
    wrote, which the second is then told was written."""
    its_body_runs, first_may_be_told = _A_TRANSACTION_FAILS[ending]
    with tempfile.TemporaryDirectory() as directory:
        journal = ExecutionJournal(os.path.join(directory, 'mmr.duckdb'))
        committed = _other_connection(journal)
        other_service = sqlite3.connect(journal.path, timeout=0, isolation_level=None, check_same_thread=False)
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
        ran, told, let_go_when_it_had_run = [], {}, []
        journal._connection.set_trace_callback(
            lambda statement: ran.append((threading.current_thread().name, statement.split()[0])))
        if ending == 'is refused the write lock':
            other_service.execute('BEGIN IMMEDIATE')
        elif ending == 'is interrupted while it waits for the write lock':
            journal._connection = _ItsNextBeginIsInterrupted(journal._connection)
        elif ending == 'raises, and its rollback fails':
            journal._connection = _ItsNextRollbackFails(journal._connection)
        else:
            journal._connection = _ItsNextRollbackFails(_ItsNextCommitFails(journal._connection))
        second_is_inside_or_has_ended, second_may_go_on = threading.Event(), threading.Event()

        def second_transaction():
            try:
                with journal.transaction() as conn:
                    conn.execute(_A_CLAIM, ('asked',))
                    second_is_inside_or_has_ended.set()
                    assert second_may_go_on.wait(120), 'the test never let the second thread go on'
                told['second'] = 'written'
            except BaseException as ex:        # reported to the test thread, which decides
                told['second'] = (type(ex).__name__, ex.args)
            finally:
                second_is_inside_or_has_ended.set()

        second = threading.Thread(target=second_transaction, name='second', daemon=True)

        def let_go(name):
            if name == 'first' and not let_go_when_it_had_run:
                let_go_when_it_had_run.append(len(ran))
                if other_service.in_transaction:
                    other_service.execute('ROLLBACK')      # the other service is done
                second.start()
                second_is_inside_or_has_ended.wait(60)

        journal._lock = _WatchedLock(journal._lock, let_go=let_go)

        def first_transaction():
            try:
                with journal.transaction() as conn:
                    told['its body'] = 'ran'
                    for index, step in enumerate(body):
                        if step == 'reads':
                            conn.execute('SELECT count(*) FROM execution_intents').fetchone()
                        else:
                            conn.execute(_A_CLAIM, (f'held-{index}',))
                    if ending == 'raises, and its rollback fails':
                        raise KeyError('decided against it')
                told['first'] = 'returned'
            except BaseException as ex:        # reported to the test thread, which decides
                told['first'] = (type(ex).__name__, ex.args)

        first = threading.Thread(target=first_transaction, name='first', daemon=True)
        try:
            first.start()
            first.join(120)                # its caller has been told: whatever it does on the connection, it has done
            second_may_go_on.set()
            if second.ident is not None:
                second.join(60)
            assert not first.is_alive() and not second.is_alive(), 'a transaction never came to an end'
            journal._connection.set_trace_callback(None)

            assert let_go_when_it_had_run, (
                f'the first thread never let go of the journal after its transaction {ending}; its caller was told '
                f'{told.get("first")!r}, and every other thread of the service waits for the journal from here on')
            assert told.get('first') in first_may_be_told and ('its body' in told) == its_body_runs, (
                f'a transaction that {ending}: its caller was told {told.get("first")!r}'
                f'{", and its body ran" if "its body" in told else ""}')
            on_file = committed.execute('SELECT intent_id FROM execution_intents ORDER BY intent_id').fetchall()
            after_it_let_go = [statement for thread, statement in ran[let_go_when_it_had_run[0]:] if thread == 'first']
            assert told.get('second') == 'written' and on_file == [('asked',)] and not after_it_let_go, (
                f'a thread that began its transaction the moment the first let go of the journal was told '
                f'{told.get("second")!r}, and the file holds {on_file}: having let go, the first thread ran '
                f'{after_it_let_go} on the shared connection')
            assert [statement for thread, statement in ran if thread == 'second'] == ['BEGIN', 'INSERT', 'COMMIT']
        finally:
            second_may_go_on.set()
            committed.close()
            other_service.close()
            journal._finalizer()           # not `close`: a thread that ended holding the journal would keep it out
