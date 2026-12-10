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
import sqlite3
from pathlib import Path

import pytest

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
            assert indexes == {'intent_owner'}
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


def test_close_ends_the_connection_and_may_be_called_twice(tmp_path):
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    journal.close()
    journal.close()
    with pytest.raises(sqlite3.ProgrammingError):
        with journal.transaction():
            pass
