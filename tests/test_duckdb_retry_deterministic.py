"""`DuckDBConnection.execute_atomic`: the cross-process lock retry, without a clock.

Every DuckDB access in both trading services goes through this one loop: the
risk gate's order-history read on the trader's event loop, the executor's
attribution reads, proposals, events, universes. A second process holding the
file (the nightly backup, a sweep child, an `mmr` command) makes the open fail,
and the loop decides how long the caller waits and what it is told.

Until this file the loop had no deterministic test (gap G109 / X05-D03..D06):
its retry arm ran only inside the two subprocesses of one test about something
else, its exhausted arm in no test at all, and nine wrong implementations of it
(no retry, a budget of 2 or 320 attempts, every I/O error retried, lock errors
raised at once, a 20 s cap, no sleep, exhaustion swallowed, no per-file lock)
passed the 354 tests of the 16 storage files.

`duckdb.connect`, `time.sleep` and `random.uniform` are injected, so attempts,
waits and outcomes are exact; nothing here measures time. The injected
functions only take over on the thread under test: a background thread left
by another test keeps the real ones.

These tests state what the loop does TODAY. They are the characterization the
extraction of its two pure decisions (`trader/data/lock_retry.py`) has to keep
passing unchanged.
"""
import random
import threading
import time

import duckdb
import pytest

from trader.data.duckdb_store import DuckDBConnection

# What duckdb 2.0.1 says when another process holds the file (measured by
# tests/invariants/test_lock_retry.py against a real second process).
HELD = ('IO Error: Could not set lock on file "/data/mmr.duckdb": Conflicting lock is held in '
        '/usr/bin/python3.12 (PID 4242) by user trader. See also '
        'https://duckdb.org/docs/current/connect/concurrency')
# What it says for a file that is not a database (same measurement).
CORRUPT = 'IO Error: The file "/data/mmr.duckdb" exists, but it is not a valid DuckDB database file!'

# 32 attempts; the wait before the next one starts at 50 ms, doubles, and stops
# growing at 2 s. Written out, not computed: this is the documented budget
# (CLAUDE.md "Subprocess concurrency + DuckDB"; duckdb_store.py:157-163).
BASE_SCHEDULE = [0.05, 0.1, 0.2, 0.4, 0.8, 1.6] + [2.0] * 26
assert len(BASE_SCHEDULE) == 32


def held(n):
    """n distinct lock-collision errors, as duckdb raises them."""
    return [duckdb.IOException(f'{HELD} [collision {i}]') for i in range(n)]


class Harness:
    """A real `DuckDBConnection` on a real file whose opens are scripted.

    ``failures`` is the queue of errors the next opens raise; when it is empty
    the real `duckdb.connect` opens the real file. ``jitter`` chooses where in
    its `[0, delay]` range every random draw lands (0.0 = none, 1.0 = all).
    """

    def __init__(self, monkeypatch, directory):
        self.thread = threading.current_thread()
        self.failures = []
        self.attempts = 0
        self.sleeps = []
        self.draws = []
        self.jitter = 0.0
        self.lock_seen = []          # was the per-file lock held at each connect / sleep / callback?
        real_connect, real_sleep, real_uniform = duckdb.connect, time.sleep, random.uniform

        def connect(*args, **kwargs):
            if threading.current_thread() is not self.thread:
                return real_connect(*args, **kwargs)
            self.attempts += 1
            self.lock_seen.append(('connect', self.db._lock.locked()))
            if self.failures:
                raise self.failures.pop(0)
            return real_connect(*args, **kwargs)

        def sleep(seconds):
            if threading.current_thread() is not self.thread:
                return real_sleep(seconds)
            self.lock_seen.append(('sleep', self.db._lock.locked()))
            self.sleeps.append(seconds)

        def uniform(low, high):
            if threading.current_thread() is not self.thread:
                return real_uniform(low, high)
            self.draws.append((low, high))
            return low + (high - low) * self.jitter

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(time, 'sleep', sleep)
        monkeypatch.setattr(random, 'uniform', uniform)
        self.db = DuckDBConnection(str(directory / 'store.duckdb'))

    def read(self):
        return self.db.execute('SELECT 42', fetch='one')


@pytest.fixture
def harness(monkeypatch, tmp_path_factory):
    # NOT tmp_path: its name carries the test's name, a test about the lock has
    # "lock" in it, and the classification under test reads the error TEXT.
    return Harness(monkeypatch, tmp_path_factory.mktemp('store'))


# ── a collision is retried until the file is free ────────────────────────────

@pytest.mark.parametrize('collisions', [0, 1, 5, 6, 7, 31])
def test_a_held_file_is_retried_until_it_is_free(harness, collisions):
    harness.failures = held(collisions)

    assert harness.read() == (42,)

    assert harness.attempts == collisions + 1
    assert harness.sleeps == BASE_SCHEDULE[:collisions]


def test_the_thirty_second_attempt_is_still_an_attempt(harness):
    """The whole budget is usable: 31 collisions are survived (a budget of 2,
    or of 31, gives up on a file that was about to be free)."""
    harness.failures = held(31)
    assert harness.read() == (42,)
    assert harness.attempts == 32


def test_the_callback_runs_once_after_the_wait_and_its_work_is_committed(harness):
    harness.read()                                         # creates the file
    harness.db.execute('CREATE TABLE t (x INTEGER)')
    calls = []

    def insert(conn):
        calls.append(harness.attempts)
        conn.execute('INSERT INTO t VALUES (7)')
        return 'done'

    before = harness.attempts
    harness.failures = held(3)
    assert harness.db.execute_atomic(insert) == 'done'
    assert calls == [before + 4], 'the callback ran once, on the attempt that opened the file'
    assert harness.db.execute('SELECT x FROM t', fetch='all') == [(7,)]


@pytest.mark.parametrize('collisions', [0, 3])
def test_a_callback_that_raises_leaves_nothing_of_what_it_wrote_and_its_error_is_the_callers(harness, collisions):
    """One call is one transaction, behind a wait as much as without one: a
    proposal claim or an attribution update that fails half way is not half
    there for the next reader."""
    harness.read()
    harness.db.execute('CREATE TABLE t (x INTEGER)')
    harness.db.execute('INSERT INTO t VALUES (1)')
    error = KeyError('decided against it')

    def half(conn):
        conn.execute('INSERT INTO t VALUES (2)')
        conn.execute('UPDATE t SET x = x + 10')
        raise error

    harness.failures = held(collisions)
    with pytest.raises(KeyError) as raised:
        harness.db.execute_atomic(half)

    assert raised.value is error
    assert harness.db.execute('SELECT x FROM t ORDER BY x', fetch='all') == [(1,)]


@pytest.mark.parametrize('collisions', [0, 2])
def test_a_callback_that_meets_a_held_file_of_its_own_is_not_run_again(harness, collisions):
    """What is waited for is the OPEN. A callback can fail with the very same
    words - it attached a second database that another process holds, say -
    and that error is the caller's: the callback's writes are undone, nothing
    more is waited for, and the callback is not run a second time. Run twice,
    a write that is not idempotent (a claim, an appended event) is made twice."""
    harness.read()
    harness.db.execute('CREATE TABLE t (x INTEGER)')
    error = duckdb.IOException(HELD)
    ran = []

    def write_then_meet_a_held_file(conn):
        ran.append(harness.attempts)
        conn.execute('INSERT INTO t VALUES (2)')
        raise error

    harness.failures = held(collisions)
    with pytest.raises(duckdb.IOException) as raised:
        harness.db.execute_atomic(write_then_meet_a_held_file)

    assert raised.value is error
    assert len(ran) == 1, f'the callback was run {len(ran)} times'
    assert harness.sleeps == BASE_SCHEDULE[:collisions], 'the callback\'s own error was waited on'
    assert harness.db.execute('SELECT x FROM t', fetch='all') == []


# ── only a lock collision is retried ─────────────────────────────────────────

@pytest.mark.parametrize('message', [
    CORRUPT,
    'IO Error: Cannot open file "/data/mmr.duckdb": Permission denied',
    'IO Error: Cannot open file "/data/nope/mmr.duckdb": No such file or directory',
    'IO Error: Could not read enough bytes from file "/data/mmr.duckdb": attempted to read 6144 bytes '
    'from location 268288',
    'IO Error: Could not read from file "/data/mmr.duckdb": Is a directory',
    '',
])
def test_an_error_that_is_not_a_collision_is_raised_at_once(harness, message):
    error = duckdb.IOException(message)
    harness.failures = [error]

    with pytest.raises(duckdb.IOException) as raised:
        harness.read()

    assert raised.value is error
    assert harness.attempts == 1, 'a permanent error retried for the whole budget looks like contention'
    assert harness.sleeps == []


@pytest.mark.parametrize('message', [
    HELD,
    HELD.upper(),
    'IO Error: database is LOCKED',
    'IO Error: Conflicting access',                         # "conflict" alone is enough
    'IO Error: write-write CONFLICT on the catalogue',
])
def test_a_collision_is_recognised_by_either_word_in_any_case(harness, message):
    harness.failures = [duckdb.IOException(message)]

    assert harness.read() == (42,)

    assert harness.attempts == 2 and harness.sleeps == [0.05]


def test_a_permanent_error_after_some_collisions_ends_the_wait(harness):
    error = duckdb.IOException(CORRUPT)
    harness.failures = held(4) + [error] + held(10)

    with pytest.raises(duckdb.IOException) as raised:
        harness.read()

    assert raised.value is error
    assert harness.attempts == 5 and harness.sleeps == BASE_SCHEDULE[:4]


@pytest.mark.parametrize('error', [
    duckdb.ConnectionException("Connection Error: Can't open a connection to same database file with a "
                               'different configuration than existing connections (lock)'),
    duckdb.Error('lock conflict'),
    OSError('lock'),
    RuntimeError('conflicting lock'),
])
def test_only_duckdbs_io_error_is_ever_retried(harness, error):
    """The words are looked for in an IOException and in nothing else."""
    harness.failures = [error]

    with pytest.raises(type(error)) as raised:
        harness.read()

    assert raised.value is error
    assert harness.attempts == 1 and harness.sleeps == []


# ── the budget ───────────────────────────────────────────────────────────────

def test_a_file_that_stays_held_costs_thirty_two_attempts_and_then_the_last_error(harness):
    errors = held(400)
    harness.failures = list(errors)

    with pytest.raises(duckdb.IOException) as raised:
        harness.read()

    assert harness.attempts == 32
    assert raised.value is errors[31], 'the caller is told what the LAST attempt met'
    assert max(harness.sleeps) == 2.0
    assert harness.sleeps[:7] == [0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 2.0]
    assert len(harness.failures) == 400 - 32, 'no attempt beyond the budget'


def test_exhaustion_is_an_error_never_a_result(harness):
    """A write that was never made must not look like one that was (the reason
    the loop raises: sweep b4v1od34x, 1080 "successful" children, 0 persisted)."""
    harness.failures = held(400)
    ran = []

    with pytest.raises(duckdb.IOException, match='Could not set lock'):
        harness.db.execute_atomic(lambda conn: ran.append(1) or 'written')

    assert ran == []


def test_today_exhaustion_sleeps_once_more_after_its_last_attempt(harness):
    """PIN of today's behaviour, not a requirement (X05 extra 6): the wait after
    the 32nd failed attempt buys nothing - no 33rd attempt follows it - and
    costs the caller 2 to 4 s more than the budget needs."""
    harness.failures = held(400)

    with pytest.raises(duckdb.IOException):
        harness.read()

    assert harness.attempts == 32
    assert harness.sleeps == BASE_SCHEDULE
    assert sum(harness.sleeps) == pytest.approx(55.15)


def test_the_wait_before_a_retry_is_drawn_between_one_and_two_times_its_base(harness):
    harness.failures = held(400)
    harness.jitter = 1.0

    with pytest.raises(duckdb.IOException):
        harness.read()

    assert harness.draws == [(0, delay) for delay in BASE_SCHEDULE]
    assert harness.sleeps == [2 * delay for delay in BASE_SCHEDULE]
    assert sum(harness.sleeps) == pytest.approx(110.3), 'the documented 55-110 s'


@pytest.mark.parametrize('jitter', [0.0, 0.25, 0.5, 1.0])
def test_every_wait_is_its_base_delay_plus_the_draw(harness, jitter):
    harness.failures = held(9)
    harness.jitter = jitter

    assert harness.read() == (42,)

    assert harness.sleeps == pytest.approx([delay * (1 + jitter) for delay in BASE_SCHEDULE[:9]])
    assert all(delay <= waited <= 2 * delay for delay, waited in zip(BASE_SCHEDULE, harness.sleeps))


# ── the per-file lock ────────────────────────────────────────────────────────

def test_one_caller_at_a_time_has_the_file_from_its_first_attempt_to_the_end_of_its_callback(harness):
    seen = []
    harness.failures = held(2)

    harness.db.execute_atomic(lambda conn: seen.append(harness.db._lock.locked()))

    assert seen == [True], 'the callback ran outside the per-file lock'
    assert [name for name, _ in harness.lock_seen] == ['connect', 'sleep', 'connect', 'sleep', 'connect']
    assert all(locked for _, locked in harness.lock_seen)
    assert not harness.db._lock.locked(), 'the lock outlived the call'


def test_today_the_per_file_lock_is_held_through_every_backoff_wait(harness):
    """PIN of today's behaviour, not a requirement (X05-D03, owner decision 20):
    a thread backing off for ANOTHER process's lock keeps every other thread of
    its own process out of the file for its whole wait - the event-loop thread's
    risk-gate read included - although the file may be free again."""
    harness.failures = held(400)

    with pytest.raises(duckdb.IOException):
        harness.read()

    waits = [locked for name, locked in harness.lock_seen if name == 'sleep']
    assert len(waits) == 32 and all(waits)


@pytest.mark.parametrize('failures', [
    lambda: [duckdb.IOException(CORRUPT)],                 # a permanent error
    lambda: held(400),                                     # the budget exhausted
    lambda: [],                                            # the callback itself raises
])
def test_the_lock_is_given_back_however_the_call_ends(harness, failures):
    harness.failures = failures()

    def explode(conn):
        raise KeyError('callback')

    with pytest.raises((duckdb.IOException, KeyError)):
        harness.db.execute_atomic(explode)

    assert not harness.db._lock.locked()
    harness.failures = []
    assert harness.read() == (42,), 'the next caller is not locked out'


def test_a_second_thread_cannot_reach_the_file_while_the_first_is_inside(monkeypatch, tmp_path_factory):
    """The consequence of the lock, with two real threads: B's open happens
    after A's callback has finished, whatever the scheduler does."""
    db = DuckDBConnection(str(tmp_path_factory.mktemp('store') / 'store.duckdb'))
    db.execute('CREATE TABLE t (who VARCHAR)')
    events = []
    real_connect = duckdb.connect
    a_thread = threading.current_thread()
    b_started = threading.Event()

    def who():
        return 'A' if threading.current_thread() is a_thread else 'B'

    def connect(*args, **kwargs):
        if threading.current_thread() in (a_thread, b):
            events.append(('open', who()))
        return real_connect(*args, **kwargs)

    def b_work():
        b_started.set()
        db.execute_atomic(lambda conn: events.append(('callback', 'B')))

    b = threading.Thread(target=b_work, name='second-caller')
    monkeypatch.setattr(duckdb, 'connect', connect)

    def a_callback(conn):
        events.append(('callback', 'A'))
        b.start()
        assert b_started.wait(30)
        # B is running and wants the file. Give it every chance to get in
        # early; with the lock it cannot, so nothing here depends on how long.
        for _ in range(50):
            if ('open', 'B') in events:
                break
            time.sleep(0.001)
        events.append(('end', 'A'))

    db.execute_atomic(a_callback)
    b.join(30)

    assert not b.is_alive()
    assert events == [('open', 'A'), ('callback', 'A'), ('end', 'A'), ('open', 'B'), ('callback', 'B')]
