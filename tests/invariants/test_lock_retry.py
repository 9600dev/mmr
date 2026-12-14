"""Waiting for the trading database: bounded, and only for another process.

Both trading services reach DuckDB through one short-lived-connection loop
(`DuckDBConnection.execute_atomic`). DuckDB locks a file across processes, so
whenever something else has it - the nightly backup, a sweep child, an `mmr`
command, the other service - the open fails and the loop waits and tries
again. Two decisions in that loop are pure (`trader/data/lock_retry.py`), and
this file is their specification:

  * `is_lock_contention(text)`: is this failure another process holding the
    file? Only that is worth waiting for.
  * `backoff_delays(attempts, base, cap)`: how long each wait is, and how
    many attempts there are.

HARMS.
  1. A held file that is NOT recognised: the caller is refused at once. A
     sweep child drops its result (sweep b4v1od34x: 1080 "successful" children,
     0 persisted); the executor loses a read it needed for an exit.
  2. A PERMANENT failure that IS taken for contention: the caller - which can
     be the trader's event loop evaluating the risk gate, inside the account
     order lock - sleeps for the whole budget before it is told.
  3. A wait with no bound, or with no backoff: an exit queued behind it never
     goes out, or 16 sweep children hammer the file the services need.

What is stated: the classification against what DuckDB really raises (a real
second process, real damaged files); the schedule for ALL inputs; and the loop
itself for ALL sequences of open failures, through the real store with only
`duckdb.connect`, the sleep and the jitter draw replaced.

Not stated here: how long a wait SHOULD be for an order-path read. Today it is
the budget sized for a backtest child's final write (55-110 s); that is owner
decision 20 and is pinned as today's figure in
tests/test_order_path_read_during_backup.py.
"""
from __future__ import annotations

import math
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from unittest import mock

import deal
import duckdb
import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st

from trader.data.duckdb_store import DuckDBConnection
from trader.data.lock_retry import MAX_ATTEMPTS, backoff_delays, is_lock_contention

# The store's own schedule, written out (CLAUDE.md, "Subprocess concurrency +
# DuckDB": 32 attempts, the delay doubles from 50 ms and caps at 2 s).
STORE_SCHEDULE = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6) + (2.0,) * 26


# ═════════════════════════════════════════════════════════════════════════════
# is_lock_contention, against what DuckDB really says
# ═════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def directory(tmp_path_factory):
    """A directory whose PATH says nothing about locks (pytest's own tmp_path
    is named after the test, and these tests are about the word)."""
    path = tmp_path_factory.mktemp('store')
    lowered = str(path).lower()
    if 'lock' in lowered or 'conflict' in lowered:      # pragma: no cover - depends on the machine
        pytest.skip(f'the temporary directory {path} itself contains "lock" / "conflict": '
                    'see test_a_permanent_failure_is_not_contention_wherever_the_database_lives')
    return path


_HOLD_READ_WRITE = ('import duckdb, sys\n'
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

    def __init__(self, program: str, database):
        self.process = subprocess.Popen([sys.executable, '-c', program, str(database)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', 'the holder never got the file'

    def release(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(60)
        self.process.stdout.close()


def _open_error(path) -> duckdb.Error:
    try:
        duckdb.connect(str(path)).close()
    except duckdb.Error as ex:
        return ex
    raise AssertionError(f'{path} opened; the scenario did not produce a failure')


@pytest.mark.parametrize('program', [_HOLD_READ_WRITE, _HOLD_READ_ONLY_ATTACH],
                         ids=['a writer in another process', 'the backup / compaction attach in another process'])
def test_what_duckdb_raises_for_a_file_another_process_holds_is_contention(directory, program):
    database = directory / 'mmr.duckdb'
    duckdb.connect(str(database)).close()
    holder = Holder(program, database)
    try:
        error = _open_error(database)
    finally:
        holder.release()

    assert isinstance(error, duckdb.IOException), 'the store only ever classifies an IOException'
    assert is_lock_contention(str(error)), f'not recognised as a held file: {error}'


def _not_a_database(directory):
    path = directory / 'mmr.duckdb'
    path.write_bytes(b'this was never a DuckDB file ' * 200)
    return path


def _truncated(directory):
    path = directory / 'mmr.duckdb'
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE t AS SELECT * FROM range(200000)')
    con.close()
    with path.open('r+b') as handle:
        handle.truncate(path.stat().st_size // 2)
    return path


def _missing_directory(directory):
    return directory / 'never-created' / 'mmr.duckdb'


def _a_directory(directory):
    path = directory / 'mmr.duckdb'
    path.mkdir()
    return path


def _unreadable(directory):
    path = directory / 'mmr.duckdb'
    duckdb.connect(str(path)).close()
    path.chmod(0o000)
    if os.access(path, os.R_OK):                        # pragma: no cover - running as root
        pytest.skip('permissions are not enforced for this user')
    return path


PERMANENT = [_not_a_database, _truncated, _missing_directory, _a_directory, _unreadable]


@pytest.mark.parametrize('damage', PERMANENT)
def test_what_duckdb_raises_for_a_file_it_cannot_use_is_not_contention(directory, damage):
    error = _open_error(damage(directory))

    assert isinstance(error, duckdb.IOException), (
        f'{type(error).__name__} is not an IOException: the store would not even ask about it')
    assert not is_lock_contention(str(error)), f'a permanent failure read as a held file: {error}'


# The texts above, as DuckDB 2.0.1 words them, with the path left open.
_PERMANENT_TEXTS = [
    'IO Error: The file "{path}" exists, but it is not a valid DuckDB database file!',
    'IO Error: Could not read enough bytes from file "{path}": attempted to read 6144 bytes from location 268288',
    'IO Error: Cannot open file "{path}": No such file or directory',
    'IO Error: Could not read from file "{path}": Is a directory',
    'IO Error: Cannot open file "{path}": Permission denied',
]

_WP25_PATH_IN_TEXT = (
    'BUG-144 (WP-25 finding; the owner\'s): the pure classifier searches the whole text it is given, and DuckDB '
    'puts the file path in its errors - a text about a file whose path contains "lock" or "conflict" is read as '
    'a held file whatever went wrong (trader/data/lock_retry.py is_lock_contention; its contract and two passing '
    'properties of this file require exactly that). Since BUG-127 was repaired the store does not hand it such a '
    'text: DuckDBConnection.execute_atomic takes its own path out first (the next test), and so do the copies '
    'of the rule in db_backup.backup_database and db_compact._retry_on_lock. Whether this property is retired, '
    're-pointed at the path-aware call, or the classifier changed, is the owner\'s decision')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_WP25_PATH_IN_TEXT)
@settings(max_examples=200, deadline=None)
@example(text=_PERMANENT_TEXTS[0], path='/srv/blocker/mmr.duckdb')
@example(text=_PERMANENT_TEXTS[4], path='/home/lockwood/.local/share/mmr/data/mmr.duckdb')
@example(text=_PERMANENT_TEXTS[2], path='/data/conflict-test/mmr.duckdb')
@given(text=st.sampled_from(_PERMANENT_TEXTS),
       path=st.text(alphabet=st.characters(min_codepoint=33, max_codepoint=126, exclude_characters='"'),
                    min_size=1, max_size=60))
def test_a_permanent_failure_is_not_contention_wherever_the_database_lives(text, path):
    """For ALL paths: what the file is called does not turn 'this is not a
    database' into 'somebody else has it'."""
    assert not is_lock_contention(text.format(path=path)), f'read as a held file because of its path: {path}'


@pytest.mark.parametrize('folder', ['blocker', 'unlocked', 'Conflicts', 'clock'])
def test_a_damaged_database_fails_at_once_whatever_its_directory_is_called(directory, folder):
    """The same, through the real store and the real DuckDB error."""
    (directory / folder).mkdir()
    _not_a_database(directory / folder)
    store = DuckDBConnection(str(directory / folder / 'mmr.duckdb'))
    attempts = []
    real_connect = duckdb.connect

    def connect(*args, **kwargs):
        attempts.append(1)
        return real_connect(*args, **kwargs)

    with mock.patch.object(duckdb, 'connect', connect), mock.patch.object(time, 'sleep', lambda seconds: None):
        with pytest.raises(duckdb.IOException, match='not a valid DuckDB database file'):
            store.execute('SELECT 1', fetch='one')

    assert len(attempts) == 1, f'a file that is not a database was opened {len(attempts)} times before the error'


@given(st.text(max_size=80))
def test_a_text_is_contention_exactly_when_it_mentions_a_lock_or_a_conflict_in_any_case(text):
    expected = 'lock' in text.lower() or 'conflict' in text.lower()
    assert is_lock_contention(text) is expected


@given(before=st.text(max_size=30), after=st.text(max_size=30),
       word=st.sampled_from(['lock', 'LOCK', 'Lock', 'lOcK', 'conflict', 'CONFLICT', 'Conflicting', 'locked']))
def test_either_word_anywhere_in_the_text_is_enough(before, after, word):
    assert is_lock_contention(before + word + after) is True


@pytest.mark.parametrize('not_text', [None, 5, b'lock', duckdb.IOException('lock'), ['lock']])
def test_only_a_text_can_be_classified(not_text):
    """The caller passes `str(error)`; anything else is a programming error
    and is refused, not guessed at."""
    with pytest.raises(deal.PreContractError):
        is_lock_contention(not_text)


# ═════════════════════════════════════════════════════════════════════════════
# backoff_delays
# ═════════════════════════════════════════════════════════════════════════════

attempt_counts = st.integers(min_value=0, max_value=200)
durations = st.floats(min_value=1e-6, max_value=1e6, allow_nan=False, allow_infinity=False)


@st.composite
def schedules(draw):
    base = draw(durations)
    cap = draw(st.one_of(st.just(base), st.floats(min_value=base, max_value=1e7, allow_nan=False)))
    return draw(attempt_counts), base, cap


@given(schedules())
def test_there_is_one_wait_per_attempt_and_none_is_longer_than_the_cap(schedule):
    attempts, base, cap = schedule
    delays = backoff_delays(attempts, base, cap)

    assert len(delays) == attempts
    assert all(base <= delay <= cap for delay in delays)
    assert sum(delays) <= attempts * cap, 'the whole wait is bounded by attempts x cap'


@given(schedules())
def test_the_wait_starts_at_the_base_and_doubles_until_it_reaches_the_cap(schedule):
    attempts, base, cap = schedule
    delays = backoff_delays(attempts, base, cap)

    assert not delays or delays[0] == base
    for index, (earlier, later) in enumerate(zip(delays, delays[1:])):
        assert later == min(earlier * 2, cap), f'wait {index + 1}'
        assert later >= earlier
    # ... so the cap is reached, and is reached quickly: no retry storm.
    below = [delay for delay in delays if delay < cap]
    assert len(below) <= math.ceil(math.log2(cap / base)) + 1


@given(schedules(), st.integers(min_value=0, max_value=50))
def test_a_longer_budget_only_adds_waits_at_the_end(schedule, more):
    """The wait before the n-th retry does not depend on how many attempts
    are allowed."""
    attempts, base, cap = schedule
    assert backoff_delays(attempts + more, base, cap)[:attempts] == backoff_delays(attempts, base, cap)


def test_the_stores_own_schedule_is_fifty_five_seconds_before_jitter():
    delays = backoff_delays(32, 0.05, 2.0)

    assert delays == STORE_SCHEDULE
    assert sum(delays) == pytest.approx(55.15)
    assert 2 * sum(delays) == pytest.approx(110.3)       # every draw at its maximum


def test_whole_seconds_are_durations_too():
    assert backoff_delays(5, 1, 6) == (1, 2, 4, 6, 6)
    assert backoff_delays(0, 1, 1) == ()
    assert backoff_delays(3, 2.5, 2.5) == (2.5, 2.5, 2.5)


@pytest.mark.parametrize('arguments', [
    (-1, 0.05, 2.0), (MAX_ATTEMPTS + 1, 0.05, 2.0), (3.0, 0.05, 2.0), (True, 0.05, 2.0), (None, 0.05, 2.0),
    ('32', 0.05, 2.0),
    (32, 0.0, 2.0), (32, -0.05, 2.0), (32, float('nan'), 2.0), (32, float('inf'), float('inf')), (32, None, 2.0),
    (32, True, 2.0), (32, '0.05', 2.0),
    (32, 0.05, 0.04), (32, 0.05, float('nan')), (32, 0.05, float('inf')), (32, 0.05, None), (32, 0.05, True),
])
def test_a_schedule_that_makes_no_sense_is_refused_not_computed(arguments):
    """A negative or unbounded budget, a zero or non-finite wait, a cap below
    the first wait: each would be a loop that never waits or never ends."""
    with pytest.raises(deal.PreContractError):
        backoff_delays(*arguments)


def test_the_largest_budget_there_is_can_be_computed():
    delays = backoff_delays(MAX_ATTEMPTS, 0.05, 2.0)
    assert len(delays) == MAX_ATTEMPTS and delays[-1] == 2.0 and delays[:32] == STORE_SCHEDULE


# ═════════════════════════════════════════════════════════════════════════════
# the loop that uses them, for every sequence of open failures
# ═════════════════════════════════════════════════════════════════════════════

_HELD_TEXT = ('IO Error: Could not set lock on file "/data/mmr.duckdb": Conflicting lock is held in '
              '/usr/bin/python3.12 (PID 4242) by user trader. See also '
              'https://duckdb.org/docs/current/connect/concurrency')
_CORRUPT_TEXT = 'IO Error: The file "/data/mmr.duckdb" exists, but it is not a valid DuckDB database file!'

_scratch = tempfile.TemporaryDirectory(prefix='mmr-retry-spec-')
_store = DuckDBConnection(os.path.join(_scratch.name, 'store.duckdb'))


@settings(max_examples=300, deadline=None, suppress_health_check=list(HealthCheck))
@given(outcomes=st.lists(st.sampled_from(['held', 'held', 'held', 'damaged', 'free']), max_size=40),
       tail=st.sampled_from(['held', 'free']),
       jitter=st.floats(min_value=0.0, max_value=1.0))
@example(outcomes=['held'] * 31, tail='free', jitter=0.0)        # the last attempt of the budget succeeds
@example(outcomes=['held'] * 32, tail='free', jitter=1.0)        # one collision too many
@example(outcomes=['held'] * 5 + ['damaged'], tail='free', jitter=0.5)
def test_the_wait_for_the_file_is_bounded_and_ends_at_the_first_answer(outcomes, tail, jitter):
    """For ALL sequences of what the next open meets (the file held, the file
    damaged, the file free): the store opens at most 32 times; a held file is
    waited for, with a wait between its base and twice its base; anything
    else ends the call at once - with the caller's result when the file was
    free, with THAT error when it was not; a file held to the end is the last
    collision's error, after no more than 110.3 s of waits."""
    thread = threading.current_thread()
    script = list(outcomes)
    errors, attempts, sleeps = [], [], []
    real_connect, real_sleep, real_uniform = duckdb.connect, time.sleep, random.uniform

    def connect(*args, **kwargs):
        if threading.current_thread() is not thread:
            return real_connect(*args, **kwargs)
        outcome = script.pop(0) if script else tail
        attempts.append(outcome)
        if outcome == 'free':
            return real_connect(*args, **kwargs)
        errors.append(duckdb.IOException(_HELD_TEXT if outcome == 'held' else _CORRUPT_TEXT))
        raise errors[-1]

    def sleep(seconds):
        if threading.current_thread() is not thread:
            return real_sleep(seconds)
        sleeps.append(seconds)

    def uniform(low, high):
        if threading.current_thread() is not thread:
            return real_uniform(low, high)
        return low + (high - low) * jitter

    with mock.patch.object(duckdb, 'connect', connect), mock.patch.object(time, 'sleep', sleep), \
            mock.patch.object(random, 'uniform', uniform):
        try:
            told = ('result', _store.execute_atomic(lambda conn: conn.execute('SELECT 42').fetchone()))
        except duckdb.IOException as ex:
            told = ('error', ex)

    assert 1 <= len(attempts) <= 32, f'{len(attempts)} opens'
    assert all(outcome == 'held' for outcome in attempts[:-1]), 'the store carried on after something other than a held file'
    last = attempts[-1]
    if last == 'free':
        assert told == ('result', (42,))
        assert len(sleeps) == len(attempts) - 1
    elif last == 'damaged':
        assert told == ('error', errors[-1]) and told[1] is errors[-1]
        assert len(sleeps) == len(attempts) - 1, 'it waited after a failure that waiting cannot cure'
    else:
        assert len(attempts) == 32, 'gave up on a held file before the budget was spent'
        assert told[0] == 'error' and told[1] is errors[-1], 'not told what the last attempt met'
    for wait, delay in zip(sleeps, STORE_SCHEDULE):
        assert delay <= wait <= 2 * delay
    assert sum(sleeps) <= 110.3 + 1e-9
    assert not _store._lock.locked(), 'the per-file lock outlived the call'


# ═════════════════════════════════════════════════════════════════════════════
# a store of its own for every test
# ═════════════════════════════════════════════════════════════════════════════

@pytest.fixture(autouse=True)
def _a_store_no_other_process_knows(monkeypatch):
    """`_store` above names one file, chosen when this module is imported. A
    mutation run imports the module once and then forks a child per mutant,
    several at a time: every child would open that ONE file, and a sibling's
    real lock in the middle of a scripted sequence of opens fails the property
    for a reason that is not the mutant - a kill that is not one. Each test
    therefore runs against a file made for it and removed after it."""
    with tempfile.TemporaryDirectory(prefix='mmr-retry-spec-') as directory:
        monkeypatch.setattr(sys.modules[__name__], '_store',
                            DuckDBConnection(os.path.join(directory, 'store.duckdb')))
        yield
