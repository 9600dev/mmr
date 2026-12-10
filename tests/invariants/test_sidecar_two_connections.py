"""The execution journal means the same thing to every connection that has it open.

One SQLite file beside the trading database is opened by trader_service
(`ServerOrderJournal`: the claim that makes an order intent exactly-once, and
the broker order ids reserved for it) and by strategy_service (`IntentStore`:
the executor's one-outstanding-intent rule). Each has its own connection, in
its own process. What they promise only holds if two connections cannot
disagree:

  * an intent id is claimed at most once. Two winners is the same order sent
    twice;
  * a (strategy, instrument, kind) has at most one active intent. Two is two
    opens, or two closes, of one holding;
  * the loser of a race is told so - "already claimed" - and is never handed a
    storage error instead: on the order path a storage error for an OPEN is a
    refusal, and for an EXIT it is the emergency journal and an operator;
  * a write one connection was told succeeded is what every other connection
    reads, at once and after the writer's process has died.

HARM. A duplicate order, or an exit that waits for an operator, caused by
nothing but two processes touching the journal at the same moment.

These hold today because every journal operation is one transaction that owns
the database's write lock from its first statement. Nothing in this file says
so: it states only what each connection is told. tests/test_execution_journal_
pragmas.py pins the settings; here are the consequences (gap G120, missing
property X05-6). Before this file a deferred `BEGIN` - under which both sides
read "not claimed" and the slower one is refused with `database is locked` -
passed every test that touches the journal.
"""
from __future__ import annotations

import os
import queue
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis import example

import trader
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore, TERMINAL

INTENTS = ['open-1', 'close-1', 'stop-1']
ACCOUNTS = ['DU111', 'U222']
FINGERPRINTS = ['buy-100-amd', 'sell-40-bhp']
STATUSES = ['SUBMITTED', 'REJECTED', 'RETRYABLE', 'UNKNOWN']
OWNERS = [('orb_amd', 4391), ('orb_bhp', 4036812)]
KINDS = ['OPEN', 'CLOSE', 'PROTECTIVE']
INTENT_STATUSES = ['CREATED', 'SUBMITTING', 'WORKING', 'FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED', 'UNKNOWN']

side = st.integers(min_value=0, max_value=1)
order_identity = st.tuples(st.sampled_from([7, 8]), st.integers(min_value=1900, max_value=1903))   # (client, order)
leg = st.one_of(st.none(), st.tuples(st.sampled_from([4391, 4036812]), st.sampled_from(['BUY', 'SELL']),
                                     st.sampled_from([40.0, 100.5]), st.booleans()))

operation = st.one_of(
    st.tuples(st.just('claim'), side, st.sampled_from(INTENTS), st.sampled_from(FINGERPRINTS), st.sampled_from(ACCOUNTS)),
    st.tuples(st.just('reserve'), side, st.sampled_from(INTENTS), order_identity, leg),
    st.tuples(st.just('finish'), side, st.sampled_from(INTENTS), st.sampled_from(STATUSES)),
    st.tuples(st.just('discard'), side, st.sampled_from(INTENTS), order_identity),
    st.tuples(st.just('read'), side, st.sampled_from(INTENTS)),
    st.tuples(st.just('reservations'), side, st.sampled_from(ACCOUNTS)),
    st.tuples(st.just('highest-order-id'), side, st.sampled_from([7, 8])),
    st.tuples(st.just('create'), side, st.sampled_from(OWNERS), st.sampled_from(KINDS)),
    st.tuples(st.just('update'), side, st.integers(min_value=0, max_value=5), st.sampled_from(INTENT_STATUSES)),
    st.tuples(st.just('intents'), side, st.sampled_from(OWNERS), st.sampled_from(KINDS), st.booleans()),
)


class Sidecar:
    """One journal file reached through `connections` independent connections
    of each kind (1 = the reference: a single service; 2 = both services)."""

    def __init__(self, directory: str, connections: int):
        database = os.path.join(directory, 'mmr.duckdb')
        self.server = [ServerOrderJournal(database) for _ in range(connections)]
        self.intents = [IntentStore(database) for _ in range(connections)]
        self.created: list[str] = []          # executor intent ids, in the order they were first handed out

    def close(self):
        for store in (*self.server, *self.intents):
            store.journal.close()

    def _label(self, intent_id: str) -> int:
        if intent_id not in self.created:
            self.created.append(intent_id)
        return self.created.index(intent_id)

    def _intent(self, row: dict) -> tuple:
        return (self._label(row['intent_id']), row['strategy'], row['conid'], row['kind'], row['status'])

    def apply(self, op) -> object:
        """What the connection was TOLD: a value, or the kind of refusal."""
        name, which = op[0], op[1]
        server = self.server[which % len(self.server)]
        intents = self.intents[which % len(self.intents)]
        try:
            if name == 'claim':
                return server.claim(op[2], op[3], op[4])
            if name == 'reserve':
                (client_id, order_id), metadata = op[3], op[4]
                extra = dict(zip(('conid', 'action', 'quantity', 'is_exit'), metadata)) if metadata else {}
                return server.reserve_order(op[2], order_id, client_id, **extra)
            if name == 'finish':
                return server.finish(op[2], op[3], error='' if op[3] == 'SUBMITTED' else f'{op[3]}: why')
            if name == 'discard':
                client_id, order_id = op[3]
                return server.discard_order(op[2], order_id, client_id)
            if name == 'read':
                row = server.get(op[2])
                return None if row is None else {key: value for key, value in row.items() if key != 'created_at'}
            if name == 'reservations':
                rows = [{key: value for key, value in row.items() if key not in ('reserved_at', 'created_at')}
                        for row in server.reservations(op[2])]
                return sorted(rows, key=lambda row: (row['intent_id'], row['client_id'], row['order_id']))
            if name == 'highest-order-id':
                return server.max_order_id(op[2])
            if name == 'create':
                (strategy, conid), kind = op[2], op[3]
                return self._intent(intents.create(strategy, conid, kind, {'reason': 'signal'}))
            if name == 'update':
                if op[2] >= len(self.created):
                    return 'no such intent yet'
                handle = {'intent_id': self.created[op[2]]}
                intents.update(handle, status=op[3])
                return self._intent(handle)
            if name == 'intents':
                (strategy, conid), kind, active = op[2], op[3], op[4]
                return sorted(self._intent(row) for row in
                              intents.all(strategy=strategy, conid=conid, kind=kind, active=active))
        except sqlite3.Error:
            raise                             # a storage error is never an acceptable answer here
        except Exception as ex:
            return ('refused', type(ex).__name__, str(ex))
        raise AssertionError(op)


@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(operation, min_size=1, max_size=30))
def test_two_connections_are_told_exactly_what_one_would_have_been(operations):
    """For ALL sequences of journal operations and ALL assignments of each to
    one of two connections: every answer equals the answer a single
    connection gives to the same sequence."""
    with tempfile.TemporaryDirectory() as single, tempfile.TemporaryDirectory() as shared:
        reference, subject = Sidecar(single, 1), Sidecar(shared, 2)
        try:
            for index, op in enumerate(operations):
                expected, told = reference.apply(op), subject.apply(op)
                assert told == expected, f'operation {index} {op}: one connection is told {expected!r}, two {told!r}'
        finally:
            reference.close()
            subject.close()


# A finding of this package, with no BUG id yet, made by the property below.
# `IntentStore.create` keeps one outstanding intent of a kind per holding;
# `IntentStore.update` has no rule about where a status may go. So a FINISHED
# intent can be made outstanding again - and when its successor was created in
# between, the holding has two. Hypothesis reaches that sequence in about one
# run of the property in forty (measured: 1 of 40 runs on a fresh example
# database, and once in the full suite). It is pinned as an explicit example
# so that the property fails the same way every time, and the property is an
# expected failure until the store has a rule. The plain sequence, and the two
# halves of the property that hold today, are at the end of this file.
_A_FINISHED_INTENT_MADE_OUTSTANDING_AGAIN = (
    'new finding of WP-25, no BUG id yet: IntentStore.update has no rule about where a status may go - a finished '
    'intent can be made outstanding again, and with its successor already created one holding has two active '
    'intents of one kind')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_A_FINISHED_INTENT_MADE_OUTSTANDING_AGAIN)
@example([('create', 0, ('orb_amd', 4391), 'OPEN'), ('update', 0, 0, 'FILLED'),
          ('create', 0, ('orb_amd', 4391), 'OPEN'), ('update', 0, 0, 'CREATED')])
@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(operation, min_size=1, max_size=30))
def test_an_intent_id_is_never_won_twice_and_an_owner_never_has_two_active_intents(operations):
    """The two harms, stated without the journal's rules: between two wins of
    one id somebody must have handed it back, and whatever was done, no
    connection ever sees two unfinished intents of one kind for one holding."""
    with tempfile.TemporaryDirectory() as shared:
        subject = Sidecar(shared, 2)
        try:
            holder: dict[str, bool] = {}
            for op in operations:
                told = subject.apply(op)
                if op[0] == 'claim' and told is True:
                    assert not holder.get(op[2]), f'{op[2]} was claimed twice with nothing in between: {operations}'
                    holder[op[2]] = True
                elif op[0] == 'finish':
                    holder[op[2]] = False
                for which in (0, 1):
                    for strategy, conid in OWNERS:
                        for kind in KINDS:
                            active = subject.intents[which].all(strategy=strategy, conid=conid, kind=kind, active=True)
                            assert len(active) <= 1, f'{strategy}/{conid}/{kind}: {len(active)} active intents'
                            assert all(row['status'] not in TERMINAL for row in active)
        finally:
            subject.close()


# ── the race itself: two transactions open at once ───────────────────────────

class _Step:
    """Runs one journal call on its own thread and stops it, inside its
    transaction, just before its first write."""

    def __init__(self, journal, call):
        self.progress: queue.Queue = queue.Queue()
        self.resume = threading.Event()
        self.outcome: list = []
        journal._connection.set_trace_callback(self._trace)
        self._thread = threading.Thread(target=self._run, args=(call,), daemon=True)

    def _trace(self, statement: str) -> None:
        text = statement.lstrip().upper()
        if text.startswith('BEGIN'):
            # Scheduling only: a transaction that takes the write lock at once
            # cannot get further while another one is open, so there is
            # nothing more to wait for from this thread.
            self.progress.put('waits for the lock' if ('IMMEDIATE' in text or 'EXCLUSIVE' in text) else 'began')
        elif text.startswith(('INSERT', 'UPDATE', 'DELETE', 'REPLACE')):
            self.progress.put('about to write')
            assert self.resume.wait(60), 'the test never resumed this transaction'

    def _run(self, call) -> None:
        try:
            self.outcome.append(('told', call()))
        except BaseException as ex:      # reported to the test thread, which decides
            self.outcome.append(('raised', ex))
        self.progress.put('finished')

    def start(self):
        self._thread.start()
        return self

    def until(self, *states: str) -> str:
        while True:
            state = self.progress.get(timeout=60)
            if state in states:
                return state

    def finish(self):
        self.resume.set()
        self._thread.join(60)
        assert not self._thread.is_alive()
        return self.outcome[0]


def _race(first_journal, first_call, second_journal, second_call):
    """`first` is inside its transaction, about to write, when `second` starts
    the same decision on another connection. Returns what each was told."""
    first = _Step(first_journal, first_call).start()
    assert first.until('about to write', 'finished') == 'about to write'
    second = _Step(second_journal, second_call).start()
    # Either the second transaction is queued behind the first (it asked for
    # the write lock up front), or it ran on beside it and is about to write.
    reached = second.until('waits for the lock', 'about to write', 'finished')
    if reached == 'began':                  # pragma: no cover - `until` never returns it
        raise AssertionError(reached)
    first_outcome = first.finish()
    second_outcome = second.finish()
    return first_outcome, second_outcome


@pytest.fixture
def shared(tmp_path):
    database = str(tmp_path / 'mmr.duckdb')
    opened = []

    def connect(kind):
        store = kind(database)
        opened.append(store)
        return store

    yield connect
    for store in opened:
        store.journal.close()


@pytest.mark.parametrize('winner', [0, 1])
def test_the_loser_of_a_claim_race_is_told_already_claimed_never_a_storage_error(shared, winner):
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    first, second = journals[winner], journals[1 - winner]

    first_outcome, second_outcome = _race(
        first.journal, lambda: first.claim('open-1', 'buy-100-amd', 'DU111'),
        second.journal, lambda: second.claim('open-1', 'buy-100-amd', 'DU111'))

    assert first_outcome == ('told', True)
    assert second_outcome == ('told', False), f'the loser was not told "already claimed": {second_outcome!r}'
    for journal in journals:
        row = journal.get('open-1')
        assert row['status'] == 'CLAIMED' and row['fingerprint'] == 'buy-100-amd' and row['orders'] == []


@pytest.mark.parametrize('winner', [0, 1])
def test_two_executors_racing_for_one_holding_end_with_one_intent_between_them(shared, winner):
    stores = [shared(IntentStore), shared(IntentStore)]
    first, second = stores[winner], stores[1 - winner]

    first_outcome, second_outcome = _race(
        first.journal, lambda: first.create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'}),
        second.journal, lambda: second.create('orb_amd', 4391, 'CLOSE', {'reason': 'operator close'}))

    assert first_outcome[0] == 'told' and second_outcome[0] == 'told', (first_outcome, second_outcome)
    assert second_outcome[1]['intent_id'] == first_outcome[1]['intent_id'], 'the loser must be handed the winner'
    assert second_outcome[1]['payload']['reason'] == 'time exit'
    for store in stores:
        assert [row['intent_id'] for row in store.all(strategy='orb_amd', conid=4391, kind='CLOSE', active=True)] == [
            first_outcome[1]['intent_id']]


def test_a_reservation_racing_a_claims_finish_loses_neither(shared):
    """The order path's own pair: the id is reserved on one connection while
    another finishes the claim. Both writes are there afterwards."""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    assert journals[0].claim('close-1', 'sell-40-bhp', 'U222') is True

    first_outcome, second_outcome = _race(
        journals[0].journal, lambda: journals[0].reserve_order(
            'close-1', 1901, 7, conid=4036812, action='SELL', quantity=40.0, is_exit=True),
        journals[1].journal, lambda: journals[1].finish('close-1', 'UNKNOWN', error='reply lost'))

    assert first_outcome == ('told', None) and second_outcome == ('told', None)
    for journal in journals:
        row = journal.get('close-1')
        assert row['orders'] == [{'orderId': 1901, 'clientId': 7}], 'the reserved broker id was overwritten'
        assert row['status'] == 'UNKNOWN' and row['error'] == 'reply lost'
        assert [(item['order_id'], item['quantity']) for item in journal.reservations('U222')] == [(1901, 40.0)]


# ── a write that was acknowledged survives the process that made it ──────────

_CLAIM_THEN_HANG = r'''
import sys, time
sys.path.insert(0, sys.argv[1])
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore
journal = ServerOrderJournal(sys.argv[2])
assert journal.claim('open-1', 'buy-100-amd', 'DU111') is True
journal.reserve_order('open-1', 1900, 7, conid=4391, action='BUY', quantity=100.0, is_exit=False)
intent = IntentStore(sys.argv[2]).create('orb_amd', 4391, 'OPEN', {'reason': 'signal'})
print(intent['intent_id'], flush=True)        # only after every call above returned
time.sleep(600)
'''


def test_what_a_service_was_told_is_there_after_the_service_is_killed(tmp_path):
    database = str(tmp_path / 'mmr.duckdb')
    root = str(Path(trader.__file__).resolve().parents[1])
    child = subprocess.Popen([sys.executable, '-c', _CLAIM_THEN_HANG, root, database],
                             stdout=subprocess.PIPE, text=True)
    try:
        intent_id = child.stdout.readline().strip()
        assert intent_id.startswith('auto-'), 'the writer never acknowledged its writes'
    finally:
        child.send_signal(signal.SIGKILL)        # no close, no checkpoint, no atexit
        child.wait(30)
        child.stdout.close()

    journal, intents = ServerOrderJournal(database), IntentStore(database)
    try:
        assert journal.claim('open-1', 'buy-100-amd', 'DU111') is False, 'the claim died with its process'
        row = journal.get('open-1')
        assert row['status'] == 'SUBMITTING' and row['orders'] == [{'orderId': 1900, 'clientId': 7}]
        assert journal.max_order_id(7) == 1900
        assert [item['intent_id'] for item in intents.all(strategy='orb_amd', conid=4391, kind='OPEN', active=True)] == [
            intent_id]
    finally:
        journal.journal.close()
        intents.journal.close()


# ── the race again, placed where the other connection can get in ─────────────
#
# `_Step` stops the first call just before its first WRITE. For a call that
# decides in one transaction and writes in a second, that is too late: by its
# first write such a call owns the write lock again, the other connection
# waits exactly as it does today, and every race above passes - while between
# the two transactions both connections were free to read "not claimed".
# Measured with a one-line split after the SELECT: the loser of
# `ServerOrderJournal.claim` is handed `UNIQUE constraint failed`, and
# `IntentStore.create` leaves one holding with two active CLOSE intents.
#
# Here the first call is stopped where the test says; SQLite is asked, through
# a third connection that does not wait, whether another connection could
# write at that moment; and the second call is made accordingly - there and
# then, to its end, when it can get in, or left waiting behind the first when
# it cannot. That is scheduling only. What is asserted is, as everywhere in
# this file, what each connection was told and what both read afterwards.

def _another_connection_could_write(path: str) -> bool:
    probe = sqlite3.connect(path, timeout=0, isolation_level=None)
    try:
        probe.execute('BEGIN IMMEDIATE')
    except sqlite3.OperationalError:
        return False
    else:
        probe.execute('ROLLBACK')
        return True
    finally:
        probe.close()


class _StepUntil(_Step):
    """A journal call on its own thread, stopped at most once: just before the
    first statement for which `stop_before(its statements so far, this one)`
    holds. Without a rule it is never stopped."""

    def __init__(self, journal, call, stop_before=None):
        self._journal = journal
        self._stop_before = stop_before
        self._statements: list[str] = []
        super().__init__(journal, call)

    def _trace(self, statement: str) -> None:
        text = statement.lstrip().upper()
        if self._stop_before is not None and self._stop_before(self._statements, text):
            self._stop_before = None
            self.progress.put('stopped')
            assert self.resume.wait(60), 'the test never resumed this call'
        elif text.startswith('BEGIN'):
            self.progress.put('asks for a transaction')
        self._statements.append(text)

    def finish(self):
        outcome = super().finish()
        self._journal._connection.set_trace_callback(None)
        return outcome


def _after_its_first_read(statements: list[str], statement: str) -> bool:
    """The call has read, and the next thing it does begins a transaction or
    writes: the moment a decision taken on that read is about to be acted on."""
    return (any(earlier.startswith('SELECT') for earlier in statements)
            and statement.startswith(('BEGIN', 'INSERT', 'UPDATE', 'DELETE', 'REPLACE')))


def _overtake(first_journal, first_call, second_journal, second_call, stop_before):
    """Returns what each call was told, and whether the second was made - whole
    - while the first stood where `stop_before` put it."""
    first = _StepUntil(first_journal, first_call, stop_before).start()
    stopped = first.until('stopped', 'finished') == 'stopped'
    got_in = stopped and _another_connection_could_write(first_journal.path)
    second = _StepUntil(second_journal, second_call).start()
    if got_in or not stopped:
        second.until('finished')                              # nothing is in its way
    else:
        second.until('asks for a transaction', 'finished')    # it is behind the first, which goes on now
    first_outcome = first.finish()
    second_outcome = second.finish()
    return first_outcome, second_outcome, got_in


def _claim_in_two_transactions(journal, intent_id: str) -> bool:
    """What the placement exists to see, written out on the real journal: the
    decision is read in one transaction and acted on in the next."""
    with journal.transaction() as conn:
        row = conn.execute('SELECT 1 FROM server_order_intents WHERE intent_id=?', (intent_id,)).fetchone()
    with journal.transaction() as conn:
        if row is not None:
            return False
        conn.execute('INSERT INTO server_order_intents(intent_id,fingerprint,account,status) VALUES (?,?,?,?)',
                     (intent_id, 'buy-100-amd', 'DU111', 'CLAIMED'))
        return True


def test_the_placement_reaches_the_moment_between_a_read_and_a_later_write(shared):
    """The placement, held against the harm it exists for: a claim written as
    two transactions IS overtaken here, and the one that read first IS handed
    a storage error. If this fails, the races below are no longer made where
    the harm is and prove nothing."""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]

    first_outcome, second_outcome, got_in = _overtake(
        journals[0].journal, lambda: _claim_in_two_transactions(journals[0].journal, 'open-1'),
        journals[1].journal, lambda: _claim_in_two_transactions(journals[1].journal, 'open-1'),
        _after_its_first_read)

    assert got_in, 'the second claim was never made between the first one\'s two transactions'
    assert second_outcome == ('told', True)
    assert first_outcome[0] == 'raised' and isinstance(first_outcome[1], sqlite3.IntegrityError), first_outcome


@pytest.mark.parametrize('winner', [0, 1])
def test_an_intent_id_is_won_once_when_the_second_claim_arrives_after_the_first_ones_read(shared, winner):
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    first, second = journals[winner], journals[1 - winner]

    first_outcome, second_outcome, _ = _overtake(
        first.journal, lambda: first.claim('open-1', 'buy-100-amd', 'DU111'),
        second.journal, lambda: second.claim('open-1', 'buy-100-amd', 'DU111'),
        _after_its_first_read)

    assert first_outcome[0] == 'told' and second_outcome[0] == 'told', (
        f'a claim was answered with an error instead of yes or no: {first_outcome!r}, {second_outcome!r}')
    assert sorted([first_outcome[1], second_outcome[1]]) == [False, True], (
        f'one intent id, two claims, answers {first_outcome[1]!r} and {second_outcome[1]!r}')
    for journal in journals:
        row = journal.get('open-1')
        assert row['status'] == 'CLAIMED' and row['fingerprint'] == 'buy-100-amd' and row['orders'] == []


@pytest.mark.parametrize('winner', [0, 1])
def test_an_intent_handed_back_is_taken_up_once_when_the_second_claim_arrives_after_the_first_ones_read(shared, winner):
    """The retry of a refused order: the intent is RETRYABLE with no broker id,
    and both connections ask for it again. Two winners is the order sent twice."""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    first, second = journals[winner], journals[1 - winner]
    assert first.claim('close-1', 'sell-40-bhp', 'U222') is True
    second.finish('close-1', 'RETRYABLE', error='RETRYABLE: DEFERRED behind a working stop')

    first_outcome, second_outcome, _ = _overtake(
        first.journal, lambda: first.claim('close-1', 'sell-40-bhp', 'U222'),
        second.journal, lambda: second.claim('close-1', 'sell-40-bhp', 'U222'),
        _after_its_first_read)

    assert first_outcome[0] == 'told' and second_outcome[0] == 'told', (first_outcome, second_outcome)
    assert sorted([first_outcome[1], second_outcome[1]]) == [False, True], (
        f'a retryable intent was taken up {[first_outcome[1], second_outcome[1]].count(True)} times')
    for journal in journals:
        assert journal.get('close-1')['status'] == 'CLAIMED'


@pytest.mark.parametrize('winner', [0, 1])
def test_one_holding_gets_one_intent_when_the_second_executor_arrives_after_the_first_ones_read(shared, winner):
    stores = [shared(IntentStore), shared(IntentStore)]
    first, second = stores[winner], stores[1 - winner]

    first_outcome, second_outcome, _ = _overtake(
        first.journal, lambda: first.create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'}),
        second.journal, lambda: second.create('orb_amd', 4391, 'CLOSE', {'reason': 'operator close'}),
        _after_its_first_read)

    assert first_outcome[0] == 'told' and second_outcome[0] == 'told', (first_outcome, second_outcome)
    assert second_outcome[1]['intent_id'] == first_outcome[1]['intent_id'], (
        'two executors were each handed an intent of their own for one holding')
    assert second_outcome[1]['payload']['reason'] == first_outcome[1]['payload']['reason']
    for store in stores:
        active = store.all(strategy='orb_amd', conid=4391, kind='CLOSE', active=True)
        assert [row['intent_id'] for row in active] == [first_outcome[1]['intent_id']], (
            f'{len(active)} active CLOSE intents for one holding')


def test_two_broker_ids_reserved_at_once_for_one_intent_are_both_on_record(shared):
    """Two legs of one order get their broker ids on two connections. An id
    the journal was told about and no longer lists is an order at the broker
    that nothing reconciles."""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    assert journals[1].claim('close-1', 'sell-40-bhp', 'U222') is True

    first_outcome, second_outcome, _ = _overtake(
        journals[0].journal, lambda: journals[0].reserve_order(
            'close-1', 1901, 7, conid=4036812, action='SELL', quantity=40.0, is_exit=True),
        journals[1].journal, lambda: journals[1].reserve_order(
            'close-1', 1902, 8, conid=4036812, action='SELL', quantity=60.5, is_exit=True),
        _after_its_first_read)

    assert first_outcome == ('told', None) and second_outcome == ('told', None)
    for journal in journals:
        listed = sorted((order['clientId'], order['orderId']) for order in journal.get('close-1')['orders'])
        assert listed == [(7, 1901), (8, 1902)], f'a reserved broker id is gone from its intent: {listed}'
        assert sorted((item['client_id'], item['order_id'], item['quantity'])
                      for item in journal.reservations('U222')) == [(7, 1901, 40.0), (8, 1902, 60.5)]


# ── every pair of calls, wherever the second can get in ──────────────────────

class _Named(Sidecar):
    """`Sidecar` for calls made at the same time. An executor intent is named
    by the operation that made it (kept in its payload) instead of by the
    order its random id was first seen in - two calls running at once have no
    such order - and the notes written into it are part of what is told."""

    def __init__(self, directory: str, before: list):
        super().__init__(directory, 2)
        self.made: dict[str, str] = {}        # the operation that made an intent -> its id
        for op in before:
            self.apply(op)

    def journal_of(self, op):
        return (self.intents if op[0] in ('create', 'update', 'note') else self.server)[op[1]].journal

    def _intent(self, row: dict) -> tuple:
        notes = tuple(sorted(key for key in row['payload'] if key.startswith('note-')))
        return (row['payload']['made_by'], row['strategy'], row['conid'], row['kind'], row['status'], notes)

    def apply(self, op) -> object:
        name, intents = op[0], self.intents[op[1]]
        if name not in ('create', 'update', 'note'):
            return super().apply(op)
        try:
            if name == 'create':
                (strategy, conid), kind, maker = op[2], op[3], op[4]
                row = intents.create(strategy, conid, kind, {'made_by': maker})
                self.made.setdefault(row['payload']['made_by'], row['intent_id'])
                return self._intent(row)
            if op[2] not in self.made:
                return 'no such intent yet'
            handle = {'intent_id': self.made[op[2]]}
            if name == 'update':
                intents.update(handle, status=op[3])
            else:                             # one more field in the payload: read, merge, write
                intents.update(handle, **{'note-' + op[3]: True})
            return self._intent(handle)
        except sqlite3.Error:
            raise                             # a storage error is never an acceptable answer here
        except Exception as ex:
            return ('refused', type(ex).__name__, str(ex))

    def everything(self) -> list:
        """What each of the two connections is told when it asks for all of it."""
        told = []
        for which in (0, 1):
            told += [self.apply(('read', which, intent_id)) for intent_id in INTENTS]
            told += [self.apply(('reservations', which, account)) for account in ACCOUNTS]
            told += [self.apply(('highest-order-id', which, client_id)) for client_id in (7, 8)]
            told += [self.apply(('intents', which, owner, kind, False)) for owner in OWNERS for kind in KINDS]
        return told


# Every call that writes, as the first connection makes it and as the second
# does: on the same intent id and the same holding, but with another broker
# id, status or note, so that a write which is lost shows afterwards.
_AT_ONCE = {
    'claim': (('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
              ('claim', 1, 'open-1', 'buy-100-amd', 'DU111')),
    'reserve': (('reserve', 0, 'open-1', (7, 1900), (4391, 'BUY', 100.5, False)),
                ('reserve', 1, 'open-1', (8, 1901), (4391, 'BUY', 40.0, False))),
    'finish': (('finish', 0, 'open-1', 'UNKNOWN'),
               ('finish', 1, 'open-1', 'RETRYABLE')),
    'discard': (('discard', 0, 'open-1', (7, 1903)),
                ('discard', 1, 'open-1', (7, 1903))),
    'create': (('create', 0, ('orb_amd', 4391), 'CLOSE', 'the first call'),
               ('create', 1, ('orb_amd', 4391), 'CLOSE', 'the second call')),
    'update': (('update', 0, 'earlier', 'WORKING'),
               ('update', 1, 'earlier', 'FILLED')),
    'note': (('note', 0, 'earlier', 'from the first call'),
             ('note', 1, 'earlier', 'from the second call')),
}

# What the journal holds when the two calls are made.
_BEFORE = {
    'nothing yet': [],
    'an order being sent and a holding with an exit outstanding': [
        ('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
        ('reserve', 1, 'open-1', (7, 1903), (4391, 'BUY', 100.5, False)),
        ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
        ('reserve', 0, 'close-1', (8, 1902), (4036812, 'SELL', 40.0, True)),
        ('create', 1, ('orb_amd', 4391), 'CLOSE', 'earlier'),
        ('create', 0, ('orb_bhp', 4036812), 'OPEN', 'another holding'),
    ],
    'an order handed back for a retry and a holding whose exit has filled': [
        ('claim', 1, 'open-1', 'buy-100-amd', 'DU111'),
        ('finish', 0, 'open-1', 'RETRYABLE'),
        ('create', 0, ('orb_amd', 4391), 'CLOSE', 'earlier'),
        ('update', 1, 'earlier', 'FILLED'),
    ],
}


@pytest.mark.parametrize('before', sorted(_BEFORE))
@pytest.mark.parametrize('first', sorted(_AT_ONCE))
def test_two_calls_at_once_end_as_if_one_had_been_made_after_the_other(first, before):
    """For EVERY ordered pair of the writing calls above (and a note added to
    an intent's payload), from each starting state, and wherever in the first
    call the second can be made: what the two are told, and what both
    connections read afterwards, is what one of the two orders gives when the
    calls are simply made one after the other.

    A claim won twice, a second intent for one holding, a reserved broker id
    or a note that is gone again, a storage error handed to whoever came
    second - each is an outcome neither order has."""
    one = _AT_ONCE[first][0]
    for second in sorted(_AT_ONCE):
        other = _AT_ONCE[second][1]

        # The two orders, each on a journal of its own. While the first call
        # runs alone, note before which of its statements another connection
        # could have written: those are the places the second call can be made.
        open_to_others: list[bool] = []
        with tempfile.TemporaryDirectory() as in_order, tempfile.TemporaryDirectory() as reversed_order:
            forwards, backwards = _Named(in_order, _BEFORE[before]), _Named(reversed_order, _BEFORE[before])
            try:
                journal = forwards.journal_of(one)
                journal._connection.set_trace_callback(
                    lambda _statement: open_to_others.append(_another_connection_could_write(journal.path)))
                told_one = forwards.apply(one)
                journal._connection.set_trace_callback(None)
                either = [(('told', told_one), ('told', forwards.apply(other)), forwards.everything())]
                told_other = backwards.apply(other)
                either.append((('told', backwards.apply(one)), ('told', told_other), backwards.everything()))
            finally:
                forwards.close()
                backwards.close()

        # Once behind the first call (it has the journal to itself from that
        # statement on), and once at every later statement where it does not.
        behind = [index for index, free in enumerate(open_to_others) if not free][:1]
        inside = [index for index, free in enumerate(open_to_others) if free and index > 0]
        for at in behind + inside:
            with tempfile.TemporaryDirectory() as shared_directory:
                together = _Named(shared_directory, _BEFORE[before])
                try:
                    told_one, told_other, got_in = _overtake(
                        together.journal_of(one), lambda: together.apply(one),
                        together.journal_of(other), lambda: together.apply(other),
                        lambda statements, _statement, at=at: len(statements) == at)
                    outcome = (told_one, told_other, together.everything())
                finally:
                    together.close()
            assert outcome in either, (
                f'{before}: {one} was stopped before its statement {at} and {other} '
                f'{"was made there" if got_in else "waited behind it"}. They were told {told_one!r} and '
                f'{told_other!r}; made one after the other they are told {either[0][:2]!r} or, in the other '
                f'order, {either[1][:2]!r} - and what both connections read afterwards '
                f'{"differs from both orders too" if outcome[2] not in (either[0][2], either[1][2]) else "matches"}.')


# ── what one connection remembers is not an answer ───────────────────────────
#
# Three steps across two connections, which the generated sequences at the top
# reach only now and then: A is told something, B changes it, A asks again. An
# answer A gives from its own memory is the answer of a journal that is no
# longer there. (`IntentStore.create` answering from its per-connection cache
# passed this file four runs in four.)

def test_an_exit_finished_through_another_connection_is_not_handed_out_as_outstanding(shared):
    """Handed the finished intent back, the executor would wait on an exit
    that is over, and the holding's next exit would never be sent."""
    stores = [shared(IntentStore), shared(IntentStore)]
    held = stores[0].create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'})
    assert stores[1].create('orb_amd', 4391, 'CLOSE', {'reason': 'operator close'})['intent_id'] == held['intent_id']

    stores[1].update({'intent_id': held['intent_id']}, status='FILLED', filled_quantity=40.5)
    again = stores[0].create('orb_amd', 4391, 'CLOSE', {'reason': 'stop'})

    assert again['intent_id'] != held['intent_id'], 'a finished intent was handed out as the outstanding one'
    assert (again['status'], again['payload']['reason']) == ('CREATED', 'stop')
    for store in stores:
        assert [row['intent_id'] for row in store.all(strategy='orb_amd', conid=4391, kind='CLOSE', active=True)] == [
            again['intent_id']]
        assert store.get(held['intent_id'])['status'] == 'FILLED'


def test_an_intent_handed_back_through_another_connection_can_be_taken_up_by_the_first(shared):
    """Refused from memory, the retry of a deferred exit would never be sent."""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    assert journals[0].claim('close-1', 'sell-40-bhp', 'U222') is True
    assert journals[0].claim('close-1', 'sell-40-bhp', 'U222') is False

    journals[1].finish('close-1', 'RETRYABLE', error='RETRYABLE: DEFERRED behind a working stop')

    assert journals[0].claim('close-1', 'sell-40-bhp', 'U222') is True, 'a retryable intent was refused its retry'
    assert journals[1].claim('close-1', 'sell-40-bhp', 'U222') is False
    for journal in journals:
        assert journal.get('close-1')['status'] == 'CLAIMED'


# ── a finished intent made outstanding again ─────────────────────────────────
#
# The counterexample to "an owner never has two active intents", as a plain
# sequence: an open fills, the next signal gets a new intent, and something -
# a late observation of the first order - writes a status that is not final
# onto the first. Refusing that write and keeping the first intent finished
# are both right; what is wrong is two outstanding OPEN intents for one
# holding, which is what the journal reports today.

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_A_FINISHED_INTENT_MADE_OUTSTANDING_AGAIN)
@pytest.mark.parametrize('through', [0, 1])
def test_a_finished_intent_is_not_outstanding_again_beside_the_one_that_followed_it(shared, through):
    stores = [shared(IntentStore), shared(IntentStore)]
    first = stores[0].create('orb_amd', 4391, 'OPEN', {'reason': 'signal'})
    stores[0].update(first, status='FILLED', filled_quantity=100.5)
    followed = stores[1].create('orb_amd', 4391, 'OPEN', {'reason': 'next signal'})
    assert followed['intent_id'] != first['intent_id'] and followed['status'] == 'CREATED'

    try:
        stores[through].update({'intent_id': first['intent_id']}, status='UNKNOWN')
    except ValueError:
        pass                                  # refused: one of the two right answers

    for store in stores:
        outstanding = store.all(strategy='orb_amd', conid=4391, kind='OPEN', active=True)
        assert [row['intent_id'] for row in outstanding] == [followed['intent_id']], (
            f'{len(outstanding)} outstanding OPEN intents for one holding: '
            f'{[(row["payload"]["reason"], row["status"]) for row in outstanding]}')


# The two halves of the property above that hold today, each on its own, so
# that neither stops being checked while the whole is an expected failure.

@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(operation, min_size=1, max_size=30))
def test_an_intent_id_is_never_won_twice_with_nothing_in_between(operations):
    """For ALL sequences, on either connection: between two wins of one intent
    id somebody handed it back."""
    with tempfile.TemporaryDirectory() as shared:
        subject = Sidecar(shared, 2)
        try:
            holder: dict[str, bool] = {}
            for op in operations:
                told = subject.apply(op)
                if op[0] == 'claim' and told is True:
                    assert not holder.get(op[2]), f'{op[2]} was claimed twice with nothing in between: {operations}'
                    holder[op[2]] = True
                elif op[0] == 'finish':
                    holder[op[2]] = False
        finally:
            subject.close()


@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(operation, min_size=1, max_size=30))
def test_an_owner_never_has_two_active_intents_while_no_finished_one_is_made_outstanding_again(operations):
    """For ALL sequences that leave finished intents finished: no connection
    ever sees two unfinished intents of one kind for one holding. (The one
    step left out is the finding pinned above.)"""
    with tempfile.TemporaryDirectory() as shared:
        subject = Sidecar(shared, 2)
        try:
            status_of: dict[int, str] = {}        # each intent's last known status, by its label
            for op in operations:
                if op[0] == 'update' and status_of.get(op[2]) in TERMINAL and op[3] not in TERMINAL:
                    continue
                told = subject.apply(op)
                if op[0] in ('create', 'update') and isinstance(told, tuple) and told[0] != 'refused':
                    status_of[told[0]] = told[4]
                for which in (0, 1):
                    for strategy, conid in OWNERS:
                        for kind in KINDS:
                            active = subject.intents[which].all(strategy=strategy, conid=conid, kind=kind, active=True)
                            assert len(active) <= 1, f'{strategy}/{conid}/{kind}: {len(active)} active intents'
                            assert all(row['status'] not in TERMINAL for row in active)
        finally:
            subject.close()


# ── a field written by a connection that last saw an older version ───────────
#
# Everything above writes a STATUS with every update, and reports an intent by
# its status. So nothing there depends on what `IntentStore.update` reads
# before it writes: the last writer's status wins whichever version it merged
# into. The executor's updates are not like that. Most carry fields - broker
# order ids, the filled quantity, the proposal number - and many carry a field
# and NO status (`update(intent, proposal_id=...)`, `order_ids=...`,
# `resume_approval=True`). Such a write is a read, a merge and a write, and
# the read must be of the journal: a connection that merges into the version
# it remembers puts back the status and the fields of that version, and takes
# out everything the other connection has written since. Measured with such a
# store (the merge of `update` made into the connection's memory, one line):
# A creates an exit, B records it WORKING with its broker ids and fills, A
# adds the proposal number - and both connections then read a CREATED intent
# with no order, which is an exit the executor sends again. Every test above
# passed on it. The journal as shipped reads the row: nothing below fails.

@pytest.mark.parametrize('known_to_the_first_as', ['the intent as it was handed out', 'its id only'])
def test_a_field_added_through_one_connection_takes_nothing_out_that_another_has_written_since(
        shared, known_to_the_first_as):
    stores = [shared(IntentStore), shared(IntentStore)]
    held = stores[0].create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'})
    handle = held if known_to_the_first_as == 'the intent as it was handed out' else {'intent_id': held['intent_id']}

    stores[1].update({'intent_id': held['intent_id']}, status='WORKING', order_ids=[1901, 1902],
                     cumulative_filled=40.5)
    stores[0].update(handle, proposal_id=77)              # a field of its own, and no status

    written = {'reason': 'time exit', 'order_ids': [1901, 1902], 'cumulative_filled': 40.5, 'proposal_id': 77}
    for name, row in [('the first connection was told', handle),
                      ('the first connection reads', stores[0].get(held['intent_id'])),
                      ('the second connection reads', stores[1].get(held['intent_id']))]:
        assert row['status'] == 'WORKING', (
            f'{name} status {row["status"]}: a working exit is back where it was before its order was sent')
        assert {key: row['payload'].get(key) for key in written} == written, (
            f'{name} {row["payload"]}: a field one connection was told is written is gone')


def test_exit_authority_retained_through_two_connections_is_what_both_retained(shared):
    """Two explicit SELLs for one holding reach the journal through two
    connections. The exit may cover what either of them captured; authority
    merged into what one connection remembers drops the other's, and the
    shares it covered stay unsold."""
    stores = [shared(IntentStore), shared(IntentStore)]
    held = stores[0].create('orb_amd', 4391, 'CLOSE', {'reason': 'signal'})
    earlier = {'positions': [{'entry_bar_ts': '2026-12-08T14:31:00+00:00', 'proposal_id': 77}], 'openings': {}}
    later = {'positions': [{'entry_bar_ts': '2026-12-08T15:02:00+00:00', 'proposal_id': 78}],
             'openings': {'auto-opening': {'entry_bar_ts': '2026-12-08T15:02:00+00:00', 'proposal_id': None}}}

    stores[1].retain_exit_scope({'intent_id': held['intent_id']}, earlier)
    stores[0].retain_exit_scope(held, later)

    for store in stores:
        scope = store.get(held['intent_id'])['payload']['explicit_exit_scope']
        assert scope['positions'] == earlier['positions'] + later['positions'], scope
        assert scope['openings'] == later['openings']


class _NamedThroughOne(_Named):
    """The calls of `_Named`, all made through ONE connection of each kind:
    whichever connection a call names, it is the same one."""

    def __init__(self, directory: str, before: list):
        Sidecar.__init__(self, directory, 1)
        self.server, self.intents = self.server * 2, self.intents * 2
        self.made = {}
        for op in before:
            self.apply(op)


@pytest.mark.parametrize('before', sorted(_BEFORE))
def test_calls_made_one_after_the_other_through_two_connections_end_as_they_do_through_one(before):
    """What "as if one had been made after the other" above is measured
    against. Its two orders are themselves made through two connections, so a
    journal that answers one connection from what it remembers gives the same
    wrong answer on both sides of that comparison. Here each order of every
    pair is made through two connections and through one: what the calls are
    told, and what is read afterwards, is the same."""
    for first in sorted(_AT_ONCE):
        for second in sorted(_AT_ONCE):
            for calls in ([_AT_ONCE[first][0], _AT_ONCE[second][1]], [_AT_ONCE[second][1], _AT_ONCE[first][0]]):
                outcomes = []
                for journal in (_NamedThroughOne, _Named):
                    with tempfile.TemporaryDirectory() as directory:
                        made = journal(directory, _BEFORE[before])
                        try:
                            outcomes.append(([made.apply(call) for call in calls], made.everything()))
                        finally:
                            made.close()
                through_one, through_two = outcomes
                assert through_two == through_one, (
                    f'{before}: {calls[0]} and then {calls[1]} are told {through_two[0]!r} through two connections '
                    f'and {through_one[0]!r} through one'
                    f'{"" if through_two[1] == through_one[1] else "; and what is read afterwards differs"}')


# The same for ALL sequences, with what the status-only machine at the top
# leaves out: fields, and connections that behave as the services do - each
# keeps the intent as it was last handed it and passes THAT to its next call.
#
# Left out on purpose: `finish_exit_request`, whose answer depends by design on
# what its caller last saw (an older observation must not consume a newer
# request), so one connection - which has always just seen everything - is not
# what it can be compared with.

_FIELDS = [('proposal_id', 77), ('proposal_id', 78), ('order_ids', [1901]), ('order_ids', [1901, 1902]),
           ('cumulative_filled', 40.5), ('resume_approval', True)]
_BINDINGS = [('ownership_epoch', 3), ('ownership_epoch', 4)]      # made once: a second, different one is refused
_SCOPES = [
    {'positions': [{'entry_bar_ts': '2026-12-08T14:31:00+00:00', 'proposal_id': 77}], 'openings': {}},
    {'positions': [{'entry_bar_ts': '2026-12-08T15:02:00+00:00', 'proposal_id': 78}],
     'openings': {'auto-opening': {'entry_bar_ts': '2026-12-08T15:02:00+00:00', 'proposal_id': None}}},
]
_REQUESTS = [
    {'request_id': 'request-1', 'bar_ts': '2026-12-08T15:30:00+00:00', 'reason': 'time exit',
     'entry_bar_ts': '2026-12-08T14:31:00+00:00', 'policy_entry_bar_ts': '2026-12-08T14:31:00+00:00'},
    {'request_id': 'request-2', 'bar_ts': '2026-12-08T15:45:00+00:00', 'reason': 'signal',
     'entry_bar_ts': '2026-12-08T15:02:00+00:00', 'policy_entry_bar_ts': None},
]

which_intent = st.sampled_from([0, 0, 0, 1])                      # mostly the first one made: both sides on one intent
creation = st.tuples(st.just('create'), side, st.sampled_from(OWNERS), st.sampled_from(KINDS))
intent_operation = st.one_of(
    creation,
    st.tuples(st.just('status'), side, which_intent, st.sampled_from(INTENT_STATUSES)),
    st.tuples(st.just('field'), side, which_intent, st.sampled_from(_FIELDS)),              # and NO status
    st.tuples(st.just('field'), side, which_intent, st.sampled_from(_BINDINGS)),
    st.tuples(st.just('status and field'), side, which_intent, st.sampled_from(INTENT_STATUSES),
              st.sampled_from(_FIELDS + _BINDINGS)),
    st.tuples(st.just('exit authority'), side, which_intent, st.sampled_from(_SCOPES)),
    st.tuples(st.just('newer exit request'), side, which_intent, st.sampled_from(_REQUESTS)),
    st.tuples(st.just('get'), side, which_intent),
    st.tuples(st.just('intents'), side, st.sampled_from(OWNERS), st.sampled_from(KINDS), st.booleans()),
)
# An intent first, so that what follows has something to act on; then anything.
intent_operations = st.tuples(creation, st.lists(intent_operation, min_size=3, max_size=24)).map(
    lambda drawn: [drawn[0], *drawn[1]])


class _Handed(Sidecar):
    """`Sidecar` for the executor's intents alone, where what a connection is
    told is the whole intent - its fields too, less the wall-clock instant it
    was created at - and each connection keeps what it was last handed."""

    def __init__(self, directory: str, connections: int):
        super().__init__(directory, connections)
        self.handed: list[dict[str, dict]] = [{} for _ in self.intents]

    def _intent(self, row: dict) -> tuple:
        fields = {key: value for key, value in row['payload'].items() if key != 'intent_created_at'}
        return super()._intent(row) + (fields,)

    def _hand(self, which: int, row: dict) -> tuple:
        self.handed[which % len(self.handed)][row['intent_id']] = row
        return self._intent(row)

    def apply(self, op) -> object:
        name, which = op[0], op[1]
        intents = self.intents[which % len(self.intents)]
        try:
            if name == 'create':
                (strategy, conid), kind = op[2], op[3]
                return self._hand(which, intents.create(strategy, conid, kind, {'reason': 'signal'}))
            if name == 'intents':
                (strategy, conid), kind, active = op[2], op[3], op[4]
                rows = intents.all(strategy=strategy, conid=conid, kind=kind, active=active)
                return sorted((self._hand(which, row) for row in rows), key=lambda told: told[0])
            if op[2] >= len(self.created):
                return 'no such intent yet'
            intent_id = self.created[op[2]]
            if name == 'get':
                return self._hand(which, intents.get(intent_id))
            handle = self.handed[which % len(self.handed)].setdefault(intent_id, {'intent_id': intent_id})
            if name == 'status':
                intents.update(handle, status=op[3])
            elif name == 'field':
                intents.update(handle, **{op[3][0]: op[3][1]})
            elif name == 'status and field':
                intents.update(handle, status=op[3], **{op[4][0]: op[4][1]})
            elif name == 'exit authority':
                intents.retain_exit_scope(handle, op[3])
            elif name == 'newer exit request':
                intents.retain_exit_successor(handle, op[3])
            else:
                raise AssertionError(op)
            return self._intent(handle)
        except sqlite3.Error:
            raise                             # a storage error is never an acceptable answer here
        except AssertionError:
            raise
        except Exception as ex:
            return ('refused', type(ex).__name__, str(ex))

    def read_through(self, which: int) -> list:
        return [self._intent(self.intents[which % len(self.intents)].get(intent_id)) for intent_id in self.created]


# A status and broker ids written through one connection, then a field and no
# status through the one that created the intent; an ownership binding made
# through one connection and attempted again, differently, through the other;
# exit authority and a newer exit request from both sides.
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'),
          ('status and field', 1, 0, 'WORKING', ('order_ids', [1901, 1902])),
          ('field', 0, 0, ('proposal_id', 77))])
@example([('create', 1, ('orb_bhp', 4036812), 'OPEN'),
          ('field', 0, 0, ('ownership_epoch', 3)),
          ('field', 1, 0, ('ownership_epoch', 4)),
          ('get', 0, 0)])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'),
          ('exit authority', 1, 0, _SCOPES[0]),
          ('newer exit request', 1, 0, _REQUESTS[0]),
          ('exit authority', 0, 0, _SCOPES[1]),
          ('newer exit request', 0, 0, _REQUESTS[1])])
@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(intent_operations)
def test_two_connections_that_keep_what_they_were_handed_are_told_what_one_would_have_been(operations):
    """For ALL sequences of executor-intent calls - a status, a field and no
    status, both, exit authority, a newer exit request, reads - and ALL
    assignments of each to one of two connections: every answer, the intent's
    fields included, equals the answer one connection gives to the same
    sequence; and when it is over, each connection reads every intent as the
    one does."""
    with tempfile.TemporaryDirectory() as single, tempfile.TemporaryDirectory() as both:
        reference, subject = _Handed(single, 1), _Handed(both, 2)
        try:
            for index, op in enumerate(operations):
                expected, told = reference.apply(op), subject.apply(op)
                assert told == expected, f'operation {index} {op}: one connection is told {expected!r}, two {told!r}'
            for which in (0, 1):
                assert subject.read_through(which) == reference.read_through(0), (
                    f'after {operations}: connection {which} does not read what was written')
        finally:
            reference.close()
            subject.close()
