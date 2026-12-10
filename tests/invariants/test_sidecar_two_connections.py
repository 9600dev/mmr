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
