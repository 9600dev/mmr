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

import contextlib
import datetime as dt
import os
import queue
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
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


# A question, a write through the OTHER connection, the question again: the
# generated sequences hold these three steps in about one run in thirty, and a
# read answered from what the connection remembers passed the rest. (More at
# the end of this file: "a question asked again".)
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('read', 0, 'open-1'),
          ('finish', 1, 'open-1', 'UNKNOWN'), ('read', 0, 'open-1')])
@example([('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('reservations', 0, 'U222'),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('reservations', 0, 'U222')])
@example([('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('highest-order-id', 0, 7),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('highest-order-id', 0, 7)])
# The same three steps when what the connection was told FIRST is an intent
# that had ENDED: handed back and then taken up through the other connection,
# its fate unknown and then resolved through it. (More at the end of this
# file: "asked again about an intent that had ended".)
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'),
          ('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('read', 0, 'close-1')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
          ('reserve', 0, 'open-1', (7, 1900), (4391, 'BUY', 100.5, False)), ('finish', 0, 'open-1', 'UNKNOWN'),
          ('read', 0, 'open-1'), ('finish', 1, 'open-1', 'SUBMITTED'), ('read', 0, 'open-1')])
# The three steps where the third is not a question but the DECISION, in both
# directions. An exit read as handed back is taken up through the other
# connection, and the one that had read it asks for it; an open read as in
# flight is handed back through the other, and the one that had read it asks
# for its retry; and with no read at all, the connection that handed the exit
# back itself asks for it after the other took it up. Then the executor's
# decision, an intent for a holding, after a read of what the holding has
# outstanding: the exit it read is recorded filled through the other
# connection; it read none, and the other makes one. (More at the end of this
# file: "a decision made on what the connection was told".)
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'),
          ('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('read', 1, 'open-1'),
          ('finish', 0, 'open-1', 'RETRYABLE'), ('claim', 1, 'open-1', 'buy-100-amd', 'DU111')])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'),
          ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('intents', 0, ('orb_amd', 4391), 'CLOSE', True),
          ('update', 1, 0, 'FILLED'), ('create', 0, ('orb_amd', 4391), 'CLOSE')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('update', 0, 0, 'FILLED'),
          ('intents', 1, ('orb_amd', 4391), 'CLOSE', True), ('create', 0, ('orb_amd', 4391), 'CLOSE'),
          ('create', 1, ('orb_amd', 4391), 'CLOSE')])
# And a write that is itself a read, a change and a write - a broker order id
# reserved for an intent, or discarded - made by a connection that had read
# the intent before the other reserved an id for it.
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('read', 0, 'close-1'),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)),
          ('reserve', 0, 'close-1', (8, 1902), (4036812, 'SELL', 60.5, True)), ('read', 1, 'close-1')])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('read', 1, 'close-1'),
          ('reserve', 0, 'close-1', (8, 1902), (4036812, 'SELL', 60.5, True)), ('discard', 1, 'close-1', (7, 1901)),
          ('read', 0, 'close-1')])
# The decision again, after a read that told the connection there was NO such
# intent - which `get` tells it too. The other connection claims the intent,
# and the one that had read "none" asks for it: the other still has it; it
# has handed it back by then; it claimed the id for another order. Then a
# broker order id asked for by the one that had read "none"; and a
# connection that read "none" for one intent while it held another, and
# claims that one first. (More at the end of this file: "a decision made by
# a connection that knew there was nothing".)
@example([('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('finish', 1, 'close-1', 'RETRYABLE'), ('claim', 0, 'close-1', 'sell-40-bhp', 'U222'),
          ('claim', 1, 'close-1', 'sell-40-bhp', 'U222')])
@example([('read', 0, 'close-1'), ('claim', 1, 'close-1', 'buy-100-amd', 'DU111'),
          ('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('read', 0, 'close-1')])
@example([('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('read', 1, 'close-1')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('read', 1, 'stop-1'),
          ('claim', 0, 'stop-1', 'sell-40-bhp', 'U222'), ('claim', 1, 'stop-1', 'sell-40-bhp', 'U222'),
          ('read', 0, 'stop-1')])
# And the third decision the server journal makes - is this broker order id
# reserved for the intent already, and as what - after a LIST of reservations
# told the connection: the id it was shown has been discarded through the
# other connection since, and it reserves that id for another quantity; the
# id it was not shown has been reserved through the other since, and it
# reserves it again.
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('reservations', 1, 'U222'),
          ('discard', 0, 'close-1', (7, 1901)),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 60.5, True)), ('reservations', 0, 'U222')])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('reservations', 1, 'U222'),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('reservations', 0, 'U222')])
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


# ── a question asked again after another connection has written ──────────────
#
# Above, a READ of the server journal comes once, after the writes (the named
# tests, `everything()`), and the three steps - A is told, B writes, A asks
# again - are in about one run of the first property in thirty. So a read
# answered from what the connection remembers passed this file six runs in
# six: `get`, `reservations` and `max_order_id`, each kept per connection and
# dropped by that connection's own writes. Across two connections A then went
# on reading CLAIMED for an intent B had finished, no reserved order where B
# had reserved one, and 0 as the highest broker order id where B had reserved
# one - the floor that keeps a recreated gateway from being given an id a
# second time. The same memory on `IntentStore.all` passed two runs in six.
#
# Here every question the server journal answers is put through the three
# steps against every write it has, and the executor's two reads of its
# intents (`get`, `all`) against `update`, `create` and the two
# `retain_exit_*` writes. Each answer a write changes has a journal of its
# own, so that between its two askings the first connection is asked NOTHING
# else: a memory of the last answer only is as wrong as a memory of all of
# them. Before the first asking it has been told everything once, and it made
# the writes the journal starts from itself, so what it remembers of other
# answers and of its own writes is on trial with what it remembers of this
# one. Asserted: what the first connection is told the second time is what
# the others read - the one that wrote, and one opened only then - and that
# is not what it was told the first time (a step that changes nothing shows
# nothing).
#
# Not questions in this sense: `IntentStore.cached` and `has_pending_open`,
# which answer from the connection's last durable observations BY DESIGN (they
# are for the event loop, where the journal may not be read).

@contextlib.contextmanager
def _a_journal_of_its_own():
    """`connect(kind)` opens one more connection to a journal nothing else has."""
    with tempfile.TemporaryDirectory() as directory:
        opened = []

        def connect(kind):
            opened.append(kind(os.path.join(directory, 'mmr.duckdb')))
            return opened[-1]

        try:
            yield connect
        finally:
            for store in opened:
                store.journal.close()


def _answers_it_changes(kind, prepare, questions_about, change) -> list:
    """The questions a write changes the answer to: asked of the file before
    it, and after it by a connection opened only then. `prepare(connection)`
    writes the starting state and returns what the questions are about;
    `questions_about(that)` is {(question, about): how it is asked of a
    connection}; `change(connection, that)` is the write."""
    with _a_journal_of_its_own() as connect:
        about = prepare(connect(kind))
        questions, earlier = questions_about(about), connect(kind)
        before = {key: ask(earlier) for key, ask in questions.items()}
        change(connect(kind), about)
        later = connect(kind)
        return [key for key, ask in questions.items() if ask(later) != before[key]]


def _asked_again(kind, prepare, questions_about, change, described: str) -> None:
    changed = _answers_it_changes(kind, prepare, questions_about, change)
    assert changed, f'{described}, and every answer is what it was: these steps would show nothing'
    for question, what in changed:
        with _a_journal_of_its_own() as connect:
            asking, other = connect(kind), connect(kind)
            about = prepare(asking)
            questions = questions_about(about)
            for ask in questions.values():
                ask(asking)                                   # it has been told everything once,
            told_first = questions[question, what](asking)    # and this last
            change(other, about)
            told_again = questions[question, what](asking)
            on_file = questions[question, what](connect(kind))
            assert questions[question, what](other) == on_file, 'the connection that wrote does not read what it wrote'
            assert on_file != told_first, f'{described} did not change {question}({what!r}) on this journal'
            assert told_again == on_file, (
                f'{question}({what!r}), asked again after {described}: the connection that had asked before '
                f'is told {told_again!r}, and the journal holds {on_file!r}')


def _server_questions(_=None) -> dict:
    def listed(rows):
        return sorted(rows, key=lambda row: (row['intent_id'], row['client_id'], row['order_id']))

    asked = {('get_many', tuple(INTENTS)): lambda journal: journal.get_many(INTENTS),
             ('list_reservations', None): lambda journal: listed(journal.list_reservations(None, include_settled=True)),
             ('settlements', None): lambda journal: journal.settlements()}
    for intent_id in INTENTS:
        asked['get', intent_id] = lambda journal, intent_id=intent_id: journal.get(intent_id)
        asked['get_many', intent_id] = lambda journal, intent_id=intent_id: journal.get_many([intent_id])
    for account in ACCOUNTS:
        asked['reservations', account] = lambda journal, account=account: listed(journal.reservations(account))
        asked['list_reservations', account] = lambda journal, account=account: listed(
            journal.list_reservations(account, include_settled=True))
        asked['settlements', account] = lambda journal, account=account: journal.settlements(account)
    for client_id in (7, 8):
        asked['max_order_id', client_id] = lambda journal, client_id=client_id: journal.max_order_id(client_id)
    return asked


def _an_open_claimed_and_an_exit_with_an_order_out(journal: ServerOrderJournal) -> None:
    """Something of everything, and nothing of some: an intent with no order
    yet (and its account without a reservation), one that was never claimed,
    a client without an order id, a reservation settled and one that is not."""
    assert journal.claim('open-1', 'buy-100-amd', 'DU111') is True
    assert journal.claim('close-1', 'sell-40-bhp', 'U222') is True
    journal.reserve_order('close-1', 1900, 7, conid=4036812, action='SELL', quantity=60.5, is_exit=True)
    journal.record_settlement('close-1', 7, 1900, account='U222', reason='cancelled before it was sent',
                              actor='reconcile')
    journal.reserve_order('close-1', 1901, 7, conid=4036812, action='SELL', quantity=40.0, is_exit=True)


# What the other connection does in between: every write the server journal has.
_ANOTHER_CONNECTION = {
    'claimed an intent': lambda journal, _: journal.claim('stop-1', 'sell-40-bhp', 'U222'),
    'reserved the first broker order id of an intent': lambda journal, _: journal.reserve_order(
        'open-1', 1903, 8, conid=4391, action='BUY', quantity=100.5, is_exit=False),
    'reserved one more broker order id': lambda journal, _: journal.reserve_order(
        'close-1', 1902, 7, conid=4036812, action='SELL', quantity=20.25, is_exit=True),
    'finished an intent': lambda journal, _: journal.finish('close-1', 'UNKNOWN', error='UNKNOWN: reply lost'),
    'discarded a broker order id': lambda journal, _: journal.discard_order('close-1', 1901, 7),
    'settled a reservation': lambda journal, _: journal.settle_reservations([('close-1', 7, 1901)]),
    'recorded why a reservation was settled': lambda journal, _: journal.record_settlement(
        'close-1', 7, 1901, account='U222', reason='never reached the broker', actor='operator'),
}


@pytest.mark.parametrize('write', sorted(_ANOTHER_CONNECTION))
def test_the_server_journal_asked_again_after_another_connection_wrote_answers_from_the_file(write):
    """An answer from memory is, here: an intent read as in flight after it
    was finished or handed back; an exit sized without the order another
    connection has out, or deferred behind one that is gone; new broker order
    ids floored below an id that is already reserved."""
    _asked_again(ServerOrderJournal, _an_open_claimed_and_an_exit_with_an_order_out, _server_questions,
                 _ANOTHER_CONNECTION[write], f'another connection {write}')


def _an_exit_and_an_open_outstanding(store: IntentStore) -> dict:
    return {'the exit': store.create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'})['intent_id'],
            'the open': store.create('orb_bhp', 4036812, 'OPEN', {'reason': 'signal'})['intent_id']}


def _intent_questions(intents: dict) -> dict:
    asked = {('all', None): lambda store: store.all()}
    for name, intent_id in intents.items():
        asked['get', name] = lambda store, intent_id=intent_id: store.get(intent_id)
    for strategy, conid in OWNERS:
        for kind in KINDS:
            asked['all', (strategy, conid, kind, 'active')] = lambda store, owner=(strategy, conid, kind): store.all(
                strategy=owner[0], conid=owner[1], kind=owner[2], active=True)
    return asked


_ANOTHER_EXECUTOR = {
    'recorded the exit working, with its broker order ids': lambda store, intents: store.update(
        {'intent_id': intents['the exit']}, status='WORKING', order_ids=[1901, 1902]),
    'added a field to the exit, and no status': lambda store, intents: store.update(
        {'intent_id': intents['the exit']}, proposal_id=77),
    'finished the exit': lambda store, intents: store.update(
        {'intent_id': intents['the exit']}, status='FILLED', cumulative_filled=40.5),
    'created an intent of another kind for the holding': lambda store, intents: store.create(
        'orb_amd', 4391, 'PROTECTIVE', {'reason': 'stop'}),
    'retained exit authority': lambda store, intents: store.retain_exit_scope(
        {'intent_id': intents['the exit']}, _SCOPES[1]),
    'retained a newer exit request': lambda store, intents: store.retain_exit_successor(
        {'intent_id': intents['the exit']}, _REQUESTS[1]),
}


@pytest.mark.parametrize('write', sorted(_ANOTHER_EXECUTOR))
def test_the_executors_intents_asked_for_again_after_another_connection_wrote_are_read_from_the_file(write):
    """An answer from memory is, here: an exit that has filled handed out as
    outstanding (the next one is never sent), or one that is working read as
    not yet sent (it is sent again)."""
    _asked_again(IntentStore, _an_exit_and_an_open_outstanding, _intent_questions, _ANOTHER_EXECUTOR[write],
                 f'another connection {write}')


@pytest.mark.parametrize('kind, prepare, questions_about, writes, every', [
    (ServerOrderJournal, _an_open_claimed_and_an_exit_with_an_order_out, _server_questions, _ANOTHER_CONNECTION,
     {'get', 'get_many', 'reservations', 'list_reservations', 'max_order_id', 'settlements'}),
    (IntentStore, _an_exit_and_an_open_outstanding, _intent_questions, _ANOTHER_EXECUTOR, {'get', 'all'}),
], ids=['the server journal', "the executor's intents"])
def test_between_them_the_writes_above_change_the_answer_to_every_kind_of_question(
        kind, prepare, questions_about, writes, every):
    """What the two tests above rest on: no read is left out of them because
    no write there happens to change what it answers."""
    changed = set()
    for change in writes.values():
        changed.update(question for question, _ in _answers_it_changes(kind, prepare, questions_about, change))
    assert changed == every


# The same with the writer where it is in production: in another process. Two
# connections of ONE process can share what they remember, and a memory kept
# per process and dropped by every write made in that process answers all of
# the above correctly - between the two services it is never dropped at all.
# (Every question at once here: one process for the writes, not one for each.)

_WRITE_AND_LEAVE = r"""
import sys
sys.path.insert(0, sys.argv[1])
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore
journal, intents = ServerOrderJournal(sys.argv[2]), IntentStore(sys.argv[2])
journal.finish('close-1', 'UNKNOWN', error='UNKNOWN: reply lost')
journal.reserve_order('open-1', 1903, 8, conid=4391, action='BUY', quantity=100.5, is_exit=False)
assert journal.claim('stop-1', 'sell-40-bhp', 'U222') is True
intents.update({'intent_id': sys.argv[3]}, status='FILLED', cumulative_filled=40.5)
"""


def test_both_stores_asked_again_after_another_process_wrote_answer_from_the_file(shared, tmp_path):
    """What a service was told before the other service wrote is not what it
    is told afterwards: an intent the other finished, an order id it reserved,
    an exit it filled are read as they are on file."""
    journal, executor = shared(ServerOrderJournal), shared(IntentStore)
    _an_open_claimed_and_an_exit_with_an_order_out(journal)
    intents = _an_exit_and_an_open_outstanding(executor)

    def everything(server, store) -> dict:
        return {**{('server journal', *key): ask(server) for key, ask in _server_questions().items()},
                **{('intent store', *key): ask(store) for key, ask in _intent_questions(intents).items()}}

    told_first = everything(journal, executor)
    root = str(Path(trader.__file__).resolve().parents[1])
    writer = subprocess.run(
        [sys.executable, '-c', _WRITE_AND_LEAVE, root, str(tmp_path / 'mmr.duckdb'), intents['the exit']],
        capture_output=True, text=True, timeout=45)
    assert writer.returncode == 0, f'the writing process failed: {writer.stderr[-2000:]}'
    told_again = everything(journal, executor)
    on_file = everything(shared(ServerOrderJournal), shared(IntentStore))

    assert {key[:2] for key in on_file if on_file[key] != told_first[key]} >= {
        ('server journal', 'get'), ('server journal', 'get_many'), ('server journal', 'reservations'),
        ('server journal', 'list_reservations'), ('server journal', 'max_order_id'),
        ('intent store', 'get'), ('intent store', 'all')}, 'the other process was to change these answers'
    for (store, question, what), answer in on_file.items():
        assert told_again[store, question, what] == answer, (
            f'{store}: {question}({what!r}), asked again after another PROCESS wrote: the connection that had '
            f'asked before is told {told_again[store, question, what]!r}, and the journal holds {answer!r}')


# And from ALL states of the server journal: any sequence first, then a
# question about one intent through one connection, one to three writes to
# that intent through the other, and the question again. Where the writes
# drawn leave the answer as it was (about two cases in five), one more is
# made that cannot: a broker order id no other operation reserves.

_ACCOUNT_OF = dict(zip(INTENTS, ['DU111', 'U222', 'U222']))


@st.composite
def asked_again(draw):
    """(the operations, where the question is first asked, a write that changes every answer)."""
    asker, intent_id, client_id = draw(side), draw(st.sampled_from(INTENTS)), draw(st.sampled_from([7, 8]))
    its_order = st.tuples(st.just(client_id), st.integers(min_value=1900, max_value=1903))
    question = draw(st.sampled_from([('read', asker, intent_id), ('reservations', asker, _ACCOUNT_OF[intent_id]),
                                     ('highest-order-id', asker, client_id)]))
    before = draw(st.lists(operation, max_size=8))
    written = draw(st.lists(st.one_of(
        st.tuples(st.just('reserve'), st.just(1 - asker), st.just(intent_id), its_order, leg),
        st.tuples(st.just('finish'), st.just(1 - asker), st.just(intent_id), st.sampled_from(STATUSES)),
        st.tuples(st.just('discard'), st.just(1 - asker), st.just(intent_id), its_order)), min_size=1, max_size=3))
    claimed = ('claim', asker, intent_id, FINGERPRINTS[INTENTS.index(intent_id) % 2], _ACCOUNT_OF[intent_id])
    one_more = ('reserve', 1 - asker, intent_id, (client_id, 1904), (4036812, 'SELL', 20.25, True))
    return [claimed, *before, question, *written, question], 1 + len(before), one_more


def _told(operations, connections: int) -> list:
    with tempfile.TemporaryDirectory() as directory:
        journal = Sidecar(directory, connections)
        try:
            return [journal.apply(op) for op in operations]
        finally:
            journal.close()


@settings(max_examples=100, deadline=None, suppress_health_check=list(HealthCheck))
@given(asked_again())
def test_a_question_asked_again_after_the_other_connection_changed_the_answer_is_answered_as_one_would(case):
    """For ALL states of the server journal, ALL of its questions about an
    intent - the claim, the reservations of its account, the highest order id
    of a client - and ALL writes to that intent through the other connection
    that change the answer: asked again, a connection is told what a single
    connection is told, like every other answer on the way there."""
    operations, first_asked, one_more = case
    one = _told(operations, 1)
    if one[-1] == one[first_asked]:
        operations = [*operations[:-1], one_more, operations[-1]]
        one = _told(operations, 1)
    assert one[-1] != one[first_asked], f'nothing changed between the two askings of {operations}'

    two = _told(operations, 2)
    for index, op in enumerate(operations):
        assert two[index] == one[index], (
            f'operation {index} {op} of {operations}: one connection is told {one[index]!r}, two {two[index]!r}')


# ── asked again about an intent that had ENDED when it was first asked about ─
#
# Everything under "a question asked again" starts from one state: an open
# CLAIMED, an exit SUBMITTING with an order out, a third intent never claimed.
# What a connection is told FIRST about an intent is then "absent" or "in
# flight", and no intent has a stored outcome - nothing above stores one. So a
# journal that remembers an intent once it has read it ENDED ("an intent that
# has ended does not change") passed this file one run in two - the generated
# sequences reach it by chance - and one that remembers an intent once it has
# read it with a stored outcome passed every run.
#
# An intent that has ended does change. One handed back for a retry is taken
# up again. One whose order's fate was unknown is resolved. A broker order id
# is reserved for it, or discarded. Read from memory, an intent is handed
# back, or unknown, to a connection after another has taken it up or resolved
# it; and it is without the broker order id another connection has reserved
# for it since - which is how "this intent reserved no broker order, so
# nothing was sent" comes to be said of an order that is out.
#
# Here the three steps start where an intent has ended: a named state, and
# the claim itself asked again; then every way an order intent ends against
# every write that changes what is read of it.

# How trader_service ends an order intent, and the outcome it stores with it.
_ENDINGS = ['SUBMITTED', 'PARTIAL', 'REJECTED', 'RETRYABLE', 'UNKNOWN']
_OUTCOMES = [None,
             {'opening': {'status': 'UNKNOWN', 'order_ids': [1900]}},
             {'opening': {'status': 'SUBMITTED', 'order_ids': [1900]}},
             {'reduction': {'status': 'SUBMITTED', 'order_ids': [1901]}, 'opening': {'status': 'REJECTED'}}]


def _an_exit_handed_back_and_an_open_whose_fate_is_unknown(journal: ServerOrderJournal) -> None:
    """Two intents that have ended: an exit refused for now and handed back
    for a retry, no order sent; an open whose reply was lost, its order out
    and what is known of it stored. (The third was never claimed.)"""
    assert journal.claim('close-1', 'sell-40-bhp', 'U222') is True
    journal.finish('close-1', 'RETRYABLE', error='RETRYABLE: DEFERRED behind a working stop')
    assert journal.claim('open-1', 'buy-100-amd', 'DU111') is True
    journal.reserve_order('open-1', 1900, 7, conid=4391, action='BUY', quantity=100.5, is_exit=False)
    journal.finish('open-1', 'UNKNOWN', error='UNKNOWN: reply lost', outcome=_OUTCOMES[1])


def _every_read_of_the_server_journal(_=None) -> dict:
    """`_server_questions`, and the one way of asking for reservations it
    leaves out: those of every account that are not settled."""
    asked = _server_questions()
    asked['list_reservations', 'every account, not settled'] = lambda journal: sorted(
        journal.list_reservations(None), key=lambda row: (row['intent_id'], row['client_id'], row['order_id']))
    return asked


_AFTER_IT_HAD_ENDED = {
    'took up the exit that was handed back': lambda journal, _: journal.claim('close-1', 'sell-40-bhp', 'U222'),
    'resolved the open whose fate was unknown': lambda journal, _: journal.finish(
        'open-1', 'SUBMITTED', outcome=_OUTCOMES[2]),
    'reserved one more broker order id for the open that had ended': lambda journal, _: journal.reserve_order(
        'open-1', 1902, 8, conid=4391, action='BUY', quantity=40.0, is_exit=False),
    'discarded the broker order id of the open that had ended': lambda journal, _: journal.discard_order(
        'open-1', 1900, 7),
}


@pytest.mark.parametrize('write', sorted(_AFTER_IT_HAD_ENDED))
def test_an_intent_that_had_ended_asked_about_again_after_another_connection_wrote_is_read_from_the_file(write):
    """An answer from memory is, here: an exit read as handed back after
    another connection has taken it up; an open read as unknown after it was
    resolved; an intent read without the broker order id reserved for it
    since, or with one that was discarded."""
    _asked_again(ServerOrderJournal, _an_exit_handed_back_and_an_open_whose_fate_is_unknown,
                 _every_read_of_the_server_journal, _AFTER_IT_HAD_ENDED[write], f'another connection {write}')


def test_between_them_the_writes_above_change_what_is_read_of_each_intent_that_had_ended():
    """What the test above rests on: `get` of the exit that was handed back,
    and of the open whose fate was unknown, is among the answers they change."""
    changed = set()
    for change in _AFTER_IT_HAD_ENDED.values():
        changed.update(_answers_it_changes(ServerOrderJournal, _an_exit_handed_back_and_an_open_whose_fate_is_unknown,
                                           _every_read_of_the_server_journal, change))
    assert {('get', 'close-1'), ('get', 'open-1'), ('list_reservations', 'every account, not settled')} <= changed


def test_an_intent_refused_because_it_had_ended_can_be_taken_up_once_another_connection_has_handed_it_back(shared):
    """The claim itself, asked again. One connection is refused an intent
    that ended with its order's fate unknown; another finds that the order
    never reached the broker, discards its id and hands the intent back.
    Refused a second time from what the first connection remembers, the
    retry is never sent. (Above, under "what one connection remembers is not
    an answer", the first refusal is of an intent in flight.)"""
    journals = [shared(ServerOrderJournal), shared(ServerOrderJournal)]
    _an_exit_handed_back_and_an_open_whose_fate_is_unknown(journals[0])
    assert journals[0].claim('open-1', 'buy-100-amd', 'DU111') is False

    journals[1].discard_order('open-1', 1900, 7)
    journals[1].finish('open-1', 'RETRYABLE', error='RETRYABLE: the order never reached the broker')

    assert journals[0].claim('open-1', 'buy-100-amd', 'DU111') is True, 'an intent handed back was refused its retry'
    assert journals[1].claim('open-1', 'buy-100-amd', 'DU111') is False
    for journal in journals:
        row = journal.get('open-1')
        assert (row['status'], row['orders']) == ('CLAIMED', [])


_SETTLED, _NOT_SETTLED = 'its reservations settled', 'its reservations not settled'


@st.composite
def an_intent_that_had_ended_and_a_write_to_it(draw):
    """(the intent; how it ended: status, its broker order ids, whether the
    broker has since accounted for them, its stored outcome; a write to it
    that changes what is read of it)."""
    intent_id = draw(st.sampled_from(INTENTS))
    status, outcome = draw(st.sampled_from(_ENDINGS)), draw(st.sampled_from(_OUTCOMES))
    orders = draw(st.lists(order_identity, max_size=2, unique=True))
    settled = draw(st.sampled_from([_SETTLED, _NOT_SETTLED])) if orders else _NOT_SETTLED
    writes = [st.tuples(st.just('ended again'), st.sampled_from(_ENDINGS), st.sampled_from(_OUTCOMES)),
              st.tuples(st.just('one more broker order id'), st.sampled_from([7, 8]),
                        st.integers(min_value=1904, max_value=1907))]
    if orders:
        writes.append(st.tuples(st.just('a broker order id discarded'), st.sampled_from(orders)))
    if orders and settled == _NOT_SETTLED:
        writes.append(st.tuples(st.sampled_from(['a reservation settled', 'a reservation settled by an operator']),
                                st.sampled_from(orders)))
    if status == 'RETRYABLE' and not orders:
        writes.append(st.just(('taken up again',)))
    return intent_id, (status, orders, settled, outcome), draw(st.one_of(writes))


# Each way of ending, by name: the two of the state above; an order that went
# out, working and then accounted for; one whose reduction went out and whose
# opening was refused; a refusal.
@example(('close-1', ('RETRYABLE', [], _NOT_SETTLED, None), ('taken up again',)))
@example(('close-1', ('RETRYABLE', [], _NOT_SETTLED, None), ('one more broker order id', 7, 1904)))
@example(('open-1', ('UNKNOWN', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[1]), ('ended again', 'SUBMITTED', _OUTCOMES[2])))
@example(('open-1', ('UNKNOWN', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[1]), ('a broker order id discarded', (7, 1900))))
@example(('open-1', ('UNKNOWN', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[1]),
          ('a reservation settled by an operator', (7, 1900))))
@example(('open-1', ('SUBMITTED', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[2]), ('a reservation settled', (7, 1900))))
@example(('open-1', ('SUBMITTED', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[2]), ('ended again', 'UNKNOWN', _OUTCOMES[1])))
@example(('open-1', ('SUBMITTED', [(7, 1900)], _SETTLED, _OUTCOMES[2]), ('one more broker order id', 8, 1905)))
@example(('open-1', ('SUBMITTED', [(7, 1900), (8, 1901)], _SETTLED, None), ('a broker order id discarded', (8, 1901))))
@example(('stop-1', ('PARTIAL', [(8, 1901)], _NOT_SETTLED, _OUTCOMES[3]), ('ended again', 'PARTIAL', None)))
@example(('stop-1', ('PARTIAL', [(8, 1901)], _SETTLED, _OUTCOMES[3]), ('one more broker order id', 8, 1906)))
@example(('stop-1', ('REJECTED', [], _NOT_SETTLED, None), ('ended again', 'RETRYABLE', None)))
@example(('stop-1', ('REJECTED', [], _NOT_SETTLED, None), ('one more broker order id', 7, 1907)))
@settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_intent_that_had_ended_and_a_write_to_it())
def test_any_intent_that_had_ended_asked_about_again_after_any_write_to_it_is_read_from_the_file(case):
    """For ALL the ways an order intent ends - submitted, half submitted,
    refused, handed back, unknown; with broker order ids or without, and
    those accounted for by the broker since or not; with a stored outcome or
    without - and ALL writes to it through another connection that change
    what is read of it (it is ended again, otherwise; one more broker order
    id is reserved for it; one is discarded; a reservation of it is settled,
    by evidence or by an operator; handed back, it is taken up): every
    question the server journal answers, asked again by the connection that
    had ended the intent and had asked before, is answered as the journal
    holds it."""
    intent_id, (status, orders, settled, outcome), write = case
    account, fingerprint = _ACCOUNT_OF[intent_id], FINGERPRINTS[INTENTS.index(intent_id) % 2]

    def ended(journal):
        assert journal.claim(intent_id, fingerprint, account) is True
        for client_id, order_id in orders:
            journal.reserve_order(intent_id, order_id, client_id, conid=4036812, action='SELL', quantity=60.5,
                                  is_exit=True)
        journal.finish(intent_id, status, error='' if status == 'SUBMITTED' else f'{status}: why', outcome=outcome)
        if settled == _SETTLED:
            journal.settle_reservations([(intent_id, client_id, order_id) for client_id, order_id in orders])

    def change(journal, _):
        if write[0] == 'taken up again':
            assert journal.claim(intent_id, fingerprint, account) is True
        elif write[0] == 'ended again':
            journal.finish(intent_id, write[1], error=f'{write[1]}: on a second look', outcome=write[2])
        elif write[0] == 'one more broker order id':
            journal.reserve_order(intent_id, write[2], write[1], conid=4036812, action='SELL', quantity=20.25,
                                  is_exit=True)
        elif write[0] == 'a broker order id discarded':
            journal.discard_order(intent_id, write[1][1], write[1][0])
        elif write[0] == 'a reservation settled':
            journal.settle_reservations([(intent_id, *write[1])])
        else:
            journal.record_settlement(intent_id, *write[1], account=account, reason='never reached the broker',
                                      actor='operator')

    _asked_again(ServerOrderJournal, ended, _every_read_of_the_server_journal, change,
                 f'another connection wrote {write} to {intent_id}, which had ended {status} with the broker order '
                 f'ids {orders} ({settled}) and the outcome {outcome}')


# ── the executor's intents, asked for again when they had ended ──────────────
#
# The same for `IntentStore`. A memory of the intents it has read in a final
# status passed this file four runs in six: a field is added to an intent
# that has filled, or it is recorded resolved, and the connection that
# remembers reads neither. The four statuses an executor intent ends in are
# written out here, not taken from the store.
#
# Asked besides the questions further up: the whole history of a holding and
# kind, ended intents included, because a list of nothing but ended intents
# is the answer a memory of ended intents would keep; and the question the
# cooldown asks of that history - has this holding had an open sent in the
# last five minutes - which is the third read the store has, and was asked
# across two connections by nothing: answered from what the connection
# remembers of its intents, it passed this file and the executor's own tests.

_AN_EXECUTOR_INTENT_ENDS = ['CANCELLED', 'FILLED', 'REJECTED', 'RESOLVED']


def _every_read_of_the_executors_intents(intents: dict) -> dict:
    asked = _intent_questions(intents)
    for strategy, conid in OWNERS:
        asked['submitted_recently', (strategy, conid)] = lambda store, owner=(strategy, conid): (
            store.submitted_recently(owner[0], owner[1], 300.0))
        for kind in KINDS:
            asked['all', (strategy, conid, kind, 'ended or not')] = lambda store, owner=(strategy, conid, kind): (
                store.all(strategy=owner[0], conid=owner[1], kind=owner[2]))
    return asked


def _an_exit_that_has_ended(status: str):
    def prepare(store: IntentStore) -> dict:
        intents = _an_exit_and_an_open_outstanding(store)
        store.update({'intent_id': intents['the exit']}, status=status, cumulative_filled=40.5)
        return intents
    return prepare


@pytest.mark.parametrize('ended', _AN_EXECUTOR_INTENT_ENDS)
@pytest.mark.parametrize('write', ['added a field to it, and no status', 'recorded it in another final status'])
def test_an_executor_intent_that_had_ended_asked_for_again_after_another_connection_wrote_is_read_from_the_file(
        write, ended):
    """An answer from memory is, here: an exit that has ended read without
    what another connection has recorded about it since - the proposal it
    belongs to, that an operator resolved it."""
    def change(store, intents):
        if write == 'added a field to it, and no status':
            store.update({'intent_id': intents['the exit']}, proposal_id=78)
        else:
            store.update({'intent_id': intents['the exit']}, status='CANCELLED' if ended == 'RESOLVED' else 'RESOLVED',
                         resolution='operator')

    _asked_again(IntentStore, _an_exit_that_has_ended(ended), _every_read_of_the_executors_intents, change,
                 f'another connection {write} (an exit that had ended {ended})')


def test_the_writes_above_change_what_is_read_of_an_executor_intent_that_had_ended_and_of_its_history():
    changed = _answers_it_changes(
        IntentStore, _an_exit_that_has_ended('FILLED'), _every_read_of_the_executors_intents,
        lambda store, intents: store.update({'intent_id': intents['the exit']}, proposal_id=78))
    assert {('get', 'the exit'), ('all', None), ('all', ('orb_amd', 4391, 'CLOSE', 'ended or not'))} <= set(changed)


# What an executor intent may carry when it has ended, and what is added to
# one afterwards (a proposal number it did not have; what an operator did).
_RECORDED_WITH_AN_ENDING = _FIELDS + [('never_submitted', True)]
_ADDED_AFTERWARDS = [('proposal_id', 79), ('operator_resolved', True), ('reconciled_at', '2026-12-08T16:10:00+00:00')]


@st.composite
def an_executor_intent_that_had_ended_and_a_write_to_it(draw):
    """(its holding and kind; the final status it ended in and the fields
    recorded with it; a write to it that changes what is read of it)."""
    status = draw(st.sampled_from(_AN_EXECUTOR_INTENT_ENDS))
    fields = draw(st.lists(st.sampled_from(_RECORDED_WITH_AN_ENDING), max_size=3, unique_by=lambda field: field[0]))
    another = st.sampled_from([final for final in _AN_EXECUTOR_INTENT_ENDS if final != status])
    write = draw(st.one_of(
        st.tuples(st.just('a field and no status'), st.sampled_from(_ADDED_AFTERWARDS)),
        st.tuples(st.just('another final status'), another),
        st.tuples(st.just('another final status and a field'), another, st.sampled_from(_ADDED_AFTERWARDS))))
    return draw(st.sampled_from(OWNERS)), draw(st.sampled_from(KINDS)), (status, fields), write


@example((('orb_amd', 4391), 'CLOSE', ('FILLED', [('cumulative_filled', 40.5)]),
          ('a field and no status', ('proposal_id', 79))))
@example((('orb_bhp', 4036812), 'OPEN', ('RESOLVED', [('never_submitted', True)]),
          ('a field and no status', ('operator_resolved', True))))
@example((('orb_amd', 4391), 'PROTECTIVE', ('CANCELLED', []), ('another final status', 'RESOLVED')))
@example((('orb_bhp', 4036812), 'OPEN', ('REJECTED', [('proposal_id', 77), ('order_ids', [1901])]),
          ('another final status and a field', 'RESOLVED', ('reconciled_at', '2026-12-08T16:10:00+00:00'))))
@settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_executor_intent_that_had_ended_and_a_write_to_it())
def test_any_executor_intent_that_had_ended_asked_for_again_after_any_write_to_it_is_read_from_the_file(case):
    """For ALL holdings and kinds, ALL four final statuses, whatever fields
    were recorded with the ending, and ALL writes to the intent through
    another connection that change what is read of it - a field and no
    status, another final status, both: every read the store has, asked
    again by the connection that had ended the intent and had asked before,
    is answered as the journal holds it."""
    (strategy, conid), kind, (status, fields), write = case

    def ended(store):
        intent = store.create(strategy, conid, kind, {'reason': 'signal'})
        store.update(intent, status=status, **dict(fields))
        return {'the one that ended': intent['intent_id']}

    def change(store, intents):
        handle = {'intent_id': intents['the one that ended']}
        if write[0] == 'a field and no status':
            store.update(handle, **dict([write[1]]))
        elif write[0] == 'another final status':
            store.update(handle, status=write[1])
        else:
            store.update(handle, status=write[1], **dict([write[2]]))

    _asked_again(IntentStore, ended, _every_read_of_the_executors_intents, change,
                 f'another connection wrote {write} to a {kind} intent of {strategy} that had ended {status} with '
                 f'{fields}')


# The other first answer no case above gives the executor's `get`: "no such
# intent". An exit placed while the journal could not be written is known
# only by the reference its broker order carries, and is put into the journal
# from that reference by whichever connection finds the order.

def _an_exit_ended_and_one_known_only_to_the_broker(store: IntentStore) -> dict:
    return dict(_an_exit_that_has_ended('FILLED')(store), **{'the exit known only to the broker': 'emergency-close-1'})


def test_an_executor_intent_that_was_not_there_asked_for_again_after_another_connection_recovered_it_is_read():
    """An answer from memory is, here: "no such intent" for an exit that is
    working at the broker, and that the journal holds."""
    def recover(store, intents):
        store.restore_exit(intents['the exit known only to the broker'], 'orb_bhp', 4036812,
                           {'reason': 'recovered from the broker order', 'order_ids': [1907], 'quantity': 60.5})

    assert ('get', 'the exit known only to the broker') in _answers_it_changes(
        IntentStore, _an_exit_ended_and_one_known_only_to_the_broker, _every_read_of_the_executors_intents, recover)
    _asked_again(IntentStore, _an_exit_ended_and_one_known_only_to_the_broker, _every_read_of_the_executors_intents,
                 recover, 'another connection recovered an exit from the reference its broker order carries')


# The cooldown's question, changed in each direction by a write through the
# other connection: an open that was not yet sent is recorded sent; and an
# open whose fate was unknown is recorded as proven never to have been sent,
# which holds no cooldown.

def _an_open_whose_fate_is_unknown_a_moment_after_it_was_sent(store: IntentStore) -> dict:
    intents = _an_exit_and_an_open_outstanding(store)
    store.update({'intent_id': intents['the open']}, status='UNKNOWN', submitted_at=time.time())
    return intents


_THE_COOLDOWN = {
    # the state, what another connection then records of the open, and the cooldown's answer before and after
    'an open not yet sent is recorded sent': (
        _an_exit_and_an_open_outstanding,
        lambda store, intents: store.update({'intent_id': intents['the open']}, status='WORKING',
                                            submitted_at=time.time(), order_ids=[1903]),
        (False, True)),
    'an open whose fate was unknown is recorded as never sent': (
        _an_open_whose_fate_is_unknown_a_moment_after_it_was_sent,
        lambda store, intents: store.update({'intent_id': intents['the open']}, status='RESOLVED',
                                            never_submitted=True, never_submitted_proof='no order at the broker'),
        (True, False)),
}


@pytest.mark.parametrize('case', sorted(_THE_COOLDOWN))
def test_the_cooldown_asked_about_again_after_another_connection_wrote_is_answered_from_the_file(case):
    """An answer from memory is, here: no cooldown for a holding whose open
    another connection has just recorded sent - it is opened a second time;
    or a cooldown still held for an open that was proven never to have been
    sent."""
    prepare, change, (before, after) = _THE_COOLDOWN[case]
    with _a_journal_of_its_own() as connect:
        store = connect(IntentStore)
        intents = prepare(store)
        asked_first = store.submitted_recently('orb_bhp', 4036812, 300.0)
        change(connect(IntentStore), intents)
        assert (asked_first, connect(IntentStore).submitted_recently('orb_bhp', 4036812, 300.0)) == (before, after), (
            f'{case}: the cooldown was to answer {before} and then {after}')

    _asked_again(IntentStore, prepare, _every_read_of_the_executors_intents, change, f'another connection: {case}')


# ── intents that had ended, and the writer in another process ────────────────
#
# As in the process test further up: a memory of ended intents kept per
# PROCESS, and dropped by every write made in that process, answers every
# test above about an intent that had ended - it passed them all. What the
# journal holds is here, for the three intents the other process writes to,
# what THAT process read back: a connection opened in this process afterwards
# would be answered from the same memory as the one on trial.

_WRITE_TO_WHAT_HAD_ENDED_AND_LEAVE = r"""
import sys
sys.path.insert(0, sys.argv[1])
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore
journal, intents = ServerOrderJournal(sys.argv[2]), IntentStore(sys.argv[2])
assert journal.claim('close-1', 'sell-40-bhp', 'U222') is True
journal.finish('open-1', 'SUBMITTED', outcome={'opening': {'status': 'SUBMITTED', 'order_ids': [1900]}})
intents.update({'intent_id': sys.argv[3]}, proposal_id=78)
print(journal.get('close-1')['status'], journal.get('open-1')['status'],
      journal.get('open-1')['outcome']['opening']['status'], intents.get(sys.argv[3])['payload']['proposal_id'])
"""


def test_intents_that_had_ended_asked_about_again_after_another_process_wrote_are_read_from_the_file(shared, tmp_path):
    """What a service was told of an intent that had ended - an exit handed
    back, an open whose fate was unknown, an exit that had filled - is not
    what it is told after the other service took the first up, resolved the
    second and added the proposal it belongs to to the third."""
    journal, executor = shared(ServerOrderJournal), shared(IntentStore)
    _an_exit_handed_back_and_an_open_whose_fate_is_unknown(journal)
    intents = _an_exit_that_has_ended('FILLED')(executor)

    def everything(server, store) -> dict:
        return {**{('server journal', *key): ask(server) for key, ask in _every_read_of_the_server_journal().items()},
                **{('intent store', *key): ask(store)
                   for key, ask in _every_read_of_the_executors_intents(intents).items()}}

    def of_the_three(told: dict) -> list:
        opened = told['server journal', 'get', 'open-1']
        return [told['server journal', 'get', 'close-1']['status'], opened['status'],
                (opened['outcome'] or {}).get('opening', {}).get('status'),
                told['intent store', 'get', 'the exit']['payload'].get('proposal_id')]

    told_first = everything(journal, executor)
    assert of_the_three(told_first) == ['RETRYABLE', 'UNKNOWN', 'UNKNOWN', None]
    root = str(Path(trader.__file__).resolve().parents[1])
    writer = subprocess.run(
        [sys.executable, '-c', _WRITE_TO_WHAT_HAD_ENDED_AND_LEAVE, root, str(tmp_path / 'mmr.duckdb'),
         intents['the exit']], capture_output=True, text=True, timeout=45)
    assert writer.returncode == 0, f'the writing process failed: {writer.stderr[-2000:]}'
    assert writer.stdout.split() == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', '78'], (
        'the writing process does not read what it wrote')

    told_again = everything(journal, executor)
    assert of_the_three(told_again) == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', 78], (
        f'asked again after another PROCESS took up the exit that was handed back, resolved the open whose fate '
        f'was unknown and added a proposal to the exit that had filled, the service that had asked before is told '
        f'{of_the_three(told_again)}; the process that wrote reads {writer.stdout.split()}')
    on_file = everything(shared(ServerOrderJournal), shared(IntentStore))
    for (store, question, what), answer in on_file.items():
        assert told_again[store, question, what] == answer, (
            f'{store}: {question}({what!r}), asked again after another PROCESS wrote to an intent that had ended: '
            f'the connection that had asked before is told {told_again[store, question, what]!r}, and one opened '
            f'afterwards {answer!r}')


# ── a connection opened on a journal that already holds what it is asked about ──
#
# Every connection that is asked AGAIN above was opened on an EMPTY journal
# and wrote the state it is asked about itself (`Sidecar`, `_asked_again`,
# both process tests). A service is in that position once in its life. At
# every later start it is opened on a journal that holds its history - what
# the process it replaces left there, and what the other service has written
# since - and what it found when it was OPENED is one more thing it can
# answer from in place of the file (`IntentStore` loads its bar progress
# there). A `ServerOrderJournal` that loaded, when it was opened, the intents
# that had ended, and answered `get` from that until it wrote to one itself,
# passed this file six runs in six and its package with it: opened on an exit
# that had been handed back and an open whose fate was unknown, it read
# RETRYABLE and UNKNOWN before and AFTER another connection had taken the
# first up and resolved the second. The same on `IntentStore.get` passed
# three runs in three, and the executor's own tests.
#
# Here the connection that is asked was opened AFTER the state was written,
# through another one that is gone by then, and it is put in both positions a
# start can leave it in. It is told everything once and asked again after
# another connection wrote - the three steps of the sections above. And it is
# asked NOTHING between being opened and the other's write, so that what it
# is told afterwards is its first answer: a journal that answers the first
# question about an intent from what it loaded and reads the file from the
# second on (a warm start) is right in the three steps, and wrong here - it
# passed them, and this file as it was. Both positions, from the states the
# sections above start from - intents that had ended, intents in flight - for
# both stores, against the writes listed there.
#
# (In both, the connection has done nothing since it was opened but answer.
# The position a service is in from its first order on - it has made a WRITE
# of its own since, to something else - is not one a start leaves it in, and
# is at the end of this file: "a connection that has worked since it was
# opened".)

_TOLD_EVERYTHING, _ASKED_NOTHING = 'it had been told everything once', 'it had been asked nothing'
_BEFORE_THE_WRITE = [_TOLD_EVERYTHING, _ASKED_NOTHING]


def _asked_by_a_connection_opened_on_it(kind, prepare, questions_about, change, described: str, before: str) -> None:
    """`_asked_again`, where the connection that is asked did not write the
    starting state: another one did, and this one was opened on the journal
    as that left it. Before the write it is told everything once and, last,
    the answer the write changes (`_TOLD_EVERYTHING`); or it is asked nothing
    at all, and what the journal held is asked of yet another connection
    (`_ASKED_NOTHING`)."""
    changed = _answers_it_changes(kind, prepare, questions_about, change)
    assert changed, f'{described}, and every answer is what it was: these steps would show nothing'
    for question, what in changed:
        with _a_journal_of_its_own() as connect:
            earlier_life = connect(kind)
            about = prepare(earlier_life)
            earlier_life.journal.close()                      # the process that wrote it is gone,
            asking, other = connect(kind), connect(kind)      # and these are opened on the journal as it left it
            questions = questions_about(about)
            if before == _TOLD_EVERYTHING:
                for ask in questions.values():
                    ask(asking)
                held_then = questions[question, what](asking)
            else:
                held_then = questions[question, what](connect(kind))
            change(other, about)
            told = questions[question, what](asking)
            on_file = questions[question, what](connect(kind))
            assert questions[question, what](other) == on_file, 'the connection that wrote does not read what it wrote'
            assert on_file != held_then, f'{described} did not change {question}({what!r}) on this journal'
            assert told == on_file, (
                f'{question}({what!r}), asked after {described}: the connection that was opened on a journal which '
                f'already held it ({before} since) is told {told!r}, and the journal holds {on_file!r}')


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('write', sorted(_AFTER_IT_HAD_ENDED))
def test_a_server_journal_opened_on_intents_that_had_ended_reads_them_from_the_file_after_another_connection_wrote(
        write, before):
    """An answer from what the connection found when it was opened is, here:
    after a restart, an exit read as handed back when another connection has
    taken it up, and an open read as unknown when it has been resolved - for
    as long as the service runs."""
    _asked_by_a_connection_opened_on_it(
        ServerOrderJournal, _an_exit_handed_back_and_an_open_whose_fate_is_unknown, _every_read_of_the_server_journal,
        _AFTER_IT_HAD_ENDED[write], f'another connection {write}', before)


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('write', sorted(_ANOTHER_CONNECTION))
def test_a_server_journal_opened_on_orders_in_flight_answers_from_the_file_after_another_connection_wrote(
        write, before):
    """The other half of what a start finds: an open claimed, an exit with
    its order out, a client's highest order id, an intent that is not there
    yet. Kept from then, an order whose sender is gone is read as in flight
    after another connection has finished it, and new broker order ids are
    floored below one that has been reserved since."""
    _asked_by_a_connection_opened_on_it(
        ServerOrderJournal, _an_open_claimed_and_an_exit_with_an_order_out, _every_read_of_the_server_journal,
        _ANOTHER_CONNECTION[write], f'another connection {write}', before)


def _written_to_an_exit_that_had_ended(write: str, ended: str):
    """The two writes of the test of an executor intent that had ended, further up."""
    def change(store, intents):
        if write == 'added a field to it, and no status':
            store.update({'intent_id': intents['the exit']}, proposal_id=78)
        else:
            store.update({'intent_id': intents['the exit']}, status='CANCELLED' if ended == 'RESOLVED' else 'RESOLVED',
                         resolution='operator')
    return change


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('ended', _AN_EXECUTOR_INTENT_ENDS)
@pytest.mark.parametrize('write', ['added a field to it, and no status', 'recorded it in another final status'])
def test_an_intent_store_opened_on_an_exit_that_had_ended_reads_it_from_the_file_after_another_connection_wrote(
        write, ended, before):
    """Kept from when the executor was started, an exit that had ended is
    read without what another connection has recorded of it since - the
    proposal it belongs to, that an operator resolved it."""
    _asked_by_a_connection_opened_on_it(
        IntentStore, _an_exit_that_has_ended(ended), _every_read_of_the_executors_intents,
        _written_to_an_exit_that_had_ended(write, ended),
        f'another connection {write} (an exit that had ended {ended})', before)


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('write', sorted(_ANOTHER_EXECUTOR))
def test_an_intent_store_opened_on_intents_outstanding_reads_them_from_the_file_after_another_connection_wrote(
        write, before):
    """Kept from when the executor was started, an exit that has since
    filled is handed out as outstanding, or one that is working is read as
    not yet sent."""
    _asked_by_a_connection_opened_on_it(
        IntentStore, _an_exit_and_an_open_outstanding, _every_read_of_the_executors_intents,
        _ANOTHER_EXECUTOR[write], f'another connection {write}', before)


def _recovered_from_its_broker_order(store: IntentStore, intents: dict) -> None:
    store.restore_exit(intents['the exit known only to the broker'], 'orb_bhp', 4036812,
                       {'reason': 'recovered from the broker order', 'order_ids': [1907], 'quantity': 60.5})


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
def test_an_intent_store_opened_before_an_exit_was_recovered_reads_it_once_another_connection_has_recovered_it(before):
    """What was NOT there when the store was opened: "no such intent", kept
    from then, for an exit that is working at the broker and that the
    journal now holds."""
    assert ('get', 'the exit known only to the broker') in _answers_it_changes(
        IntentStore, _an_exit_ended_and_one_known_only_to_the_broker, _every_read_of_the_executors_intents,
        _recovered_from_its_broker_order)
    _asked_by_a_connection_opened_on_it(
        IntentStore, _an_exit_ended_and_one_known_only_to_the_broker, _every_read_of_the_executors_intents,
        _recovered_from_its_broker_order,
        'another connection recovered an exit from the reference its broker order carries', before)


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('case', sorted(_THE_COOLDOWN))
def test_the_cooldown_of_a_store_opened_on_a_holdings_opens_is_answered_from_the_file_after_another_connection_wrote(
        case, before):
    """The cooldown's history, loaded when the executor was started: no
    cooldown for a holding whose open another connection has recorded sent
    since - it is opened a second time; or one still held for an open that
    was proven never to have been sent."""
    prepare, change, _ = _THE_COOLDOWN[case]
    assert ('submitted_recently', ('orb_bhp', 4036812)) in _answers_it_changes(
        IntentStore, prepare, _every_read_of_the_executors_intents, change)
    _asked_by_a_connection_opened_on_it(IntentStore, prepare, _every_read_of_the_executors_intents, change,
                                        f'another connection: {case}', before)


# And from ALL the ways an intent ends, as in the two properties further up
# (their strategies; the state and the write of a case are built here as they
# are there): what the named state above does not hold - an order that went
# out, one half submitted, a refusal - is a memory of its own ("an order that
# went out does not change").

def _an_order_intent_that_had_ended_and_the_write_to_it(case):
    """(how the state is written, the write, what it is called) for a case of
    `an_intent_that_had_ended_and_a_write_to_it`."""
    intent_id, (status, orders, settled, outcome), write = case
    account, fingerprint = _ACCOUNT_OF[intent_id], FINGERPRINTS[INTENTS.index(intent_id) % 2]

    def ended(journal):
        assert journal.claim(intent_id, fingerprint, account) is True
        for client_id, order_id in orders:
            journal.reserve_order(intent_id, order_id, client_id, conid=4036812, action='SELL', quantity=60.5,
                                  is_exit=True)
        journal.finish(intent_id, status, error='' if status == 'SUBMITTED' else f'{status}: why', outcome=outcome)
        if settled == _SETTLED:
            journal.settle_reservations([(intent_id, client_id, order_id) for client_id, order_id in orders])

    def change(journal, _):
        if write[0] == 'taken up again':
            assert journal.claim(intent_id, fingerprint, account) is True
        elif write[0] == 'ended again':
            journal.finish(intent_id, write[1], error=f'{write[1]}: on a second look', outcome=write[2])
        elif write[0] == 'one more broker order id':
            journal.reserve_order(intent_id, write[2], write[1], conid=4036812, action='SELL', quantity=20.25,
                                  is_exit=True)
        elif write[0] == 'a broker order id discarded':
            journal.discard_order(intent_id, write[1][1], write[1][0])
        elif write[0] == 'a reservation settled':
            journal.settle_reservations([(intent_id, *write[1])])
        else:
            journal.record_settlement(intent_id, *write[1], account=account, reason='never reached the broker',
                                      actor='operator')

    return ended, change, (f'another connection wrote {write} to {intent_id}, which had ended {status} with the '
                           f'broker order ids {orders} ({settled}) and the outcome {outcome}')


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@example(('close-1', ('RETRYABLE', [], _NOT_SETTLED, None), ('taken up again',)))
@example(('open-1', ('UNKNOWN', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[1]), ('ended again', 'SUBMITTED', _OUTCOMES[2])))
@example(('open-1', ('SUBMITTED', [(7, 1900)], _SETTLED, _OUTCOMES[2]), ('one more broker order id', 8, 1905)))
@example(('stop-1', ('PARTIAL', [(8, 1901)], _NOT_SETTLED, _OUTCOMES[3]), ('ended again', 'PARTIAL', None)))
@example(('stop-1', ('REJECTED', [], _NOT_SETTLED, None), ('ended again', 'RETRYABLE', None)))
@settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_intent_that_had_ended_and_a_write_to_it())
def test_a_server_journal_opened_on_any_intent_that_had_ended_reads_it_from_the_file_after_any_write_to_it(
        before, case):
    """For ALL the ways an order intent ends and ALL writes to it through
    another connection that change what is read of it (as in the property of
    this strategy further up): every question the server journal answers,
    asked of a connection that was opened when the intent had ended - asked
    again, or asked for the first time - is answered as the journal holds it."""
    ended, change, described = _an_order_intent_that_had_ended_and_the_write_to_it(case)
    _asked_by_a_connection_opened_on_it(ServerOrderJournal, ended, _every_read_of_the_server_journal, change,
                                        described, before)


def _an_executor_intent_that_had_ended_and_the_write_to_it(case):
    """The same for a case of `an_executor_intent_that_had_ended_and_a_write_to_it`."""
    (strategy, conid), kind, (status, fields), write = case

    def ended(store):
        intent = store.create(strategy, conid, kind, {'reason': 'signal'})
        store.update(intent, status=status, **dict(fields))
        return {'the one that ended': intent['intent_id']}

    def change(store, intents):
        handle = {'intent_id': intents['the one that ended']}
        if write[0] == 'a field and no status':
            store.update(handle, **dict([write[1]]))
        elif write[0] == 'another final status':
            store.update(handle, status=write[1])
        else:
            store.update(handle, status=write[1], **dict([write[2]]))

    return ended, change, (f'another connection wrote {write} to a {kind} intent of {strategy} that had ended '
                           f'{status} with {fields}')


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@example((('orb_amd', 4391), 'CLOSE', ('FILLED', [('cumulative_filled', 40.5)]),
          ('a field and no status', ('proposal_id', 79))))
@example((('orb_bhp', 4036812), 'OPEN', ('RESOLVED', [('never_submitted', True)]),
          ('a field and no status', ('operator_resolved', True))))
@example((('orb_amd', 4391), 'PROTECTIVE', ('CANCELLED', []), ('another final status', 'RESOLVED')))
@example((('orb_bhp', 4036812), 'OPEN', ('REJECTED', [('proposal_id', 77), ('order_ids', [1901])]),
          ('another final status and a field', 'RESOLVED', ('reconciled_at', '2026-12-08T16:10:00+00:00'))))
@settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_executor_intent_that_had_ended_and_a_write_to_it())
def test_an_intent_store_opened_on_any_intent_that_had_ended_reads_it_from_the_file_after_any_write_to_it(
        before, case):
    """For ALL holdings and kinds, ALL four final statuses, whatever was
    recorded with the ending, and ALL writes through another connection that
    change what is read of the intent: every read the store has, asked of a
    connection that was opened when the intent had ended - again, or for the
    first time - is answered as the journal holds it."""
    ended, change, described = _an_executor_intent_that_had_ended_and_the_write_to_it(case)
    _asked_by_a_connection_opened_on_it(IntentStore, ended, _every_read_of_the_executors_intents, change,
                                        described, before)


# The same where a start is what it is in production: a NEW PROCESS. The
# history is left by a process that has gone, the services under test are
# opened on it in this one, and the write between is made by a third. As in
# the process tests further up, a memory shared by the connections of one
# process and dropped by every write made in that process answers all of the
# above - also when each connection adds what it finds as it is opened: it
# passed every other test of this file. What the journal holds is, for the
# three intents written to, what the WRITING process read back.

_LEAVE_A_HISTORY_AND_GO = r"""
import sys
sys.path.insert(0, sys.argv[1])
from trader.data.server_order_journal import ServerOrderJournal
from trader.strategy.execution_intents import IntentStore
journal, intents = ServerOrderJournal(sys.argv[2]), IntentStore(sys.argv[2])
assert journal.claim('close-1', 'sell-40-bhp', 'U222') is True
journal.finish('close-1', 'RETRYABLE', error='RETRYABLE: DEFERRED behind a working stop')
assert journal.claim('open-1', 'buy-100-amd', 'DU111') is True
journal.reserve_order('open-1', 1900, 7, conid=4391, action='BUY', quantity=100.5, is_exit=False)
journal.finish('open-1', 'UNKNOWN', error='UNKNOWN: reply lost',
               outcome={'opening': {'status': 'UNKNOWN', 'order_ids': [1900]}})
exit_id = intents.create('orb_amd', 4391, 'CLOSE', {'reason': 'time exit'})['intent_id']
open_id = intents.create('orb_bhp', 4036812, 'OPEN', {'reason': 'signal'})['intent_id']
intents.update({'intent_id': exit_id}, status='FILLED', cumulative_filled=40.5)
print(exit_id, open_id, journal.get('close-1')['status'], journal.get('open-1')['status'],
      journal.get('open-1')['outcome']['opening']['status'], intents.get(exit_id)['payload'].get('proposal_id'))
"""


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
def test_services_started_on_what_an_earlier_process_left_read_it_from_the_file_after_another_process_wrote(
        shared, tmp_path, before):
    """The services at every start but their first: opened on an exit handed
    back, an open whose fate is unknown and an exit that has filled, all left
    by a process that is gone. Another process takes the first up, resolves
    the second and adds the proposal it belongs to to the third. Asked again,
    or asked for the first time, the services are told what that process
    read back."""
    database, root = str(tmp_path / 'mmr.duckdb'), str(Path(trader.__file__).resolve().parents[1])
    earlier = subprocess.run([sys.executable, '-c', _LEAVE_A_HISTORY_AND_GO, root, database],
                             capture_output=True, text=True, timeout=45)
    assert earlier.returncode == 0, f'the earlier process failed: {earlier.stderr[-2000:]}'
    left = earlier.stdout.split()
    assert left[2:] == ['RETRYABLE', 'UNKNOWN', 'UNKNOWN', 'None'], f'the earlier process left {left[2:]}'
    intents = {'the exit': left[0], 'the open': left[1]}
    journal, executor = shared(ServerOrderJournal), shared(IntentStore)       # started on what it left

    def everything(server, store) -> dict:
        return {**{('server journal', *key): ask(server) for key, ask in _every_read_of_the_server_journal().items()},
                **{('intent store', *key): ask(store)
                   for key, ask in _every_read_of_the_executors_intents(intents).items()}}

    def of_the_three(told: dict) -> list:
        opened = told['server journal', 'get', 'open-1']
        return [told['server journal', 'get', 'close-1']['status'], opened['status'],
                (opened['outcome'] or {}).get('opening', {}).get('status'),
                told['intent store', 'get', 'the exit']['payload'].get('proposal_id')]

    if before == _TOLD_EVERYTHING:
        assert of_the_three(everything(journal, executor)) == ['RETRYABLE', 'UNKNOWN', 'UNKNOWN', None]
    writer = subprocess.run(
        [sys.executable, '-c', _WRITE_TO_WHAT_HAD_ENDED_AND_LEAVE, root, database, intents['the exit']],
        capture_output=True, text=True, timeout=45)
    assert writer.returncode == 0, f'the writing process failed: {writer.stderr[-2000:]}'
    assert writer.stdout.split() == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', '78'], (
        'the writing process does not read what it wrote')

    told = everything(journal, executor)
    assert of_the_three(told) == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', 78], (
        f'services that were started on a journal an earlier process had left ({before} since), asked after another '
        f'PROCESS took up the exit that was handed back, resolved the open whose fate was unknown and added a '
        f'proposal to the exit that had filled, are told {of_the_three(told)}; the process that wrote reads '
        f'{writer.stdout.split()}')
    on_file = everything(shared(ServerOrderJournal), shared(IntentStore))
    for (store, question, what), answer in on_file.items():
        assert told[store, question, what] == answer, (
            f'{store}: {question}({what!r}), asked after another PROCESS wrote to an intent that had ended before '
            f'this service was started: it is told {told[store, question, what]!r}, and a connection opened '
            f'afterwards {answer!r}')


# And for ALL sequences, with a service that restarts anywhere in them. The
# first property of this file, where either connection may be closed and
# opened again on the journal as it is then; what it is compared with is one
# connection that never was. The sequences pinned are the states above - an
# intent that had ended, the first answer after the start, an order in
# flight, the order-id floor - and a WRITE made on what a connection found
# when it was opened: a broker order id reserved, and one discarded, by a
# connection that was opened before the other reserved an id for the intent.

restart = st.tuples(st.just('restart'), side)


class _Restarting(Sidecar):
    """`Sidecar` whose connections can be closed and opened again on the
    journal as it is then: a service restarts. With ONE connection - the
    reference - a restart is nothing: it is the connection that never was
    closed."""

    def __init__(self, directory: str, connections: int):
        super().__init__(directory, connections)
        self._database = os.path.join(directory, 'mmr.duckdb')

    def apply(self, op) -> object:
        if op[0] != 'restart':
            return super().apply(op)
        if len(self.server) > 1:
            for store in (self.server[op[1]], self.intents[op[1]]):
                store.journal.close()
            self.server[op[1]], self.intents[op[1]] = ServerOrderJournal(self._database), IntentStore(self._database)
        return 'restarted'


def _told_with_restarts(operations, connections: int) -> list:
    with tempfile.TemporaryDirectory() as directory:
        journal = _Restarting(directory, connections)
        try:
            return [journal.apply(op) for op in operations]
        finally:
            journal.close()


@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'), ('restart', 0),
          ('read', 0, 'close-1'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('read', 0, 'close-1')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
          ('reserve', 0, 'open-1', (7, 1900), (4391, 'BUY', 100.5, False)), ('finish', 0, 'open-1', 'UNKNOWN'),
          ('restart', 0), ('finish', 1, 'open-1', 'SUBMITTED'), ('read', 0, 'open-1')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('restart', 1), ('read', 1, 'open-1'),
          ('finish', 0, 'open-1', 'UNKNOWN'), ('read', 1, 'open-1')])
@example([('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('restart', 0),
          ('highest-order-id', 0, 7), ('reserve', 1, 'close-1', (7, 1902), (4036812, 'SELL', 60.5, True)),
          ('highest-order-id', 0, 7)])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('restart', 1),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)),
          ('reserve', 1, 'close-1', (8, 1902), (4036812, 'SELL', 60.5, True)), ('read', 0, 'close-1')])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 0, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('restart', 1),
          ('reserve', 0, 'close-1', (8, 1902), (4036812, 'SELL', 60.5, True)), ('discard', 1, 'close-1', (7, 1901)),
          ('read', 0, 'close-1')])
# The two decisions, made on what the connection found when it was opened: an
# exit handed back then and taken up since, an open in flight then and handed
# back since; a holding's exit outstanding then and filled since, none
# outstanding then and one made since. (See "a decision made on what the
# connection was told", below.)
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'), ('restart', 0),
          ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('restart', 1), ('finish', 0, 'open-1', 'RETRYABLE'),
          ('claim', 1, 'open-1', 'buy-100-amd', 'DU111')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('restart', 0), ('update', 1, 0, 'FILLED'),
          ('create', 0, ('orb_amd', 4391), 'CLOSE')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('update', 0, 0, 'FILLED'), ('restart', 0),
          ('create', 1, ('orb_amd', 4391), 'CLOSE'), ('create', 0, ('orb_amd', 4391), 'CLOSE')])
# A service that has WORKED since it restarted - a claim of its own for
# another intent, a broker order id for another client, an intent for another
# holding - and is then asked about what the journal held before it did,
# after the other connection wrote to that: an exit handed back then and
# taken up since, an open unknown then and resolved since, a client's
# highest order id. And the two decisions, made on what was there when it
# took that first order, in both directions. (See "a connection that has
# worked since it was opened", at the end of this file.)
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'), ('restart', 0),
          ('claim', 0, 'stop-1', 'sell-40-bhp', 'U222'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('read', 0, 'close-1')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
          ('reserve', 0, 'open-1', (7, 1900), (4391, 'BUY', 100.5, False)), ('finish', 0, 'open-1', 'UNKNOWN'),
          ('restart', 0), ('claim', 0, 'stop-1', 'sell-40-bhp', 'U222'), ('finish', 1, 'open-1', 'SUBMITTED'),
          ('read', 0, 'open-1')])
@example([('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('reserve', 1, 'close-1', (7, 1901), (4036812, 'SELL', 40.0, True)), ('restart', 0),
          ('claim', 0, 'open-1', 'buy-100-amd', 'DU111'),
          ('reserve', 0, 'open-1', (8, 1900), (4391, 'BUY', 100.5, False)),
          ('reserve', 1, 'close-1', (7, 1902), (4036812, 'SELL', 60.5, True)), ('highest-order-id', 0, 7)])
@example([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'), ('restart', 0),
          ('claim', 0, 'stop-1', 'sell-40-bhp', 'U222'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('claim', 0, 'open-1', 'buy-100-amd', 'DU111'), ('restart', 1),
          ('claim', 1, 'stop-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'open-1', 'RETRYABLE'),
          ('claim', 1, 'open-1', 'buy-100-amd', 'DU111')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('restart', 0), ('create', 0, ('orb_bhp', 4036812), 'OPEN'),
          ('update', 1, 0, 'FILLED'), ('create', 0, ('orb_amd', 4391), 'CLOSE')])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('update', 0, 0, 'FILLED'), ('restart', 0),
          ('create', 0, ('orb_bhp', 4036812), 'OPEN'), ('create', 1, ('orb_amd', 4391), 'CLOSE'),
          ('create', 0, ('orb_amd', 4391), 'CLOSE')])
# The claim by a service that knew there was NO such intent because there was
# none when it was started: asked nothing since, and with an order of its
# own taken since - after which the other has handed the intent back. (See
# "a decision made by a connection that knew there was nothing", at the end
# of this file.)
@example([('claim', 1, 'open-1', 'buy-100-amd', 'DU111'), ('restart', 0),
          ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'), ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')])
@example([('claim', 1, 'open-1', 'buy-100-amd', 'DU111'), ('restart', 0),
          ('claim', 0, 'stop-1', 'sell-40-bhp', 'U222'), ('claim', 1, 'close-1', 'sell-40-bhp', 'U222'),
          ('finish', 1, 'close-1', 'RETRYABLE'), ('claim', 0, 'close-1', 'sell-40-bhp', 'U222'),
          ('claim', 1, 'close-1', 'sell-40-bhp', 'U222')])
@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(st.one_of(operation, restart, restart), min_size=1, max_size=30))
def test_connections_that_are_closed_and_opened_again_are_told_what_one_that_never_was_would_have_been(operations):
    """For ALL sequences of journal operations, ALL assignments of each to
    one of two connections, and ALL moments at which either of them is closed
    and opened again: every answer equals the answer a single connection,
    never closed, gives to the same sequence."""
    one, two = _told_with_restarts(operations, 1), _told_with_restarts(operations, 2)
    for index, op in enumerate(operations):
        assert two[index] == one[index], (
            f'operation {index} {op} of {operations}: one connection that was never closed is told {one[index]!r}, '
            f'two that restart {two[index]!r}')


class _HandedAndRestarting(_Handed):
    """`_Handed` whose executors can restart: the store is closed and opened
    again, and what that connection had in hand is gone with its process."""

    def __init__(self, directory: str, connections: int):
        super().__init__(directory, connections)
        self._database = os.path.join(directory, 'mmr.duckdb')

    def apply(self, op) -> object:
        if op[0] != 'restart':
            return super().apply(op)
        if len(self.intents) > 1:
            self.intents[op[1]].journal.close()
            self.intents[op[1]], self.handed[op[1]] = IntentStore(self._database), {}
        return 'restarted'


# An exit that had filled when the executor was started, read, and a field
# added to it through the other connection; the same with nothing read in
# between; an exit outstanding at the start that is recorded working through
# the other connection before the restarted one adds its field.
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('status', 0, 0, 'FILLED'), ('restart', 0), ('get', 0, 0),
          ('field', 1, 0, ('proposal_id', 78)), ('get', 0, 0)])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('status', 0, 0, 'FILLED'), ('restart', 0),
          ('field', 1, 0, ('proposal_id', 78)), ('get', 0, 0)])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('restart', 0),
          ('status and field', 1, 0, 'WORKING', ('order_ids', [1901, 1902])), ('field', 0, 0, ('proposal_id', 77)),
          ('get', 1, 0)])
# An executor that has WORKED since it restarted - an intent of its own for
# another holding; one for the same holding in another kind, taken as far as
# its order - and is then asked for an exit that had filled before it did,
# after the other connection added a field to that exit, or recorded it
# resolved. (See "a connection that has worked since it was opened", at the
# end of this file.)
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('status', 0, 0, 'FILLED'), ('restart', 0),
          ('create', 0, ('orb_bhp', 4036812), 'OPEN'), ('field', 1, 0, ('proposal_id', 78)), ('get', 0, 0)])
@example([('create', 0, ('orb_amd', 4391), 'CLOSE'), ('status', 0, 0, 'FILLED'), ('restart', 0),
          ('create', 0, ('orb_amd', 4391), 'OPEN'), ('status and field', 0, 1, 'WORKING', ('order_ids', [1901])),
          ('status', 1, 0, 'RESOLVED'), ('get', 0, 0)])
@settings(max_examples=100, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.tuples(creation, st.lists(st.one_of(intent_operation, restart, restart), min_size=3, max_size=24)).map(
    lambda drawn: [drawn[0], *drawn[1]]))
def test_executors_that_restart_are_told_what_one_that_never_did_would_have_been(operations):
    """For ALL sequences of executor-intent calls - a status, a field and no
    status, both, exit authority, a newer exit request, reads - ALL
    assignments of each to one of two connections, and ALL moments at which
    either executor restarts and has nothing in hand: every answer, the
    intent's fields included, equals the answer one connection that never
    restarted gives; and when it is over, each reads every intent as that
    one does."""
    with tempfile.TemporaryDirectory() as single, tempfile.TemporaryDirectory() as both:
        reference, subject = _HandedAndRestarting(single, 1), _HandedAndRestarting(both, 2)
        try:
            for index, op in enumerate(operations):
                expected, told = reference.apply(op), subject.apply(op)
                assert told == expected, (
                    f'operation {index} {op} of {operations}: one executor that never restarted is told '
                    f'{expected!r}, two that restart {told!r}')
            for which in (0, 1):
                assert subject.read_through(which) == reference.read_through(0), (
                    f'after {operations}: connection {which} does not read what was written')
        finally:
            reference.close()
            subject.close()


# ── a decision made on what the connection was told, or found when it was opened ──
#
# In every three steps above the third is a QUESTION, with two exceptions:
# the claim is asked again after a claim that was refused, and an executor's
# intent after one it was handed. A connection learns of an intent in other
# ways - it reads it, it wrote it, it finds it when it is opened - and the
# two decisions the journal exists for are made on what it holds, not on any
# of them. A `claim` that decided on the row its connection was last handed
# by `get` (which read the file every time) passed this file nine runs in
# nine, and its package: A reads an exit that was handed back, B takes it up,
# A asks for it and is told True - one intent id, two winners, the first harm
# at the top of this file; and B reads an open in flight, A hands it back, B
# is refused its retry. Its neighbours passed this file as it was, two runs
# in two each: a claim that refused, without reading again, an intent it had
# seen with a broker order id in a list of reservations; one that decided on
# the row it found when it was opened; a reservation, or a discard, that
# changed the list of broker order ids its connection had last read - or
# found when it was opened - instead of the journal's; and an
# `IntentStore.create` that decided on the outstanding intent, or the lack
# of one, it had last read for the holding or found when it was opened: the
# second harm at the top of this file, two exits of one holding.
#
# Here the third step is the decision, in both directions, for a connection
# that came to know what it decides on in each of these ways. (The writes
# that change a list they have read are pinned as sequences on the first
# property of this file and on the one with restarts.)

_WROTE_IT, _READ_IT, _WAS_TOLD_EVERYTHING, _WAS_OPENED_ON_IT = (
    'it had written it itself', 'it had read it', 'it had been told everything, and that last',
    'it was opened on it and asked nothing')
_CAME_TO_KNOW = [_WROTE_IT, _READ_IT, _WAS_TOLD_EVERYTHING, _WAS_OPENED_ON_IT]


def _a_connection_that_knows(connect, kind, prepare, knew: str, read, every_read):
    """(a connection of `kind` that came to know the state `prepare` writes
    in the way `knew` says, what `prepare` returned). One that reads was
    opened before the state was written through another connection, so that
    what it read is all it has; `read(connection, about)` is the read of what
    the decision depends on, `every_read(about)` the questions of its store."""
    if knew == _WROTE_IT:
        deciding = connect(kind)
        return deciding, prepare(deciding)
    if knew == _WAS_OPENED_ON_IT:
        earlier_life = connect(kind)
        about = prepare(earlier_life)
        earlier_life.journal.close()
        return connect(kind), about
    deciding = connect(kind)
    about = prepare(connect(kind))
    if knew == _WAS_TOLD_EVERYTHING:
        for ask in every_read(about).values():
            ask(deciding)
    read(deciding, about)
    return deciding, about


@pytest.mark.parametrize('knew', _CAME_TO_KNOW)
def test_an_exit_taken_up_through_another_connection_is_not_won_again_by_one_that_knew_it_as_handed_back(knew):
    """The claim as the third step. A connection knows an exit as handed
    back for a retry; another takes it up; the first asks for it. Told True
    on what it knew, it is the second winner of one intent id: the order is
    sent twice."""
    with _a_journal_of_its_own() as connect:
        deciding, _ = _a_connection_that_knows(
            connect, ServerOrderJournal, _an_exit_handed_back_and_an_open_whose_fate_is_unknown, knew,
            lambda journal, _: journal.get('close-1'), _every_read_of_the_server_journal)
        other = connect(ServerOrderJournal)

        assert other.claim('close-1', 'sell-40-bhp', 'U222') is True

        assert deciding.claim('close-1', 'sell-40-bhp', 'U222') is False, (
            f'one intent id, two winners: a connection that knew the exit as handed back ({knew}) took it up after '
            f'another connection had')
        for journal in (deciding, other, connect(ServerOrderJournal)):
            assert journal.get('close-1')['status'] == 'CLAIMED'


def _an_open_in_flight(journal: ServerOrderJournal) -> None:
    assert journal.claim('open-1', 'buy-100-amd', 'DU111') is True


# What a connection may know an open as when it may not be taken up, and the
# broker order ids another connection then discards before it hands it back.
_NOT_TO_BE_TAKEN_UP = {
    'in flight': (_an_open_in_flight, []),
    'ended, its order out and its fate unknown': (_an_exit_handed_back_and_an_open_whose_fate_is_unknown, [(7, 1900)]),
}


@pytest.mark.parametrize('knew', _CAME_TO_KNOW)
@pytest.mark.parametrize('known_as', sorted(_NOT_TO_BE_TAKEN_UP))
def test_an_open_handed_back_through_another_connection_can_be_taken_up_by_one_that_knew_it_otherwise(known_as, knew):
    """The other direction. A connection knows an open as in flight, or as
    ended with its order out; another finds that nothing reached the broker,
    discards the order id and hands the intent back; the first asks for it.
    Refused on what it knew, the retry is never sent."""
    prepare, orders = _NOT_TO_BE_TAKEN_UP[known_as]
    with _a_journal_of_its_own() as connect:
        deciding, _ = _a_connection_that_knows(
            connect, ServerOrderJournal, prepare, knew, lambda journal, _: journal.get('open-1'),
            _every_read_of_the_server_journal)
        other = connect(ServerOrderJournal)

        for client_id, order_id in orders:
            other.discard_order('open-1', order_id, client_id)
        other.finish('open-1', 'RETRYABLE', error='RETRYABLE: the order never reached the broker')

        assert deciding.claim('open-1', 'buy-100-amd', 'DU111') is True, (
            f'an intent handed back was refused its retry by a connection that knew it as {known_as} ({knew})')
        assert other.claim('open-1', 'buy-100-amd', 'DU111') is False
        for journal in (deciding, other, connect(ServerOrderJournal)):
            row = journal.get('open-1')
            assert (row['status'], row['orders']) == ('CLAIMED', [])


def _the_exits_outstanding(store: IntentStore, _=None) -> list:
    """The question `create` decides on: what the holding has outstanding."""
    return store.all(strategy='orb_amd', conid=4391, kind='CLOSE', active=True)


@pytest.mark.parametrize('knew', _CAME_TO_KNOW)
def test_an_exit_filled_through_another_connection_is_not_handed_out_by_one_that_knew_it_as_outstanding(knew):
    """The executor's decision as the third step. A connection knows a
    holding's exit as outstanding; another records it filled; the first asks
    for the holding's exit. Handed the finished one on what it knew, it
    waits on an exit that is over, and the next one is never sent."""
    with _a_journal_of_its_own() as connect:
        deciding, intents = _a_connection_that_knows(
            connect, IntentStore, _an_exit_and_an_open_outstanding, knew, _the_exits_outstanding,
            _every_read_of_the_executors_intents)
        other = connect(IntentStore)

        other.update({'intent_id': intents['the exit']}, status='FILLED', cumulative_filled=40.5)
        again = deciding.create('orb_amd', 4391, 'CLOSE', {'reason': 'stop'})

        assert again['intent_id'] != intents['the exit'], (
            f'a finished exit was handed out as the outstanding one by a connection that knew it as outstanding '
            f'({knew})')
        assert (again['status'], again['payload']['reason']) == ('CREATED', 'stop')
        for store in (deciding, other, connect(IntentStore)):
            assert [row['intent_id'] for row in _the_exits_outstanding(store)] == [again['intent_id']]
            assert store.get(intents['the exit'])['status'] == 'FILLED'


@pytest.mark.parametrize('knew', _CAME_TO_KNOW)
def test_an_exit_made_through_another_connection_is_the_one_handed_to_one_that_knew_the_holding_had_none(knew):
    """The other direction. A connection knows that a holding's last exit
    has filled and that it has none outstanding; another makes one; the first
    asks for the holding's exit. Making a second on what it knew, it gives
    one holding two outstanding exits: it is closed twice."""
    with _a_journal_of_its_own() as connect:
        deciding, intents = _a_connection_that_knows(
            connect, IntentStore, _an_exit_that_has_ended('FILLED'), knew, _the_exits_outstanding,
            _every_read_of_the_executors_intents)
        other = connect(IntentStore)

        made = other.create('orb_amd', 4391, 'CLOSE', {'reason': 'operator close'})
        handed = deciding.create('orb_amd', 4391, 'CLOSE', {'reason': 'stop'})

        assert made['intent_id'] != intents['the exit'] and made['status'] == 'CREATED'
        assert (handed['intent_id'], handed['payload']['reason']) == (made['intent_id'], 'operator close'), (
            f'a second exit was made for a holding that had one outstanding, by a connection that knew it as having '
            f'none ({knew})')
        for store in (deciding, other, connect(IntentStore)):
            assert [row['intent_id'] for row in _the_exits_outstanding(store)] == [made['intent_id']]


# And for ALL states of the server journal: any sequence, in which either
# service may restart, and after it perhaps a broker order id for the intent
# and an ending of it; then the connection that makes the last step comes to
# know what that step depends on - it asks, it is opened, or both; up to
# three writes to the intent through the other connection; and the last
# step, the claim of the intent or a question about it. Where the writes
# drawn leave the answer what it would have been at the moment the connection
# came to know, writes are added that cannot: the other connection takes the
# intent up, or discards every broker order id it can have and hands it back,
# or reserves an order id no other operation does.

@st.composite
def a_last_step_after_the_other_connection_wrote(draw):
    """(the operations; the index of the one at which the connection that
    makes the last came to know what it depends on; what turns the last
    answer round: for a claim that would have been won, for one that would
    have been refused, for a question)."""
    asker, intent_id, client_id = draw(side), draw(st.sampled_from(INTENTS)), draw(st.sampled_from([7, 8]))
    other, account = 1 - asker, _ACCOUNT_OF[intent_id]
    claim = ('claim', asker, intent_id, FINGERPRINTS[INTENTS.index(intent_id) % 2], account)
    last = draw(st.sampled_from([claim, claim, ('read', asker, intent_id), ('reservations', asker, account),
                                 ('highest-order-id', asker, client_id)]))
    asked = last if last != claim else draw(st.sampled_from([('read', asker, intent_id),
                                                             ('reservations', asker, account)]))
    came_to_know = draw(st.sampled_from([[asked], [('restart', asker)], [('restart', asker), asked]]))
    before = draw(st.lists(st.one_of(operation, restart), max_size=6))
    its_order = st.tuples(st.just(client_id), st.integers(min_value=1900, max_value=1903))
    reserved = draw(st.lists(st.tuples(st.just('reserve'), side, st.just(intent_id), its_order, leg), max_size=1))
    ended = draw(st.sampled_from([[], *([('finish', which, intent_id, status)] for which in (0, 1)
                                        for status in STATUSES)]))
    written = draw(st.lists(st.one_of(
        st.tuples(st.just('reserve'), st.just(other), st.just(intent_id), its_order, leg),
        st.tuples(st.just('finish'), st.just(other), st.just(intent_id), st.sampled_from(STATUSES)),
        st.tuples(st.just('discard'), st.just(other), st.just(intent_id), its_order),
        st.just(('claim', other, *claim[2:]))), max_size=3))
    operations = [('claim', draw(side), *claim[2:]), *before, *reserved, *ended, *came_to_know, *written, last]
    taken_up = [('claim', other, *claim[2:])]
    handed_back = [*(('discard', other, intent_id, (client, order))
                     for client in (7, 8) for order in range(1900, 1904)), ('finish', other, intent_id, 'RETRYABLE')]
    one_more = [('reserve', other, intent_id, (client_id, 1904), (4036812, 'SELL', 20.25, True))]
    knew_at = len(before) + len(reserved) + len(ended) + len(came_to_know)
    return operations, knew_at, (taken_up, handed_back, one_more)


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(a_last_step_after_the_other_connection_wrote())
def test_a_claim_or_a_question_after_the_other_connection_wrote_is_answered_as_one_connection_would(case):
    """For ALL states of the server journal, however the connection that
    asks came to know them - by asking, by being opened on them - and ALL
    writes to an intent through the other connection that turn the answer
    round: the claim of that intent, and every question about it, is
    answered as a single connection that was never closed answers it - like
    every other answer on the way there. A claim won on what the connection
    knew is the order sent twice; one refused on it is the retry never sent."""
    operations, knew_at, (taken_up, handed_back, one_more) = case
    last = operations[-1]
    then = _told_with_restarts([*operations[:knew_at + 1], last], 1)[-1]      # the last step, had it been made then
    one = _told_with_restarts(operations, 1)
    if one[-1] == then:
        turned_round = one_more if last[0] != 'claim' else taken_up if then is True else handed_back
        operations = [*operations[:-1], *turned_round, last]
        one = _told_with_restarts(operations, 1)
    assert one[-1] != then, f'nothing changed the answer to the last step of {operations} after operation {knew_at}'

    two = _told_with_restarts(operations, 2)
    for index, op in enumerate(operations):
        assert two[index] == one[index], (
            f'operation {index} {op} of {operations}: one connection that was never closed is told {one[index]!r}, '
            f'two {two[index]!r}')


# ── a connection that has worked since it was opened ─────────────────────────
#
# In both positions of "a connection opened on a journal that already holds
# what it is asked about", further up, the connection that is asked has done
# nothing since it was opened but answer; and every connection of this file
# that WRITES before it is asked was opened on an empty journal. A service is
# in neither position for long. It is started on a journal that holds its
# history, and then it works: the first order after a start is a claim, a
# broker order id and an ending for an intent that has nothing to do with
# what the journal held. A write of its own is one more moment at which a
# connection can fill what it answers from in place of the file. A
# `ServerOrderJournal` that loaded the intents that had ended when it made
# its FIRST WRITE since it was opened, and answered `get` from that until it
# wrote to one itself, passed this file six runs in six and its package:
# restarted on an exit that had been handed back and an open whose fate was
# unknown, and with one order of its own taken, it read RETRYABLE and UNKNOWN
# after another connection had taken the first up and resolved the second.
# The same on `IntentStore.get` was noticed by the generated sequences with
# restarts alone - by another sequence in each run, and not in every run.
#
# Here the connection that is asked was opened on the journal as another
# left it and has since WORKED on something else. Before it worked it was
# told everything once, or was asked nothing; since, it has been asked
# nothing. Its work is to nothing the other connection then writes to, and
# it is stopped in three places, because what a connection answers from can
# be filled by its first write of ANY kind - to what it finds as well as to
# what it makes - and can be dropped again by a later one:
#
#   * it has gone over something else the journal already held, which is
#     what a service does first after a start: an order of an earlier day,
#     whose reservation it settles and whose fate it records; an open of
#     another holding, which it records filled;
#   * it has taken on work of its own, which is still in flight: intents of
#     its own in either account, with a broker order id of a client no
#     question names; an intent for a holding of its own, and for the
#     holdings in question in kinds that nothing else here writes;
#   * it has taken that work to its end, with every write its store has made
#     once on the way.
#
# From the states and against the writes of the sections above and from all
# the ways an intent ends, for both stores; and with the writer in another
# process.
#
# (And, for the server journal, from ALL its states, with the claim or a
# question as the last step: the property that ends this file.)

_WENT_OVER_WHAT_IT_FOUND, _ITS_OWN_IN_FLIGHT, _ITS_OWN_ENDED = (
    'it had gone over something else the journal held', 'it had taken on work of its own, which was still in flight',
    'it had taken work of its own to its end')
_WORKED_ON_ITS_OWN = [_ITS_OWN_IN_FLIGHT, _ITS_OWN_ENDED]
_WORKED_SINCE_IT_WAS_OPENED = [_WENT_OVER_WHAT_IT_FOUND, *_WORKED_ON_ITS_OWN]
_A_BAR = dt.datetime(2026, 12, 8, 14, 31, tzinfo=dt.timezone.utc)


def _something_else_the_journal_holds(store) -> dict:
    """What an earlier life leaves beside the state a test starts from, and
    no other connection here writes to: an order of an earlier day, its fate
    unknown and its reservation open (the server journal); an open of
    another holding, working (the executor's intents)."""
    if isinstance(store, ServerOrderJournal):
        assert store.claim('old-9', 'sell-12-wds', 'DU111') is True
        store.reserve_order('old-9', 1940, 9, conid=5001, action='SELL', quantity=12.5, is_exit=True)
        store.finish('old-9', 'UNKNOWN', error='UNKNOWN: reply lost')
        return {}
    earlier = store.create('orb_wds', 5001, 'OPEN', {'reason': 'signal'})
    store.update(earlier, status='WORKING', order_ids=[1940])
    return {'an open of another holding': earlier['intent_id']}


def _orders_of_its_own(journal: ServerOrderJournal, done: str, found=None) -> None:
    """What trader_service does after a start. It goes over what it finds:
    the reservation of the order of an earlier day is settled, and the order
    recorded as submitted. Or it takes orders: two intents nothing else in
    this file writes to, one in each account, their broker order ids those
    of a client no question names. In flight: one has its order id, the
    other its claim. To their end: every write the server journal has - an
    id reserved and discarded, an order submitted and its reservation
    settled on the broker's evidence, an order handed back, taken up again
    and lost, and its reservation settled by an operator."""
    if done == _WENT_OVER_WHAT_IT_FOUND:
        journal.record_settlement('old-9', 9, 1940, account='DU111', reason='filled while the service was down',
                                  actor='reconcile')
        journal.finish('old-9', 'SUBMITTED', outcome={'reduction': {'status': 'SUBMITTED', 'order_ids': [1940]}})
        return
    assert journal.claim('trim-7', 'sell-25-cba', 'U222') is True
    journal.reserve_order('trim-7', 1950, 9, conid=3012, action='SELL', quantity=25.75, is_exit=True)
    assert journal.claim('add-3', 'buy-15-cba', 'DU111') is True
    if done == _ITS_OWN_IN_FLIGHT:
        return
    journal.reserve_order('trim-7', 1951, 9, conid=3012, action='SELL', quantity=10.25, is_exit=True)
    journal.discard_order('trim-7', 1951, 9)
    journal.finish('trim-7', 'SUBMITTED', outcome={'reduction': {'status': 'SUBMITTED', 'order_ids': [1950]}})
    journal.settle_reservations([('trim-7', 9, 1950)])
    journal.finish('add-3', 'RETRYABLE', error='RETRYABLE: no price to value the order')
    assert journal.claim('add-3', 'buy-15-cba', 'DU111') is True
    journal.reserve_order('add-3', 1952, 9, conid=3012, action='BUY', quantity=15.5, is_exit=False)
    journal.finish('add-3', 'UNKNOWN', error='UNKNOWN: reply lost',
                   outcome={'opening': {'status': 'UNKNOWN', 'order_ids': [1952]}})
    journal.record_settlement('add-3', 9, 1952, account='DU111', reason='never reached the broker', actor='operator')


def _intents_of_its_own(store: IntentStore, done: str, found=None) -> None:
    """What strategy_service does after a start. It goes over what it
    finds: the open of another holding is recorded filled. Or its strategies
    signal: an open for a holding nothing else in this file writes to; and
    for each of the two holdings the questions are about, an intent of a
    kind nothing else here makes. In flight: the three are outstanding. To
    their end: every write the store has, on the first holding - its open
    sent and filled, a bar of it counted, its stop adopted from the broker
    order, its exit with authority and a newer request retained and
    consumed, and an exit recovered from the reference its broker order
    carries."""
    if done == _WENT_OVER_WHAT_IT_FOUND:
        store.update({'intent_id': found['an open of another holding']}, status='FILLED', cumulative_filled=12.5)
        return
    opened = store.create('orb_cba', 3012, 'OPEN', {'reason': 'signal'})
    store.create('orb_amd', 4391, 'OPEN', {'reason': 'signal'})
    store.create('orb_bhp', 4036812, 'PROTECTIVE', {'reason': 'stop'})
    if done == _ITS_OWN_IN_FLIGHT:
        return
    store.update(opened, status='WORKING', order_ids=[1950], submitted_at=time.time())
    store.update(opened, status='FILLED', cumulative_filled=25.75)
    assert store.observe_bar_count('orb_cba', 3012, _A_BAR, [_A_BAR + dt.timedelta(minutes=1)]) == 1
    store.adopt_protective('orb_cba', 3012, {'orderId': 1951, 'totalQuantity': 25.75, 'account': 'DU111',
                                             'clientId': 9, 'permId': 770019}, _A_BAR,
                           broker_intent_id='the-stop-of-its-own', ownership_epoch=5,
                           ownership_started_at=_A_BAR.isoformat())
    closing = store.create('orb_cba', 3012, 'CLOSE', {'reason': 'time exit'})
    store.retain_exit_scope(closing, _SCOPES[0])
    store.retain_exit_successor(closing, _REQUESTS[0])
    assert store.finish_exit_request(closing, _REQUESTS[0]['request_id']) is True
    store.update(closing, status='FILLED', cumulative_filled=25.75)
    store.restore_exit('emergency-close-9', 'orb_cba', 3012,
                       {'reason': 'recovered from the broker order', 'order_ids': [1952], 'quantity': 10.25})


_WORKS = {ServerOrderJournal: _orders_of_its_own, IntentStore: _intents_of_its_own}

# Every public name of the two stores, written out: what asks the journal a
# question, what writes to it, and what answers from the connection's own
# memory by design or touches nothing at all.
_EVERY_NAME_OF = {
    ServerOrderJournal: (
        {'get', 'get_many', 'max_order_id', 'reservations', 'list_reservations', 'settlements'},
        {'claim', 'reserve_order', 'finish', 'discard_order', 'settle_reservations', 'record_settlement'},
        set()),
    IntentStore: (
        {'get', 'all', 'submitted_recently'},
        {'create', 'update', 'observe_bar_count', 'adopt_protective', 'retain_exit_scope', 'retain_exit_successor',
         'finish_exit_request', 'restore_exit'},
        {'cached', 'has_pending_open', 'preview_bar_progress', 'preview_bar_count', 'protective_identity'}),
}


@pytest.mark.parametrize('kind', [ServerOrderJournal, IntentStore],
                         ids=['the server journal', "the executor's intents"])
def test_work_taken_to_its_end_is_every_write_its_store_has(kind):
    """What "every write its store has" above rests on: the store has no
    public name that is not listed here as a question, a write or neither,
    and the work, taken to its end, changes the journal through each of the
    writes - so no write is a moment this section leaves out."""
    asks, writes, neither = _EVERY_NAME_OF[kind]
    public = {name for name in vars(kind) if not name.startswith('_') and callable(getattr(kind, name))}
    assert public == asks | writes | neither, (
        f'{kind.__name__} has names this section does not know as a question or a write: '
        f'{sorted(public ^ (asks | writes | neither))}')

    with _a_journal_of_its_own() as connect:
        store, statements, wrote = connect(kind), [], set()
        store.journal._connection.set_trace_callback(statements.append)

        def watched(name, call):
            def made(*args, **kwargs):
                before = len(statements)
                try:
                    return call(*args, **kwargs)
                finally:
                    if any(statement.lstrip().upper().startswith(('INSERT', 'UPDATE', 'DELETE', 'REPLACE'))
                           for statement in statements[before:]):
                        wrote.add(name)
            return made

        for name in public:
            setattr(store, name, watched(name, getattr(store, name)))
        _WORKS[kind](store, _ITS_OWN_ENDED)
        store.journal._connection.set_trace_callback(None)
    assert wrote == writes, (
        f'the work of its own, taken to its end, wrote through {sorted(wrote)}; the writes of {kind.__name__} are '
        f'{sorted(writes)}')


def _asked_by_a_connection_that_has_worked_since_it_was_opened(kind, prepare, questions_about, change,
                                                                described: str, done: str) -> None:
    """`_asked_by_a_connection_opened_on_it` in the positions it leaves out.
    Opened on the journal as another connection left it, and there told
    everything once or asked nothing - both - the one that is asked has then
    WORKED on something else (`done`: on what, and how far it took it), and
    has been asked nothing since. What the journal held before the write is
    asked of yet another connection, once that work is done."""
    changed = _answers_it_changes(kind, prepare, questions_about, change)
    assert changed, f'{described}, and every answer is what it was: these steps would show nothing'
    for question, what in changed:
        for before in _BEFORE_THE_WRITE:
            with _a_journal_of_its_own() as connect:
                earlier_life = connect(kind)
                about, found = prepare(earlier_life), _something_else_the_journal_holds(earlier_life)
                earlier_life.journal.close()                      # the process that wrote it is gone,
                asking, other = connect(kind), connect(kind)      # these are opened on the journal as it left it,
                questions = questions_about(about)
                if before == _TOLD_EVERYTHING:
                    for ask in questions.values():
                        ask(asking)
                    questions[question, what](asking)
                _WORKS[kind](asking, done, found)                 # and the one that will be asked works
                held_then = questions[question, what](connect(kind))
                change(other, about)
                told = questions[question, what](asking)
                on_file = questions[question, what](connect(kind))
                assert questions[question, what](other) == on_file, (
                    'the connection that wrote does not read what it wrote')
                assert on_file != held_then, f'{described} did not change {question}({what!r}) on this journal'
                assert told == on_file, (
                    f'{question}({what!r}), asked after {described}: the connection that was opened on a journal '
                    f'which already held it ({before}, and {done} since) is told {told!r}, and the journal holds '
                    f'{on_file!r}')


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@pytest.mark.parametrize('write', sorted(_AFTER_IT_HAD_ENDED))
def test_a_server_journal_that_has_worked_since_it_was_opened_on_intents_that_had_ended_reads_them_from_the_file(
        write, done):
    """An answer from what the connection found when it made its first
    write after a restart is, here: an exit read as handed back when another
    connection has taken it up, an open read as unknown when it has been
    resolved, an intent read without the broker order id reserved for it
    since - from that write on, for as long as the service runs."""
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        ServerOrderJournal, _an_exit_handed_back_and_an_open_whose_fate_is_unknown, _every_read_of_the_server_journal,
        _AFTER_IT_HAD_ENDED[write], f'another connection {write}', done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@pytest.mark.parametrize('write', sorted(_ANOTHER_CONNECTION))
def test_a_server_journal_that_has_worked_since_it_was_opened_on_orders_in_flight_answers_from_the_file(write, done):
    """The other half of what the journal held: an open claimed, an exit
    with its order out, a client's highest order id, an intent that is not
    there yet. Kept from the service's first write, an order whose sender is
    gone is read as in flight after another connection has finished it, an
    exit is sized without the order another connection has out, and new
    broker order ids are floored below one that has been reserved since."""
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        ServerOrderJournal, _an_open_claimed_and_an_exit_with_an_order_out, _every_read_of_the_server_journal,
        _ANOTHER_CONNECTION[write], f'another connection {write}', done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@pytest.mark.parametrize('ended', _AN_EXECUTOR_INTENT_ENDS)
@pytest.mark.parametrize('write', ['added a field to it, and no status', 'recorded it in another final status'])
def test_an_intent_store_that_has_worked_since_it_was_opened_on_an_exit_that_had_ended_reads_it_from_the_file(
        write, ended, done):
    """Kept from the executor's first write after a restart, an exit that
    had ended is read without what another connection has recorded of it
    since - the proposal it belongs to, that an operator resolved it."""
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        IntentStore, _an_exit_that_has_ended(ended), _every_read_of_the_executors_intents,
        _written_to_an_exit_that_had_ended(write, ended),
        f'another connection {write} (an exit that had ended {ended})', done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@pytest.mark.parametrize('write', sorted(_ANOTHER_EXECUTOR))
def test_an_intent_store_that_has_worked_since_it_was_opened_on_intents_outstanding_reads_them_from_the_file(
        write, done):
    """Kept from the executor's first write after a restart, an exit that
    has since filled is handed out as outstanding, or one that is working is
    read as not yet sent."""
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        IntentStore, _an_exit_and_an_open_outstanding, _every_read_of_the_executors_intents,
        _ANOTHER_EXECUTOR[write], f'another connection {write}', done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
def test_an_intent_store_that_has_worked_since_it_was_opened_reads_an_exit_another_connection_has_recovered_since(
        done):
    """What was NOT there when the executor made its first write: "no such
    intent", kept from then, for an exit that is working at the broker and
    that the journal now holds."""
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        IntentStore, _an_exit_ended_and_one_known_only_to_the_broker, _every_read_of_the_executors_intents,
        _recovered_from_its_broker_order,
        'another connection recovered an exit from the reference its broker order carries', done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@pytest.mark.parametrize('case', sorted(_THE_COOLDOWN))
def test_the_cooldown_of_a_store_that_has_worked_since_it_was_opened_is_answered_from_the_file(case, done):
    """The cooldown's history, kept from the executor's first write after
    a restart: no cooldown for a holding whose open another connection has
    recorded sent since - it is opened a second time; or one still held for
    an open that was proven never to have been sent."""
    prepare, change, _ = _THE_COOLDOWN[case]
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        IntentStore, prepare, _every_read_of_the_executors_intents, change, f'another connection: {case}', done)


# From ALL the ways an intent ends, as in the properties of these strategies
# further up: what the named states do not hold - an order that went out, one
# half submitted, a refusal - is a memory of its own.

@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@example(('close-1', ('RETRYABLE', [], _NOT_SETTLED, None), ('taken up again',)))
@example(('open-1', ('UNKNOWN', [(7, 1900)], _NOT_SETTLED, _OUTCOMES[1]), ('ended again', 'SUBMITTED', _OUTCOMES[2])))
@example(('open-1', ('SUBMITTED', [(7, 1900)], _SETTLED, _OUTCOMES[2]), ('one more broker order id', 8, 1905)))
@example(('stop-1', ('PARTIAL', [(8, 1901)], _NOT_SETTLED, _OUTCOMES[3]), ('ended again', 'PARTIAL', None)))
@example(('stop-1', ('REJECTED', [], _NOT_SETTLED, None), ('ended again', 'RETRYABLE', None)))
@settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_intent_that_had_ended_and_a_write_to_it())
def test_a_server_journal_that_has_worked_since_it_was_opened_on_any_intent_that_had_ended_reads_it_from_the_file(
        done, case):
    """For ALL the ways an order intent ends and ALL writes to it through
    another connection that change what is read of it: every question the
    server journal answers, asked of a connection that was opened when the
    intent had ended and has worked on something else since - an order the
    journal held besides; orders of its own, still in flight or taken to
    their end - is answered as the journal holds it."""
    ended, change, described = _an_order_intent_that_had_ended_and_the_write_to_it(case)
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        ServerOrderJournal, ended, _every_read_of_the_server_journal, change, described, done)


@pytest.mark.parametrize('done', _WORKED_SINCE_IT_WAS_OPENED)
@example((('orb_amd', 4391), 'CLOSE', ('FILLED', [('cumulative_filled', 40.5)]),
          ('a field and no status', ('proposal_id', 79))))
@example((('orb_bhp', 4036812), 'OPEN', ('RESOLVED', [('never_submitted', True)]),
          ('a field and no status', ('operator_resolved', True))))
@example((('orb_amd', 4391), 'PROTECTIVE', ('CANCELLED', []), ('another final status', 'RESOLVED')))
@example((('orb_bhp', 4036812), 'OPEN', ('REJECTED', [('proposal_id', 77), ('order_ids', [1901])]),
          ('another final status and a field', 'RESOLVED', ('reconciled_at', '2026-12-08T16:10:00+00:00'))))
@settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
@given(an_executor_intent_that_had_ended_and_a_write_to_it())
def test_an_intent_store_that_has_worked_since_it_was_opened_on_any_intent_that_had_ended_reads_it_from_the_file(
        done, case):
    """For ALL holdings and kinds, ALL four final statuses, whatever was
    recorded with the ending, and ALL writes through another connection that
    change what is read of the intent: every read the store has, asked of a
    connection that was opened when the intent had ended and has worked on
    something else since - an intent the journal held besides; intents of
    its own, outstanding or taken to their end - is answered as the journal
    holds it."""
    ended, change, described = _an_executor_intent_that_had_ended_and_the_write_to_it(case)
    _asked_by_a_connection_that_has_worked_since_it_was_opened(
        IntentStore, ended, _every_read_of_the_executors_intents, change, described, done)


# And where the other writer is what it is in production: another PROCESS. As
# in the process tests further up, a memory shared by the connections of one
# process and dropped by every write made in that process answers all of the
# above - filled at a connection's first write as well as when it is opened.
# What the journal holds is, for the three intents written to, what the
# WRITING process read back.

def _what_both_services_read(server: ServerOrderJournal, store: IntentStore, intents: dict) -> dict:
    return {**{('server journal', *key): ask(server) for key, ask in _every_read_of_the_server_journal().items()},
            **{('intent store', *key): ask(store)
               for key, ask in _every_read_of_the_executors_intents(intents).items()}}


def _of_the_three_written_to(told: dict) -> list:
    opened = told['server journal', 'get', 'open-1']
    return [told['server journal', 'get', 'close-1']['status'], opened['status'],
            (opened['outcome'] or {}).get('opening', {}).get('status'),
            told['intent store', 'get', 'the exit']['payload'].get('proposal_id')]


@pytest.mark.parametrize('before', _BEFORE_THE_WRITE)
@pytest.mark.parametrize('done', _WORKED_ON_ITS_OWN)
def test_services_that_have_worked_since_they_were_started_on_what_an_earlier_process_left_read_it_from_the_file(
        shared, tmp_path, done, before):
    """The services where they are for most of their lives: started on what
    an earlier process left - an exit handed back, an open whose fate is
    unknown, an exit that has filled - and with orders and intents of their
    own taken since. Another process takes the first up, resolves the second
    and adds the proposal it belongs to to the third. Asked then, the
    services are told what that process read back."""
    database, root = str(tmp_path / 'mmr.duckdb'), str(Path(trader.__file__).resolve().parents[1])
    earlier = subprocess.run([sys.executable, '-c', _LEAVE_A_HISTORY_AND_GO, root, database],
                             capture_output=True, text=True, timeout=45)
    assert earlier.returncode == 0, f'the earlier process failed: {earlier.stderr[-2000:]}'
    left = earlier.stdout.split()
    assert left[2:] == ['RETRYABLE', 'UNKNOWN', 'UNKNOWN', 'None'], f'the earlier process left {left[2:]}'
    intents = {'the exit': left[0], 'the open': left[1]}
    journal, executor = shared(ServerOrderJournal), shared(IntentStore)       # started on what it left,
    if before == _TOLD_EVERYTHING:
        assert _of_the_three_written_to(_what_both_services_read(journal, executor, intents)) == [
            'RETRYABLE', 'UNKNOWN', 'UNKNOWN', None]
    _orders_of_its_own(journal, done)                                         # and at work since
    _intents_of_its_own(executor, done)

    writer = subprocess.run(
        [sys.executable, '-c', _WRITE_TO_WHAT_HAD_ENDED_AND_LEAVE, root, database, intents['the exit']],
        capture_output=True, text=True, timeout=45)
    assert writer.returncode == 0, f'the writing process failed: {writer.stderr[-2000:]}'
    assert writer.stdout.split() == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', '78'], (
        'the writing process does not read what it wrote')

    told = _what_both_services_read(journal, executor, intents)
    assert _of_the_three_written_to(told) == ['CLAIMED', 'SUBMITTED', 'SUBMITTED', 78], (
        f'services that were started on a journal an earlier process had left ({before}, and {done} since), asked '
        f'after another PROCESS took up the exit that was handed back, resolved the open whose fate was unknown '
        f'and added a proposal to the exit that had filled, are told {_of_the_three_written_to(told)}; the process '
        f'that wrote reads {writer.stdout.split()}')
    on_file = _what_both_services_read(shared(ServerOrderJournal), shared(IntentStore), intents)
    for (store, question, what), answer in on_file.items():
        assert told[store, question, what] == answer, (
            f'{store}: {question}({what!r}), asked after another PROCESS wrote to an intent that had ended before '
            f'this service was started and took work of its own: it is told {told[store, question, what]!r}, and a '
            f'connection opened afterwards {answer!r}')


# ── a decision made by a connection that knew there was nothing ──────────────
#
# In every decision above, the connection that decides knew the intent as
# PRESENT - handed back, in flight, ended. (For the executor's `create` the
# other half is there: "it knew the holding had none".) `get` tells a
# connection one thing more: that there is NO such intent. A `claim` that
# decided on that passed this file six runs in six and its package: told
# None for an intent, it made the INSERT of a first claim without looking
# again. A reads close-1: none. B claims it. A asks for it and is handed
# `UNIQUE constraint failed` where the journal's answer is "already claimed"
# - the third harm at the top of this file: for an OPEN a refusal, and for
# an EXIT the emergency journal, which claims the intent a second time.
#
# Here the claim is the third step for a connection that knew there was none
# in each way it can: it had read so, one intent or all of them at once; it
# had been told everything, and that last; it was opened when there was
# none, and asked nothing, or at work on orders of its own since; a broker
# order id for the intent was refused it for want of a claim. And against
# everything the other connection may have done with the intent by then,
# because "the id is taken" is not "already claimed" either: the other still
# has it; it lost the reply to its order; it handed the intent back, and the
# first is to take it up; it claimed the id for another account, and the
# first is refused by rule. Then the executor's two writes of an intent
# under an id it is given - an exit recovered from the reference its broker
# order carries, a stop adopted from its broker order - by a connection that
# knew the journal had no such intent, after another has made it and has
# recorded its fills.
#
# (And last, the claim from ALL states of the server journal, the one in
# which there is no such intent among them: the property that ends this
# file.)

_READ_NONE, _READ_THEM_ALL, _TOLD_EVERYTHING_AND_NONE_LAST, _OPENED_WHEN_THERE_WAS_NONE = (
    'it had read that there was none', 'it had read every intent at once, and this one was not among them',
    'it had been told everything, and that there was none last', 'it was opened when there was none and asked nothing')
_AT_WORK_SINCE_THERE_WAS_NONE, _WORKED_SINCE_THERE_WAS_NONE, _REFUSED_AN_ORDER_ID_FOR_IT = (
    'it was opened when there was none and has work of its own in flight since',
    'it was opened when there was none and has taken work of its own to its end since',
    'it had been refused a broker order id for it, for want of a claim')
_KNEW_THERE_WAS_NONE = [_READ_NONE, _READ_THEM_ALL, _TOLD_EVERYTHING_AND_NONE_LAST, _OPENED_WHEN_THERE_WAS_NONE,
                        _AT_WORK_SINCE_THERE_WAS_NONE, _WORKED_SINCE_THERE_WAS_NONE, _REFUSED_AN_ORDER_ID_FOR_IT]


def _a_server_journal_that_knows_of_no_stop(connect, knew: str) -> ServerOrderJournal:
    """A connection opened on a journal that holds an open claimed and an
    exit with its order out, left by one that is gone - and no 'stop-1' -
    which came to know that there is none in the way `knew` says."""
    earlier_life = connect(ServerOrderJournal)
    _an_open_claimed_and_an_exit_with_an_order_out(earlier_life)
    earlier_life.journal.close()
    deciding = connect(ServerOrderJournal)
    if knew == _TOLD_EVERYTHING_AND_NONE_LAST:
        for ask in _every_read_of_the_server_journal().values():
            ask(deciding)
    if knew in (_READ_NONE, _TOLD_EVERYTHING_AND_NONE_LAST):
        assert deciding.get('stop-1') is None
    elif knew == _READ_THEM_ALL:
        assert sorted(deciding.get_many(INTENTS)) == ['close-1', 'open-1']
    elif knew == _AT_WORK_SINCE_THERE_WAS_NONE:
        _orders_of_its_own(deciding, _ITS_OWN_IN_FLIGHT)
    elif knew == _WORKED_SINCE_THERE_WAS_NONE:
        _orders_of_its_own(deciding, _ITS_OWN_ENDED)
    elif knew == _REFUSED_AN_ORDER_ID_FOR_IT:
        with pytest.raises(ValueError):
            deciding.reserve_order('stop-1', 1903, 8, conid=4036812, action='SELL', quantity=40.0, is_exit=True)
    return deciding


def _has_the_stop(journal: ServerOrderJournal) -> None:
    assert journal.claim('stop-1', 'sell-40-bhp', 'U222') is True


def _lost_the_reply_to_the_stops_order(journal: ServerOrderJournal) -> None:
    _has_the_stop(journal)
    journal.reserve_order('stop-1', 1903, 8, conid=4036812, action='SELL', quantity=40.0, is_exit=True)
    journal.finish('stop-1', 'UNKNOWN', error='UNKNOWN: reply lost',
                   outcome={'reduction': {'status': 'UNKNOWN', 'order_ids': [1903]}})


def _handed_the_stop_back(journal: ServerOrderJournal) -> None:
    _has_the_stop(journal)
    journal.finish('stop-1', 'RETRYABLE', error='RETRYABLE: DEFERRED behind a working stop')


def _claimed_the_stops_id_for_another_account(journal: ServerOrderJournal) -> None:
    assert journal.claim('stop-1', 'sell-40-bhp', 'DU111') is True


# What the other connection has done with the intent by the time the first
# asks for it; the answer the first is to be given; and the intent as every
# connection reads it afterwards - its status, its account, its broker order
# ids.
_IT_IS_YOURS, _ALREADY_CLAIMED, _REFUSED_BY_RULE = (
    '"it is yours"', '"already claimed"', 'a refusal: the id is in use for another order')
_BY_THE_TIME_IT_ASKS = {
    'has it': (_has_the_stop, _ALREADY_CLAIMED, ('CLAIMED', 'U222', [])),
    'has lost the reply to its order': (
        _lost_the_reply_to_the_stops_order, _ALREADY_CLAIMED, ('UNKNOWN', 'U222', [{'orderId': 1903, 'clientId': 8}])),
    'has handed it back': (_handed_the_stop_back, _IT_IS_YOURS, ('CLAIMED', 'U222', [])),
    'has claimed the id for another account': (
        _claimed_the_stops_id_for_another_account, _REFUSED_BY_RULE, ('CLAIMED', 'DU111', [])),
}


@pytest.mark.parametrize('knew', _KNEW_THERE_WAS_NONE)
@pytest.mark.parametrize('by_then', sorted(_BY_THE_TIME_IT_ASKS))
def test_an_intent_asked_for_by_a_connection_that_knew_there_was_none_is_claimed_on_the_journal(by_then, knew):
    """The claim as the third step for a connection that knows there is NO
    such intent. Another connection claims the intent, and may go on; the
    first asks for it. Making its first claim on what it knew, it is handed
    a storage error for an id that is taken - for an exit that is the
    emergency journal, and the order sent a second time. Taking "the id is
    taken" for "already claimed", it is refused the retry of an intent that
    was handed back, and is told to reconcile an order of another account."""
    done_with_it, answer, held = _BY_THE_TIME_IT_ASKS[by_then]
    with _a_journal_of_its_own() as connect:
        deciding = _a_server_journal_that_knows_of_no_stop(connect, knew)
        other = connect(ServerOrderJournal)

        done_with_it(other)
        try:
            told = _IT_IS_YOURS if deciding.claim('stop-1', 'sell-40-bhp', 'U222') else _ALREADY_CLAIMED
        except sqlite3.Error as error:
            raise AssertionError(
                f'a connection that knew there was no such intent ({knew}) asked for it when another connection '
                f'{by_then}: it was handed a storage error ({type(error).__name__}: {error}), and the journal\'s '
                f'answer is {answer}') from error
        except ValueError:
            told = _REFUSED_BY_RULE

        assert told == answer, (
            f'a connection that knew there was no such intent ({knew}) asked for it when another connection '
            f'{by_then}: it is told {told}, and the journal\'s answer is {answer}')
        if answer == _IT_IS_YOURS:
            assert other.claim('stop-1', 'sell-40-bhp', 'U222') is False, 'one intent id, two winners'
        for journal in (deciding, other, connect(ServerOrderJournal)):
            row = journal.get('stop-1')
            assert (row['status'], row['account'], row['orders']) == held


# The executor writes an intent under an id it is GIVEN in two places, each
# after it has read that the journal has no such intent: an exit placed while
# the journal could not be written is recovered from the reference its broker
# order carries, and a stop it finds working at the broker is adopted. The
# second connection to do so is handed the intent as the journal holds it by
# then; inserting on what it had read, it is handed a storage error for an
# order that is working at the broker, or writes over what the first has
# recorded of it since.

_A_STOP_AT_THE_BROKER = {'orderId': 1908, 'totalQuantity': 40.5, 'account': 'U222', 'clientId': 7, 'permId': 990017}


def _recover_the_exit(store: IntentStore) -> dict:
    return store.restore_exit('emergency-close-1', 'orb_bhp', 4036812,
                              {'reason': 'recovered from the broker order', 'order_ids': [1907], 'quantity': 60.5})


def _adopt_the_stop(store: IntentStore) -> dict:
    return store.adopt_protective('orb_amd', 4391, dict(_A_STOP_AT_THE_BROKER), _A_BAR,
                                  broker_intent_id='the-stop-of-the-exit', ownership_epoch=3,
                                  ownership_started_at=_A_BAR.isoformat())


# The write, and the read by which the executor learns that there is no such
# intent yet.
_UNDER_AN_ID_IT_IS_GIVEN = {
    'an exit recovered from the reference its broker order carries': (
        _recover_the_exit, lambda store: store.get('emergency-close-1')),
    'a stop adopted from its broker order': (
        _adopt_the_stop, lambda store: store.all(strategy='orb_amd', conid=4391, kind='PROTECTIVE')),
}
_KNEW_THE_JOURNAL_HAD_NONE = [_READ_NONE, _READ_THEM_ALL, _TOLD_EVERYTHING_AND_NONE_LAST,
                              _OPENED_WHEN_THERE_WAS_NONE, _AT_WORK_SINCE_THERE_WAS_NONE,
                              _WORKED_SINCE_THERE_WAS_NONE]


@pytest.mark.parametrize('knew', _KNEW_THE_JOURNAL_HAD_NONE)
@pytest.mark.parametrize('which', sorted(_UNDER_AN_ID_IT_IS_GIVEN))
def test_an_intent_made_under_its_id_through_another_connection_is_handed_to_one_that_knew_there_was_none(
        which, knew):
    """The executor's decision "is it there already", as the third step. A
    connection knows that the journal has no such intent; another makes it,
    and records that its order has filled; the first makes it too. It is
    handed the intent as the journal holds it - filled - and one intent is
    on record."""
    make, read = _UNDER_AN_ID_IT_IS_GIVEN[which]
    with _a_journal_of_its_own() as connect:
        earlier_life = connect(IntentStore)
        intents = _an_exit_ended_and_one_known_only_to_the_broker(earlier_life)
        earlier_life.journal.close()
        deciding, other = connect(IntentStore), connect(IntentStore)
        if knew == _TOLD_EVERYTHING_AND_NONE_LAST:
            for ask in _every_read_of_the_executors_intents(intents).values():
                ask(deciding)
        if knew in (_READ_NONE, _TOLD_EVERYTHING_AND_NONE_LAST):
            assert not read(deciding)
        elif knew == _READ_THEM_ALL:
            assert sorted(row['intent_id'] for row in deciding.all()) == sorted(
                [intents['the exit'], intents['the open']])
        elif knew == _AT_WORK_SINCE_THERE_WAS_NONE:
            _intents_of_its_own(deciding, _ITS_OWN_IN_FLIGHT)
        elif knew == _WORKED_SINCE_THERE_WAS_NONE:
            _intents_of_its_own(deciding, _ITS_OWN_ENDED)

        made = make(other)
        other.update(made, status='FILLED', cumulative_filled=40.5)
        try:
            handed = make(deciding)
        except sqlite3.Error as error:
            raise AssertionError(
                f'{which}, by a connection that knew the journal had none ({knew}) after another connection had '
                f'made it: it was handed a storage error in place of the intent '
                f'({type(error).__name__}: {error})') from error

        assert (handed['intent_id'], handed['status'], handed['payload'].get('cumulative_filled')) == (
            made['intent_id'], 'FILLED', 40.5), (
            f'{which}, by a connection that knew the journal had none ({knew}): it is handed '
            f'{handed["intent_id"]} {handed["status"]} with {handed["payload"]}, and the journal held '
            f'{made["intent_id"]} FILLED with what another connection had recorded of it')
        for store in (deciding, other, connect(IntentStore)):
            row = store.get(made['intent_id'])
            assert (row['status'], row['payload'].get('cumulative_filled')) == ('FILLED', 40.5), (
                f'{which}: what another connection had recorded of the intent is gone - it reads {row}')
            assert [item['intent_id'] for item in store.all(
                strategy=made['strategy'], conid=made['conid'], kind=made['kind'])] == [made['intent_id']]


# And for ALL states of the server journal, the ones the property under "a
# decision made on what the connection was told" leaves out: there the intent
# is claimed before anything else happens, so the connection that makes the
# last step never knew it as absent; and between coming to know and the last
# step that connection does nothing. Here the intent may never have been
# claimed. And the connection that makes the last step has a life of its own
# before the other writes: it may have been closed and opened again; it may
# have asked; it may have worked - a claim for an intent no other step
# touches, then writes to that one and to the others, with broker order ids
# of the other client, and reads of anything; and it may have asked after
# that. Then, as there: up to three writes to the intent through the other
# connection, and the last step, the claim of the intent or a question about
# it. Where the writes drawn leave the answer what it would have been before
# them, writes are added that cannot: the other connection claims the
# intent, or discards every broker order id it can have and hands it back,
# or claims it if nobody has and reserves an order id no other operation
# does. And the claim's answer is then turned BACK by the other connection -
# the intent it took is handed back with no order out, the one it handed
# back is taken - because an answer that is right while the other has the
# intent is not thereby right once it has given the intent back: a claim
# that takes "the id is taken" for "already claimed" is.

@st.composite
def a_last_step_by_a_connection_with_a_life_of_its_own(draw):
    """(the operations; the index of the last one before the other
    connection's writes, -1 if there is none; what turns the last answer
    round: for a claim that would have been won, for one that would have
    been refused, for a question)."""
    asker, intent_id, client_id = draw(side), draw(st.sampled_from(INTENTS)), draw(st.sampled_from([7, 8]))
    other, account = 1 - asker, _ACCOUNT_OF[intent_id]
    claim = ('claim', asker, intent_id, FINGERPRINTS[INTENTS.index(intent_id) % 2], account)
    last = draw(st.sampled_from([claim, claim, ('read', asker, intent_id), ('reservations', asker, account),
                                 ('highest-order-id', asker, client_id)]))
    # The state. The intent may never have been claimed; where an operation
    # drawn claims it, it is claimed as the last step will claim it (an id in
    # use for another order is refused whatever a connection knows).
    claimed = draw(st.sampled_from([[], [('claim', draw(side), *claim[2:])]]))
    before = [('claim', op[1], *claim[2:]) if op[0] == 'claim' and op[2] == intent_id else op
              for op in draw(st.lists(st.one_of(operation, restart), max_size=6))]
    its_order = st.tuples(st.just(client_id), st.integers(min_value=1900, max_value=1903))
    reserved = draw(st.lists(st.tuples(st.just('reserve'), side, st.just(intent_id), its_order, leg), max_size=1))
    ended = draw(st.sampled_from([[], *([('finish', which, intent_id, status)] for which in (0, 1)
                                        for status in STATUSES)]))
    # The life of the connection that makes the last step, since then.
    opened = draw(st.sampled_from([[], [('restart', asker)]]))
    of_its_own = st.sampled_from(['trim-7', *(name for name in INTENTS if name != intent_id)])
    the_other_clients_order = st.tuples(st.just(15 - client_id), st.integers(min_value=1900, max_value=1903))
    work = st.one_of(
        st.tuples(st.just('claim'), st.just(asker), of_its_own, st.sampled_from(FINGERPRINTS),
                  st.sampled_from(ACCOUNTS)),
        st.tuples(st.just('reserve'), st.just(asker), of_its_own, the_other_clients_order, leg),
        st.tuples(st.just('finish'), st.just(asker), of_its_own, st.sampled_from(STATUSES)),
        st.tuples(st.just('discard'), st.just(asker), of_its_own, the_other_clients_order),
        st.tuples(st.just('read'), st.just(asker), st.sampled_from(INTENTS)),
        st.tuples(st.just('reservations'), st.just(asker), st.sampled_from(ACCOUNTS)),
        st.tuples(st.just('highest-order-id'), st.just(asker), st.sampled_from([7, 8])))
    worked = draw(st.sampled_from([[], [('claim', asker, 'trim-7', 'sell-25-cba', draw(st.sampled_from(ACCOUNTS)))]]))
    if worked:
        worked = [*worked, *draw(st.lists(work, max_size=3))]
    question = last if last != claim else draw(st.sampled_from([('read', asker, intent_id),
                                                                ('reservations', asker, account)]))
    asked_first = draw(st.sampled_from([[], [question]]))
    asked_since = draw(st.sampled_from([[], [question]]))
    written = draw(st.lists(st.one_of(
        st.tuples(st.just('reserve'), st.just(other), st.just(intent_id), its_order, leg),
        st.tuples(st.just('finish'), st.just(other), st.just(intent_id), st.sampled_from(STATUSES)),
        st.tuples(st.just('discard'), st.just(other), st.just(intent_id), its_order),
        st.just(('claim', other, *claim[2:]))), max_size=3))
    known = [*claimed, *before, *reserved, *ended, *opened, *asked_first, *worked, *asked_since]
    taken_up = [('claim', other, *claim[2:])]
    handed_back = [*(('discard', other, intent_id, (client, order))
                     for client in (7, 8) for order in range(1900, 1904)), ('finish', other, intent_id, 'RETRYABLE')]
    one_more = [*taken_up, ('reserve', other, intent_id, (client_id, 1904), (4036812, 'SELL', 20.25, True))]
    return [*known, *written, last], len(known) - 1, (taken_up, handed_back, one_more)


def _a_last_step(known: list, written: list, last: tuple) -> tuple:
    """A case of the strategy above, written out: what happened before the
    other connection's writes, those writes, and the last step - the claim
    of an intent, or a read of it. (Where the body has the other connection
    claim the intent, it claims it for the same order as the last step.)"""
    other, intent_id = 1 - last[1], last[2]
    payload = last[3:] if last[0] == 'claim' else (FINGERPRINTS[INTENTS.index(intent_id) % 2], _ACCOUNT_OF[intent_id])
    taken_up = [('claim', other, intent_id, *payload)]
    handed_back = [*(('discard', other, intent_id, (client, order))
                     for client in (7, 8) for order in range(1900, 1904)), ('finish', other, intent_id, 'RETRYABLE')]
    one_more = [*taken_up, ('reserve', other, intent_id, (7, 1904), (4036812, 'SELL', 20.25, True))]
    return [*known, *written, last], len(known) - 1, (taken_up, handed_back, one_more)


def _told_as_one_connection_would_be(operations: list) -> list:
    """What a single connection that was never closed is told by the
    operations - once two connections have been told the same, and neither
    of them a storage error."""
    one = _told_with_restarts(operations, 1)
    try:
        two = _told_with_restarts(operations, 2)
    except sqlite3.Error as error:
        raise AssertionError(
            f'{operations}: a connection was handed a storage error ({type(error).__name__}: {error}) where one '
            f'connection that was never closed is told {one!r}') from error
    for index, op in enumerate(operations):
        assert two[index] == one[index], (
            f'operation {index} {op} of {operations}: one connection that was never closed is told {one[index]!r}, '
            f'two {two[index]!r}')
    return one


# By name: nothing at all before the other connection claims the intent; the
# connection that asks for it had read that there was none; it had read so
# and has taken an order of its own, and what the other does is left to the
# body; it had ended an intent that was not there, which changes nothing and
# tells it so; and a service that restarted on an exit handed back and has
# an order of its own in flight reads the exit after the other took it up.
@example(_a_last_step([], [('claim', 1, 'close-1', 'sell-40-bhp', 'U222')],
                      ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')))
@example(_a_last_step([('read', 0, 'close-1')], [('claim', 1, 'close-1', 'sell-40-bhp', 'U222')],
                      ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')))
@example(_a_last_step([('read', 1, 'stop-1'), ('claim', 1, 'trim-7', 'sell-25-cba', 'DU111')], [],
                      ('claim', 1, 'stop-1', 'sell-40-bhp', 'U222')))
@example(_a_last_step([('finish', 0, 'close-1', 'UNKNOWN')], [('claim', 1, 'close-1', 'sell-40-bhp', 'U222')],
                      ('claim', 0, 'close-1', 'sell-40-bhp', 'U222')))
@example(_a_last_step([('claim', 0, 'close-1', 'sell-40-bhp', 'U222'), ('finish', 0, 'close-1', 'RETRYABLE'),
                       ('restart', 0), ('claim', 0, 'trim-7', 'sell-25-cba', 'DU111'),
                       ('reserve', 0, 'trim-7', (8, 1900), (3012, 'SELL', 25.75, True))],
                      [('claim', 1, 'close-1', 'sell-40-bhp', 'U222')], ('read', 0, 'close-1')))
@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(a_last_step_by_a_connection_with_a_life_of_its_own())
def test_a_claim_or_a_question_by_a_connection_with_a_life_of_its_own_is_answered_as_one_connection_would(case):
    """For ALL states of the server journal - the intent may not be there -
    however the connection that makes the last step came to them - it may
    have been opened again, have asked, have worked on other intents, have
    asked after that - and ALL writes to the intent through the other
    connection that turn the answer round: the claim of the intent, and
    every question about it, is answered as a single connection that was
    never closed answers it - like every other answer on the way there -
    and no connection is handed a storage error. And so is the claim once
    the other connection has turned its answer back."""
    operations, knew_at, (taken_up, handed_back, one_more) = case
    last = operations[-1]
    then = _told_with_restarts([*operations[:knew_at + 1], last], 1)[-1]      # the last step, had it been made then
    one = _told_with_restarts(operations, 1)
    if one[-1] == then:
        turned_round = one_more if last[0] != 'claim' else taken_up if then is True else handed_back
        operations = [*operations[:-1], *turned_round, last]
        one = _told_with_restarts(operations, 1)
    assert one[-1] != then, f'nothing changed the answer to the last step of {operations} after operation {knew_at}'

    try:
        two = _told_with_restarts(operations, 2)
    except sqlite3.Error as error:
        raise AssertionError(
            f'{operations}: a connection was handed a storage error ({type(error).__name__}: {error}) where one '
            f'connection that was never closed is told {one!r}') from error
    for index, op in enumerate(operations):
        assert two[index] == one[index], (
            f'operation {index} {op} of {operations}: one connection that was never closed is told {one[index]!r}, '
            f'two {two[index]!r}')

    if last[0] == 'claim':
        back_again = [*operations[:-1], *(handed_back if one[-1] is False else taken_up), last]
        assert _told_as_one_connection_would_be(back_again)[-1] != one[-1], (
            f'nothing turned the answer to the last step of {back_again} back')
