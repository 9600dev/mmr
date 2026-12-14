"""The durable intent store: its refusals, its compare-and-swaps, and a model of the rest.

``IntentStore`` is where the executor's "never twice" arguments are settled:

* one outstanding intent of a kind per (strategy, instrument) - every
  duplicate-order argument starts there (``create``);
* an intent's creation instant and, once set, the holding it belongs to never
  change (``update``);
* an exit request is consumed only by the worker that acted on exactly what is
  stored - successor AND captured authority (``finish_exit_request``);
* a stop found at the broker is tracked without ever being re-attributed to a
  different owner, order or holding (``adopt_protective``);
* an emergency reduction recovered from the broker is restored once
  (``restore_exit``);
* bars held are counted once each, never backwards, across restarts and outages.

Until 2026-12 the module sat outside the mutation scope, and the review deleted
three of the adoption refusals, the scope half of the compare-and-swap and the
idempotence of ``restore_exit`` without one of 1,611 executor tests failing
(S11-D74). This file states each rule directly, and then drives the store with a
Hypothesis state machine against a model that is a dictionary.
"""
import collections
import copy
import datetime as dt
import json
import os
import shutil
import sqlite3
import tempfile
from types import SimpleNamespace

import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, rule

from trader.strategy import execution_intents as execution_intents_module
from trader.strategy.execution_intents import TERMINAL, IntentStore, merge_exit_scopes, next_status, timestamp_text

OWNER, CONID = 'orb_alpha', 1111
ENTRY = dt.datetime(2026, 7, 6, 10, 39, tzinfo=dt.timezone.utc)
ENTRY_TEXT = '2026-07-06T10:39:00+00:00'
EPOCH_A, EPOCH_B = 'a' * 32, 'b' * 32


@pytest.fixture
def store(tmp_path):
    built = IntentStore(str(tmp_path / 'execution.duckdb'))
    yield built
    built.journal.close()


@pytest.fixture
def store_clock(monkeypatch):
    """``store_clock(read)``: the intent store's clock is ``read`` for the rest of the test.

    The STORE's clock and no other: the name ``time`` inside ``execution_intents`` is
    replaced, as the state machine below does. The first version of these tests replaced the
    standard library's ``time.time`` itself, which every thread of the process reads - any of
    them would have drawn a value from a test's four-value clock (2026-12-11 review).
    """
    def install(read):
        monkeypatch.setattr(execution_intents_module, 'time', SimpleNamespace(time=read))
    return install


def _stored(store, intent_id):
    """The committed row, read past the store's own cache."""
    with store.journal.transaction() as conn:
        row = conn.execute('SELECT * FROM execution_intents WHERE intent_id=?', [intent_id]).fetchone()
    return None if row is None else dict(row, payload=json.loads(row['payload']))


def _facts(row):
    """A row without its ``updated`` stamp.

    The copy a write hands back (and the one the store remembers) carries the stamp it READ,
    not the one it wrote; only a fresh read has the committed stamp. Nothing on the order
    path reads the stamp of an in-memory copy, so these tests compare everything else.
    """
    return {key: value for key, value in row.items() if key != 'updated'}


def _count(store):
    with store.journal.transaction() as conn:
        return conn.execute('SELECT COUNT(*) FROM execution_intents').fetchone()[0]


# ---------------------------------------------------------------------------
# The statuses that end an intent.
# ---------------------------------------------------------------------------

def test_the_terminal_statuses_are_these_four():
    assert TERMINAL == frozenset({'FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'})


@pytest.mark.parametrize('status', ['FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED',
                                    'CREATED', 'WAITING', 'SUBMITTING', 'UNKNOWN', 'WORKING'])
def test_every_reader_agrees_on_which_statuses_have_ended(store, status):
    """``all(active=True)``, ``create`` and ``has_pending_open`` each carry the list in their
    own form (two SQL literals and the frozenset); they must not drift apart."""
    ended = status in {'FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'}
    first = store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT), status=status)
    assert [row['intent_id'] for row in store.all(active=True)] == ([] if ended else [first['intent_id']])
    assert store.has_pending_open(OWNER, CONID) is (not ended)
    second = store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT))
    assert (second['intent_id'] != first['intent_id']) is ended
    assert _count(store) == (2 if ended else 1)


# ---------------------------------------------------------------------------
# create: one outstanding intent of a kind per owned instrument.
# ---------------------------------------------------------------------------

def test_a_second_claim_returns_the_outstanding_intent_instead_of_another(store, store_clock):
    clock = iter([1000.0, 1000.5, 2000.0, 2000.5])
    store_clock(lambda: next(clock))
    first = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, quantity=140.0), status='WAITING')
    again = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts='2026-07-06T11:00:00+00:00', quantity=1.0))
    assert again == first and _count(store) == 1
    assert first['intent_id'].startswith('auto-') and len(first['intent_id']) == 37
    assert first == dict(intent_id=first['intent_id'], strategy=OWNER, conid=CONID, kind='CLOSE', status='WAITING',
                         payload=dict(bar_ts=ENTRY_TEXT, quantity=140.0, intent_created_at=1000.0), updated=1000.5)


def test_a_claim_is_new_by_default_created_and_does_not_edit_the_callers_payload(store):
    payload = dict(bar_ts=ENTRY_TEXT)
    intent = store.create(OWNER, CONID, 'OPEN', payload)
    assert intent['status'] == 'CREATED' and payload == dict(bar_ts=ENTRY_TEXT)
    assert _stored(store, intent['intent_id'])['payload'] == intent['payload']


@pytest.mark.parametrize('other', [('vwap_bravo', CONID, 'CLOSE'), (OWNER, 2222, 'CLOSE'), (OWNER, CONID, 'OPEN'),
                                   (OWNER, CONID, 'PROTECTIVE')])
def test_another_owner_instrument_or_kind_has_its_own_claim(store, other):
    mine = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))
    theirs = store.create(*other, dict(bar_ts=ENTRY_TEXT))
    assert theirs['intent_id'] != mine['intent_id']
    assert (theirs['strategy'], theirs['conid'], theirs['kind']) == other
    assert store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))['intent_id'] == mine['intent_id']


def test_two_processes_share_the_one_claim(tmp_path):
    path = str(tmp_path / 'execution.duckdb')
    first, second = IntentStore(path), IntentStore(path)
    try:
        mine = first.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT))
        theirs = second.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT))
        assert theirs['intent_id'] == mine['intent_id']
        assert second.get(mine['intent_id']) == mine and second.get('auto-nobody') is None
    finally:
        first.journal.close()
        second.journal.close()


# ---------------------------------------------------------------------------
# update: merges into the committed row; some facts never change.
# ---------------------------------------------------------------------------

def test_a_stale_copy_cannot_erase_what_was_written_after_it_was_read(store, store_clock):
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT), status='WAITING')
    stale = copy.deepcopy(intent)
    store.update(intent, status='SUBMITTING', proposal_id=7)
    store_clock(lambda: 5000.0)
    store.update(stale, order_ids=[71])
    committed = _stored(store, intent['intent_id'])
    assert committed['status'] == 'SUBMITTING', 'an update without a status keeps the committed one'
    assert committed['payload']['proposal_id'] == 7 and committed['payload']['order_ids'] == [71]
    assert committed['updated'] == 5000.0
    assert _facts(stale) == _facts(committed), 'the caller\'s copy is brought up to the committed row'
    assert [_facts(row) for row in store.cached()] == [_facts(committed)]


def test_the_creation_instant_of_an_intent_cannot_be_rewritten(store):
    intent = store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT))
    created = intent['payload']['intent_created_at']
    store.update(intent, intent_created_at=created, note='the same value is not a change')
    with pytest.raises(ValueError, match='creation timestamp is immutable'):
        store.update(intent, status='RESOLVED', intent_created_at=created + 1)
    committed = _stored(store, intent['intent_id'])
    assert committed['payload']['intent_created_at'] == created and committed['status'] == 'CREATED'
    assert committed['payload']['note'] == 'the same value is not a change'


@pytest.mark.parametrize('field, value', [('ownership_epoch', EPOCH_B), ('ownership_epoch', None),
                                          ('ownership_started_at', 99.0), ('ownership_started_at', None)])
def test_the_holding_an_execution_belongs_to_cannot_be_changed_once_set(store, field, value):
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))
    store.update(intent, ownership_epoch=EPOCH_A, ownership_started_at=10.0)    # unset -> set is allowed
    store.update(intent, ownership_epoch=EPOCH_A, ownership_started_at=10.0, quantity=5.0)
    with pytest.raises(ValueError, match='ownership binding is immutable'):
        store.update(intent, status='WORKING', **{field: value})
    committed = _stored(store, intent['intent_id'])
    assert (committed['payload']['ownership_epoch'], committed['payload']['ownership_started_at']) == (EPOCH_A, 10.0)
    assert committed['status'] == 'CREATED' and committed['payload']['quantity'] == 5.0


# ---------------------------------------------------------------------------
# update: an intent that has finished stays finished (owner decision 64,
# BUG-117 / BUG-118). `create` keeps one outstanding intent of a kind per
# holding; a finished intent made outstanding again, beside the one created
# since, gave the holding two - and the executor decides what to send from
# "the outstanding intent of this kind".
# ---------------------------------------------------------------------------

_EVERY_STATUS = ['CREATED', 'WAITING', 'SUBMITTING', 'UNKNOWN', 'WORKING', 'FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED']
_ENDED = ['FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED']
_NOT_ENDED = ['CREATED', 'WAITING', 'SUBMITTING', 'UNKNOWN', 'WORKING']


def test_where_a_status_may_go_for_every_pair_of_the_nine_and_for_no_status_asked():
    """The whole table, written out: 20 of the 81 pairs keep the stored status - an ended one
    asked to become one that has not ended - and every other pair takes the one asked for."""
    kept = set()
    for stored in _EVERY_STATUS:
        assert next_status(stored, None) == stored and next_status(stored, '') == stored
        for asked in _EVERY_STATUS:
            answer = next_status(stored, asked)
            if stored in _ENDED and asked in _NOT_ENDED:
                assert answer == stored, f'{stored} was made {answer} again'
                kept.add((stored, asked))
            else:
                assert answer == asked, f'{stored} asked to become {asked} is {answer}'
    assert len(kept) == 20
    assert set(_ENDED) == TERMINAL and set(_ENDED) | set(_NOT_ENDED) == set(_EVERY_STATUS)


@pytest.mark.parametrize('asked', _NOT_ENDED)
@pytest.mark.parametrize('ended', _ENDED)
def test_a_finished_intent_stays_finished_and_the_rest_of_the_write_is_kept(store, store_clock, ended, asked):
    """The status is not taken; the other fields of the same call are written; and the caller
    can see it - its copy carries the stored status after the call."""
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))
    store.update(intent, status=ended, cumulative_filled=0.0)
    stale = copy.deepcopy(intent)
    store_clock(lambda: 7000.0)
    store.update(stale, status=asked, cumulative_filled=40.0, order_ids=[71])
    committed = _stored(store, intent['intent_id'])
    assert committed['status'] == ended, f'{ended} was made {committed["status"]} again'
    assert committed['payload']['cumulative_filled'] == 40.0 and committed['payload']['order_ids'] == [71]
    assert committed['updated'] == 7000.0
    assert stale['status'] == ended and _facts(stale) == _facts(committed)
    assert [_facts(row) for row in store.cached()] == [_facts(committed)]
    assert store.all(strategy=OWNER, conid=CONID, kind='CLOSE', active=True) == []
    successor = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))
    assert successor['intent_id'] != intent['intent_id'], 'the finished intent still held the claim'


@pytest.mark.parametrize('later', _ENDED)
@pytest.mark.parametrize('ended', _ENDED)
def test_a_finished_intent_may_still_become_another_finished_one(store, ended, later):
    """A CANCELLED order whose late fill completes it reads FILLED."""
    intent = store.create(OWNER, CONID, 'PROTECTIVE', dict(bar_ts=ENTRY_TEXT))
    store.update(intent, status=ended)
    store.update(intent, status=later, cumulative_filled=140.0)
    committed = _stored(store, intent['intent_id'])
    assert committed['status'] == later == intent['status']
    assert committed['payload']['cumulative_filled'] == 140.0


@pytest.mark.parametrize('asked', _EVERY_STATUS)
@pytest.mark.parametrize('held', _NOT_ENDED)
def test_an_intent_that_has_not_finished_takes_the_status_it_is_asked_to(store, held, asked):
    intent = store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT), status=held)
    store.update(intent, status=asked)
    assert _stored(store, intent['intent_id'])['status'] == asked == intent['status']


def test_an_origin_can_be_recorded_while_no_holding_is_bound_yet(store):
    intent = store.create(OWNER, CONID, 'PROTECTIVE', dict(bar_ts=ENTRY_TEXT))
    store.update(intent, ownership_started_at=10.0)
    store.update(intent, ownership_started_at=11.0)
    assert _stored(store, intent['intent_id'])['payload']['ownership_started_at'] == 11.0


# ---------------------------------------------------------------------------
# all / get / cached / has_pending_open.
# ---------------------------------------------------------------------------

def test_intents_are_listed_by_last_update_and_filtered_exactly(store, store_clock):
    clock = [100.0]
    store_clock(lambda: clock[0])
    made = {}
    for name, (strategy, conid, kind, status) in dict(
            a=(OWNER, CONID, 'OPEN', 'FILLED'), b=(OWNER, CONID, 'CLOSE', 'WAITING'),
            c=(OWNER, 2222, 'OPEN', 'WORKING'), d=('vwap_bravo', CONID, 'OPEN', 'CREATED')).items():
        clock[0] += 1
        made[name] = store.create(strategy, conid, kind, dict(bar_ts=ENTRY_TEXT), status=status)['intent_id']
    clock[0] += 1
    store.update(store.get(made['a']), note='touched last')

    def listed(**filters):
        return [next(name for name, value in made.items() if value == row['intent_id'])
                for row in store.all(**filters)]

    assert listed() == ['b', 'c', 'd', 'a']
    assert listed(strategy=OWNER) == ['b', 'c', 'a'] and listed(conid=CONID) == ['b', 'd', 'a']
    assert listed(kind='OPEN') == ['c', 'd', 'a'] and listed(strategy=OWNER, conid=CONID, kind='OPEN') == ['a']
    assert listed(active=True) == ['b', 'c', 'd'] and listed(kind='OPEN', active=True) == ['c', 'd']
    assert listed(strategy='nobody') == [] and listed(conid=0) == []


def test_two_intents_updated_at_the_same_instant_are_listed_by_identity(store, store_clock):
    store_clock(lambda: 100.0)
    ids = sorted(store.restore_exit(name, OWNER, CONID, dict(bar_ts=ENTRY_TEXT))['intent_id']
                 for name in ('emergency-b', 'emergency-c', 'emergency-a'))
    assert [row['intent_id'] for row in store.all()] == ids == ['emergency-a', 'emergency-b', 'emergency-c']


def test_the_cache_serves_the_last_durable_observations_through_a_journal_outage(store, monkeypatch):
    opening = store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT), status='SUBMITTING')
    closing = store.create(OWNER, 2222, 'CLOSE', dict(bar_ts=ENTRY_TEXT), status='WAITING')

    def unavailable():
        raise OSError('journal unavailable')

    monkeypatch.setattr(store.journal, 'transaction', unavailable)
    with pytest.raises(OSError):
        store.all()
    cached = store.cached()
    assert sorted(row['intent_id'] for row in cached) == sorted([opening['intent_id'], closing['intent_id']])
    cached[0]['payload']['edited'] = True                   # a copy: editing it edits nothing durable
    assert all('edited' not in row['payload'] for row in store.cached())
    assert store.has_pending_open(OWNER, CONID) is True
    assert store.has_pending_open(OWNER, 2222) is False, 'a CLOSE is not a pending entry'
    assert store.has_pending_open('vwap_bravo', CONID) is False


def test_what_a_worker_does_to_its_own_copy_afterwards_is_not_what_the_store_remembers(store):
    """The cache is the last DURABLE observation. A worker that goes on editing the intent it
    was handed - before it has written anything - has not changed what a reader is served
    during an outage (the competing-close check and the pending-entry check read exactly that)."""
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, order_ids=[71]), status='WORKING')
    store.update(intent, cumulative_filled=40.0)
    intent['status'] = 'FILLED'
    intent['payload']['order_ids'].append(72)
    intent['payload']['never_written'] = True
    remembered, = store.cached()
    assert _facts(remembered) == _facts(_stored(store, intent['intent_id']))
    assert remembered['status'] == 'WORKING' and remembered['payload']['order_ids'] == [71]
    assert 'never_written' not in remembered['payload']


def test_a_restarted_store_knows_nothing_until_it_has_read_the_journal(tmp_path):
    path = str(tmp_path / 'execution.duckdb')
    first = IntentStore(path)
    first.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT), status='WORKING')
    first.journal.close()
    restarted = IntentStore(path)
    try:
        assert restarted.cached() == [] and restarted.has_pending_open(OWNER, CONID) is False
        assert len(restarted.all()) == 1
        assert restarted.has_pending_open(OWNER, CONID) is True
    finally:
        restarted.journal.close()


# ---------------------------------------------------------------------------
# finish_exit_request: the compare-and-swap on successor AND captured authority.
# ---------------------------------------------------------------------------

SCOPE = {'positions': [{'entry_bar_ts': ENTRY_TEXT, 'proposal_id': 100}], 'openings': {}}
GROWN = {'positions': [], 'openings': {'auto-add': {'entry_bar_ts': '2026-07-06T10:45:00+00:00', 'proposal_id': None}}}


def _terminal_close(store, **payload):
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, exit_request_active=True, **payload),
                          status='WAITING')
    store.update(intent, status='CANCELLED', order_ids=[71], cumulative_filled=40.0)
    return intent


@pytest.mark.parametrize('seen', [SCOPE, None], ids=['the-worker-saw-an-explicit-request', 'the-worker-saw-a-timer'])
def test_an_exit_request_is_not_consumed_once_its_authority_has_grown(store, seen):
    """The worker read the request, decided it was fulfilled, and meanwhile a fresh SELL
    added an entry that was still filling. Consuming the request on the stale read would
    leave those shares with nobody asking for them to be sold.

    Also when what the worker read carried NO captured authority (a timer's request): the
    explicit SELL that arrived since is exactly the authority it has not seen. Skipping the
    comparison in that case passed every direct test and was caught only by the store's
    state machine - a sample, not a pin (2026-12-10 review)."""
    intent = _terminal_close(store, explicit_exit_scope=copy.deepcopy(seen))
    worker_copy = copy.deepcopy(store.get(intent['intent_id']))
    store.retain_exit_scope(store.get(intent['intent_id']), copy.deepcopy(GROWN))

    assert store.finish_exit_request(worker_copy, None) is False

    committed = _stored(store, intent['intent_id'])
    assert committed['payload']['exit_request_active'] is True
    assert committed['payload']['explicit_exit_scope'] == merge_exit_scopes(seen, GROWN)
    assert worker_copy['payload']['explicit_exit_scope'] == seen, 'a refused swap does not refresh the copy'


def test_an_exit_request_is_not_consumed_once_a_newer_request_has_been_retained(store):
    intent = _terminal_close(store)
    worker_copy = copy.deepcopy(store.get(intent['intent_id']))
    newer = dict(request_id='due-B', bar_ts='2026-07-06T11:00:00+00:00', reason='B is due',
                 entry_bar_ts=ENTRY_TEXT, policy_entry_bar_ts=ENTRY_TEXT)
    store.retain_exit_successor(store.get(intent['intent_id']), newer)

    assert store.finish_exit_request(worker_copy, None) is False
    assert store.finish_exit_request(worker_copy, 'another-token') is False
    assert _stored(store, intent['intent_id'])['payload']['successor_exit']['request_id'] == 'due-B'
    assert _stored(store, intent['intent_id'])['payload']['exit_request_active'] is True


@pytest.mark.parametrize('scope', [None, SCOPE], ids=['timer', 'explicit'])
def test_a_fulfilled_exit_request_is_consumed_and_the_broker_history_is_left_alone(store, store_clock, scope):
    intent = _terminal_close(store, explicit_exit_scope=copy.deepcopy(scope))
    request = dict(request_id='due-B', bar_ts='2026-07-06T11:00:00+00:00', reason='B is due',
                   entry_bar_ts=ENTRY_TEXT, policy_entry_bar_ts=None)
    store.retain_exit_successor(intent, request)
    worker_copy = copy.deepcopy(store.get(intent['intent_id']))
    store_clock(lambda: 7000.0)

    assert store.finish_exit_request(worker_copy, 'due-B') is True

    committed = _stored(store, intent['intent_id'])
    assert committed['payload']['exit_request_active'] is False and committed['payload']['successor_exit'] is None
    assert (committed['status'], committed['payload']['order_ids'], committed['payload']['cumulative_filled']) \
        == ('CANCELLED', [71], 40.0)
    assert committed['payload']['explicit_exit_scope'] == scope and committed['updated'] == 7000.0
    assert _facts(worker_copy) == _facts(committed)
    assert [_facts(row) for row in store.cached()] == [_facts(committed)]
    assert store.finish_exit_request(worker_copy, 'due-B') is False, 'the token is spent'


# ---------------------------------------------------------------------------
# retain_exit_scope / retain_exit_successor.
# ---------------------------------------------------------------------------

def test_retained_authority_is_merged_into_the_committed_request_not_a_stale_copy(store, store_clock):
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, exit_request_active=False), status='WAITING')
    stale = copy.deepcopy(intent)
    store.retain_exit_scope(intent, copy.deepcopy(SCOPE))
    store_clock(lambda: 8000.0)
    store.retain_exit_scope(stale, copy.deepcopy(GROWN))
    committed = _stored(store, intent['intent_id'])
    assert committed['payload']['explicit_exit_scope'] == merge_exit_scopes(SCOPE, GROWN)
    assert committed['payload']['exit_request_active'] is True and committed['updated'] == 8000.0
    assert _facts(stale) == _facts(committed) and _facts(committed) in [_facts(row) for row in store.cached()]


def _request(request_id, entry, policy):
    return dict(request_id=request_id, bar_ts='2026-07-06T11:00:00+00:00', reason=request_id,
                entry_bar_ts=entry, policy_entry_bar_ts=policy)


OLD_ENTRY, NEW_ENTRY = '2026-07-06T10:00:00+00:00', '2026-07-06T10:39:00+00:00'


@pytest.mark.parametrize('first, second, kept', [
    (None, ('A', NEW_ENTRY, NEW_ENTRY), 'A'),                               # nothing retained yet
    (('A', OLD_ENTRY, OLD_ENTRY), ('B', NEW_ENTRY, NEW_ENTRY), 'B'),        # a newer entry's request replaces
    (('B', NEW_ENTRY, NEW_ENTRY), ('A', OLD_ENTRY, OLD_ENTRY), 'B'),        # ...never the reverse
    (('A', NEW_ENTRY, NEW_ENTRY), ('again', NEW_ENTRY, NEW_ENTRY), 'A'),    # the same request again
    (('timer', NEW_ENTRY, NEW_ENTRY), ('explicit', NEW_ENTRY, None), 'explicit'),   # an explicit SELL widens it
], ids=['first', 'newer-entry', 'older-entry', 'repeat', 'explicit-over-timer'])
def test_which_exit_request_is_kept_for_after_the_current_attempt(store, first, second, kept):
    intent = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, policy_entry_bar_ts=OLD_ENTRY,
                                                      exit_request_active=False), status='WORKING')
    if first is not None:
        store.retain_exit_successor(intent, _request(*first))
    before = _stored(store, intent['intent_id'])
    passed = _request(*second)
    store.retain_exit_successor(intent, passed)
    committed = _stored(store, intent['intent_id'])
    assert committed['payload']['successor_exit']['request_id'] == kept
    assert committed['payload']['exit_request_active'] is True
    assert passed == _request(*second), 'the caller\'s request is not edited'
    if kept != second[0]:
        assert committed == before, 'a request that is not retained writes nothing'
    assert _facts(intent) == _facts(committed)


def test_a_timer_cannot_narrow_an_explicit_exit_request(store):
    """Once the pending close (or the request already retained) is explicit - bound to no
    entry policy - a later timer's request is retained as explicit too."""
    explicit_close = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT, policy_entry_bar_ts=None),
                                  status='WORKING')
    store.retain_exit_successor(explicit_close, _request('timer', NEW_ENTRY, NEW_ENTRY))
    assert _stored(store, explicit_close['intent_id'])['payload']['successor_exit']['policy_entry_bar_ts'] is None

    timer_close = store.create(OWNER, 2222, 'CLOSE', dict(bar_ts=ENTRY_TEXT, policy_entry_bar_ts=OLD_ENTRY),
                               status='WORKING')
    store.retain_exit_successor(timer_close, _request('explicit', OLD_ENTRY, None))
    store.retain_exit_successor(timer_close, _request('later timer', NEW_ENTRY, NEW_ENTRY))
    retained = _stored(store, timer_close['intent_id'])['payload']['successor_exit']
    assert (retained['request_id'], retained['entry_bar_ts'], retained['policy_entry_bar_ts']) \
        == ('later timer', NEW_ENTRY, None)


# ---------------------------------------------------------------------------
# restore_exit: once.
# ---------------------------------------------------------------------------

def test_restoring_an_emergency_reduction_twice_leaves_what_was_learned_since(store, store_clock):
    """Every management pass that still sees the order at the broker restores it again. A
    restore that replaced the row would reset its status, forget the order ids found since
    and drop the exit request retained on it."""
    store_clock(lambda: 100.0)
    identity = 'emergency-18f0a-0123456789ab-epoch-' + EPOCH_A
    first = store.restore_exit(identity, OWNER, CONID, dict(bar_ts=ENTRY_TEXT, order_ids=[], emergency=True,
                                                            ownership_epoch=EPOCH_A))
    assert first == dict(intent_id=identity, strategy=OWNER, conid=CONID, kind='CLOSE', status='WORKING',
                         payload=dict(bar_ts=ENTRY_TEXT, order_ids=[], emergency=True, ownership_epoch=EPOCH_A),
                         updated=100.0)
    store.update(first, status='FILLED', order_ids=[88], cumulative_filled=140.0)
    store.retain_exit_successor(first, _request('due-B', NEW_ENTRY, None))
    learned = _stored(store, identity)

    again = store.restore_exit(identity, 'vwap_bravo', 2222, dict(bar_ts='2026-07-06T12:00:00+00:00', order_ids=[]))

    assert again == learned == _stored(store, identity) and _count(store) == 1
    assert again['status'] == 'FILLED' and again['payload']['order_ids'] == [88]
    assert again['payload']['successor_exit']['request_id'] == 'due-B'


def test_a_restored_reduction_stands_beside_the_outstanding_close_claim(store):
    """``restore_exit`` inserts past the one-claim rule on purpose: the order exists at the
    broker whatever the journal holds. A later claim then joins one of the outstanding two."""
    durable = store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT), status='WAITING')
    restored = store.restore_exit('emergency-1', OWNER, CONID, dict(bar_ts=ENTRY_TEXT, order_ids=[88]))
    assert {row['intent_id'] for row in store.all(kind='CLOSE', active=True)} \
        == {durable['intent_id'], restored['intent_id']}
    assert store.create(OWNER, CONID, 'CLOSE', dict(bar_ts=ENTRY_TEXT))['intent_id'] \
        in {durable['intent_id'], restored['intent_id']}
    assert _count(store) == 2


# ---------------------------------------------------------------------------
# adopt_protective: a stop found at the broker is never re-attributed.
# ---------------------------------------------------------------------------

STOP = dict(orderId=991, account='DU123', clientId=7, permId=4711, totalQuantity=70)


def _adopt(store, **overrides):
    arguments = dict(broker_intent_id='protective:external-991', ownership_epoch=EPOCH_A,
                     ownership_started_at=10.0, attribution_unresolved=False)
    arguments.update(overrides)
    return store.adopt_protective(OWNER, CONID, dict(STOP), ENTRY, **arguments)


def test_the_adoption_identity_of_a_physical_stop_is_stable():
    """The key under which an adopted stop is tracked is derived from the strategy, the
    instrument, the broker's own identity of the order and the entry instant - and is kept
    byte for byte across upgrades, or yesterday's adopted stop becomes a stranger today."""
    assert IntentStore.protective_identity(OWNER, CONID, STOP, ENTRY_TEXT) \
        == 'adopt-b2a7eb09172012e8b190e055ff4f4e5f2cb2227e58674e7237966345e86f149d'
    assert IntentStore.protective_identity(OWNER, CONID, dict(orderId=991), ENTRY_TEXT) \
        == 'adopt-d46c1b2f06adcbbc7fc4d368f533756e0a38927eeb2778a9206d49ad53345af1'
    base = IntentStore.protective_identity(OWNER, CONID, STOP, ENTRY_TEXT)
    for changed in (dict(STOP, orderId=992), dict(STOP, permId=4712), dict(STOP, clientId=8),
                    dict(STOP, account='DU124')):
        assert IntentStore.protective_identity(OWNER, CONID, changed, ENTRY_TEXT) != base
    assert IntentStore.protective_identity('vwap_bravo', CONID, STOP, ENTRY_TEXT) != base
    assert IntentStore.protective_identity(OWNER, 2222, STOP, ENTRY_TEXT) != base
    assert IntentStore.protective_identity(OWNER, CONID, STOP, '2026-07-06T10:40:00+00:00') != base
    assert IntentStore.protective_identity(OWNER, CONID, dict(STOP, totalQuantity=1), ENTRY_TEXT) == base


@pytest.mark.parametrize('unresolved, status', [(False, 'WORKING'), (True, 'UNKNOWN')])
def test_an_adopted_stop_is_tracked_as_a_protective_intent(store, store_clock, unresolved, status):
    store_clock(lambda: 300.0)
    adopted = _adopt(store, attribution_unresolved=unresolved)
    assert adopted == dict(
        intent_id=IntentStore.protective_identity(OWNER, CONID, STOP, ENTRY_TEXT), strategy=OWNER, conid=CONID,
        kind='PROTECTIVE', status=status, updated=300.0,
        payload=dict(bar_ts=ENTRY_TEXT, order_ids=[991], quantity=70.0, adopted=True,
                     broker_intent_id='protective:external-991', ownership_epoch=EPOCH_A,
                     ownership_started_at=10.0, attribution_unresolved=unresolved))
    assert _stored(store, adopted['intent_id']) == adopted and store.cached() == [adopted]


def test_observing_an_adopted_stop_again_changes_nothing_and_adds_nothing(store):
    first = _adopt(store)
    again = _adopt(store, existing=copy.deepcopy(first))
    fresh = _adopt(store)
    assert again['payload'] == first['payload'] == fresh['payload']
    assert again['intent_id'] == first['intent_id'] == fresh['intent_id'] and _count(store) == 1


def test_a_row_without_a_quantity_or_a_reference_is_still_adoptable(store):
    adopted = store.adopt_protective(OWNER, CONID, dict(orderId='991'), pd.Timestamp('2026-07-06 10:39:00'))
    assert adopted['intent_id'] == IntentStore.protective_identity(OWNER, CONID, dict(orderId='991'), ENTRY_TEXT)
    assert adopted['payload'] == dict(bar_ts=ENTRY_TEXT, order_ids=[991], quantity=0.0, adopted=True,
                                      broker_intent_id='', ownership_epoch=None, ownership_started_at=None,
                                      attribution_unresolved=False)
    assert adopted['status'] == 'WORKING'


@pytest.mark.parametrize('claim', [
    lambda store: store.create(OWNER, CONID, 'PROTECTIVE', dict(bar_ts=ENTRY_TEXT, order_ids=[991],
                                                               broker_intent_id='protective:external-991')),
    lambda store: store.restore_exit('emergency-1', OWNER, CONID, dict(bar_ts=ENTRY_TEXT, adopted=True,
                                                                       broker_intent_id='protective:external-991')),
    lambda store: store.adopt_protective('vwap_bravo', CONID, dict(STOP), ENTRY,
                                         broker_intent_id='protective:external-991'),
    lambda store: store.adopt_protective(OWNER, 2222, dict(STOP), ENTRY, broker_intent_id='protective:external-991'),
], ids=['our-own-submitted-stop', 'a-close', 'another-strategys-stop', 'another-instruments-stop'])
def test_adoption_never_takes_over_an_intent_that_is_not_this_adopted_stop(store, claim):
    """Fills of whatever is adopted reduce THIS strategy's holding of THIS instrument. An
    intent that is somebody else's, another instrument's, another kind, or a stop the
    executor submitted itself is refused - and left exactly as it was."""
    existing = claim(store)
    before = _stored(store, existing['intent_id'])
    with pytest.raises(ValueError, match='identity conflicts with an existing intent'):
        _adopt(store, existing=copy.deepcopy(existing))
    assert _stored(store, existing['intent_id']) == before and _count(store) == 1


def test_an_adopted_stop_cannot_change_its_broker_identity(store):
    adopted = _adopt(store, broker_intent_id='protective:external-991')
    before = _stored(store, adopted['intent_id'])
    with pytest.raises(ValueError, match='protective broker identity changed'):
        _adopt(store, existing=copy.deepcopy(adopted), broker_intent_id='protective:external-992')
    assert _stored(store, adopted['intent_id']) == before


def test_a_legacy_adoption_without_a_broker_reference_must_match_its_historical_key(store):
    legacy = store.adopt_protective(OWNER, CONID, dict(STOP), ENTRY, ownership_epoch=EPOCH_A)
    assert legacy['payload']['broker_intent_id'] == ''
    other_order = dict(STOP, orderId=992)
    with pytest.raises(ValueError, match='legacy protective identity requires reconciliation'):
        store.adopt_protective(OWNER, CONID, other_order, ENTRY, existing=copy.deepcopy(legacy))
    # The same physical order may be enriched with the reference the broker now reports.
    enriched = store.adopt_protective(OWNER, CONID, dict(STOP), ENTRY, existing=copy.deepcopy(legacy),
                                      broker_intent_id='protective:external-991', ownership_epoch=EPOCH_A)
    assert enriched['payload']['broker_intent_id'] == 'protective:external-991'
    assert enriched['intent_id'] == legacy['intent_id']


def test_a_stop_whose_ownership_is_unproven_is_never_resolved_onto_another_holding(store):
    """The stop was seen before its holding could be proven (epoch A recorded, unresolved).
    Proof that names holding B must not release it: its fills would then be taken from B.
    Nor may "proof" that names no holding at all: the stop would be released as resolved -
    cancellable, its fills applied - on the word of a caller that could not say whose it is."""
    unresolved = _adopt(store, attribution_unresolved=True, ownership_epoch=EPOCH_A)
    before = _stored(store, unresolved['intent_id'])
    for proof in (dict(ownership_epoch=EPOCH_B, ownership_started_at=20.0),
                  dict(ownership_epoch=None, ownership_started_at=None)):
        with pytest.raises(ValueError, match='belongs to a different ownership epoch'):
            _adopt(store, existing=copy.deepcopy(unresolved), **proof)
        assert _stored(store, unresolved['intent_id']) == before and before['status'] == 'UNKNOWN'

    passed = copy.deepcopy(unresolved)
    resolved = _adopt(store, existing=passed, ownership_epoch=EPOCH_A)
    assert (resolved['status'], resolved['payload']['attribution_unresolved']) == ('WORKING', False)
    assert resolved['payload']['ownership_epoch'] == EPOCH_A
    assert _facts(passed) == _facts(resolved), 'the caller\'s copy is brought up to the committed row'


def test_proof_of_ownership_fills_in_a_holding_that_was_never_recorded(store):
    unknown = _adopt(store, attribution_unresolved=True, ownership_epoch=None, ownership_started_at=None)
    assert unknown['status'] == 'UNKNOWN' and unknown['payload']['ownership_epoch'] is None
    resolved = _adopt(store, existing=copy.deepcopy(unknown), ownership_epoch=EPOCH_B, ownership_started_at=20.0)
    assert resolved['status'] == 'WORKING' and resolved['payload']['attribution_unresolved'] is False
    assert (resolved['payload']['ownership_epoch'], resolved['payload']['ownership_started_at']) == (EPOCH_B, 20.0)


def test_a_later_ambiguous_sighting_does_not_unprove_a_bound_stop_but_does_hold_an_unbound_one(store):
    bound = _adopt(store)
    again = _adopt(store, existing=copy.deepcopy(bound), attribution_unresolved=True, ownership_epoch=None)
    assert again['status'] == 'WORKING' and again['payload']['attribution_unresolved'] is False
    assert again['payload']['ownership_epoch'] == EPOCH_A

    unbound = store.adopt_protective(OWNER, 2222, dict(STOP), ENTRY, broker_intent_id='protective:external-991')
    assert unbound['status'] == 'WORKING' and unbound['payload']['ownership_epoch'] is None
    held = store.adopt_protective(OWNER, 2222, dict(STOP), ENTRY, broker_intent_id='protective:external-991',
                                  existing=copy.deepcopy(unbound), attribution_unresolved=True)
    assert held['status'] == 'UNKNOWN' and held['payload']['attribution_unresolved'] is True


def test_a_stop_that_is_bound_and_proven_keeps_its_holding_when_it_is_seen_again_for_another(store):
    """The third state of the same rule. An UNPROVEN stop refuses proof that names another
    holding (above); a stop whose holding was never recorded takes the one it is given
    (above). A stop that is already BOUND and PROVEN - holding A, origin 10.0 - and is then
    seen again by a caller that names holding B keeps A: its fills reduce the holding it was
    proven for, and no later sighting moves them to another.

    No caller in the executor names a different holding for a bound stop today, which is why
    rebinding it passed every test of this package and the 96 pre-existing files that reach
    the executor (2026-12-11 review). The store is where it is decided, whoever calls.
    """
    bound = _adopt(store)
    assert (bound['status'], bound['payload']['ownership_epoch'], bound['payload']['ownership_started_at']) \
        == ('WORKING', EPOCH_A, 10.0)
    before = _stored(store, bound['intent_id'])

    again = _adopt(store, existing=copy.deepcopy(bound), ownership_epoch=EPOCH_B, ownership_started_at=20.0)

    assert again['payload']['ownership_epoch'] == EPOCH_A, 'the stop was re-attributed to holding B'
    assert again['payload']['ownership_started_at'] == 10.0
    assert (again['status'], again['payload']['attribution_unresolved']) == ('WORKING', False)
    assert _facts(_stored(store, bound['intent_id'])) == _facts(before) and _count(store) == 1


# ---------------------------------------------------------------------------
# submitted_recently: the cooldown's durable half.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('kind, status, payload, expected', [
    ('OPEN', 'WORKING', dict(submitted_at=950.0), True),
    ('OPEN', 'FILLED', dict(submitted_at=950.0), True),
    ('OPEN', 'UNKNOWN', dict(submitted_at=900.5), True),
    ('OPEN', 'WORKING', dict(submitted_at=900.0), False),           # exactly the window ago: no longer inside
    ('OPEN', 'WORKING', dict(), False),                              # never submitted
    ('OPEN', 'REJECTED', dict(submitted_at=950.0), False),           # refused: it used no capacity
    ('OPEN', 'RESOLVED', dict(submitted_at=950.0, never_submitted=True), False),
    ('OPEN', 'RESOLVED', dict(submitted_at=950.0), True),            # resolved by an operator: it may have traded
    ('OPEN', 'RESOLVED', dict(submitted_at=950.0, never_submitted=1), True),    # only a proven True counts
    ('CLOSE', 'WORKING', dict(submitted_at=950.0), False),           # a close holds no cooldown
])
def test_which_submissions_still_hold_the_cooldown(store, store_clock, kind, status, payload, expected):
    store_clock(lambda: 1000.0)
    store.create(OWNER, CONID, kind, dict(bar_ts=ENTRY_TEXT, **payload), status=status)
    store.create('vwap_bravo', CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT, submitted_at=999.0), status='WORKING')
    store.create(OWNER, 2222, 'OPEN', dict(bar_ts=ENTRY_TEXT, submitted_at=999.0), status='WORKING')
    assert store.submitted_recently(OWNER, CONID, 100.0) is expected
    assert store.submitted_recently(OWNER, CONID, 0.0) is False


def test_attempts_that_hold_no_cooldown_do_not_hide_a_real_one_listed_after_them(store, store_clock):
    """Every attempt is looked at: a refused one and a proven-unsent one, listed first, must
    not end the search before the submission that really reached the broker."""
    now = [0.0]
    store_clock(lambda: now[0])
    for written_at, status, payload in [(901.0, 'REJECTED', dict(submitted_at=990.0)),
                                        (902.0, 'RESOLVED', dict(submitted_at=980.0, never_submitted=True)),
                                        (903.0, 'FILLED', dict(submitted_at=970.0))]:
        now[0] = written_at                         # the store lists by last write: this is the order
        store.create(OWNER, CONID, 'OPEN', dict(bar_ts=ENTRY_TEXT, **payload), status=status)
    now[0] = 1000.0
    assert [row['status'] for row in store.all(strategy=OWNER, conid=CONID, kind='OPEN')] == [
        'REJECTED', 'RESOLVED', 'FILLED'], 'premise: the two that hold no cooldown are listed first'
    assert store.submitted_recently(OWNER, CONID, 100.0) is True
    assert store.submitted_recently(OWNER, CONID, 25.0) is False


# ---------------------------------------------------------------------------
# timestamp_text: one spelling per instant.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('value', [
    dt.datetime(2026, 7, 6, 10, 39),                                                    # naive: UTC wall time
    dt.datetime(2026, 7, 6, 10, 39, tzinfo=dt.timezone.utc),
    dt.datetime(2026, 7, 6, 20, 39, tzinfo=dt.timezone(dt.timedelta(hours=10))),        # Sydney
    dt.datetime(2026, 7, 6, 6, 39, tzinfo=dt.timezone(dt.timedelta(hours=-4))),         # New York
    pd.Timestamp('2026-07-06 10:39:00'),
    pd.Timestamp('2026-07-06 20:39:00', tz='Australia/Sydney'),
])
def test_every_rendering_of_one_instant_has_the_same_text(value):
    assert timestamp_text(value) == ENTRY_TEXT


@pytest.mark.parametrize('value', ['2026-07-06T10:39:00+00:00', 1783334340, None, dt.date(2026, 7, 6)])
def test_only_a_datetime_is_a_bar_timestamp(value):
    with pytest.raises(ValueError, match='requires a datetime bar timestamp'):
        timestamp_text(value)


# ---------------------------------------------------------------------------
# Bars held: each completed bar once, never backwards.
# ---------------------------------------------------------------------------

def _bar(minutes):
    return ENTRY + dt.timedelta(minutes=minutes)


batches = st.lists(st.lists(st.integers(-3, 12), max_size=5), max_size=8)


def _expected(observed_batches):
    """The count the documentation promises, as a loop over what was seen."""
    watermark, count = 0, 0
    for batch in observed_batches:
        newer = {minute for minute in batch if minute > watermark}
        count += len(newer)
        watermark = max(newer | {watermark})
    return watermark, count


@given(observed=batches)
@settings(max_examples=300)
def test_bars_held_counts_each_newer_bar_once_and_never_goes_back(observed):
    progress = (ENTRY_TEXT, 0)
    history = [progress]
    for batch in observed:
        progress = IntentStore._advance_bars(progress, [_bar(minute) for minute in batch])
        assert IntentStore._advance_bars(progress, [_bar(minute) for minute in batch]) == progress, \
            'a replayed frame is not more bars'
        history.append(progress)
    watermark, count = _expected(observed)
    assert progress == (timestamp_text(_bar(watermark)), count)
    assert all(later[1] >= earlier[1] and later[0] >= earlier[0] for earlier, later in zip(history, history[1:]))
    seen_after_entry = {minute for batch in observed for minute in batch if minute > 0}
    assert count <= len(seen_after_entry), 'more bars held than bars that exist'
    if all(batch == sorted(batch) for batch in observed) and \
            [m for batch in observed for m in batch] == sorted(m for batch in observed for m in batch):
        assert count == len(seen_after_entry), 'bars arriving in order are all counted'


@given(observed=batches, cut=st.integers(0, 8))
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_the_durable_count_survives_a_restart_at_any_point(observed, cut):
    directory = tempfile.mkdtemp(prefix='mmr-bars-')
    path = os.path.join(directory, 'execution.duckdb')
    store = IntentStore(path)
    try:
        count = 0
        for index, batch in enumerate(observed):
            if index == cut:
                store.journal.close()
                store = IntentStore(path)           # the process restarts between two frames
            frame = tuple(_bar(minute) for minute in batch)
            assert store.preview_bar_count(OWNER, CONID, ENTRY, frame) == _expected(observed[:index + 1])[1]
            count = store.observe_bar_count(OWNER, CONID, ENTRY, frame)
            assert count == _expected(observed[:index + 1])[1]
        assert store.preview_bar_count(OWNER, CONID, ENTRY, ()) == count == _expected(observed)[1]
        # Another entry of the same instrument, another instrument and another owner start from zero.
        assert store.preview_bar_count(OWNER, CONID, _bar(1), ()) == 0
        assert store.preview_bar_count(OWNER, 2222, ENTRY, ()) == 0
        assert store.preview_bar_count('vwap_bravo', CONID, ENTRY, ()) == 0
    finally:
        store.journal.close()
        shutil.rmtree(directory, ignore_errors=True)


def test_a_preview_changes_nothing_unless_asked_to_remember(store):
    assert store.preview_bar_count(OWNER, CONID, ENTRY, (_bar(1), _bar(2))) == 2
    assert store.preview_bar_count(OWNER, CONID, ENTRY, ()) == 0, 'a preview is not an observation'
    assert store.preview_bar_progress(OWNER, CONID, ENTRY, (_bar(1), _bar(2))) == (timestamp_text(_bar(2)), 2)
    assert store.preview_bar_count(OWNER, CONID, ENTRY, (_bar(1), _bar(2)), remember=True) == 2
    assert store.preview_bar_count(OWNER, CONID, ENTRY, ()) == 2
    assert store.preview_bar_progress(OWNER, CONID, ENTRY, (_bar(2), _bar(3))) == (timestamp_text(_bar(3)), 3)
    assert store.preview_bar_progress(OWNER, 2222, ENTRY, ()) == (ENTRY_TEXT, 0)


def test_progress_staged_while_the_queue_was_saturated_is_not_lost(store):
    """The runtime compacts bars it could not queue into a staged (watermark, count). Both the
    preview and the durable observation continue from the most advanced of staged, remembered
    and durable progress - whichever of the three happens to be ahead."""
    staged = (timestamp_text(_bar(4)), 4)
    assert store.preview_bar_progress(OWNER, CONID, ENTRY, (_bar(3), _bar(5)), staged_progress=staged) \
        == (timestamp_text(_bar(5)), 5)
    assert store.preview_bar_count(OWNER, CONID, ENTRY, (_bar(5),), staged_progress=staged) == 5
    # Bar 3 is behind the staged watermark: it was counted when the staged value was made.
    assert store.observe_bar_count(OWNER, CONID, ENTRY, (_bar(3), _bar(5)), staged_progress=staged) == 5
    # Durable progress is now ahead of an older staged value: the older value changes nothing.
    older = (timestamp_text(_bar(2)), 2)
    assert store.observe_bar_count(OWNER, CONID, ENTRY, (_bar(5), _bar(6)), staged_progress=older) == 6
    assert store.preview_bar_progress(OWNER, CONID, ENTRY, (), staged_progress=older) == (timestamp_text(_bar(6)), 6)
    with store.journal.transaction() as conn:
        rows = [tuple(row) for row in conn.execute('SELECT * FROM execution_bar_progress')]
    assert rows == [(OWNER, CONID, ENTRY_TEXT, timestamp_text(_bar(6)), 6)]


def test_bars_another_process_has_counted_are_not_counted_from_zero_again(tmp_path):
    """Two processes on one journal (a restart that overlaps, the runtime beside a tool): the
    durable count is read under the write lock, not assumed from what this process remembers."""
    path = str(tmp_path / 'execution.duckdb')
    stale, other = IntentStore(path), IntentStore(path)
    try:
        assert other.observe_bar_count(OWNER, CONID, ENTRY, (_bar(1), _bar(2))) == 2
        assert stale.preview_bar_count(OWNER, CONID, ENTRY, (_bar(3),)) == 1, 'premise: this process has seen none'
        # The frame this process holds still shows bars 1 and 2: the other process counted them.
        assert stale.observe_bar_count(OWNER, CONID, ENTRY, (_bar(1), _bar(2), _bar(3))) == 3
        assert stale.observe_bar_count(OWNER, CONID, ENTRY, (_bar(1), _bar(2), _bar(3))) == 3
        assert other.observe_bar_count(OWNER, CONID, ENTRY, ()) == 3
    finally:
        stale.journal.close()
        other.journal.close()


def test_progress_remembered_through_an_outage_is_committed_when_the_journal_returns(tmp_path, monkeypatch):
    path = str(tmp_path / 'execution.duckdb')
    store = IntentStore(path)
    assert store.observe_bar_count(OWNER, CONID, ENTRY, (_bar(1),)) == 1
    with monkeypatch.context() as outage:
        def unavailable():
            raise OSError('journal unavailable')
        outage.setattr(store.journal, 'transaction', unavailable)
        assert store.preview_bar_count(OWNER, CONID, ENTRY, (_bar(2), _bar(3)), remember=True) == 3
    # The frame has moved on: bar 2 is no longer in it and still counts; bar 3 is still in it
    # and is not counted twice.
    assert store.observe_bar_count(OWNER, CONID, ENTRY, (_bar(3), _bar(4))) == 4
    store.journal.close()
    restarted = IntentStore(path)
    try:
        assert restarted.preview_bar_count(OWNER, CONID, ENTRY, ()) == 4
    finally:
        restarted.journal.close()


# ---------------------------------------------------------------------------
# The store against a model, over arbitrary sequences.
# ---------------------------------------------------------------------------

KEYS = [(OWNER, CONID), (OWNER, 2222), ('vwap_bravo', CONID)]
KINDS = ['OPEN', 'CLOSE', 'PROTECTIVE']
STATUSES = ['CREATED', 'WAITING', 'SUBMITTING', 'UNKNOWN', 'WORKING', 'FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED']
ENTRIES = ['2026-07-06T10:00:00+00:00', '2026-07-06T10:39:00+00:00', '2026-07-06T11:15:00+00:00']
model_captures = st.fixed_dictionaries({'entry_bar_ts': st.sampled_from(ENTRIES),
                                        'proposal_id': st.one_of(st.none(), st.integers(100, 102))})
model_scopes = st.fixed_dictionaries({
    'positions': st.lists(model_captures, max_size=2),
    'openings': st.dictionaries(st.sampled_from(['auto-x', 'auto-y']), model_captures, max_size=2)})
model_requests = st.fixed_dictionaries({
    'request_id': st.sampled_from(['r1', 'r2', 'r3']), 'bar_ts': st.just('2026-07-06T12:00:00+00:00'),
    'reason': st.just('due'), 'entry_bar_ts': st.sampled_from(ENTRIES),
    'policy_entry_bar_ts': st.one_of(st.none(), st.sampled_from(ENTRIES))})


class IntentStoreMachine(RuleBasedStateMachine):
    """A real IntentStore on a temporary journal against ``self.model`` (intent id -> row)
    and ``self.cache`` (what the store has last observed of each intent)."""

    intents = Bundle('intents')
    copies = Bundle('copies')

    def __init__(self):
        super().__init__()
        self.directory = tempfile.mkdtemp(prefix='mmr-intent-machine-')
        self.path = os.path.join(self.directory, 'execution.duckdb')
        self.now = 1000.0
        self._real_time = execution_intents_module.time
        machine = self

        class Clock:
            @staticmethod
            def time():
                return machine.now

        execution_intents_module.time = Clock
        self.store = IntentStore(self.path)
        self.model: dict[str, dict] = {}
        self.cache: dict[str, dict] = {}
        # id -> (owner, instrument, kind, creation instant) as the STORE answered when the
        # intent was first made. Not derived from the model: the two invariants that use it
        # compare the journal with what the store itself once said.
        self.born: dict[str, tuple] = {}

    def teardown(self):
        self.store.journal.close()
        execution_intents_module.time = self._real_time
        shutil.rmtree(self.directory, ignore_errors=True)

    def _step(self):
        self.now += 1.0
        return self.now

    def _observe(self, intent_id):
        self.cache[intent_id] = copy.deepcopy(self.model[intent_id])

    @staticmethod
    def _identity(row):
        return row['strategy'], row['conid'], row['kind'], row['payload'].get('intent_created_at')

    def _journal(self):
        """Every committed row, read with a connection of our own: past the store and its cache."""
        connection = sqlite3.connect(self.path + '.execution.sqlite3')
        try:
            connection.row_factory = sqlite3.Row
            return {row['intent_id']: dict(row, payload=json.loads(row['payload']))
                    for row in connection.execute('SELECT * FROM execution_intents')}
        finally:
            connection.close()

    # -------------------------------------------------------------------- rules
    @rule(target=intents, key=st.sampled_from(KEYS), kind=st.sampled_from(KINDS), status=st.sampled_from(STATUSES),
          quantity=st.integers(1, 3))
    def claim(self, key, kind, status, quantity):
        now = self._step()
        outstanding = [intent_id for intent_id, row in self.model.items()
                       if (row['strategy'], row['conid'], row['kind']) == (*key, kind)
                       and row['status'] not in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED')]
        intent = self.store.create(*key, kind, dict(bar_ts=ENTRY_TEXT, quantity=quantity), status=status)
        intent_id = intent['intent_id']
        if outstanding:
            assert intent_id in outstanding, 'a second outstanding intent was created for the key'
            assert intent == self.model[intent_id]
        else:
            assert intent_id not in self.model
            self.model[intent_id] = dict(
                intent_id=intent_id, strategy=key[0], conid=key[1], kind=kind, status=status,
                payload=dict(bar_ts=ENTRY_TEXT, quantity=quantity, intent_created_at=now), updated=now)
            self.born[intent_id] = self._identity(intent)
            assert intent == self.model[intent_id]
        self._observe(intent_id)
        return intent_id

    @rule(target=intents, identity=st.sampled_from(['emergency-1', 'emergency-2']), key=st.sampled_from(KEYS),
          order_id=st.integers(80, 82))
    def restore_an_emergency_reduction(self, identity, key, order_id):
        now = self._step()
        restored = self.store.restore_exit(identity, *key, dict(bar_ts=ENTRY_TEXT, order_ids=[order_id]))
        if identity not in self.model:
            self.model[identity] = dict(intent_id=identity, strategy=key[0], conid=key[1], kind='CLOSE',
                                        status='WORKING', payload=dict(bar_ts=ENTRY_TEXT, order_ids=[order_id]),
                                        updated=now)
            self.born[identity] = self._identity(restored)
        assert restored == self.model[identity]
        self._observe(identity)
        return identity

    @rule(target=copies, intent_id=intents)
    def read_one(self, intent_id):
        self._step()
        row = self.store.get(intent_id)
        assert row == self.model[intent_id]
        self._observe(intent_id)
        return copy.deepcopy(row)

    @rule(stale=copies, status=st.one_of(st.none(), st.sampled_from(STATUSES)),
          changes=st.dictionaries(st.sampled_from(['note', 'order_ids', 'proposal_id']), st.integers(0, 3), max_size=2))
    def write(self, stale, status, changes):
        now = self._step()
        row = self.model[stale['intent_id']]
        passed = copy.deepcopy(stale)
        if row['status'] in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'):
            status = None                           # the machine does not bring an ended intent back
        self.store.update(passed, status=status, **changes)
        row['payload'].update(changes)
        row['status'] = status or row['status']
        row['updated'] = now
        assert _facts(passed) == _facts(row), 'the caller\'s copy is the committed row after a write'
        self._observe(row['intent_id'])

    @rule(stale=copies, epoch=st.sampled_from([EPOCH_A, EPOCH_B]), started=st.sampled_from([10.0, 20.0]))
    def bind_to_a_holding(self, stale, epoch, started):
        now = self._step()
        row = self.model[stale['intent_id']]
        passed = copy.deepcopy(stale)
        bound = row['payload'].get('ownership_epoch')
        if bound is not None and (bound, row['payload'].get('ownership_started_at')) != (epoch, started):
            with pytest.raises(ValueError, match='ownership binding is immutable'):
                self.store.update(passed, ownership_epoch=epoch, ownership_started_at=started)
            return
        self.store.update(passed, ownership_epoch=epoch, ownership_started_at=started)
        row['payload'].update(ownership_epoch=epoch, ownership_started_at=started)
        row['updated'] = now
        self._observe(row['intent_id'])

    @rule(stale=copies)
    def rewriting_the_creation_instant_is_refused(self, stale):
        self._step()
        created = self.model[stale['intent_id']]['payload'].get('intent_created_at')
        with pytest.raises(ValueError, match='creation timestamp is immutable'):
            self.store.update(copy.deepcopy(stale), status='RESOLVED', intent_created_at=(created or 0) + 5)

    @rule(stale=copies, scope=model_scopes)
    def retain_exit_authority(self, stale, scope):
        now = self._step()
        row = self.model[stale['intent_id']]
        passed = copy.deepcopy(stale)
        self.store.retain_exit_scope(passed, copy.deepcopy(scope))
        merged = copy.deepcopy(row['payload'].get('explicit_exit_scope'))
        if merged is None:
            merged = copy.deepcopy(scope)           # the first capture is taken as it is
        else:
            for position in scope['positions']:
                if position not in merged['positions']:
                    merged['positions'].append(position)
            for name, captured in scope['openings'].items():
                merged['openings'].setdefault(name, captured)
        row['payload'].update(explicit_exit_scope=merged, exit_request_active=True)
        row['updated'] = now
        assert _facts(passed) == _facts(row)
        self._observe(row['intent_id'])

    @rule(stale=copies, request=model_requests)
    def retain_a_later_exit_request(self, stale, request):
        now = self._step()
        row = self.model[stale['intent_id']]
        passed = copy.deepcopy(stale)
        self.store.retain_exit_successor(passed, copy.deepcopy(request))
        previous = row['payload'].get('successor_exit')
        kept = dict(request)
        if row['payload'].get('policy_entry_bar_ts') is None or (previous and previous['policy_entry_bar_ts'] is None):
            kept['policy_entry_bar_ts'] = None
        replace = not previous or kept['entry_bar_ts'] > previous['entry_bar_ts']
        if previous and kept['entry_bar_ts'] == previous['entry_bar_ts']:
            replace = kept['policy_entry_bar_ts'] != previous['policy_entry_bar_ts']
        if replace:
            row['payload'].update(successor_exit=kept, exit_request_active=True)
            row['updated'] = now
        assert _facts(passed) == _facts(row)
        self._observe(row['intent_id'])

    @rule(stale=copies, token=st.one_of(st.none(), st.sampled_from(['r1', 'r2', 'r3'])))
    def acknowledge_an_exit_request(self, stale, token):
        now = self._step()
        row = self.model[stale['intent_id']]
        passed = copy.deepcopy(stale)
        retained = row['payload'].get('successor_exit')
        current = (retained['request_id'] if retained else None) == token and \
            row['payload'].get('explicit_exit_scope') == stale['payload'].get('explicit_exit_scope')
        assert self.store.finish_exit_request(passed, token) is current
        if current:
            row['payload'].update(exit_request_active=False, successor_exit=None)
            row['updated'] = now
            assert _facts(passed) == _facts(row)
            self._observe(row['intent_id'])
        else:
            assert passed == stale, 'a refused acknowledgement changes nothing, the copy included'

    @rule(key=st.one_of(st.none(), st.sampled_from(KEYS)), kind=st.one_of(st.none(), st.sampled_from(KINDS)),
          active=st.booleans())
    def list_some(self, key, kind, active):
        self._step()
        strategy, conid = key if key else (None, None)
        expected = sorted(
            (row for row in self.model.values()
             if (strategy is None or (row['strategy'], row['conid']) == (strategy, conid))
             and (kind is None or row['kind'] == kind)
             and (not active or row['status'] not in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'))),
            key=lambda row: (row['updated'], row['intent_id']))
        assert self.store.all(strategy=strategy, conid=conid, kind=kind, active=active) == expected
        for row in expected:
            self._observe(row['intent_id'])

    @rule()
    def restart(self):
        self._step()
        self.store.journal.close()
        self.store = IntentStore(self.path)
        self.cache = {}

    # ---------------------------------------------------------------- invariants
    @invariant()
    def the_journal_holds_exactly_the_model(self):
        assert self._journal() == self.model

    @invariant()
    def the_store_remembers_what_it_last_observed(self):
        assert {row['intent_id']: _facts(row) for row in self.store.cached()} \
            == {intent_id: _facts(row) for intent_id, row in self.cache.items()}
        for strategy, conid in KEYS:
            pending = any((row['strategy'], row['conid'], row['kind']) == (strategy, conid, 'OPEN')
                          and row['status'] not in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED')
                          for row in self.cache.values())
            assert self.store.has_pending_open(strategy, conid) is pending

    @invariant()
    def at_most_one_claimed_intent_of_a_kind_is_outstanding_per_instrument(self):
        """Every duplicate-order argument rests on this. Counted in the JOURNAL - the rows whose
        identity ``create`` minted ('auto-...') - not in the model, so that it is a statement
        about the store. (An intent restored from the broker stands beside the claim by design
        and is not counted; the machine's own writes never bring an ended intent back.)"""
        outstanding = collections.Counter(
            (row['strategy'], row['conid'], row['kind']) for intent_id, row in self._journal().items()
            if intent_id.startswith('auto-') and row['status'] not in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'))
        assert all(count == 1 for count in outstanding.values()), outstanding

    @invariant()
    def no_intent_appears_vanishes_or_changes_owner_kind_or_creation_instant(self):
        """The journal against what the store ANSWERED when each intent was first made."""
        assert {intent_id: self._identity(row) for intent_id, row in self._journal().items()} == self.born


IntentStoreMachine.TestCase.settings = settings(
    max_examples=120, stateful_step_count=30, deadline=None, derandomize=True, database=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])

TestIntentStoreMachine = IntentStoreMachine.TestCase
