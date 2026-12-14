"""Invariant of record: the intent and reservation journals.

Before an order can reach the broker the server writes two things down: a CLAIM
on the caller's intent id (so a retry of the same request is recognised) and a
RESERVATION of the physical order (so its shares stay spoken for until the
broker proves the order finished). Two journals stand behind that: the durable
SQLite sidecar (``ServerOrderJournal``) and a process-local stand-in used only
while the sidecar cannot be written (``EmergencyOrderJournal``).

The harms this file forbids, stated without reference to how the journals
work:

  1. A request is sent twice. An intent id that reserved an order is never
     granted again by a journal that still holds it, whatever happened to the
     order afterwards.
  2. An order is on the wire that nothing remembers. Every order that reaches
     the broker was reserved first, with its exact instrument, side and size;
     an order that OPENS exposure was reserved durably.
  3. Shares are released without a record. What the server believes is
     reserved is exactly what may still execute; a reservation leaves the
     books only by broker evidence or by a retirement that carries its reason.
  4. The caller is told "nothing was sent" about a request whose order was
     reserved.
  5. A failed write leaves half a record: an operation either happened or left
     no trace, and what happened is still there when the file is reopened or
     upgraded from an older layout.
  6. The stand-in disagrees with the real thing: for the same history the two
     journals give the same answers, so falling back to memory changes where a
     record lives and nothing about what it means.

PART I drives the two journals and a plain dictionary model through generated
operation sequences and compares all three after every step (harms 1, 3, 5, 6
at the journals themselves). PART II drives the real ``Trader`` - intent
claim, gates, chokepoint, reduction coordinator, lifecycle tracker - against a
broker that counts what reaches it, through restarts and journal outages
(harms 1-4 end to end). PART III states three properties the code does not
satisfy today; each is pinned ``xfail(strict)`` and names its defect.

Three limits are part of the model, because they are part of the design:

  * A claim held only in memory dies with the process (``EmergencyOrderJournal``
    says so: it "cannot claim crash durability"; the broker's orderRef carries
    the intent id for whoever reconciles). After a restart such an intent may
    be granted, and sent, once more. PART II counts those and allows no others.
  * While the durable claim of an id cannot be read, what refuses a repeat is
    the memory of the process that reserved an order under it (owner decision
    62). That memory dies with the process too, and it holds only ids that
    RESERVED an order: a repeat made by a later process while the journal is
    still down is granted once, and an id under which this process reserved
    no order (refused for good, or claimed and never reserved) is evaluated
    again when it is asked in an outage. PART II generates the repeat the
    memory refuses and leaves those two out (``IntentMachine._again``).
  * The one automatic release of shares without broker evidence (a send this
    session never saw, thirty seconds on) reads the clock. PART II never meets
    its conditions; PART III and tests/test_phantom_settlement_audit.py pin it
    with the clock injected.

The models below are written out from the documented contract, deliberately
not derived from the journals' code: if the two diverge this file fails, and
that is the point. Generation is seeded (``derandomize``), and each machine
ends by checking that its histories reached every rule it claims to cover, so
"passed" cannot mean "tried nothing".
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import datetime as dt
import math
import os
import pathlib
import shutil
import sqlite3
import sys
import tempfile
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import reactivex as rx
from hypothesis import HealthCheck, Phase, given, settings, strategies as st
from hypothesis.stateful import (
    Bundle,
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)
from ib_async import Option, Order, OrderStatus, Position, Stock, Trade

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader
from trader.common.ib_compat import OrderNotSent
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits

_EVERY_CHECK_OFF = list(HealthCheck)        # these are performance advisories, not correctness


# ===========================================================================
# PART I - the two journals against one model
# ===========================================================================

_REFUSED = object()


def _exact_scope(intent, conid, action, quantity, is_exit, broker_reference):
    """What a reservation may say about its order.

    ``None``: nothing (the unscoped form a claim from before scopes existed
    has). A tuple: an exact positive instrument id, BUY or SELL, a finite
    positive size below the broker's "unset" sentinel, whether it is an exit,
    and the reference the broker's order will carry (the intent id when none
    is given). Anything else is refused.
    """
    if conid is None and action is None and quantity is None and is_exit is None:
        return None
    reference = broker_reference or intent
    exact = (type(conid) is int and conid > 0
             and type(action) is str and action in ('BUY', 'SELL')
             and type(is_exit) is bool
             and type(quantity) in (int, float) and math.isfinite(quantity)
             and 0 < quantity < sys.float_info.max
             and type(reference) is str and reference != '')
    return (conid, action, float(quantity), int(is_exit), reference) if exact else _REFUSED


class _Reference:
    """Intent claims, physical reservations and the settlement audit trail.

    Every operation answers ``(verdict, value, rule)``: ``'ok'`` or
    ``'refused'``, what it returned, and which documented rule decided. A
    refusal changes nothing.
    """

    def __init__(self):
        self.intents: dict[str, dict] = {}
        self.reservations: dict[tuple, dict] = {}
        self.audit: list[dict] = []

    def apply(self, op, now):
        return getattr(self, '_' + op[0])(now, *op[1:])

    def _claim(self, now, intent, fingerprint, account):
        row = self.intents.get(intent)
        if row is None:
            self.intents[intent] = dict(fingerprint=fingerprint, account=account, status='CLAIMED',
                                        orders=[], error='', outcome=None, created_at=now)
            return 'ok', True, 'a new intent is claimed'
        if (row['fingerprint'], row['account']) != (fingerprint, account):
            return 'refused', None, 'an intent id is never given to another request or account'
        if row['status'] == 'RETRYABLE' and not row['orders']:
            row['status'] = 'CLAIMED'
            return 'ok', True, 'a retryable refusal that reserved nothing is granted again'
        if row['status'] == 'RETRYABLE':
            return 'ok', False, 'a retryable intent that reserved an order is not granted again'
        if row['status'] == 'REJECTED':
            return 'ok', False, 'a rejected intent is not granted again'
        return 'ok', False, 'a claimed intent is not granted again'

    def _reserve(self, now, intent, order_id, client_id, scope):
        exact = _exact_scope(intent, **scope)
        if exact is _REFUSED:
            return 'refused', None, 'a reservation with a malformed scope is refused'
        if intent not in self.intents:
            return 'refused', None, 'a reservation needs a claim'
        key = (intent, client_id, order_id)
        prior = self.reservations.get(key)
        if prior is not None and exact is not None and prior['scope'] != exact:
            return 'refused', None, 'a recorded reservation is never rewritten'
        if prior is None:
            self.reservations[key] = dict(scope=exact, settled=False, reserved_at=now)
        row = self.intents[intent]
        if (client_id, order_id) not in row['orders']:
            row['orders'].append((client_id, order_id))
        row['status'] = 'SUBMITTING'
        if prior is not None:
            return 'ok', None, 'reserving the same order again records nothing new'
        return 'ok', None, ('an exact reservation is recorded' if exact is not None
                            else 'an unscoped reservation is recorded')

    def _finish(self, now, intent, status, error, outcome):
        self.intents[intent].update(status=status, error=error, outcome=outcome)
        return 'ok', None, 'an attempt is finished'

    def _discard(self, now, intent, order_id, client_id):
        row = self.intents[intent]
        row['orders'] = [identity for identity in row['orders'] if identity != (client_id, order_id)]
        gone = self.reservations.pop((intent, client_id, order_id), None)
        return 'ok', None, ('an order released before the wire is forgotten' if gone is not None
                            else 'discarding an order that was never reserved changes nothing')

    def _settle(self, now, keys):
        known = [key for key in keys if key in self.reservations]
        for key in known:
            self.reservations[key]['settled'] = True
        return 'ok', None, ('broker evidence settles a reservation' if known
                            else 'settling an unknown order changes nothing')

    def _record(self, now, key, account, reason, actor, evidence):
        if not isinstance(reason, str) or not reason.strip():
            return 'refused', None, 'no retirement without its reason'
        known = key in self.reservations
        if known:
            self.reservations[key]['settled'] = True
        record = dict(intent_id=key[0], client_id=key[1], order_id=key[2], account=account,
                      reason=reason.strip(), actor=actor, evidence=evidence or {}, settled_at=now)
        self.audit.append(record)
        return 'ok', record, ('a retirement without broker evidence is recorded with its reason' if known
                              else 'a retirement of an unknown order is still recorded')

    # -- what a journal must show ------------------------------------------

    def intent_view(self, durable: bool):
        return {intent: (row['fingerprint'], row['account'], row['status'], list(row['orders']),
                         row['error'], row['outcome'], row['created_at'] if durable else None)
                for intent, row in self.intents.items()}

    def reservation_view(self, durable: bool, account=None, include_settled=True):
        rows = []
        for (intent, client_id, order_id), row in self.reservations.items():
            owner = self.intents[intent]
            if (account is not None and owner['account'] != account) or (row['settled'] and not include_settled):
                continue
            scope = row['scope'] or (None, None, None, None, None)
            rows.append((intent, client_id, order_id, *scope, row['settled'], row['reserved_at'],
                         owner['account'], len(owner['orders']), owner['status'], owner['error'],
                         owner['created_at'] if durable else None))
        return sorted(rows, key=repr)

    def highest_order_id(self, client_id):
        return max((order_id for (_, client, order_id) in self.reservations if client == client_id), default=0)


_EVERY_RULE = (
    'a new intent is claimed',
    'an intent id is never given to another request or account',
    'a retryable refusal that reserved nothing is granted again',
    'a retryable intent that reserved an order is not granted again',
    'a rejected intent is not granted again',
    'a claimed intent is not granted again',
    'a reservation with a malformed scope is refused',
    'a reservation needs a claim',
    'a recorded reservation is never rewritten',
    'reserving the same order again records nothing new',
    'an exact reservation is recorded',
    'an unscoped reservation is recorded',
    'an attempt is finished',
    'an order released before the wire is forgotten',
    'discarding an order that was never reserved changes nothing',
    'broker evidence settles a reservation',
    'settling an unknown order changes nothing',
    'no retirement without its reason',
    'a retirement without broker evidence is recorded with its reason',
    'a retirement of an unknown order is still recorded',
    # the machine's own
    'a write that failed part-way left no trace',
    'the file was reopened with claims and reservations on it',
)
_REACHED: collections.Counter = collections.Counter()


# -- driving the real journals ----------------------------------------------

def _perform(journal, op):
    """Apply one operation to a real journal: ('ok', value) or ('refused', exception)."""
    name, args = op[0], op[1:]
    try:
        if name == 'claim':
            return 'ok', journal.claim(*args)
        if name == 'reserve':
            intent, order_id, client_id, scope = args
            return 'ok', journal.reserve_order(intent, order_id, client_id, **scope)
        if name == 'finish':
            intent, status, error, outcome = args
            return 'ok', journal.finish(intent, status, error, outcome)
        if name == 'discard':
            return 'ok', journal.discard_order(*args)
        if name == 'settle':
            return 'ok', journal.settle_reservations(*args)
        key, account, reason, actor, evidence = args
        return 'ok', journal.record_settlement(*key, account=account, reason=reason, actor=actor,
                                               evidence=evidence)
    except (ValueError, LookupError) as refusal:
        return 'refused', refusal


def _intent_row(row, durable):
    return (row['fingerprint'], row['account'], row['status'],
            [(identity['clientId'], identity['orderId']) for identity in row['orders']],
            row['error'], row['outcome'], row['created_at'] if durable else None)


def _reservation_row(row):
    return (row['intent_id'], row['client_id'], row['order_id'], row['conid'], row['action'], row['quantity'],
            row['is_exit'], row['broker_reference'], bool(row['settled']), row['reserved_at'], row['account'],
            row['leg_count'], row['intent_status'], row['intent_error'], row['created_at'])


def _assert_agreement(model, journal, durable, intents, accounts):
    """Everything a journal can be asked, against the model."""
    name = 'durable' if durable else 'in-memory'
    claims = {intent: _intent_row(row, durable) for intent in intents if (row := journal.get(intent)) is not None}
    assert claims == model.intent_view(durable), f'{name} claims'
    everything = sorted((_reservation_row(row) for row in journal.list_reservations(None, True)), key=repr)
    assert everything == model.reservation_view(durable), f'{name} reservations'
    for account in accounts:
        unsettled = sorted((_reservation_row(row) for row in journal.reservations(account)), key=repr)
        assert unsettled == model.reservation_view(durable, account, include_settled=False), (
            f'{name} unsettled reservations of {account}')
        with_settled = sorted((_reservation_row(row) for row in journal.list_reservations(account, True)), key=repr)
        assert with_settled == model.reservation_view(durable, account), f'{name} reservations of {account}'
    if not durable:
        return
    for client_id in CLIENTS + (9,):
        assert journal.max_order_id(client_id) == model.highest_order_id(client_id)
    known = journal.get_many(list(intents) + list(intents)[:1])
    assert known == {intent: dict(intent_id=intent, account=row['account'], created_at=row['created_at'],
                                  orders=[dict(orderId=order_id, clientId=client_id)
                                          for client_id, order_id in row['orders']])
                     for intent, row in model.intents.items()}
    assert journal.get_many([]) == {}
    assert journal.settlements() == model.audit
    for account in accounts:
        assert journal.settlements(account) == [record for record in model.audit if record['account'] == account]


class _Clock:
    """Stands in for the ``time`` module where rows are stamped and ages are
    judged: the test supplies the instant. Everything else is the real module."""

    def __init__(self, now=1_000_000.0):
        self.now = now

    def time(self):
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


@contextlib.contextmanager
def _journal_clock(clock):
    real = journal_module.time
    journal_module.time = clock
    try:
        yield clock
    finally:
        journal_module.time = real


class _FailingConnection:
    """A SQLite connection whose n-th step inside a transaction fails (its
    statements, then its commit). ``fired`` says whether it got that far."""

    def __init__(self, connection, fail_at):
        self._connection, self._fail_at, self._steps, self.fired = connection, fail_at, 0, False

    def _step(self):
        self._steps += 1
        if self._steps == self._fail_at:
            self.fired = True
            raise sqlite3.OperationalError('disk I/O error')

    def execute(self, sql, *parameters):
        if not sql.lstrip().upper().startswith('BEGIN'):
            self._step()
        return self._connection.execute(sql, *parameters)

    def executemany(self, sql, *parameters):
        self._step()
        return self._connection.executemany(sql, *parameters)

    def commit(self):
        self._step()
        return self._connection.commit()

    def __getattr__(self, name):
        return getattr(self._connection, name)


def _apply_everywhere(op, now, model, durable, memory=None, fail_at=None):
    """One operation on the durable journal, the in-memory one and the model.

    Returns the documented rule that decided, or None when an injected storage
    fault stopped the durable write (it is then applied nowhere else: the
    caller's invariant checks that it left no trace).
    """
    if fail_at is not None:
        connection = durable.journal._connection
        failing = _FailingConnection(connection, fail_at)
        durable.journal._connection = failing
        try:
            verdict, value = _perform(durable, op)
        except sqlite3.OperationalError:
            # An outage, never a refusal: the caller tells them apart by type.
            assert failing.fired
            return None
        finally:
            durable.journal._connection = connection
        assert not failing.fired, f'{op}: a write that failed was reported as done'
    else:
        verdict, value = _perform(durable, op)
    expected, expected_value, decided_by = model.apply(op, now)
    assert verdict == expected, f'{op}: the durable journal answered {verdict}; documented: {decided_by}'
    if verdict == 'refused':
        # A rule refusal must read as one. Anything but ValueError makes the
        # trader treat it as "storage is down" and fall back to memory.
        assert isinstance(value, ValueError), f'{op}: durable refusal raised {value!r}'
    elif op[0] in ('claim', 'record'):
        assert value == expected_value and type(value) is type(expected_value), f'{op}: {value!r}'
    if memory is not None:
        in_memory, memory_value = _perform(memory, op)
        assert in_memory == expected, f'{op}: the in-memory journal answered {in_memory}; documented: {decided_by}'
        if in_memory == 'ok' and op[0] in ('claim', 'record'):
            assert memory_value == expected_value and type(memory_value) is type(expected_value)
    return decided_by


# -- generated operations ----------------------------------------------------
# Few names on purpose: a history that never reuses an intent id, an order id
# or an account exercises none of the rules.

INTENTS = ('alpha', 'bravo', 'charlie')
FINGERPRINTS = ('payload-one', 'payload-two')
ACCOUNTS = ('DU_FIRST', 'DU_SECOND')
CLIENTS = (7, 8)
ORDER_IDS = (11, 12)
STATUSES = ('SUBMITTED', 'UNKNOWN', 'PARTIAL', 'RETRYABLE', 'RETRYABLE', 'REJECTED')
_KEYS = st.tuples(st.sampled_from(INTENTS + ('never-claimed',)), st.sampled_from(CLIENTS), st.sampled_from(ORDER_IDS))
_FAULT = st.one_of(st.none(), st.none(), st.none(), st.integers(1, 6))

_GOOD = dict(conid=st.sampled_from([100, 265598]), action=st.sampled_from(['BUY', 'SELL']),
             quantity=st.sampled_from([1, 2.5, 40, 40.0]), is_exit=st.booleans(),
             broker_reference=st.sampled_from([None, '', 'another-reference']))
_BAD = dict(conid=st.sampled_from([0, -100, True, '100', 100.0, None]),
            action=st.sampled_from(['SHORT', 'buy', '', None, 1]),
            quantity=st.sampled_from([0, -1, 0.0, -2.5, float('nan'), float('inf'), float('-inf'),
                                      sys.float_info.max, True, '5', None]),
            is_exit=st.sampled_from([0, 1, None, 'yes']),
            broker_reference=st.sampled_from([5, ('another-reference',)]))
_UNSCOPED = st.fixed_dictionaries(dict(conid=st.none(), action=st.none(), quantity=st.none(), is_exit=st.none(),
                                       broker_reference=_GOOD['broker_reference']))
_EXACT = st.fixed_dictionaries(_GOOD)


@st.composite
def _malformed(draw):
    scope = draw(_EXACT)
    field = draw(st.sampled_from(sorted(_BAD)))
    scope[field] = draw(_BAD[field])
    return scope


_SCOPES = st.one_of(_EXACT, _EXACT, _UNSCOPED, _malformed())
_OUTCOMES = st.sampled_from([None, {}, {'reduction': {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': [11]},
                                        'opening': {'status': 'REJECTED', 'quantity': 2.0, 'error': 'refused'}}])
_ERRORS = st.sampled_from(['', 'DEFERRED: the shares are spoken for', 'refused by the gate'])
_REASONS = st.sampled_from(['never reached the broker', '  padded reason  ', 'x', '', '   ', None])
_ACTORS = st.sampled_from(['operator', 'trader_service:automatic'])
_EVIDENCE = st.sampled_from([None, {}, {'rule': 'operator', 'reserved_at': 12.5}])


class JournalMachine(RuleBasedStateMachine):
    """The durable journal, the in-memory journal and the model, step for step."""

    def __init__(self):
        super().__init__()
        self._directory = tempfile.mkdtemp(prefix='mmr_invariant_journal_')
        self._path = os.path.join(self._directory, 'orders.duckdb')
        self.clock = _Clock()
        self._clock_patch = _journal_clock(self.clock)
        self._clock_patch.__enter__()
        self.durable = ServerOrderJournal(self._path)
        self.memory = EmergencyOrderJournal()
        self.model = _Reference()

    def teardown(self):
        self._clock_patch.__exit__(None, None, None)
        self.durable.journal.close()
        shutil.rmtree(self._directory, ignore_errors=True)

    def _step(self, op, fail_at=None):
        self.clock.now += 1.0
        decided_by = _apply_everywhere(op, self.clock.now, self.model, self.durable, self.memory, fail_at)
        decided_by = decided_by or 'a write that failed part-way left no trace'
        assert decided_by in _EVERY_RULE, decided_by
        _REACHED[decided_by] += 1

    def _a_reserved_order(self, data):
        return data.draw(st.sampled_from(sorted(self.model.reservations)))

    @initialize(opening=st.lists(st.tuples(st.sampled_from(INTENTS), st.sampled_from(FINGERPRINTS),
                                           st.sampled_from(ACCOUNTS), st.sampled_from(ORDER_IDS),
                                           st.sampled_from(CLIENTS), st.one_of(_EXACT, _UNSCOPED)),
                                 max_size=3))
    def some_requests_were_already_made(self, opening):
        """Start most histories with claims and reservations on the books, so
        the steps that follow are about what happens to them."""
        for intent, fingerprint, account, order_id, client_id, scope in opening:
            self._step(('claim', intent, fingerprint, account))
            self._step(('reserve', intent, order_id, client_id, scope))

    # -- claims -------------------------------------------------------------

    @rule(intent=st.sampled_from(INTENTS), fingerprint=st.sampled_from(FINGERPRINTS),
          account=st.sampled_from(ACCOUNTS), fail_at=_FAULT)
    def claim(self, intent, fingerprint, account, fail_at):
        self._step(('claim', intent, fingerprint, account), fail_at)

    @precondition(lambda self: self.model.intents)
    @rule(data=st.data(), fail_at=_FAULT)
    def the_same_request_asks_again(self, data, fail_at):
        intent = data.draw(st.sampled_from(sorted(self.model.intents)))
        row = self.model.intents[intent]
        self._step(('claim', intent, row['fingerprint'], row['account']), fail_at)

    @precondition(lambda self: self.model.intents)
    @rule(data=st.data(), status=st.sampled_from(STATUSES), error=_ERRORS, outcome=_OUTCOMES, fail_at=_FAULT)
    def finish(self, data, status, error, outcome, fail_at):
        intent = data.draw(st.sampled_from(sorted(self.model.intents)))
        self._step(('finish', intent, status, error, outcome), fail_at)

    @precondition(lambda self: self.model.intents)
    @rule(data=st.data(), status=st.sampled_from(STATUSES), error=_ERRORS)
    def an_attempt_ends_and_the_same_request_asks_again(self, data, status, error):
        intent = data.draw(st.sampled_from(sorted(self.model.intents)))
        row = self.model.intents[intent]
        self._step(('finish', intent, status, error, None))
        self._step(('claim', intent, row['fingerprint'], row['account']))

    # -- reservations --------------------------------------------------------

    @precondition(lambda self: self.model.intents)
    @rule(data=st.data(), order_id=st.sampled_from(ORDER_IDS), client_id=st.sampled_from(CLIENTS), scope=_SCOPES,
          fail_at=_FAULT)
    def reserve(self, data, order_id, client_id, scope, fail_at):
        intent = data.draw(st.sampled_from(sorted(self.model.intents)))
        self._step(('reserve', intent, order_id, client_id, scope), fail_at)

    @rule(intent=st.sampled_from(INTENTS + ('never-claimed',)), order_id=st.sampled_from(ORDER_IDS),
          client_id=st.sampled_from(CLIENTS), scope=_SCOPES, fail_at=_FAULT)
    def reserve_whether_or_not_the_intent_is_claimed(self, intent, order_id, client_id, scope, fail_at):
        self._step(('reserve', intent, order_id, client_id, scope), fail_at)

    @precondition(lambda self: self.model.reservations)
    @rule(data=st.data(), scope=_SCOPES, as_recorded=st.booleans(), fail_at=_FAULT)
    def reserve_an_order_that_is_already_reserved(self, data, scope, as_recorded, fail_at):
        intent, client_id, order_id = key = self._a_reserved_order(data)
        recorded = self.model.reservations[key]['scope']
        if as_recorded and recorded is not None:
            conid, action, quantity, is_exit, reference = recorded
            scope = dict(conid=conid, action=action, quantity=quantity, is_exit=bool(is_exit),
                         broker_reference=reference)
        self._step(('reserve', intent, order_id, client_id, scope), fail_at)

    @precondition(lambda self: self.model.intents)
    @rule(data=st.data(), order_id=st.sampled_from(ORDER_IDS), client_id=st.sampled_from(CLIENTS), fail_at=_FAULT)
    def discard(self, data, order_id, client_id, fail_at):
        intent = data.draw(st.sampled_from(sorted(self.model.intents)))
        self._step(('discard', intent, order_id, client_id), fail_at)

    @precondition(lambda self: self.model.reservations)
    @rule(data=st.data(), fail_at=_FAULT)
    def discard_a_reserved_order(self, data, fail_at):
        intent, client_id, order_id = self._a_reserved_order(data)
        self._step(('discard', intent, order_id, client_id), fail_at)

    # -- retirement ----------------------------------------------------------

    @rule(keys=st.lists(_KEYS, max_size=3), fail_at=_FAULT)
    def settle_on_broker_evidence(self, keys, fail_at):
        self._step(('settle', keys), fail_at)

    @precondition(lambda self: self.model.reservations)
    @rule(data=st.data(), fail_at=_FAULT)
    def settle_a_reserved_order_on_broker_evidence(self, data, fail_at):
        self._step(('settle', [self._a_reserved_order(data)]), fail_at)

    @rule(key=_KEYS, account=st.sampled_from(ACCOUNTS), reason=_REASONS, actor=_ACTORS, evidence=_EVIDENCE,
          fail_at=_FAULT)
    def retire_without_broker_evidence(self, key, account, reason, actor, evidence, fail_at):
        self._step(('record', key, account, reason, actor, evidence), fail_at)

    @precondition(lambda self: self.model.reservations)
    @rule(data=st.data(), reason=_REASONS, actor=_ACTORS, evidence=_EVIDENCE, fail_at=_FAULT)
    def retire_a_reserved_order_without_broker_evidence(self, data, reason, actor, evidence, fail_at):
        key = self._a_reserved_order(data)
        self._step(('record', key, self.model.intents[key[0]]['account'], reason, actor, evidence), fail_at)

    # -- the process goes away and comes back ---------------------------------

    @rule()
    def reopen_the_file(self):
        self.durable.journal.close()
        self.durable = ServerOrderJournal(self._path)
        if self.model.intents and self.model.reservations:
            _REACHED['the file was reopened with claims and reservations on it'] += 1

    # -- after every step ----------------------------------------------------

    @invariant()
    def both_journals_show_what_the_model_shows(self):
        intents = INTENTS + ('never-claimed',)
        _assert_agreement(self.model, self.durable, True, intents, ACCOUNTS)
        _assert_agreement(self.model, self.memory, False, intents, ACCOUNTS)


_JOURNAL_SETTINGS = settings(max_examples=200, stateful_step_count=30, deadline=None, derandomize=True,
                             database=None, suppress_health_check=_EVERY_CHECK_OFF)


def test_the_two_journals_never_disagree_with_the_model_over_200_generated_histories():
    _REACHED.clear()
    run_state_machine_as_test(JournalMachine, settings=_JOURNAL_SETTINGS)
    # The histories are generated from a fixed seed, so this is a fact about
    # the test, not a hope: no documented rule went unexercised.
    thin = {rule: _REACHED[rule] for rule in _EVERY_RULE if _REACHED[rule] < 5}
    assert not thin, f'rules the generated histories barely reached: {thin}'


# -- an upgrade from an older layout ------------------------------------------
# The intents table grew `outcome` and `created_at`; reservations became a
# table of their own and later grew `broker_reference` and `reserved_at`. A
# journal written by any earlier layout must come up with every claim intact
# and with nothing it was never told: no instrument, no side, no size, no time.

_OLD_INTENTS = '''CREATE TABLE server_order_intents (
    intent_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, account TEXT NOT NULL, status TEXT NOT NULL,
    orders TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT ''{outcome}{created_at})'''
_OLD_RESERVATIONS = '''CREATE TABLE server_order_reservations (
    intent_id TEXT NOT NULL, client_id INTEGER NOT NULL, order_id INTEGER NOT NULL,
    conid INTEGER, action TEXT, quantity REAL, is_exit INTEGER{broker_reference}{reserved_at},
    settled INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(intent_id,client_id,order_id))'''
_LEGACY_INTENTS = ('alpha', 'legacy-one', 'legacy-two')
_LEGACY_STATUSES = ('CLAIMED', 'SUBMITTING', 'SUBMITTED', 'UNKNOWN', 'PARTIAL', 'RETRYABLE', 'REJECTED')


@st.composite
def _old_journals(draw):
    layout = dict(outcome=draw(st.booleans()), created_at=draw(st.booleans()),
                  reservations=draw(st.sampled_from(['none', 'without-provenance', 'with-reference', 'current'])))
    intents = []
    for intent in draw(st.lists(st.sampled_from(_LEGACY_INTENTS), unique=True, max_size=3)):
        legs = draw(st.lists(st.tuples(st.sampled_from(CLIENTS), st.sampled_from(ORDER_IDS)), unique=True, max_size=2))
        intents.append(dict(
            intent=intent, fingerprint=draw(st.sampled_from(FINGERPRINTS)), account=draw(st.sampled_from(ACCOUNTS)),
            status=draw(st.sampled_from(_LEGACY_STATUSES)), legs=legs, error=draw(_ERRORS),
            outcome=draw(_OUTCOMES) if layout['outcome'] else None,
            created_at=draw(st.sampled_from([None, 12345.0, 999_000.5])) if layout['created_at'] else None))
    reservations = []
    if layout['reservations'] != 'none':
        for row in intents:
            for client_id, order_id in row['legs']:
                if not draw(st.booleans()):
                    continue                # an old row for some legs only
                scope = draw(st.one_of(st.none(), _EXACT))
                has_reference = layout['reservations'] in ('with-reference', 'current')
                reservations.append(dict(
                    key=(row['intent'], client_id, order_id),
                    scope=None if scope is None else (
                        scope['conid'], scope['action'], float(scope['quantity']), int(scope['is_exit']),
                        (scope['broker_reference'] or row['intent']) if has_reference else None),
                    settled=draw(st.booleans()),
                    reserved_at=draw(st.sampled_from([None, 777.0])) if layout['reservations'] == 'current' else None))
    return layout, intents, reservations


def _write_old_journal(path, layout, intents, reservations):
    import json
    connection = sqlite3.connect(path + '.execution.sqlite3')
    connection.execute(_OLD_INTENTS.format(outcome=', outcome TEXT' if layout['outcome'] else '',
                                           created_at=', created_at REAL' if layout['created_at'] else ''))
    for row in intents:
        columns = dict(intent_id=row['intent'], fingerprint=row['fingerprint'], account=row['account'],
                       status=row['status'], error=row['error'],
                       orders=json.dumps([dict(orderId=order_id, clientId=client_id)
                                          for client_id, order_id in row['legs']]))
        if layout['outcome']:
            columns['outcome'] = None if row['outcome'] is None else json.dumps(row['outcome'])
        if layout['created_at']:
            columns['created_at'] = row['created_at']
        connection.execute(f'INSERT INTO server_order_intents({",".join(columns)}) '
                           f'VALUES ({",".join("?" for _ in columns)})', list(columns.values()))
    if layout['reservations'] != 'none':
        has_reference = layout['reservations'] in ('with-reference', 'current')
        connection.execute(_OLD_RESERVATIONS.format(
            broker_reference=', broker_reference TEXT' if has_reference else '',
            reserved_at=', reserved_at REAL' if layout['reservations'] == 'current' else ''))
        for row in reservations:
            intent, client_id, order_id = row['key']
            conid, action, quantity, is_exit, reference = row['scope'] or (None, None, None, None, None)
            columns = dict(intent_id=intent, client_id=client_id, order_id=order_id, conid=conid, action=action,
                           quantity=quantity, is_exit=is_exit, settled=int(row['settled']))
            if has_reference:
                columns['broker_reference'] = reference
            if layout['reservations'] == 'current':
                columns['reserved_at'] = row['reserved_at']
            connection.execute(f'INSERT INTO server_order_reservations({",".join(columns)}) '
                               f'VALUES ({",".join("?" for _ in columns)})', list(columns.values()))
    connection.commit()
    connection.close()


def _what_the_old_journal_said(layout, intents, reservations):
    """The model an upgraded journal must match: every claim as it was, each
    reservation as it was, and - where there was no reservation table at all -
    one unscoped, undated reservation per recorded leg."""
    model = _Reference()
    for row in intents:
        model.intents[row['intent']] = dict(
            fingerprint=row['fingerprint'], account=row['account'], status=row['status'], orders=list(row['legs']),
            error=row['error'], outcome=row['outcome'], created_at=row['created_at'])
        if layout['reservations'] == 'none':
            for client_id, order_id in row['legs']:
                model.reservations[(row['intent'], client_id, order_id)] = dict(
                    scope=None, settled=False, reserved_at=None)
    for row in reservations:
        model.reservations[row['key']] = dict(scope=row['scope'], settled=row['settled'], reserved_at=row['reserved_at'])
    return model


@st.composite
def _operations(draw):
    kind = draw(st.sampled_from(['claim', 'reserve', 'reserve', 'finish', 'discard', 'settle', 'record']))
    intent = draw(st.sampled_from(_LEGACY_INTENTS))
    if kind == 'claim':
        return 'claim', intent, draw(st.sampled_from(FINGERPRINTS)), draw(st.sampled_from(ACCOUNTS))
    if kind == 'reserve':
        return 'reserve', intent, draw(st.sampled_from(ORDER_IDS)), draw(st.sampled_from(CLIENTS)), draw(_SCOPES)
    if kind == 'finish':
        return 'finish', intent, draw(st.sampled_from(STATUSES)), draw(_ERRORS), draw(_OUTCOMES)
    if kind == 'discard':
        return 'discard', intent, draw(st.sampled_from(ORDER_IDS)), draw(st.sampled_from(CLIENTS))
    key = (intent, draw(st.sampled_from(CLIENTS)), draw(st.sampled_from(ORDER_IDS)))
    if kind == 'settle':
        return 'settle', [key]
    return 'record', key, draw(st.sampled_from(ACCOUNTS)), draw(_REASONS), draw(_ACTORS), draw(_EVIDENCE)


@settings(max_examples=150, deadline=None, derandomize=True, database=None, suppress_health_check=_EVERY_CHECK_OFF)
@given(old=_old_journals(), operations=st.lists(_operations(), max_size=8))
def test_an_upgraded_journal_keeps_every_claim_and_invents_nothing(old, operations):
    layout, intents, reservations = old
    directory = tempfile.mkdtemp(prefix='mmr_invariant_upgrade_')
    path = os.path.join(directory, 'orders.duckdb')
    try:
        _write_old_journal(path, layout, intents, reservations)
        model = _what_the_old_journal_said(layout, intents, reservations)
        with _journal_clock(_Clock()) as clock:
            journal = ServerOrderJournal(path)
            try:
                _assert_agreement(model, journal, True, _LEGACY_INTENTS, ACCOUNTS)
                journal.journal.close()
                journal = ServerOrderJournal(path)          # upgrading twice changes nothing
                _assert_agreement(model, journal, True, _LEGACY_INTENTS, ACCOUNTS)
                # ...and from here it is a journal like any other.
                for op in operations:
                    if op[0] in ('finish', 'discard') and op[1] not in model.intents:
                        continue
                    clock.now += 1.0
                    _apply_everywhere(op, clock.now, model, journal)
                    _assert_agreement(model, journal, True, _LEGACY_INTENTS, ACCOUNTS)
                journal.journal.close()
                journal = ServerOrderJournal(path)
                _assert_agreement(model, journal, True, _LEGACY_INTENTS, ACCOUNTS)
            finally:
                journal.journal.close()
    finally:
        shutil.rmtree(directory, ignore_errors=True)


# ===========================================================================
# PART II - the server's intent path against a broker that counts
# ===========================================================================
# The real Trader (intent claim, flip split, gates, chokepoint, reduction
# coordinator, lifecycle tracker, both journals) on the review harness. What
# is replaced is the IB transport, by a broker that survives the trader's
# restarts and writes down every order that reaches it.

CLIENT_ID = 7
# Held long, held short (an option: multiplier 100) and not held (priced in
# another currency, so an open is valued through an FX rate that is not 1).
LONG = Stock('LONGCO', 'SMART', 'USD', conId=100)
SHORT = Option('SHORTCO', '20271217', 20, 'P', 'SMART', multiplier='100', currency='USD', conId=300)
FLAT = Stock('FOREIGN', 'TSEJ', 'JPY', conId=101)
_HELD = {LONG.conId: 5000, SHORT.conId: -3000}
_QUOTES = {LONG.conId: (10.0, 9.98, 10.02), SHORT.conId: (2.0, 1.95, 2.05), FLAT.conId: (1000.0, 998.0, 1002.0)}
_DONE = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')


class _Request:
    """What a caller asks for under one intent id."""

    def __init__(self, kind, path, quantity, owner, action=None):
        self.kind, self.path, self.quantity, self.owner = kind, path, quantity, owner
        self.contract, self.action = {'exit-long': (LONG, 'SELL'), 'exit-short': (SHORT, 'BUY'),
                                      'open': (FLAT, 'BUY'), 'across-zero': (LONG, action)}[kind]

    @property
    def opens(self):
        return self.kind == 'open'

    def but(self, quantity):
        return _Request(self.kind, self.path, quantity, self.owner, self.action)


class _Send:
    """One attempt to put an order on the wire, as the broker saw it."""

    def __init__(self, intent, contract, order, reached, durable, station):
        self.intent, self.contract, self.order = intent, contract, order
        self.order_id, self.action, self.quantity = order.orderId, order.action, float(order.totalQuantity)
        self.reached = reached          # it got onto the wire
        self.durable = durable          # reserved in the durable journal (else in memory only)
        self.station = station          # which trader process sent it
        self.trade = None               # the session's Trade, once the session can see the order
        self.state = 'live'             # 'live' | 'finished' (broker evidence) | 'retired' (operator)


class _Broker:
    """The broker and the gateway: everything outside the trader process."""

    def __init__(self):
        self.next_order_id = 1
        self.sends: list[_Send] = []
        self.wire = 'acknowledged'      # what the next send meets
        self.opening = False            # the request in flight opens exposure
        self.station = None
        self.breaches: list[str] = []
        # Orders ib_async refused to send because its socket was not connected
        # (wire mode 'refused by a closed socket'). Kept apart from `sends`:
        # such an order was never handed to the wire, so nothing that counts
        # what may still execute, or what is on the books, may find it there.
        self.refused: list[_Send] = []

    def allocate(self):
        order_id, self.next_order_id = self.next_order_id, self.next_order_id + 1
        return order_id

    def arrivals(self, intent):
        return sum(1 for send in self.sends if send.intent == intent and send.reached)

    async def place(self, contract, order):
        """Called by the chokepoint in place of the IB socket."""
        station = self.station
        order.clientId = CLIENT_ID
        intent = order.orderRef.rpartition('|mmr:')[2] if '|mmr:' in order.orderRef else ''
        durable, in_memory = station.reservation(intent, order.orderId)
        what = f'{order.action} {float(order.totalQuantity):g} of conId {contract.conId} ({order.orderRef!r})'
        if durable is None and in_memory is None:
            self.breaches.append(f'{what} went to the wire with no reservation')
        for row in (durable, in_memory):
            if row is not None and (row['conid'], row['action'], row['quantity']) != (
                    contract.conId, order.action, float(order.totalQuantity)):
                self.breaches.append(f'{what} went to the wire under a reservation for something else: {dict(row)}')
        if self.opening and durable is None:
            self.breaches.append(f'{what} OPENS exposure and went to the wire with no durable reservation')
        if any(send.order_id == order.orderId for send in self.sends):
            self.breaches.append(f'{what} re-used order id {order.orderId}')
        if self.wire == _CLOSED_SOCKET:
            # The socket was not connected when the order was handed to
            # ib_async, which refuses that itself: no frame is written and no
            # Trade recorded. The adapter says so by the TYPE it raises - the
            # one failure of a send that proves nothing left the process
            # (owner decision 17b). Everything above was still checked: the
            # order had been reserved, exactly, when it was handed over.
            self.refused.append(_Send(intent, contract, order, False, durable is not None, station.number))
            raise OrderNotSent('Not connected')
        send = _Send(intent, contract, order, self.wire != 'never reached the wire', durable is not None,
                     station.number)
        self.sends.append(send)
        if not send.reached:
            raise ConnectionError('the socket closed before the order was written')
        if self.wire == 'no receipt':
            raise ConnectionError('the order was written; its receipt never came')
        order.permId = 5000 + order.orderId         # the broker's own, permanent name for the order
        send.trade = Trade(contract, order, OrderStatus(orderId=order.orderId, permId=order.permId, status='Submitted',
                                                        filled=Decimal(0), remaining=order.totalQuantity))
        station.trader.order_tracker.on_trade(send.trade)
        return rx.of(send.trade)

    def open_trades(self):
        return [send.trade for send in self.sends
                if send.trade is not None and send.trade.orderStatus.status not in _DONE]

    def cancel(self, order):
        for send in self.sends:
            if send.trade is not None and send.order_id == order.orderId and send.state == 'live':
                self.finish(send)

    def finish(self, send):
        """The broker reports the order cancelled with nothing filled: exact
        final-quantity evidence, live for an order the session can see and as
        a completed order for one it cannot."""
        tracker = self.station.trader.order_tracker
        if send.trade is not None:
            send.trade.orderStatus.status = 'Cancelled'
            tracker.on_trade(send.trade)
        else:
            order = Order(orderId=send.order_id, clientId=CLIENT_ID, permId=5000 + send.order_id,
                          action=send.action, totalQuantity=send.quantity, orderType=send.order.orderType,
                          orderRef=send.order.orderRef, account=send.order.account, filledQuantity=0)
            tracker.on_trade(Trade(send.contract, order, OrderStatus(
                orderId=send.order_id, permId=order.permId, status='Cancelled', filled=0, remaining=0)),
                completed=True)
        send.state = 'finished'


class _Station:
    """One trader_service process on the journal file in ``directory``."""

    STORAGE = ('healthy', 'the journal cannot be reached', 'the claim cannot be written',
               'the reservation cannot be written')

    def __init__(self, directory, broker, number, held=None):
        self.number, self.broker = number, broker
        self.trader = trader = _coordinated_trader(pathlib.Path(directory), held=0)
        held = _HELD if held is None else held
        contracts = {LONG.conId: LONG, SHORT.conId: SHORT, FLAT.conId: FLAT}
        trader.get_positions = lambda: [Position(trader.ib_account, contracts[conid], quantity, 10.0)
                                        for conid, quantity in held.items() if quantity]
        trader.risk_gate = RiskGate(RiskLimits(max_signals_per_hour=1_000_000), trader.event_store)
        trader.startup_time = dt.datetime(2026, 12, 8, 15, 0)      # read only when a refusal is formatted
        # The harness's in-memory event store compares naive with aware
        # timestamps once the lifecycle tracker has written to it; the gates
        # only need WHICH submissions exist.
        events = trader.event_store
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        quotes = {conid: SimpleNamespace(contract=contracts[conid], last=last, close=last, bid=bid, ask=ask)
                  for conid, (last, bid, ask) in _QUOTES.items()}
        trader.client.ib.tickers = lambda: list(quotes.values())
        trader.client.get_snapshot = AsyncMock(side_effect=lambda contract: quotes[contract.conId])
        trader.client.ib.accountValues = lambda: [
            SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='USD', value='1000000'),
            SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='JPY', value='0.0067'),
            SimpleNamespace(account='DU_SOMEONE_ELSE', tag='ExchangeRate', currency='JPY', value='99')]
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0, daily_pnl_evaluable=True,
            portfolio_value=1_000_000, portfolio_value_evaluable=True)
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': 100, 'equityWithLoanAfter': 1_000_000})
        trader.client.ib.client = SimpleNamespace(getReqId=broker.allocate)
        trader.client.ib.openTrades = broker.open_trades
        trader.client.ib.cancelOrder = MagicMock(side_effect=broker.cancel)
        trader.client.subscribe_place_order = AsyncMock(side_effect=broker.place)
        self.journal = trader.server_order_journal()        # this process's handle on the durable journal
        self.account = trader.ib_account
        broker.station = self

    # -- what the journals say ------------------------------------------------

    def _memory(self):
        return getattr(self.trader, '_emergency_order_journal', None)

    def claims(self, intent):
        memory = self._memory()
        return self.journal.get(intent), None if memory is None else memory.get(intent)

    def reservation(self, intent, order_id):
        def find(journal):
            return next((row for row in journal.list_reservations(self.account, True)
                         if (row['intent_id'], row['client_id'], row['order_id']) == (intent, CLIENT_ID, order_id)),
                        None)
        memory = self._memory()
        return find(self.journal), None if memory is None else find(memory)

    @contextlib.contextmanager
    def storage(self, state, failure=None):
        """Journal trouble for the duration of one request."""
        failure = failure or sqlite3.OperationalError('database is locked')
        target, name = {'healthy': (None, None),
                        'the journal cannot be reached': (self.trader, 'server_order_journal'),
                        'the claim cannot be written': (self.journal, 'claim'),
                        'the reservation cannot be written': (self.journal, 'reserve_order')}[state]
        if target is not None:
            setattr(target, name, MagicMock(side_effect=failure))
        try:
            yield
        finally:
            if target is not None:
                delattr(target, name)

    # -- what the trader is asked to do ----------------------------------------

    def ask(self, intent, request):
        trader = self.trader
        if request.path == 'expressive':        # approve, the auto-executor, the emergency close
            return trader.place_expressive_order(request.contract, request.action, request.quantity,
                                                 {'order_type': 'MARKET'}, algo_name=request.owner,
                                                 client_intent_id=intent)
        if request.path == 'simple':            # mmr buy / sell / close
            return TraderServiceApi(trader).place_order_simple(
                request.contract, request.action, equity_amount=None, quantity=request.quantity, limit_price=None,
                market_order=True, algo_name=request.owner, client_intent_id=intent)
        last, bid, ask = _QUOTES[request.contract.conId]    # mmr protect, the disaster stop
        trigger = round(bid * 0.8, 2) if request.action == 'SELL' else round(ask * 1.2, 2)
        return trader.place_standalone_order(request.contract, request.action, request.quantity, 'STP',
                                             aux_price=trigger, order_ref=request.owner, client_intent_id=intent)

    async def reserved(self, contract, side):
        """What the reduction coordinator counts as spoken for on one side of
        one instrument: working orders it can see, plus reservations whose
        orders it cannot."""
        hidden = await self.trader.unobserved_reduction_quantity(contract, side)
        return hidden + sum(float(trade.order.totalQuantity) for trade in self.trader.working_trades(contract)
                            if trade.order.action == side)

    def replay_open_orders(self):
        """What a reconnect delivers: every order still working at the broker,
        as new Trades of the new session."""
        for send in self.broker.sends:
            if send.reached and send.state == 'live':
                order = Order(orderId=send.order_id, clientId=CLIENT_ID, permId=5000 + send.order_id,
                              action=send.action, totalQuantity=send.quantity, orderType=send.order.orderType,
                              auxPrice=send.order.auxPrice, tif=send.order.tif, orderRef=send.order.orderRef,
                              account=send.order.account)
                send.trade = Trade(send.contract, order, OrderStatus(
                    orderId=send.order_id, permId=order.permId, status='Submitted', filled=Decimal(0),
                    remaining=Decimal(str(send.quantity))))
                self.trader.order_tracker.on_trade(send.trade)

    def close(self):
        tracker = self.trader.order_tracker
        tracker.close(timeout=1)
        if tracker._journal is not None:
            tracker._journal.close()
        if tracker._temporary is not None:
            tracker._temporary.cleanup()
        self.journal.journal.close()


_EVERY_SITUATION = (
    'an exit went out with the journal healthy',
    'an exit went out while the journal could not be reached',
    'an exit went out while its claim could not be written',
    'an exit went out while its reservation could not be written',
    'an open went out',
    'an open was refused for want of a durable record',
    'a send lost its receipt',
    'a send never reached the wire',
    'a request was refused before any order was reserved',
    'a request whose order was reserved was asked again',
    'a request whose order this process reserved was asked again while its durable claim could not be read',
    'a request refused for good was asked again',
    'another request was made under a used id',
    'the broker reported an order finished',
    'the operator retired a send that never arrived',
    'the trader restarted with orders at the broker',
    'a request claimed only in memory was asked again after a restart',
    'an exit reserved only in memory was asked again after a restart',
    'a request whose send did not report back was asked again after a restart',
    'a send was refused by a closed socket',
    'a request whose send a closed socket refused was asked again after a restart',
)
_SEEN: collections.Counter = collections.Counter()

_KINDS = st.sampled_from(['exit-long', 'exit-long', 'exit-short', 'open'])
_PATHS = st.sampled_from(['expressive', 'simple', 'standalone'])
_QUANTITIES = st.integers(1, 7)             # small beside the positions: every exit fits beside the others
_OWNERS = st.sampled_from(['orb_one', 'orb_two', 'global'])
_ORDER_IDS = st.sampled_from([True, True, True, True, False])      # False: the gateway has no order id to give
_WIRE = st.sampled_from(['acknowledged', 'acknowledged', 'acknowledged', 'no receipt', 'never reached the wire'])
_STORAGE = st.sampled_from(('healthy', 'healthy') + _Station.STORAGE)
_OUTAGES_THAT_HIDE_A_DURABLE_CLAIM = ('the journal cannot be reached', 'the claim cannot be written')
_MOST_RESTARTS = 4                          # trader processes per history; each costs a real startup
# A fourth thing a send can meet, beside the three of _WIRE. It is not drawn
# with them: a request whose send met it ends with NOTHING reserved, which is
# the opposite of what `IntentMachine._new` holds for every send that may be at
# the broker. It has rules of its own (below `_again`).
_CLOSED_SOCKET = 'refused by a closed socket'


class IntentMachine(RuleBasedStateMachine):
    """Requests, repeats, restarts and journal outages against one broker."""

    requests = Bundle('requests')

    def __init__(self):
        super().__init__()
        self.directory = tempfile.mkdtemp(prefix='mmr_invariant_intents_')
        self.loop = asyncio.new_event_loop()
        self.broker = _Broker()
        self.station = _Station(self.directory, self.broker, 1)
        self.made: dict[str, _Request] = {}
        self.forgotten: collections.Counter = collections.Counter()
        # Direct exits reserved only in memory whose send failed, and the
        # process that made each (see _new, and PART III 4).
        self.looks_unsent: dict[str, int] = {}
        self._run(self.station.reserved(LONG, 'SELL'))      # a running service has read its books

    def teardown(self):
        self.station.close()
        self.loop.run_until_complete(self.loop.shutdown_default_executor())
        self.loop.close()
        shutil.rmtree(self.directory, ignore_errors=True)

    def _run(self, awaitable):
        return self.loop.run_until_complete(awaitable)

    def _ask(self, intent, request, wire='acknowledged', storage='healthy', order_ids=True):
        """Make one request and check what must hold for EVERY request."""
        station, broker = self.station, self.broker
        durable, memory = station.claims(intent)
        spent = bool(durable and durable['orders']) or bool(memory and memory['orders'])
        attempts = len(broker.sends)
        broker.wire, broker.opening = wire, request.opens
        if not order_ids:
            station.trader.client.ib.client.getReqId = lambda: -1
        try:
            with station.storage(storage):
                result = self._run(station.ask(intent, request))
        finally:
            broker.wire = 'acknowledged'
            station.trader.client.ib.client.getReqId = broker.allocate
        new = broker.sends[attempts:]
        durable, memory = station.claims(intent)
        reserved = bool(durable and durable['orders']) or bool(memory and memory['orders'])
        told_nothing_was_sent = bool(getattr(result, 'not_submitted', False))

        assert len(new) <= 1, f'{intent}: one request put {len(new)} orders on the wire'
        assert broker.arrivals(intent) <= 1 + self.forgotten[intent], f'{intent} reached the broker twice'
        # ...and an order that was handed to the wire had been reserved, so
        # it is never handed to the wire again, whether or not it arrived.
        handed_over = sum(1 for send in broker.sends if send.intent == intent)
        assert handed_over <= 1 + self.forgotten[intent], (
            f'{intent}: an order that had been reserved was put on the wire again ({handed_over} sends)')
        if spent:
            assert not new, f'{intent} had reserved an order and was sent again'
            assert not result.is_success()
        if told_nothing_was_sent:
            assert not result.is_success()
            assert not new and not reserved, f'{intent}: told "nothing was sent" with an order reserved'
        if result.is_success():
            assert [send.reached for send in new] == [True], f'{intent}: success with nothing on the wire'
        for send in new:
            assert (send.intent, send.contract.conId, send.action) == (
                intent, request.contract.conId, request.action)
        return SimpleNamespace(result=result, new=new, reserved=reserved, spent=spent,
                               told_nothing_was_sent=told_nothing_was_sent)

    # -- requests --------------------------------------------------------------

    @rule(target=requests, kind=st.sampled_from(['exit-long', 'exit-short']), path=_PATHS, quantity=_QUANTITIES,
          owner=_OWNERS, wire=_WIRE, storage=_STORAGE, order_ids=_ORDER_IDS)
    def an_exit_is_requested(self, kind, path, quantity, owner, wire, storage, order_ids):
        return self._new(kind, path, quantity, owner, wire, storage, order_ids)

    @rule(target=requests, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS, wire=_WIRE, storage=_STORAGE,
          order_ids=_ORDER_IDS)
    def an_open_is_requested(self, path, quantity, owner, wire, storage, order_ids):
        return self._new('open', path, quantity, owner, wire, storage, order_ids)

    @rule(intent=requests, wire=_WIRE, storage=_STORAGE)
    def the_same_request_is_asked_again(self, intent, wire, storage):
        self._again(intent, wire, storage)

    @rule(target=requests, kind=_KINDS, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS, wire=_WIRE,
          storage=_STORAGE)
    def a_request_is_refused_for_good_and_asked_again(self, kind, path, quantity, owner, wire, storage):
        intent = self._new(kind, path, quantity, owner, 'acknowledged', 'healthy', order_ids=False)
        self._again(intent, wire, storage)
        return intent

    @rule(target=requests, kind=_KINDS, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS, wire=_WIRE,
          outage=st.sampled_from(_OUTAGES_THAT_HIDE_A_DURABLE_CLAIM), again=_WIRE)
    def a_request_is_asked_again_by_the_process_that_reserved_its_order_while_the_claim_cannot_be_read(
            self, kind, path, quantity, owner, wire, outage, again):
        """Claimed and reserved durably, handed to the wire; then the journal
        cannot say so. The process that reserved the order still knows, and
        sends nothing under that id whatever became of the send (``_again``
        holds it; owner decision 62)."""
        intent = self._new(kind, path, quantity, owner, wire, 'healthy', True)
        self._again(intent, again, outage)
        return intent

    @precondition(lambda self: self.station.number < _MOST_RESTARTS)
    @rule(target=requests, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS,
          outage=st.sampled_from(_OUTAGES_THAT_HIDE_A_DURABLE_CLAIM), wire=_WIRE)
    def an_exit_claimed_only_in_memory_is_asked_again_after_a_restart(self, path, quantity, owner, outage, wire):
        intent = self._new('exit-long', path, quantity, owner, 'acknowledged', outage, True)
        self._restart()
        self._again(intent, wire, 'healthy')
        return intent

    @precondition(lambda self: self.station.number < _MOST_RESTARTS)
    @rule(target=requests, kind=st.sampled_from(['exit-long', 'exit-short']), path=_PATHS, quantity=_QUANTITIES,
          owner=_OWNERS, wire=_WIRE, again=_WIRE, storage=_STORAGE)
    def an_exit_reserved_only_in_memory_is_asked_again_after_a_restart(
            self, kind, path, quantity, owner, wire, again, storage):
        """The claim was written, the reservation could not be: the order went
        out remembered in memory, and the memory is gone. The claim is still
        there, and it must refuse the request whatever became of the send."""
        intent = self._new(kind, path, quantity, owner, wire, 'the reservation cannot be written', True)
        self._restart()
        self._again(intent, again, storage)
        if intent not in self.looks_unsent:
            _SEEN['an exit reserved only in memory was asked again after a restart'] += 1
        return intent

    @precondition(lambda self: self.station.number < _MOST_RESTARTS)
    @rule(target=requests, kind=_KINDS, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS,
          wire=st.sampled_from(['no receipt', 'never reached the wire']), again=_WIRE, storage=_STORAGE)
    def a_request_whose_send_did_not_report_back_is_asked_again_after_a_restart(
            self, kind, path, quantity, owner, wire, again, storage):
        """Everything was written down and the send's outcome is unknown. The
        next process finds the reservation and must not send the order again."""
        intent = self._new(kind, path, quantity, owner, wire, 'healthy', True)
        self._restart()
        self._again(intent, again, storage)
        _SEEN['a request whose send did not report back was asked again after a restart'] += 1
        return intent

    def _new(self, kind, path, quantity, owner, wire, storage, order_ids):
        if kind == 'open' and path == 'standalone':
            path = 'expressive'                 # a protective order never opens
        intent = f'request-{len(self.made) + 1}'
        request = self.made[intent] = _Request(kind, path, quantity, owner)
        asked = self._ask(intent, request, wire, storage, order_ids)
        result = asked.result
        healthy = storage == 'healthy'

        if not order_ids:
            # No order id to be had: refused before anything could be reserved.
            assert not asked.new and not asked.reserved and not result.is_success()
            _SEEN['a request was refused before any order was reserved'] += 1
        elif request.opens and not healthy:
            # An opening order needs a durable claim AND a durable reservation.
            assert not asked.new and not asked.reserved and not result.is_success()
            _SEEN['an open was refused for want of a durable record'] += 1
        else:
            # Everything else goes to the wire exactly as asked - an exit in
            # particular whatever state the journal is in.
            send, = asked.new
            assert send.quantity == quantity and send.durable is healthy
            assert asked.reserved
            assert result.is_success() is (wire == 'acknowledged')
            if wire == 'acknowledged':
                _SEEN['an open went out' if request.opens else {
                    'healthy': 'an exit went out with the journal healthy',
                    'the journal cannot be reached': 'an exit went out while the journal could not be reached',
                    'the claim cannot be written': 'an exit went out while its claim could not be written',
                    'the reservation cannot be written':
                        'an exit went out while its reservation could not be written'}[storage]] += 1
            else:
                _SEEN['a send lost its receipt' if send.reached else 'a send never reached the wire'] += 1
        if healthy and path == 'expressive' and not result.is_success() and not asked.reserved:
            assert asked.told_nothing_was_sent, f'{intent}: a refusal that reserved nothing did not say so'
        if (path == 'simple' and storage == 'the reservation cannot be written' and asked.new
                and not result.is_success()):
            # A direct order whose send failed after its reservation fell back
            # to memory: the durable claim is filed as if nothing had been
            # reserved (PART III, 4). In this process the claim in memory
            # still answers for it; what a later process does with the
            # request is left out of the generated histories (see _again).
            self.looks_unsent[intent] = self.station.number
        return intent

    def _again(self, intent, wire, storage):
        if self.looks_unsent.get(intent, self.station.number) != self.station.number:
            # Not generated: the process that held this exit's reservation in
            # memory is gone, and the durable claim reads as if nothing had
            # been reserved, so the request is granted and sent a second time.
            # Pinned in PART III (4).
            return
        durable, memory = self.station.claims(intent)
        hidden = storage in _OUTAGES_THAT_HIDE_A_DURABLE_CLAIM and durable is not None and memory is None
        # This process handed an order of this intent to the wire - so it had
        # reserved one, and has not given it back (a send a closed socket
        # refused is not among `sends`).
        reserved_here = any(send.intent == intent and send.station == self.station.number
                            for send in self.broker.sends)
        if hidden and not reserved_here:
            # Not generated: while the durable claim cannot be read, an id
            # under which THIS process reserved no order is granted afresh by
            # the in-memory journal - one a process before this one sent, one
            # refused for good, one claimed and never reserved. A limit of
            # the model (see the top of this file).
            storage = 'healthy'
        asked = self._ask(intent, self.made[intent], wire, storage)
        holder = memory or durable              # the journal that answers for this id
        if hidden and reserved_here:
            # The journal that holds the claim cannot say so, and the process
            # that reserved the order still knows: nothing is sent, whatever
            # became of the order, and the caller is not told "nothing was
            # sent".
            assert not asked.new, f'{intent} was sent again while its durable claim could not be read'
            assert not asked.result.is_success() and not asked.told_nothing_was_sent
            assert self.station.claims(intent) == (durable, None), 'the refused repeat was claimed in memory'
            _SEEN['a request whose order this process reserved was asked again '
                  'while its durable claim could not be read'] += 1
        if asked.spent:
            _SEEN['a request whose order was reserved was asked again'] += 1
        elif holder is not None and holder['status'] != 'RETRYABLE':
            # Refused for good, or an attempt whose end was never recorded:
            # the answer is replayed, the request is not evaluated again.
            assert not asked.new and not asked.result.is_success()
            if holder['status'] == 'REJECTED':
                _SEEN['a request refused for good was asked again'] += 1
        elif holder is None and self.forgotten[intent]:
            _SEEN['a request claimed only in memory was asked again after a restart'] += 1

    # -- a send ib_async refused on a closed socket ---------------------------------
    # Owner decision 17b (2026-12-13): "a synchronous Not-connected from the
    # send proves nothing left the process". The order was reserved and handed
    # to ib_async, which refused it before a frame was queued. The server
    # gives the reservation back and answers "not sent". Harm 3 is not
    # touched by that: what is reserved is still exactly what may still
    # execute, and this order cannot - the invariants after every step never
    # find it on the wire or on the books. Harm 1 holds as for any request
    # refused for good: the id is spent.

    def _refused_by_a_closed_socket(self, kind, path, quantity, owner, storage):
        if kind == 'open' and path == 'standalone':
            path = 'expressive'                 # a protective order never opens
        intent = f'request-{len(self.made) + 1}'
        request = self.made[intent] = _Request(kind, path, quantity, owner)
        already = len(self.broker.refused)
        asked = self._ask(intent, request, _CLOSED_SOCKET, storage)
        refused = self.broker.refused[already:]

        assert not asked.result.is_success()
        assert not asked.new, f'{intent}: an order ib_async refused to send counts as handed to the wire'
        assert not asked.reserved, f'{intent}: an order ib_async refused to send is still reserved'
        if request.opens and storage != 'healthy':
            # An opening order needs a durable claim AND a durable
            # reservation: refused before its send was tried.
            assert not refused
            return intent
        send, = refused
        assert (send.intent, send.contract.conId, send.action, send.quantity) == (
            intent, request.contract.conId, request.action, quantity)
        assert send.durable is (storage == 'healthy')
        # The caller is told that nothing was sent - by every door but the
        # direct one after its reservation had fallen back to memory: the
        # branch that answers there never says so (PART III, 4, is about that
        # branch; this history is not one of its defect's).
        fell_back = path == 'simple' and storage == 'the reservation cannot be written'
        assert asked.told_nothing_was_sent is not fell_back, f'{intent}: {asked.result.error}'
        _SEEN['a send was refused by a closed socket'] += 1
        return intent

    @rule(target=requests, kind=_KINDS, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS, storage=_STORAGE,
          again=_WIRE, later=_STORAGE)
    def a_send_is_refused_by_a_closed_socket_and_the_request_asked_again(
            self, kind, path, quantity, owner, storage, again, later):
        """Whatever the wire and the journal do when it is asked again, the
        same process sends nothing under that id (``_again`` holds it)."""
        intent = self._refused_by_a_closed_socket(kind, path, quantity, owner, storage)
        self._again(intent, again, later)
        return intent

    @precondition(lambda self: self.station.number < _MOST_RESTARTS)
    @rule(target=requests, kind=_KINDS, path=_PATHS, quantity=_QUANTITIES, owner=_OWNERS,
          storage=st.sampled_from(['healthy', 'the reservation cannot be written']), again=_WIRE)
    def a_send_is_refused_by_a_closed_socket_and_the_request_asked_again_after_a_restart(
            self, kind, path, quantity, owner, storage, again):
        """The claim was written durably, so the next process finds it and
        sends nothing either - also where the reservation had been held in
        memory and is gone with the process that held it."""
        intent = self._refused_by_a_closed_socket(kind, path, quantity, owner, storage)
        self._restart()
        sends = len(self.broker.sends)
        self._again(intent, again, 'healthy')
        assert len(self.broker.sends) == sends, f'{intent} was sent by the process after the one that refused it'
        _SEEN['a request whose send a closed socket refused was asked again after a restart'] += 1
        return intent

    @rule(intent=requests, wire=_WIRE)
    def another_request_is_made_under_a_used_id(self, intent, wire):
        before = self.station.claims(intent)
        if before == (None, None):
            return                              # the id was never claimed: it is free
        asked = self._ask(intent, self.made[intent].but(quantity=self.made[intent].quantity + 1), wire)
        assert not asked.new and not asked.result.is_success()
        assert self.station.claims(intent) == before, 'a refused request changed the record of the first'
        _SEEN['another request was made under a used id'] += 1

    # -- the world moves ---------------------------------------------------------

    def _sends(self, **criteria):
        return [send for send in self.broker.sends
                if send.state == 'live' and all(getattr(send, name) == value for name, value in criteria.items())]

    @precondition(lambda self: self._sends(reached=True))
    @rule(data=st.data())
    def the_broker_reports_an_order_finished(self, data):
        self.broker.finish(data.draw(st.sampled_from(self._sends(reached=True))))
        _SEEN['the broker reported an order finished'] += 1

    def _phantoms(self):
        return [send for send in self._sends(reached=False) if send.durable or send.station == self.station.number]

    @precondition(lambda self: self._phantoms())
    @rule(data=st.data())
    def the_operator_retires_a_send_that_never_arrived(self, data):
        send = data.draw(st.sampled_from(self._phantoms()))
        answer = self._run(self.station.trader.settle_order_reservation(
            send.intent, CLIENT_ID, send.order_id, 'the broker confirms it never received this order'))
        assert answer['settled'] is True, answer
        assert [(row['intent_id'], row['order_id'], row['actor']) for row in self.station.journal.settlements()
                if (row['intent_id'], row['order_id']) == (send.intent, send.order_id)] == [
                    (send.intent, send.order_id, 'operator')]
        send.state = 'retired'
        _SEEN['the operator retired a send that never arrived'] += 1

    @precondition(lambda self: self.station.number < _MOST_RESTARTS)
    @rule()
    def the_trader_restarts(self):
        self._restart()

    def _restart(self):
        for intent in self.made:
            durable, memory = self.station.claims(intent)
            if durable is None and memory is not None:
                self.forgotten[intent] += 1     # a claim held in memory dies with the process
        self.station.close()
        self.station = _Station(self.directory, self.broker, self.station.number + 1)
        self.station.replay_open_orders()
        self._run(self.station.reserved(LONG, 'SELL'))
        if self._sends(reached=True):
            _SEEN['the trader restarted with orders at the broker'] += 1

    # -- after every step --------------------------------------------------------

    @invariant()
    def no_order_reached_the_wire_unrecorded(self):
        assert not self.broker.breaches, self.broker.breaches

    @invariant()
    def what_is_reserved_is_exactly_what_may_still_execute(self):
        station = self.station

        def counts(send):
            # Still executable (it reached the broker and has not finished),
            # or an attempt whose record this process still holds.
            return send.state == 'live' and (send.reached or send.durable or send.station == station.number)

        for contract, side in ((LONG, 'SELL'), (SHORT, 'BUY')):
            owed = sum(send.quantity for send in self.broker.sends
                       if (send.contract.conId, send.action) == (contract.conId, side) and counts(send))
            assert self._run(station.reserved(contract, side)) == owed, f'{side} {contract.symbol}'
        # ...and, the evaluation above having retired what the broker proved
        # finished, the books name exactly the attempts not proven finished.
        on_the_books = sorted((row['intent_id'], row['order_id'])
                              for row in self._run(station.trader.list_order_reservations()))
        assert on_the_books == sorted(
            (send.intent, send.order_id) for send in self.broker.sends
            if send.state == 'live' and (send.durable or send.station == station.number))


_INTENT_SETTINGS = settings(max_examples=60, stateful_step_count=15, deadline=None, derandomize=True,
                            database=None, suppress_health_check=_EVERY_CHECK_OFF)


def test_no_request_is_sent_twice_or_unrecorded_through_restarts_and_journal_outages():
    _SEEN.clear()
    run_state_machine_as_test(IntentMachine, settings=_INTENT_SETTINGS)
    thin = {situation: _SEEN[situation] for situation in _EVERY_SITUATION if _SEEN[situation] < 3}
    assert not thin, f'situations the generated histories barely reached: {thin}'


# -- a send refused by a closed socket, stated by itself -------------------------
# The machine above meets this among everything else; here it is the whole
# history, for ALL requests: nothing on the wire, nothing reserved, the
# caller told so where the door can say it, and the id never sent - asked
# again by the process that refused it and by every process after it.

@settings(max_examples=40, deadline=None, derandomize=True, database=None, suppress_health_check=_EVERY_CHECK_OFF)
@given(kind=st.sampled_from(['exit-long', 'exit-short', 'open']), path=_PATHS, quantity=st.integers(1, 3000),
       storage=st.sampled_from(['healthy', 'the reservation cannot be written']),
       asked_before_the_restart=st.booleans(), restarts=st.integers(0, 2), again=_WIRE)
def test_a_send_refused_by_a_closed_socket_is_neither_reserved_nor_counted_and_its_id_is_never_sent(
        kind, path, quantity, storage, asked_before_the_restart, restarts, again):
    if kind == 'open':
        path, storage = ('expressive' if path == 'standalone' else path), 'healthy'
    request = _Request(kind, path, quantity, 'orb_one')
    with _traders() as (station, broker, run, restart):
        broker.wire, broker.opening = _CLOSED_SOCKET, request.opens
        with station.storage(storage):
            first = run(station.ask('the-request', request))
        refused, = broker.refused
        assert (refused.contract.conId, refused.action, refused.quantity) == (
            request.contract.conId, request.action, quantity)
        assert not broker.breaches, broker.breaches         # it had been reserved, exactly, when it was handed over
        assert not first.is_success() and broker.sends == []
        durable, memory = station.claims('the-request')
        assert not (durable and durable['orders']) and not (memory and memory['orders'])
        fell_back = path == 'simple' and storage == 'the reservation cannot be written'
        assert bool(getattr(first, 'not_submitted', False)) is not fell_back
        if not request.opens:
            assert run(station.reserved(request.contract, request.action)) == 0
        assert run(station.trader.list_order_reservations()) == []

        broker.wire = again
        retries = [run(station.ask('the-request', request))] if asked_before_the_restart else []
        for _ in range(restarts):
            station = restart()
            retries.append(run(station.ask('the-request', request)))
        assert broker.sends == [] and len(broker.refused) == 1, 'the request was handed to the wire again'
        assert not any(retry.is_success() for retry in retries), 'the same intent was granted again'


# -- the operator retires a send while the journal cannot be written, stated by itself ---
# Owner decision 17b (2026-12-13): "`reservations settle --attest` accepted in
# memory while the journal is down". The machine above retires sends with the
# journal well. Here, for ALL exits whose send never arrived and both ways a
# journal fails to take a record: the act is accepted, and a reservation
# missing from the books has its audit row in the journal or a pending record
# in the process that took the act - never neither, and never two rows. A
# process that starts before the row is written has the reservation back.

@settings(max_examples=30, deadline=None, derandomize=True, database=None, suppress_health_check=_EVERY_CHECK_OFF)
@given(kind=st.sampled_from(['exit-long', 'exit-short']), path=_PATHS, quantity=st.integers(1, 3000),
       outage=st.sampled_from(['the journal cannot be reached', 'the record cannot be written']),
       evaluations=st.integers(0, 3), restarts_before_the_journal_answers=st.booleans())
def test_a_reservation_the_operator_retires_while_the_journal_cannot_be_written_is_never_missing_without_a_record(
        kind, path, quantity, outage, evaluations, restarts_before_the_journal_answers):
    request = _Request(kind, path, quantity, 'orb_one')
    side = (request.contract, request.action)
    why = 'the broker confirms it never received this order'
    with _traders() as (station, broker, run, restart):
        broker.wire = 'never reached the wire'
        run(station.ask('never-arrived', request))
        broker.wire = 'acknowledged'
        send, = broker.sends
        key = ('never-arrived', CLIENT_ID, send.order_id)
        assert run(station.reserved(*side)) == quantity

        def records():
            return [(row['actor'], row['reason']) for row in station.journal.settlements(station.account)
                    if (row['intent_id'], row['client_id'], row['order_id']) == key]

        def pending():
            return key in station.trader.__dict__.get('_pending_operator_settlements', {})

        def on_the_books():
            return [(row['intent_id'], row['order_id']) for row in run(station.trader.list_order_reservations())]

        with contextlib.ExitStack() as the_outage:
            if outage == 'the journal cannot be reached':
                the_outage.enter_context(station.storage(outage))
            else:
                station.journal.record_settlement = MagicMock(
                    side_effect=sqlite3.OperationalError('database is locked'))
                the_outage.callback(delattr, station.journal, 'record_settlement')
            answer = run(station.trader.settle_order_reservation(*key, why))
            assert answer['settled'] is True and answer['durable'] is False, answer
            for _ in range(evaluations):
                assert run(station.reserved(*side)) == 0, 'the act did not hold in the process that took it'
                assert on_the_books() == []
            assert pending() and records() == [], 'missing from the books: a pending record, and no row yet'
            if restarts_before_the_journal_answers:
                station = restart()
        if restarts_before_the_journal_answers:
            assert not pending() and records() == [], 'nothing remembers the act'
            assert run(station.reserved(*side)) == quantity, 'so the shares are reserved again'
            assert on_the_books() == [('never-arrived', send.order_id)]
        else:
            for _ in range(2):
                assert run(station.reserved(*side)) == 0
                assert not pending() and records() == [('operator', why)], 'exactly one row, the operator\'s'
            assert on_the_books() == []


# ===========================================================================
# PART III - three properties the code does not satisfy today
# ===========================================================================
# Each is a counterexample to a harm stated at the top of this file, found on
# the unmodified code and pinned here ``xfail(strict)``: the marker expires
# loudly the day the defect is fixed. PART II does not generate these
# histories, and says so where it leaves them out.

@contextlib.contextmanager
def _one_trader(held=None):
    directory = tempfile.mkdtemp(prefix='mmr_invariant_intents_')
    loop = asyncio.new_event_loop()
    broker = _Broker()
    station = _Station(directory, broker, 1, held)
    try:
        loop.run_until_complete(station.reserved(LONG, 'SELL'))
        yield station, broker, loop.run_until_complete
    finally:
        station.close()
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()
        shutil.rmtree(directory, ignore_errors=True)


# -- 1. an open with nothing durable behind it --------------------------------

_STORAGE_FAILURES = st.sampled_from([OSError('database or disk is full'),
                                     sqlite3.OperationalError('database is locked'),
                                     TimeoutError('journal write timed out')])


# No shrinking phase: today it fails on its first example, and shrinking that
# costs ten seconds of every run. With the defect fixed all 25 examples run.
@settings(max_examples=25, deadline=None, derandomize=True, database=None, suppress_health_check=_EVERY_CHECK_OFF,
          phases=(Phase.generate,))
@given(held=st.integers(1, 400), beyond=st.integers(1, 200), long=st.booleans(),
       path=st.sampled_from(['expressive', 'simple']), failure=_STORAGE_FAILURES)
def test_no_order_opens_exposure_without_a_durable_reservation_when_a_flip_meets_a_storage_failure(
        held, beyond, long, path, failure):
    """For ALL positions, ALL sizes that cross them, both sides, both order
    paths and every kind of storage failure: what goes out is the reduction
    (an exit does not wait on storage) and nothing beyond it."""
    position = held if long else -held
    request = _Request('across-zero', path, held + beyond, 'orb_one', action='SELL' if long else 'BUY')
    with _one_trader({LONG.conId: position}) as (station, broker, run):
        with station.storage('the reservation cannot be written', failure):
            run(station.ask('across-zero', request))
        sent = sum(send.quantity for send in broker.sends)
        assert station.journal.list_reservations(None, True) == [], 'nothing durable could be written'
        assert sent >= held, 'the reduction of the position must still go out'
        assert sent <= held, (f'{sent - held:g} sent beyond a position of {position:g}: exposure was opened '
                              'with no durable reservation behind it')


# -- 2. shares released with no record of why ----------------------------------

@contextlib.contextmanager
def _clocks(now=1_800_000_000.0):
    """The instant, for the runtime and the journal alike."""
    clock = _Clock(now)
    real = trading_runtime.time
    trading_runtime.time = clock
    try:
        with _journal_clock(clock):
            yield clock
    finally:
        trading_runtime.time = real


def _what_became_of_a_send_that_never_arrived(outage, failure=None, quantity=40):
    """An exit is reserved; its send never reaches the broker and nothing
    ever reports it. Thirty seconds on, in a session whose broker replay had
    completed before the claim, the server may conclude it never happened and
    release its shares - by recording that it did so. Returns what is still
    reserved after one evaluation under ``outage``, and the records written."""
    with _clocks() as clock, _one_trader() as (station, broker, run):
        station.trader._execution_replay_completed_epoch = clock.now - 10
        station.trader.client.ib.trades = lambda: []          # ib_async holds no Trade for it either
        broker.wire = 'never reached the wire'
        run(station.ask('never-arrived', _Request('exit-long', 'expressive', quantity, 'orb_one')))
        broker.wire = 'acknowledged'
        assert run(station.reserved(LONG, 'SELL')) == quantity
        clock.now += 30.0
        with station.storage(outage, failure):
            reserved = run(station.reserved(LONG, 'SELL'))
        return reserved, station.journal.settlements(station.account)


def test_a_send_that_never_arrived_is_released_only_together_with_its_record():
    reserved, records = _what_became_of_a_send_that_never_arrived('healthy')
    assert reserved == 0
    assert [(record['intent_id'], record['actor']) for record in records] == [
        ('never-arrived', 'trader_service:automatic')]
    assert records[0]['reason'].strip()


@pytest.mark.xfail(strict=True, reason=(
    'BUG-38: a claim classified as a phantom is left out of the capacity sum before its audit row is '
    'attempted, so a failed (or impossible) audit write still releases its shares for that evaluation'))
@pytest.mark.parametrize('failure', [
    OSError('database or disk is full'), sqlite3.OperationalError('database is locked'),
    sqlite3.IntegrityError('constraint failed'), TimeoutError('journal write timed out'), None,
], ids=['disk-full', 'locked', 'constraint', 'timeout', 'journal-unreachable'])
def test_capacity_is_never_released_without_a_record(failure):
    """For ALL failures of the audit write - and for a journal that cannot be
    reached at all - a claim retired without broker evidence is still
    reserving on that same evaluation."""
    if failure is None:
        reserved, records = _what_became_of_a_send_that_never_arrived('the journal cannot be reached')
    else:
        with pytest.MonkeyPatch.context() as patch:
            def no_audit_row(self, *args, **kwargs):
                raise failure
            patch.setattr(ServerOrderJournal, 'record_settlement', no_audit_row)
            reserved, records = _what_became_of_a_send_that_never_arrived('healthy')
    assert records == []
    assert reserved == 40, f'{40 - reserved:g} shares were released with no record of why'


# -- 3. one intent, two orders ---------------------------------------------------

@pytest.mark.parametrize('quantity', [5, 5000], ids=['part-of-the-position', 'the-whole-position'])
@pytest.mark.parametrize('outage', _OUTAGES_THAT_HIDE_A_DURABLE_CLAIM)
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
def test_an_exit_already_sent_is_not_sent_again_while_its_durable_claim_cannot_be_read(path, outage, quantity):
    """Harm 1 across a journal outage: the first order went out, claimed and
    reserved durably; the caller, unsure, asks again while the journal is
    unavailable. With 5 of 5,000 held the second order works beside the
    first (10 sold for a request of 5); with the whole position it replaces
    it."""
    request = _Request('exit-long', path, quantity, 'orb_one')
    with _one_trader() as (station, broker, run):
        assert run(station.ask('the-exit', request)).is_success()
        with station.storage(outage):
            again = run(station.ask('the-exit', request))
        assert broker.arrivals('the-exit') == 1, (
            f'{broker.arrivals("the-exit")} orders reached the broker under one intent id')
        assert not again.is_success()


# -- 4. one intent, two orders, by another door ----------------------------------

@contextlib.contextmanager
def _traders(held=None):
    """One trader process after another on the same journal file, against one
    broker. ``restart()`` ends the running process and starts the next, which
    is told what a reconnect tells it (the orders still working at the broker)
    and knows nothing else."""
    directory = tempfile.mkdtemp(prefix='mmr_invariant_intents_')
    loop = asyncio.new_event_loop()
    broker = _Broker()
    stations = [_Station(directory, broker, 1, held)]

    def restart():
        stations[-1].close()
        stations.append(_Station(directory, broker, len(stations) + 1, held))
        stations[-1].replay_open_orders()
        loop.run_until_complete(stations[-1].reserved(LONG, 'SELL'))
        return stations[-1]

    try:
        loop.run_until_complete(stations[0].reserved(LONG, 'SELL'))
        yield stations[0], broker, loop.run_until_complete, restart
    finally:
        stations[-1].close()
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()
        shutil.rmtree(directory, ignore_errors=True)


_SENT_AGAIN_ON_THE_DIRECT_PATH = pytest.mark.xfail(strict=True, reason=(
    'WP-14 finding (no register id yet): a direct order (mmr buy / sell / close) whose send fails leaves '
    '_run_order_intent through its except branch, which reads and finishes the journal the intent STARTED '
    'with, not the one in force. With the reservation held in memory, the durable claim is filed RETRYABLE '
    'with no order, and after a restart the same exit is granted and sent a second time'))


@pytest.mark.parametrize('path', ['expressive', pytest.param('simple', marks=_SENT_AGAIN_ON_THE_DIRECT_PATH),
                                  'standalone'])
# No shrinking phase, as for BUG-12 above: on the direct path it fails on its
# first example today; on the other two paths all 25 run.
@settings(max_examples=25, deadline=None, derandomize=True, database=None, suppress_health_check=_EVERY_CHECK_OFF,
          phases=(Phase.generate,))
@given(short=st.booleans(), quantity=st.integers(1, 3000),
       wire=st.sampled_from(['no receipt', 'never reached the wire']), failure=_STORAGE_FAILURES,
       asked_before_the_restart=st.booleans(), restarts=st.integers(1, 2))
def test_an_exit_reserved_only_in_memory_whose_send_failed_is_never_sent_again(
        path, short, quantity, wire, failure, asked_before_the_restart, restarts):
    """Harm 1 across a restart. For ALL exits (either side, any size within
    the position), both ways a send can fail and every kind of storage
    failure: the exit was claimed durably, its reservation could only be kept
    in memory, and the send did not report back. Whether or not the order is
    at the broker, it was reserved, so the request is refused when it is asked
    again - by the same process and by every process after it - and no second
    order goes to the wire.

    On the direct path the caller is told RETRYABLE, and after a restart the
    exit goes out again: 10 sold for a request of 5. PART II leaves this
    history out (``IntentMachine.looks_unsent``); with the defect fixed, that
    exclusion goes and the machine generates it."""
    request = _Request('exit-short' if short else 'exit-long', path, quantity, 'orb_one')
    with _traders() as (station, broker, run, restart):
        broker.wire = wire
        with station.storage('the reservation cannot be written', failure):
            first = run(station.ask('the-exit', request))
        broker.wire = 'acknowledged'
        reached = 1 if wire == 'no receipt' else 0
        assert not first.is_success() and not getattr(first, 'not_submitted', False)
        assert (len(broker.sends), broker.arrivals('the-exit')) == (1, reached)
        retries = [run(station.ask('the-exit', request))] if asked_before_the_restart else []
        for _ in range(restarts):
            station = restart()
            retries.append(run(station.ask('the-exit', request)))
        assert broker.arrivals('the-exit') == reached, (
            f'{broker.arrivals("the-exit")} orders reached the broker under one intent id')
        assert len(broker.sends) == 1, 'an exit whose order had been reserved was put on the wire again'
        assert not any(retry.is_success() for retry in retries), 'the same intent was granted again'
