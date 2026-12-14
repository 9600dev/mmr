"""Before approving a recorded proposal NUMBER the executor checks whose proposal it is (BUG-82).

An intent records the number of the proposal it created. A close whose first attempt lost
its reply is retried, once the trader proves nothing was sent, by RESUMING that number:
``approve(N, resume=True)``. Numbers come from a sequence in the trading database and the
intent lives in the SQLite sidecar, so with a proposal store older than the intent journal
(one snapshot's own skew, a restore, a hand-copied file) N names another proposal - an
operator's, another strategy's. Measured before the fix: the operator's pending BUY 9 was
placed and filed as the close's order, while the holding stayed open with no stop.

Now the executor reads the row first (``AutoExecutor._recorded_proposal_is_foreign``). A
row that positively carries another ``client_intent_id``, or none, is neither approved nor
rejected: the number is dropped with a WARNING and the request proposes afresh in the same
pass. Unknown changes nothing: no store, no row, a read that fails - the resume is made
exactly as before.

Held here, at the executor (a real ``AutoExecutor`` and ``ProposalStore``, the
snapshot-bearing fake SDK):

* the control - its OWN proposal is resumed: the same number, the keyword ``resume=True``
  and nothing else, one SELL;
* the drop - the other proposal (an operator's, another strategy's, or the SAME strategy's
  own for another of its intents: the owner of a proposal is the intent, not the strategy)
  is not approved, not rejected, not touched; the fresh one is proposed in the same pass
  and approved without ``resume``; the intent records what it dropped;
* every "unknown" - the resume is made as before;
* the question itself, and which store it is put to.

The drop and the question are held for each of the SIX STATUSES the other proposal can be
in. Whose a proposal is does not depend on what has become of it: a row that is REJECTED,
EXPIRED, EXECUTED or FAILED is as foreign as a PENDING one, and so is one its owner has
APPROVED (resumed by number, that one would be sent by the executor's hand); and the
intent's own row is its own in every status.

The pin of the defect is tests/test_proposal_number_identity.py. The same through both
real services - for every status the other proposal can be in: it is unchanged, no order
goes out under its intent id, the strategy's own SELL does - is in
tests/test_executor_proposal_bookkeeping_exits.py, with the comparison of the exits that
pass through the check (a resumed close) with it and without it.
The other place a number is acted on - a stuck OPEN, on restart - is not changed: the
owner's decision 13a.
"""
import logging
from types import SimpleNamespace

import pandas as pd
import pytest

from test_executor_refused_opening_proposal import StoreSDK, _world
from test_intent_support import CONID, OWNER, FakeResult, TS, make_work
from trader.data.proposal_store import ProposalStore
from trader.objects import Action
from trader.trading.proposal import TradeProposal


def _foreign_warnings(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.WARNING and 'was not created for it' in record.getMessage()]


def warning_line(intent, number, status, owner):
    return (f"auto-executor: {intent['kind']} intent {intent['intent_id']} for {intent['strategy']} conId "
            f"{intent['conid']} recorded proposal #{number}, but the proposal that carries that number now "
            f"({status}, client_intent_id {owner!r}) was not created for it - as when the proposal store is older "
            f"than the intent journal. It is neither approved nor rejected; the number is dropped and a proposal "
            f"is created for this intent")


# Every status a proposal can be in -> the reason ``_drive`` leaves on a row it took there.
STATUSES = {'PENDING': '', 'APPROVED': '', 'REJECTED': 'the operator said no', 'EXPIRED': 'the operator said no',
            'EXECUTED': '', 'FAILED': 'refused by the gate'}


def _drive(store, number, status):
    """Take a PENDING proposal to ``status`` through the store's own transitions."""
    if status in ('REJECTED', 'EXPIRED'):
        assert store.try_transition(number, 'PENDING', status, rejection_reason='the operator said no')
    elif status != 'PENDING':
        assert store.try_transition(number, 'PENDING', 'APPROVED')
        if status == 'EXECUTED':
            assert store.try_transition(number, 'APPROVED', 'EXECUTED', order_ids=[777])
        elif status == 'FAILED':
            assert store.try_transition(number, 'APPROVED', 'FAILED', rejection_reason='refused by the gate')


def _row(store, number):
    proposal = store.get(number)
    return (proposal.symbol, proposal.action, proposal.quantity, proposal.status, proposal.rejection_reason,
            list(proposal.order_ids), dict(proposal.metadata))


# ---------------------------------------------------------------------------
# At the executor
# ---------------------------------------------------------------------------

class ResumeSDK(StoreSDK):
    """``StoreSDK`` whose ``approve`` takes the keywords ``MMR.approve`` takes, records
    them, and answers the FIRST approval of a SELL with a transient UNKNOWN."""

    def __init__(self):
        super().__init__()
        self.approvals = []                 # (proposal number, keywords)
        self.lose_the_first_close = True

    def approve(self, number, **kwargs):
        self.approvals.append((number, kwargs))
        self.approve_calls.append(number)
        proposal = self.proposals[number]       # a number this SDK never proposed is a KeyError
        if proposal.action == 'SELL' and self.lose_the_first_close:
            self.lose_the_first_close = False
            return FakeResult(ok=False, error='UNKNOWN: cancellation coordination pending; no order submitted')
        signed = proposal.quantity if proposal.action == 'BUY' else -proposal.quantity
        self.broker[CONID] = self.broker.get(CONID, 0) + signed
        self.accepted.append(dict(orderId=number * 10, orderRef=OWNER, conId=CONID, status='Filled',
                                  action=proposal.action, totalQuantity=proposal.quantity,
                                  filled=proposal.quantity, avgFillPrice=self.avg_cost,
                                  clientIntentId=proposal.metadata['client_intent_id']))
        return FakeResult(ok=True, obj=[number * 10])


def _a_close_waiting_to_be_resumed(tmp_path, monkeypatch):
    """A holding of 40 whose close was answered with a transient UNKNOWN: the close intent
    is UNKNOWN, it recorded its proposal's number, and the trader now affirms that a retry
    is safe. Returns (executor, sdk, store, the close intent)."""
    sdk = ResumeSDK()
    executor, _sdk, store = _world(tmp_path, monkeypatch, 'same file', sdk=sdk)
    sdk.broker[CONID] = 100
    executor._process_signal(make_work(quantity=40))
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    close, = executor.intents.all(kind='CLOSE', active=True)
    assert close['status'] == 'UNKNOWN' and sdk.broker[CONID] == 140
    assert store.get(close['payload']['proposal_id']).metadata['client_intent_id'] == close['intent_id']
    sdk.retry_safe = True
    executor._snapshot_cache = None
    return executor, sdk, store, close


def _someone_elses_proposal(store, owner, *, strategy=None, action='BUY', quantity=9, symbol='WDS', con_id=CONID):
    """A proposal that is not the close's: an operator's by default; with ``strategy``, one a
    strategy's executor created (its source and its metadata say so, as the executor writes them)."""
    metadata = {'con_id': con_id}
    if owner is not None:
        metadata['client_intent_id'] = owner
    if strategy is not None:
        metadata.update(strategy=strategy, auto_executed=True, conid=con_id)
    return store.add(TradeProposal(symbol=symbol, action=action, quantity=quantity,
                                   source=f'strategy:{strategy}' if strategy else 'manual', metadata=metadata))


# Whose proposal the recorded number names now.
OTHERS = {
    'no intent id': dict(owner=None),
    "another intent's id": dict(owner='auto-an-opening-of-beta'),
    # The likeliest other proposal after a rewind is the SAME strategy's own: here its close of a
    # holding in another instrument. The same strategy, the same source - and not this intent's.
    "another intent of the same strategy": dict(owner='auto-the-close-of-its-other-holding', strategy=OWNER,
                                                action='SELL', quantity=6, symbol='OTHER', con_id=CONID + 1),
    # ...and likelier still, its own for the SAME instrument: the opening it makes after the
    # rewind. The executor keys everything else on (strategy, instrument); a proposal's owner
    # is neither - it is the one intent the proposal was created for.
    "another intent of the same strategy and instrument": dict(owner='auto-its-next-opening-of-this-instrument',
                                                               strategy=OWNER, action='BUY', quantity=40),
}


def test_its_own_proposal_is_resumed_with_the_same_number_and_nothing_but_resume(tmp_path, monkeypatch, caplog):
    """The control, and the only path there was: the row carries this intent's id."""
    executor, sdk, store, close = _a_close_waiting_to_be_resumed(tmp_path, monkeypatch)
    number = close['payload']['proposal_id']
    try:
        with caplog.at_level(logging.WARNING):
            executor.manage_positions()
        assert sdk.approvals[-2:] == [(number, {}), (number, {'resume': True})]
        assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'], 'nothing was proposed again'
        assert sdk.broker[CONID] == 100 and executor.state.open_position(OWNER, CONID) is None
        resumed = executor.intents.get(close['intent_id'])
        assert resumed['payload']['proposal_id'] == number and 'foreign_proposal_ids' not in resumed['payload']
        assert _foreign_warnings(caplog) == []
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('status', sorted(STATUSES))
@pytest.mark.parametrize('whose', sorted(OTHERS))
def test_a_number_that_names_another_proposal_is_dropped_and_the_close_proposes_afresh(
        tmp_path, monkeypatch, caplog, whose, status):
    """Whoever the other proposal belongs to, and whatever has become of it: a row that has
    ended (REJECTED, EXPIRED, EXECUTED, FAILED) is dropped like a PENDING one, and so is one
    its owner has APPROVED - which, resumed, the executor would send.

    On 4e44d43, the unit's base, where there is no check (measured in a tree of it, for
    these 24 rows): in every one the executor asks the SDK to approve the OTHER proposal's
    number, as a resume, and proposes nothing of its own - the strategy's 40 stay held. What
    that approval then does at the broker depends on the row's status; it is stated, through
    the real SDK and trader, in tests/test_executor_proposal_bookkeeping_exits.py."""
    executor, sdk, store, close = _a_close_waiting_to_be_resumed(tmp_path, monkeypatch)
    own = close['payload']['proposal_id']
    owner = OTHERS[whose]['owner']
    other = _someone_elses_proposal(store, **OTHERS[whose])
    _drive(store, other, status)
    before = _row(store, other)
    executor.intents.update(close, proposal_id=other)       # the store is older than the journal
    try:
        with caplog.at_level(logging.WARNING):
            executor.manage_positions()
        fresh = executor.intents.get(close['intent_id'])['payload']['proposal_id']
        assert fresh not in (own, other) and store.get(fresh).metadata['client_intent_id'] == close['intent_id']
        # The other proposal: not approved, not rejected, not touched - in the status it was in.
        assert all(number != other for number, _keywords in sdk.approvals)
        assert (store.get(other).status, store.get(other).rejection_reason) == (status, STATUSES[status])
        assert _row(store, other) == before
        # The fresh one: proposed in the same pass, approved as a first approval - no resume.
        assert sdk.approvals[-1] == (fresh, {})
        assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL', 'SELL']
        assert sdk.propose_calls[-1]['quantity'] == 40
        assert sdk.propose_calls[-1]['metadata']['client_intent_id'] == close['intent_id']
        assert sdk.broker[CONID] == 100 and executor.state.open_position(OWNER, CONID) is None
        payload = executor.intents.get(close['intent_id'])['payload']
        assert payload['foreign_proposal_ids'] == [other] and payload['resume_approval'] is False
        assert _foreign_warnings(caplog) == [warning_line(close, other, status, owner)]
    finally:
        executor.intents.journal.close()


class _NotADict:
    """Metadata that answers ``get`` and is not a mapping the store wrote."""

    def get(self, key, default=None):
        return 'auto-an-opening-of-beta'


@pytest.mark.parametrize('unknown', ['no store', 'no row', 'the read raises', 'metadata is not a dict',
                                     'the row has no metadata'])
def test_what_cannot_be_read_changes_nothing_the_resume_is_made_as_before(tmp_path, monkeypatch, caplog, unknown):
    executor, sdk, store, close = _a_close_waiting_to_be_resumed(tmp_path, monkeypatch)
    number = close['payload']['proposal_id']
    if unknown == 'no store':
        monkeypatch.setattr(executor, '_proposal_store_or_none', lambda: None)
    elif unknown == 'no row':
        # The number is recorded and the row is gone (the fake keeps its own copy to approve).
        assert store.delete(number) is True
    else:
        answer = {'metadata is not a dict': SimpleNamespace(metadata=_NotADict(), status='PENDING'),
                  'the row has no metadata': SimpleNamespace(status='PENDING')}.get(unknown)

        class Unreadable(ProposalStore):
            def get(self, id):
                if answer is None:
                    raise OSError('database is locked')
                return answer

        executor._proposal_store = Unreadable(store.duckdb_path)
    try:
        with caplog.at_level(logging.WARNING):
            executor.manage_positions()
        assert sdk.approvals[-1] == (number, {'resume': True})
        assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
        assert sdk.broker[CONID] == 100
        payload = executor.intents.get(close['intent_id'])['payload']
        assert payload['proposal_id'] == number and 'foreign_proposal_ids' not in payload
        assert _foreign_warnings(caplog) == []
    finally:
        executor.intents.journal.close()


def test_the_numbers_dropped_are_kept_on_the_record_in_order(tmp_path, monkeypatch):
    executor, sdk, store, close = _a_close_waiting_to_be_resumed(tmp_path, monkeypatch)
    first, second = _someone_elses_proposal(store, None), _someone_elses_proposal(store, 'auto-of-beta')
    sdk.lose_the_first_close = True          # the fresh proposal's approval is lost as well
    executor.intents.update(close, proposal_id=first)
    try:
        executor.manage_positions()
        again = executor.intents.get(close['intent_id'])
        assert again['status'] == 'UNKNOWN' and again['payload']['foreign_proposal_ids'] == [first]
        executor.intents.update(again, proposal_id=second)
        executor._snapshot_cache = None
        executor.manage_positions()
        payload = executor.intents.get(close['intent_id'])['payload']
        assert payload['foreign_proposal_ids'] == [first, second]
        assert sdk.broker[CONID] == 100 and executor.state.open_position(OWNER, CONID) is None
        assert {store.get(number).status for number in (first, second)} == {'PENDING'}
    finally:
        executor.intents.journal.close()


def test_the_number_is_dropped_even_when_no_proposal_can_be_created_in_its_place(tmp_path, monkeypatch):
    """The fresh ``propose`` fails. The close is filed as any close that failed before
    approve (REJECTED: the standing request is retried) and it no longer points at the
    other proposal - the next attempt does not have to find that out again."""
    executor, sdk, store, close = _a_close_waiting_to_be_resumed(tmp_path, monkeypatch)
    other = _someone_elses_proposal(store, None)
    executor.intents.update(close, proposal_id=other)

    def propose(**kwargs):
        raise OSError('database is locked')

    monkeypatch.setattr(sdk, 'propose', propose)
    try:
        executor._advance_close(executor.intents.get(close['intent_id']))
        failed = executor.intents.get(close['intent_id'])
        assert failed['status'] == 'REJECTED' and failed['payload']['error'] == 'database is locked'
        assert failed['payload']['proposal_id'] is None and failed['payload']['foreign_proposal_ids'] == [other]
        assert failed['payload']['resume_approval'] is False
        assert all(number != other for number, _keywords in sdk.approvals)
        assert store.get(other).status == 'PENDING' and sdk.broker[CONID] == 140
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# The question itself
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('carried,foreign', [
    ('its own id', False),
    ("another intent's id", True),
    ('no intent id', True),
    ('an empty intent id', True),
    # The strategy is not the owner: the intent is. A row the same strategy's executor created
    # for ANOTHER of its intents is as foreign as an operator's; its own row is its own whatever
    # strategy the row names.
    ("another intent's id, of the same strategy", True),
    ("another intent's id, of the same strategy and instrument", True),
    ('no intent id, of the same strategy', True),
    ("its own id, under another strategy's name", False),
])
@pytest.mark.parametrize('status', sorted(STATUSES))
def test_a_row_is_foreign_only_when_it_positively_carries_another_owner(tmp_path, monkeypatch, caplog, carried,
                                                                        foreign, status):
    """By the intent id the row carries and by nothing else - not by what has become of the
    row. Somebody else's proposal is somebody else's when it has ended, and when its owner
    has approved it; the intent's own is its own in every status.

    On 4e44d43, the unit's base, the question is not asked: AutoExecutor has no such method
    (checked in a tree of it), and a recorded number is approved whatever row carries it."""
    executor, _sdk, store = _world(tmp_path, monkeypatch, 'same file')
    intent = executor.intents.create(OWNER, CONID, 'CLOSE', dict(bar_ts='2026-07-06T10:39:00', quantity=4))
    metadata = {'its own id': {'client_intent_id': intent['intent_id']},
                "another intent's id": {'client_intent_id': 'auto-of-beta'},
                'no intent id': {}, 'an empty intent id': {'client_intent_id': ''},
                "another intent's id, of the same strategy": {'client_intent_id': 'auto-another-close-of-its-own',
                                                               'strategy': OWNER},
                "another intent's id, of the same strategy and instrument": {
                    'client_intent_id': 'auto-another-close-of-its-own', 'strategy': OWNER,
                    'con_id': CONID, 'conid': CONID},
                'no intent id, of the same strategy': {'strategy': OWNER},
                "its own id, under another strategy's name": {'client_intent_id': intent['intent_id'],
                                                               'strategy': 'beta'}}[carried]
    number = store.add(TradeProposal(symbol='WDS', action='SELL', quantity=4, source='manual', metadata=metadata))
    try:
        _drive(store, number, status)
        before = _row(store, number)
        with caplog.at_level(logging.WARNING):
            assert executor._recorded_proposal_is_foreign(intent, number) is foreign
            assert executor._recorded_proposal_is_foreign(intent, str(number)) is foreign, 'a number as text'
        assert _foreign_warnings(caplog) == (
            [warning_line(intent, number, status, metadata.get('client_intent_id')),
             warning_line(intent, str(number), status, metadata.get('client_intent_id'))] if foreign else [])
        assert store.get(number).status == status and _row(store, number) == before, 'asking changes nothing'
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('asked', [None, 'not a number', 987654])
def test_a_number_that_names_no_row_is_not_foreign(tmp_path, monkeypatch, asked):
    executor, _sdk, _store = _world(tmp_path, monkeypatch, 'same file')
    intent = executor.intents.create(OWNER, CONID, 'CLOSE', dict(bar_ts='2026-07-06T10:39:00', quantity=4))
    try:
        assert executor._recorded_proposal_is_foreign(intent, asked) is False
    finally:
        executor.intents.journal.close()


def test_the_row_is_read_from_the_store_approve_reads(tmp_path, monkeypatch):
    """The SDK was handed another file than the executor's: the number is looked up where
    ``approve`` will look it up, not in the executor's own database."""
    executor, sdk, the_sdks = _world(tmp_path, monkeypatch, 'sdk accessor')
    intent = executor.intents.create(OWNER, CONID, 'CLOSE', dict(bar_ts='2026-07-06T10:39:00', quantity=4))
    other = _someone_elses_proposal(the_sdks, None)
    own = ProposalStore(executor._duckdb_path)
    mine = own.add(TradeProposal(symbol='WDS', action='SELL', quantity=4, source='manual',
                                 metadata={'client_intent_id': intent['intent_id']}))
    try:
        assert mine == other, 'the same number in both files'
        assert executor._recorded_proposal_is_foreign(intent, other) is True
    finally:
        executor.intents.journal.close()
