"""An opening the executor does not approve withdraws the proposal it created (BUG-13).

A strategy's order goes out through ``propose`` then ``approve``. Between the two the
executor asks once more whether the opening is still wanted: the deployment generation,
the kill switch, the live arm, what the trader states about its account. When the answer
is no - or when the step after ``propose`` fails - the intent is filed REJECTED and
nothing is approved; and, until this was fixed, the proposal the executor had just created
stayed PENDING for its 24 h lifetime. Whoever approved it later (an operator, the
dashboard, a loop reading `mmr proposals`) placed a BUY under the REJECTED intent's id;
reconciliation skips REJECTED intents, so the fill was never attributed: shares at the
broker with no holding and no stop.

THE OWNER'S ANSWER (2026-12-15), to "may the executor withdraw the proposal of an opening
it abandoned?": "Withdraw it" - the executor rejects its own leftover proposal, with the
reason. The cost the answer accepts: if the account has meanwhile gone short in that
stock, approving the leftover would have covered the short; the operator covers with an
order of their own instead (tests/test_executor_proposal_bookkeeping_exits.py states
that order). A first repair was built on 2026-12-14 and taken out again for exactly that
side effect; this is that repair, bounded by the answer: only a proposal THIS ATTEMPT
created, for an OPENING, abandoned before ``approve`` was called.

So every PENDING proposal that carries the intent's ``client_intent_id`` is moved
PENDING -> REJECTED before the intent is filed, by ``AutoExecutor._withdraw_unapproved_proposals``.
Held here, against a REAL ``AutoExecutor`` (temporary DuckDB, SQLite intent journal) and a
REAL ``ProposalStore``:

* THE TABLE - every cause of the refusal against every state the proposal store can be in
  when the withdrawal reaches it: whenever the opening ends REJECTED with ``approve`` never
  called, either no proposal carrying its id is still PENDING, or exactly one ERROR names
  the intent, the proposal and its status. The intent is filed as it always was.
* WHAT IS NOT WITHDRAWN - an opening whose ``propose`` raised (no store is asked); an
  opening that reached ``approve``, whatever the answer (the proposal is the approver's);
  an opening whose number was READ from the intent and not created by this attempt; a
  close.
* WHAT THE HELPER ANSWERS - what it LEFT, as (proposal number, status) pairs. Both places
  the withdrawal is called from - the refusal between propose and approve, and the step
  after ``propose`` that FAILS - file the opening by it (the owner's decision 18, "an open
  stays unresolved while its proposal was claimed elsewhere"): a proposal of the intent
  that had already reached approval leaves the opening UNKNOWN, not REJECTED - its order
  may be on its way.
* a withdrawal by IDENTITY: the proposals of another intent (a close of the same strategy,
  an operator's, another strategy's) are not touched; a proposal of the intent whose
  number was never recorded is found.
* PROPOSAL FIRST, INTENT SECOND - for every cause, so in both places the withdrawal is
  called from; a process that stops between the two writes is resolved by the next one.
* which store is asked: the one ``approve`` reads.

The two pins of the defect itself are in tests/test_executor_pending_proposal.py (the
proposal is no longer approvable; the real ``MMR.approve`` of the leftover places nothing).
That the withdrawal changes nothing an EXIT does is measured in
tests/test_executor_proposal_bookkeeping_exits.py and
tests/test_abandoned_opening_withdrawal_exits.py.

``StoreSDK`` and ``_world`` are also the scaffolding of
tests/test_executor_recorded_proposal_identity.py.
"""
import logging
from types import SimpleNamespace

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trader.data.proposal_store import ProposalStore
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.proposal import TradeProposal
from trading_identity_support import paper_identity

REFUSAL = 'opening authority revoked before approval'
GENERATION = 'generation-1'


class ProcessDies(BaseException):
    """The strategy service stops here; none of the executor's own handlers may run."""


class StoreSDK(SnapshotSDK):
    """The suite's snapshot-bearing fake SDK, with proposals that are ROWS of a real
    ``ProposalStore`` - written as ``MMR.propose`` writes them, the caller's metadata
    verbatim. ``after_propose`` is the world moving on once the row exists: each hook is
    called with the new proposal's number before ``propose`` returns."""

    def __init__(self):
        super().__init__()
        self.store = None
        self.after_propose = []

    trading_identity = staticmethod(paper_identity)     # the trader this stands in for states paper (decision 14a)

    def propose(self, **kwargs):
        number = self.store.add(TradeProposal(
            symbol=kwargs['symbol'], action=kwargs['action'], quantity=kwargs.get('quantity'),
            source=kwargs.get('source', ''), metadata=dict(kwargs.get('metadata') or {})))
        self.propose_calls.append(kwargs)
        self.proposals[number] = SimpleNamespace(quantity=kwargs.get('quantity'), action=kwargs['action'],
                                                 metadata=dict(kwargs.get('metadata') or {}))
        for hook in self.after_propose:
            hook(number)
        return number, None, None


class _Rival(ProposalStore):
    """Somebody else moves the row in the window between the executor's read of its
    status and its own PENDING -> REJECTED swap."""
    rival_moves_it_to = 'APPROVED'

    def try_transition(self, id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('PENDING', 'REJECTED'):
            assert super().try_transition(id, 'PENDING', self.rival_moves_it_to), 'the rival wins the swap'
        return super().try_transition(id, from_status, to_status, **kwargs)


class _RivalExpires(_Rival):
    rival_moves_it_to = 'EXPIRED'


class _Locked:
    """A proposal store whose database cannot be read just now."""

    def __init__(self, store):
        self._store = store
        self.db = SimpleNamespace(execute=self._refuse)
        self.asked = 0

    def _refuse(self, *args, **kwargs):
        self.asked += 1
        raise OSError('database is locked')

    def try_transition(self, *args, **kwargs):
        raise AssertionError('a store that could not be read is not written to')

    def get(self, number):
        return self._store.get(number)


# Where the proposals live and what happens to the row under the withdrawal.
# name -> (the proposal afterwards, what the helper says it left, as statuses)
WORLDS = {
    # Deployed: the SDK and the executor read one DuckDB file.
    'same file': ('REJECTED', []),
    # The SDK was handed another file (the suite's native fixtures): its store is asked.
    'sdk accessor': ('REJECTED', []),
    'unreachable': ('PENDING', ['unreadable']),
    'swap lost to APPROVED': ('APPROVED', ['APPROVED']),
    'swap lost to EXPIRED': ('EXPIRED', []),
    'a rival claimed before the read': ('APPROVED', ['APPROVED']),
}
# The two in which a proposal of the intent has REACHED APPROVAL: an order may be on its way.
REACHED_APPROVAL = ('swap lost to APPROVED', 'a rival claimed before the read')
# The opening is REFUSED: asked again after propose, the answer is no.
# ('the trader no longer answers': the trader's account and mode are read again just before
# approval - the owner's decision 14a - and an answer that cannot be read approves nothing.)
AUTHORITY_CAUSES = ('generation revoked', 'kill switch', 'live arm', 'the trader no longer answers')
# The opening FAILS after propose returned its proposal and before approve is called:
# cause -> what the exception says (and so what the intent's error says).
EXCEPTION_CAUSES = {'the id write raises': 'journal write failed',
                    'the authority check raises': 'authority unavailable'}
CAUSES = AUTHORITY_CAUSES + tuple(EXCEPTION_CAUSES)


def error_of(cause):
    """What the intent is filed with."""
    return EXCEPTION_CAUSES.get(cause, REFUSAL)


def reason_of(cause):
    """What the withdrawn proposal says about why."""
    return f'opening failed before approval: {EXCEPTION_CAUSES[cause]}' if cause in EXCEPTION_CAUSES else REFUSAL


def _world(tmp_path, monkeypatch, world, sdk=None):
    """(executor, sdk, the store the test reads) for one row of WORLDS."""
    sdk = sdk or StoreSDK()
    executor, path = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    if world == 'same file':
        sdk.store = ProposalStore(path)
    elif world == 'swap lost to APPROVED':
        sdk.store = executor._proposal_store = _Rival(path)
    elif world == 'swap lost to EXPIRED':
        sdk.store = executor._proposal_store = _RivalExpires(path)
    elif world == 'a rival claimed before the read':
        sdk.store = ProposalStore(path)
        sdk.after_propose.append(lambda number: sdk.store.try_transition(number, 'PENDING', 'APPROVED'))
    else:
        sdk.store = ProposalStore(str(tmp_path / 'the_sdks_own.duckdb'))
        handed_out = _Locked(sdk.store) if world == 'unreachable' else sdk.store
        sdk._proposal_store = lambda: handed_out
    return executor, sdk, sdk.store


def _arrange(cause, executor, sdk, monkeypatch):
    """Make the opening's authority, kill switch or live arm change while its proposal
    is being created - or make the step after ``propose`` fail."""
    if cause == 'generation revoked':
        answers = iter([True, False])
        executor.authority_check = lambda strategy, generation: next(answers, False)
        return
    if cause == 'the authority check raises':
        answers = iter([True])

        def check(strategy, generation):
            for answer in answers:
                return answer                   # asked when the opening is decided...
            raise RuntimeError(EXCEPTION_CAUSES[cause])     # ...and again before it is approved

        executor.authority_check = check
        return
    executor.authority_check = lambda strategy, generation: True
    if cause == 'the id write raises':
        update, failed = executor.intents.update, []

        def the_number_is_not_written(intent, **changes):
            if changes.get('proposal_id') is not None and not failed:
                failed.append(changes['proposal_id'])
                raise OSError(EXCEPTION_CAUSES[cause])
            return update(intent, **changes)

        monkeypatch.setattr(executor.intents, 'update', the_number_is_not_written)
    elif cause == 'kill switch':
        sdk.after_propose.append(lambda number: monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1'))
    elif cause == 'the trader no longer answers':
        sdk.after_propose.append(lambda number: setattr(sdk, 'trading_identity', lambda *args, **kwargs: None))
    else:
        assert cause == 'live arm'
        executor.paper_trading = False
        monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        sdk.after_propose.append(lambda number: monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE'))


def _spy_on_the_withdrawal(executor, monkeypatch):
    """Every call of the helper: (the reason it was given, what it answered)."""
    calls = []
    withdraw = executor._withdraw_unapproved_proposals

    def spy(intent, reason):
        answer = withdraw(intent, reason)
        calls.append((reason, answer))
        return answer

    monkeypatch.setattr(executor, '_withdraw_unapproved_proposals', spy)
    return calls


def _proposals_of(store, intent_id):
    """(number, status) of every proposal that carries ``intent_id``, by identity."""
    return [(int(number), status) for number, status in store.db.execute(
        "SELECT id, status FROM trade_proposals "
        "WHERE json_extract_string(metadata, '$.client_intent_id') = ? ORDER BY id", [intent_id], fetch='all')]


def _withdrawal_errors(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and 'could be withdrawn' in record.getMessage()]


def error_line(opening, left, reason=REFUSAL):
    return (f"auto-executor: OPEN intent {opening['intent_id']} for {opening['strategy']} conId "
            f"{opening['conid']} was abandoned before approval ({reason}), but not every proposal created for it "
            f"could be withdrawn: {left}. Inspect with `mmr proposals show N`; reject only if still PENDING; if "
            f"APPROVED an order may go out under this intent's id and will not be attributed")


def refused_opening(tmp_path, monkeypatch, caplog, cause, world, level=logging.ERROR):
    """Drive one cell of the table. Returns what a test can ask about."""
    executor, sdk, store = _world(tmp_path, monkeypatch, world)
    _arrange(cause, executor, sdk, monkeypatch)
    withdrawals = _spy_on_the_withdrawal(executor, monkeypatch)
    with caplog.at_level(level):
        executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    opening, = executor.intents.all(kind='OPEN')
    return SimpleNamespace(executor=executor, sdk=sdk, store=store, opening=opening, withdrawals=withdrawals,
                           errors=_withdrawal_errors(caplog),
                           proposals=_proposals_of(store, opening['intent_id']))


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('world', sorted(WORLDS))
@pytest.mark.parametrize('cause', CAUSES)
def test_a_refused_opening_leaves_no_pending_proposal_or_says_which(tmp_path, monkeypatch, caplog, cause, world):
    after, left = WORLDS[world]
    seen = refused_opening(tmp_path, monkeypatch, caplog, cause, world)
    try:
        opening = seen.opening
        (number, status), = seen.proposals
        # The number the intent recorded - none when it was the write of the number that failed.
        recorded = None if cause == 'the id write raises' else number
        named = f'#{number}' if recorded else 'number not recorded,'
        # Nothing was approved, and nothing reached the broker.
        assert seen.sdk.approve_calls == [] and seen.sdk.broker == {}
        assert opening['payload'].get('proposal_id') == recorded and status == after
        # THE PROPERTY: no proposal of the intent is still approvable, or one ERROR names the
        # intent - and the proposal, by the number the intent has for it.
        if opening['status'] == 'REJECTED':
            assert status != 'PENDING' or (len(seen.errors) == 1 and opening['intent_id'] in seen.errors[0]
                                           and f': {named} ' in seen.errors[0])
        # What the helper answered: asked once, with the cause, and it says what it LEFT.
        assert seen.withdrawals == [(reason_of(cause), [
            (recorded if word == 'unreadable' else number, word) for word in left])]
        # One ERROR for whatever was left, none when nothing was.
        assert seen.errors == [error_line(opening, {
            'unreachable': f'{named} unreadable (OSError: database is locked)',
            'swap lost to APPROVED': f'#{number} APPROVED',
            'a rival claimed before the read': f'#{number} APPROVED'}[world], reason_of(cause))] if left \
            else seen.errors == []
        if status == 'REJECTED':
            assert seen.store.get(number).rejection_reason == reason_of(cause)
        if world not in REACHED_APPROVAL:
            # The intent is filed exactly as it was before the withdrawal existed: REJECTED,
            # with the cause, and the instrument is free. (How the two cells in which the
            # proposal had reached approval are filed is not stated here: see the test below.)
            assert opening['status'] == 'REJECTED' and opening['payload']['error'] == error_of(cause)
            assert seen.executor.intents.all(strategy=OWNER, conid=CONID, active=True) == []
    finally:
        seen.executor.intents.journal.close()


# A strict xfail ('decision needed: 13a') until the owner's decision 18 was built: when the
# withdrawal finds that a proposal of the refused opening has already reached approval (an
# approver won the swap, or claimed it first), an order may be on its way under the intent's id,
# and the intent was still filed REJECTED - the instrument read as free and the fill would not
# have been attributed.
@pytest.mark.parametrize('world', REACHED_APPROVAL)
def test_an_opening_whose_proposal_reached_approval_before_the_withdrawal_stays_reserved(
        tmp_path, monkeypatch, caplog, world):
    seen = refused_opening(tmp_path, monkeypatch, caplog, 'generation revoked', world)
    try:
        assert seen.withdrawals == [(REFUSAL, [(seen.opening['payload']['proposal_id'], 'APPROVED')])]
        assert [intent['intent_id'] for intent in
                seen.executor.intents.all(strategy=OWNER, conid=CONID, active=True)] == [seen.opening['intent_id']], \
            f"filed {seen.opening['status']} while its proposal is APPROVED: the order will never be attributed"
    finally:
        seen.executor.intents.journal.close()


# The twin: the same two worlds when the opening is not REFUSED but FAILS between propose and
# approve (the write of its number raises, or the authority check does). That arm withdraws the
# proposal through the same helper and, until it read the helper's answer as the refusal does,
# filed the opening REJECTED whatever was left. Measured through the real SDK and Trader
# (tests/test_open_journal_resolution_exits.py, its last test): the rival's approval placed BUY 4
# under the intent's id, the fill was never attributed, and the strategy's SELL left 4 shares at
# the broker that no holding owned and no stop covered.
@pytest.mark.parametrize('world', REACHED_APPROVAL)
@pytest.mark.parametrize('cause', sorted(EXCEPTION_CAUSES))
def test_an_opening_that_failed_before_approval_whose_proposal_reached_approval_stays_reserved(
        tmp_path, monkeypatch, caplog, cause, world):
    seen = refused_opening(tmp_path, monkeypatch, caplog, cause, world, level=logging.WARNING)
    try:
        opening = seen.opening
        (number, status), = seen.proposals
        assert status == 'APPROVED' and seen.sdk.approve_calls == []
        # The helper found the proposal by identity - also when the write of its number failed.
        recorded = None if cause == 'the id write raises' else number
        assert opening['payload'].get('proposal_id') == recorded
        assert seen.withdrawals == [(reason_of(cause), [(number, 'APPROVED')])]
        assert [intent['intent_id'] for intent in
                seen.executor.intents.all(strategy=OWNER, conid=CONID, active=True)] == [opening['intent_id']], \
            f"filed {opening['status']} while its proposal is APPROVED: the order will never be attributed"
        # UNKNOWN, with what failed and which proposal was claimed in its error; said once.
        assert opening['status'] == 'UNKNOWN'
        assert EXCEPTION_CAUSES[cause] in opening['payload']['error']
        assert f'proposal #{number} is APPROVED' in opening['payload']['error']
        said = [record for record in caplog.records
                if 'claimed for approval elsewhere' in record.getMessage()]
        assert [record.levelno for record in said] == [logging.WARNING]
        assert opening['intent_id'] in said[0].getMessage() and f'proposal #{number} is APPROVED' in said[0].getMessage()
        # No later opening goes out beside the one that may be on its way.
        seen.executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION,
                                                bar_ts=TS + pd.Timedelta(minutes=10)))
        assert [number for number, _status in _proposals_of(seen.store, opening['intent_id'])] == [number]
        assert len(seen.executor.intents.all(kind='OPEN')) == 1 and seen.sdk.approve_calls == []
    finally:
        seen.executor.intents.journal.close()


@pytest.mark.parametrize('world', sorted(set(WORLDS) - set(REACHED_APPROVAL)))
@pytest.mark.parametrize('cause', sorted(EXCEPTION_CAUSES))
def test_an_opening_that_failed_before_approval_is_rejected_whatever_else_the_withdrawal_left(
        tmp_path, monkeypatch, caplog, cause, world):
    """Every other answer of the helper - nothing left, a store that could not be read -
    files the failed opening REJECTED with what failed, and says nothing new."""
    seen = refused_opening(tmp_path, monkeypatch, caplog, cause, world, level=logging.WARNING)
    try:
        assert seen.opening['status'] == 'REJECTED' and seen.opening['payload']['error'] == error_of(cause)
        assert seen.executor.intents.all(strategy=OWNER, conid=CONID, active=True) == []
        assert not [record for record in caplog.records if 'claimed for approval elsewhere' in record.getMessage()]
    finally:
        seen.executor.intents.journal.close()


# ---------------------------------------------------------------------------
# An opening that FAILS before approve: only with a proposal in hand, only an opening
# ---------------------------------------------------------------------------

def _executor_on_one_file(tmp_path, monkeypatch):
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')
    return executor, sdk, store, _spy_on_the_withdrawal(executor, monkeypatch)


def test_an_opening_whose_propose_raised_has_nothing_to_withdraw_and_asks_no_store(tmp_path, monkeypatch, caplog):
    """``propose`` fails because the proposal database is locked: no proposal was created,
    so there is nothing to withdraw - and the store that just could not be written is not
    asked a second time on the worker thread, ahead of the exits queued behind this opening
    (each such question waits out the store's lock retry, up to 110 s)."""
    executor, sdk, store, withdrawals = _executor_on_one_file(tmp_path, monkeypatch)
    asked = []
    monkeypatch.setattr(executor, '_approval_proposal_store', lambda: asked.append('store') or store)

    def propose(**kwargs):
        raise OSError('database is locked')

    monkeypatch.setattr(sdk, 'propose', propose)
    try:
        with caplog.at_level(logging.ERROR):
            executor._process_signal(make_work(quantity=4))
        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and opening['payload']['error'] == 'database is locked'
        assert opening['payload'].get('proposal_id') is None
        assert withdrawals == [] and asked == [] and executor._proposal_store is None
        assert _withdrawal_errors(caplog) == [] and store.query() == []
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('approve', ['raises', 'answers a refusal'])
def test_an_opening_that_reached_approve_is_not_withdrawn(tmp_path, monkeypatch, approve):
    """Once ``approve`` was called the proposal is the approver's: the trader may hold an
    order for it. Nothing is withdrawn, whatever the answer."""
    executor, sdk, store, withdrawals = _executor_on_one_file(tmp_path, monkeypatch)

    def refuses(number, **kwargs):
        sdk.approve_calls.append(number)
        if approve == 'raises':
            raise ConnectionError('connection reset by peer')
        return SimpleNamespace(is_success=lambda: False, error='order rejected by broker', obj=None)

    monkeypatch.setattr(sdk, 'approve', refuses)
    try:
        executor._process_signal(make_work(quantity=4))
        opening, = executor.intents.all(kind='OPEN')
        number = opening['payload']['proposal_id']
        assert opening['status'] == ('UNKNOWN' if approve == 'raises' else 'REJECTED')
        assert sdk.approve_calls == [number] and withdrawals == []
        assert (store.get(number).status, store.get(number).rejection_reason) == ('PENDING', '')
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('cause', ['generation revoked', 'the authority check raises'])
def test_a_proposal_this_attempt_did_not_create_is_not_withdrawn(tmp_path, monkeypatch, caplog, cause):
    """The withdrawal is for the proposal THIS ATTEMPT created. An opening that comes to its
    submission with a number already on file - its own proposal, of an earlier attempt that
    may have put it to an approver - proposes nothing; when it is then refused, or fails,
    before approve, that proposal is left exactly as it is and no store is asked to change
    it. (No opening reaches its submission that way today: one is submitted once, straight
    after it is created. The rule is held for the unit that resumes one.)"""
    executor, sdk, store, withdrawals = _executor_on_one_file(tmp_path, monkeypatch)
    create = executor.intents.create

    def created_with_a_number_on_file(strategy, conid, kind, payload):
        intent = create(strategy, conid, kind, payload)
        if kind == 'OPEN':
            number = store.add(TradeProposal(
                symbol='WDS', action='BUY', quantity=4, source=f'strategy:{OWNER}',
                metadata={'client_intent_id': intent['intent_id'], 'strategy': OWNER}))
            executor.intents.update(intent, proposal_id=number)
        return intent

    monkeypatch.setattr(executor.intents, 'create', created_with_a_number_on_file)
    _arrange(cause, executor, sdk, monkeypatch)
    try:
        with caplog.at_level(logging.ERROR):
            executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and opening['payload']['error'] == error_of(cause)
        assert sdk.propose_calls == [] and sdk.approve_calls == [], 'the number on file was the one in hand'
        assert withdrawals == [] and _withdrawal_errors(caplog) == []
        assert _proposals_of(store, opening['intent_id']) == [(opening['payload']['proposal_id'], 'PENDING')]
        assert store.get(opening['payload']['proposal_id']).rejection_reason == ''
    finally:
        executor.intents.journal.close()


def test_a_close_that_fails_before_approve_is_not_the_withdrawals_business(tmp_path, monkeypatch):
    """The withdrawal is for openings. A close whose proposal exists and whose number could
    not be written is filed as it always was, and the helper is not called for it."""
    executor, sdk, store, withdrawals = _executor_on_one_file(tmp_path, monkeypatch)
    try:
        executor._process_signal(make_work(quantity=4))
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 4
        _arrange('the id write raises', executor, sdk, monkeypatch)
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        close, = executor.intents.all(kind='CLOSE')
        assert close['status'] == 'REJECTED' and close['payload']['error'] == 'journal write failed'
        assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
        assert withdrawals == [], 'the withdrawal was called for a close'
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 4, 'the holding is still there'
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# What the helper answers, and what it says
# ---------------------------------------------------------------------------

def _intent_with_proposals(tmp_path, monkeypatch, *statuses, recorded=0, world='same file'):
    """An OPEN intent and one proposal per entry of ``statuses``, each driven there through
    the store's own transitions. ``recorded`` is the index of the proposal whose number the
    intent recorded (None: the write of the number never happened)."""
    executor, sdk, store = _world(tmp_path, monkeypatch, world)
    intent = executor.intents.create(OWNER, CONID, 'OPEN', dict(bar_ts='2026-07-06T10:39:00', quantity=4))
    numbers = []
    for status in statuses:
        number = store.add(TradeProposal(symbol='WDS', action='BUY', quantity=4, source=f'strategy:{OWNER}',
                                         metadata={'client_intent_id': intent['intent_id'], 'strategy': OWNER}))
        if status in ('REJECTED', 'EXPIRED'):
            assert ProposalStore.try_transition(store, number, 'PENDING', status, rejection_reason='elsewhere')
        elif status != 'PENDING':
            assert ProposalStore.try_transition(store, number, 'PENDING', 'APPROVED')
            if status != 'APPROVED':
                assert ProposalStore.try_transition(store, number, 'APPROVED', status)
        numbers.append(number)
    if recorded is not None and numbers:
        executor.intents.update(intent, proposal_id=numbers[recorded])
    return executor, store, intent, numbers


@pytest.mark.parametrize('status,left', [
    ('PENDING', None), ('REJECTED', None), ('EXPIRED', None),
    ('APPROVED', 'APPROVED'), ('EXECUTED', 'EXECUTED'), ('FAILED', 'FAILED'),
])
def test_what_is_left_of_one_proposal_by_the_status_it_is_found_in(tmp_path, monkeypatch, caplog, status, left):
    """PENDING is withdrawn; REJECTED and EXPIRED can no longer be approved; a proposal that
    is past PENDING any other way has reached approval and is LEFT, with its status."""
    executor, store, intent, (number,) = _intent_with_proposals(tmp_path, monkeypatch, status)
    journaled = executor.intents.get(intent['intent_id'])
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, 'the reason given')
        assert answer == ([] if left is None else [(number, left)])
        assert store.get(number).status == ('REJECTED' if status == 'PENDING' else status)
        assert store.get(number).rejection_reason == {'PENDING': 'the reason given', 'REJECTED': 'elsewhere',
                                                      'EXPIRED': 'elsewhere'}.get(status, '')
        assert _withdrawal_errors(caplog) == ([] if left is None else [
            error_line(intent, f'#{number} {left}', 'the reason given')])
        assert [record for record in caplog.records if record.levelno >= logging.ERROR
                and 'could be withdrawn' not in record.getMessage()] == []
        # The intent itself is not touched - not its status, not its payload, not the time of
        # its last write: the caller files it.
        assert executor.intents.get(intent['intent_id']) == journaled and journaled['status'] == 'CREATED'
    finally:
        executor.intents.journal.close()


def test_every_proposal_of_the_intent_is_judged_and_one_error_names_all_that_are_left(tmp_path, monkeypatch, caplog):
    executor, store, intent, numbers = _intent_with_proposals(
        tmp_path, monkeypatch, 'APPROVED', 'PENDING', 'EXPIRED', 'PENDING', 'FAILED', recorded=1)
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert answer == [(numbers[0], 'APPROVED'), (numbers[4], 'FAILED')]
        assert [store.get(number).status for number in numbers] == [
            'APPROVED', 'REJECTED', 'EXPIRED', 'REJECTED', 'FAILED']
        assert _withdrawal_errors(caplog) == [error_line(intent, f'#{numbers[0]} APPROVED, #{numbers[4]} FAILED')]
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('rival,left', [('APPROVED', 'APPROVED'), ('EXPIRED', None), ('REJECTED', None)])
def test_a_swap_that_is_lost_is_read_again(tmp_path, monkeypatch, caplog, rival, left):
    """The compare-and-swap answers False when somebody moved the row first. What the row
    became decides: REJECTED or EXPIRED cannot be approved any more; anything else is left."""
    executor, store, intent, (number,) = _intent_with_proposals(
        tmp_path, monkeypatch, 'PENDING', world='swap lost to APPROVED')
    store.rival_moves_it_to = rival
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert store.get(number).status == rival
        assert answer == ([] if left is None else [(number, left)])
        assert _withdrawal_errors(caplog) == ([] if left is None else [error_line(intent, f'#{number} {left}')])
    finally:
        executor.intents.journal.close()


def test_a_row_that_went_away_under_the_swap_is_left_as_missing(tmp_path, monkeypatch, caplog):
    executor, store, intent, (number,) = _intent_with_proposals(tmp_path, monkeypatch, 'PENDING')

    class Deleted(ProposalStore):
        def try_transition(self, id, from_status, to_status, **kwargs):
            assert self.delete(id) is True
            return super().try_transition(id, from_status, to_status, **kwargs)

    executor._proposal_store = Deleted(store.duckdb_path)
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert answer == [(number, 'missing')] and store.get(number) is None
        assert _withdrawal_errors(caplog) == [error_line(intent, f'#{number} missing')]
    finally:
        executor.intents.journal.close()


def test_a_swap_lost_to_nobody_leaves_the_proposal_pending_and_says_so(tmp_path, monkeypatch, caplog):
    """The swap answers False and the row still reads PENDING (a store that could not write):
    it can still be approved, so it is left - with the status an operator may reject."""
    executor, store, intent, (number,) = _intent_with_proposals(tmp_path, monkeypatch, 'PENDING')

    class Deaf(ProposalStore):
        def try_transition(self, id, from_status, to_status, **kwargs):
            return False

    executor._proposal_store = Deaf(store.duckdb_path)
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert answer == [(number, 'PENDING')] and store.get(number).status == 'PENDING'
        assert _withdrawal_errors(caplog) == [error_line(intent, f'#{number} PENDING')]
    finally:
        executor.intents.journal.close()


def test_the_number_the_intent_recorded_is_left_when_no_proposal_of_the_intent_carries_it(
        tmp_path, monkeypatch, caplog):
    """The intent knows it created proposal N and the store shows no proposal of this intent
    under that number (it is another intent's row now, or it is gone): the proposal that
    exists somewhere was not withdrawn, and that is said. The row that DOES carry the number
    is not read, not rejected and not named by its status - it is not this intent's."""
    executor, store, intent, _none = _intent_with_proposals(tmp_path, monkeypatch)
    foreign = store.add(TradeProposal(symbol='AMD', action='BUY', quantity=5, source='manual',
                                      metadata={'con_id': 4391}))
    own = store.add(TradeProposal(symbol='WDS', action='BUY', quantity=4, source=f'strategy:{OWNER}',
                                  metadata={'client_intent_id': intent['intent_id']}))
    executor.intents.update(intent, proposal_id=foreign)
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert answer == [(foreign, 'missing')]
        assert store.get(own).status == 'REJECTED', 'its own proposal is found by identity and withdrawn'
        assert (store.get(foreign).status, store.get(foreign).rejection_reason) == ('PENDING', '')
        assert _withdrawal_errors(caplog) == [error_line(intent, f'#{foreign} missing')]
    finally:
        executor.intents.journal.close()


def test_a_proposal_whose_number_was_never_recorded_is_found_by_identity(tmp_path, monkeypatch, caplog):
    executor, store, intent, (number,) = _intent_with_proposals(tmp_path, monkeypatch, 'PENDING', recorded=None)
    try:
        assert 'proposal_id' not in intent['payload']
        with caplog.at_level(logging.ERROR):
            assert executor._withdraw_unapproved_proposals(intent, REFUSAL) == []
        assert store.get(number).status == 'REJECTED' and _withdrawal_errors(caplog) == []
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('recorded', [True, False], ids=['number-recorded', 'number-not-recorded'])
@pytest.mark.parametrize('fault', ['no store', 'the read raises', 'the swap raises'])
def test_a_store_that_cannot_be_asked_is_reported_and_nothing_is_raised(tmp_path, monkeypatch, caplog, recorded,
                                                                         fault):
    executor, store, intent, (number,) = _intent_with_proposals(
        tmp_path, monkeypatch, 'PENDING', recorded=0 if recorded else None)
    if fault == 'no store':
        monkeypatch.setattr(executor, '_proposal_store_or_none', lambda: None)
        why = 'LookupError: the proposal store is unavailable to this executor'
    elif fault == 'the read raises':
        executor._proposal_store = _Locked(store)
        why = 'OSError: database is locked'
    else:
        class Broken(ProposalStore):
            def try_transition(self, id, from_status, to_status, **kwargs):
                raise OSError('disk full')
        executor._proposal_store = Broken(store.duckdb_path)
        why = 'OSError: disk full'
    try:
        with caplog.at_level(logging.ERROR):
            answer = executor._withdraw_unapproved_proposals(intent, REFUSAL)
        assert answer == [(number if recorded else None, 'unreadable')]
        assert store.get(number).status == 'PENDING'
        assert _withdrawal_errors(caplog) == [error_line(
            intent, (f'#{number} unreadable' if recorded else 'number not recorded, unreadable') + f' ({why})')]
    finally:
        executor.intents.journal.close()


def test_a_dying_process_is_not_swallowed(tmp_path, monkeypatch):
    """Only an ordinary failure is turned into a report: a process that is being killed
    inside the store is not made to carry on."""
    executor, store, intent, _numbers = _intent_with_proposals(tmp_path, monkeypatch, 'PENDING')

    class Dies(ProposalStore):
        def try_transition(self, id, from_status, to_status, **kwargs):
            raise ProcessDies()

    executor._proposal_store = Dies(store.duckdb_path)
    try:
        with pytest.raises(ProcessDies):
            executor._withdraw_unapproved_proposals(intent, REFUSAL)
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# By identity: nobody else's proposal
# ---------------------------------------------------------------------------

def test_the_proposals_of_other_intents_are_not_touched(tmp_path, monkeypatch, caplog):
    """In the same store, all PENDING while the opening is refused: a close of the SAME
    strategy and instrument, an operator's proposal with no intent id, another strategy's
    opening, an older opening of this strategy. None of them carries this intent's id."""
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')
    bystanders = {
        "the strategy's own close": store.add(TradeProposal(
            symbol='WDS', action='SELL', quantity=4, source=f'strategy:{OWNER}',
            metadata={'con_id': CONID, 'strategy': OWNER, 'client_intent_id': 'auto-a-close-of-this-strategy'})),
        'manual': store.add(TradeProposal(symbol='WDS', action='BUY', quantity=5, source='manual',
                                          metadata={'con_id': CONID})),
        'another strategy': store.add(TradeProposal(
            symbol='WDS', action='BUY', quantity=30, source='strategy:beta',
            metadata={'con_id': CONID, 'strategy': 'beta', 'client_intent_id': 'auto-of-beta'})),
        'an older opening': store.add(TradeProposal(
            symbol='WDS', action='BUY', quantity=4, source=f'strategy:{OWNER}',
            metadata={'con_id': CONID, 'strategy': OWNER, 'client_intent_id': 'auto-an-older-open'})),
    }
    _arrange('generation revoked', executor, sdk, monkeypatch)
    try:
        with caplog.at_level(logging.ERROR):
            executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED'
        assert _proposals_of(store, opening['intent_id']) == [(opening['payload']['proposal_id'], 'REJECTED')]
        assert {name: (store.get(number).status, store.get(number).rejection_reason)
                for name, number in bystanders.items()} == {name: ('PENDING', '') for name in bystanders}
        assert _withdrawal_errors(caplog) == []
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# Proposal first, intent second - in BOTH places the withdrawal is called from: the
# re-check that refuses the opening (AUTHORITY_CAUSES) and the handler of an opening that
# failed (EXCEPTION_CAUSES). Each place files the intent with a statement of its own, so
# each is driven: with the two writes swapped in the handler alone, the tests of the
# re-check could not tell.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('cause', CAUSES)
def test_the_proposal_is_withdrawn_before_the_intent_is_filed(tmp_path, monkeypatch, cause):
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')
    _arrange(cause, executor, sdk, monkeypatch)
    order = []
    withdraw, update = executor._withdraw_unapproved_proposals, executor.intents.update

    def withdrawing(intent, reason):
        order.append(('withdraw', executor.intents.get(intent['intent_id'])['status']))
        return withdraw(intent, reason)

    def updating(intent, **changes):
        if changes.get('status') == 'REJECTED':
            # Read by identity: an opening whose number could not be written recorded none.
            order.append(('file', [status for _number, status in _proposals_of(store, intent['intent_id'])]))
        return update(intent, **changes)

    monkeypatch.setattr(executor, '_withdraw_unapproved_proposals', withdrawing)
    monkeypatch.setattr(executor.intents, 'update', updating)
    try:
        executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
        # The intent still says SUBMITTING when its proposal is withdrawn, and the proposal
        # says REJECTED when the intent is filed.
        assert order == [('withdraw', 'SUBMITTING'), ('file', ['REJECTED'])]
        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and opening['payload']['error'] == error_of(cause)
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('cause', CAUSES)
def test_a_process_that_stops_between_the_two_writes_is_resolved_by_the_next_one(tmp_path, monkeypatch, cause):
    """The proposal is REJECTED and the intent still says SUBMITTING. A later process finds
    an opening whose proposal never reached approval: it retires it, and the instrument is
    free again. (The other order of the two writes would leave a REJECTED intent beside a
    PENDING proposal - the defect - for good: a REJECTED intent is not looked at again.)"""
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')
    _arrange(cause, executor, sdk, monkeypatch)
    update = executor.intents.update

    def dies_filing_the_intent(intent, **changes):
        if changes.get('status') == 'REJECTED':
            raise ProcessDies()
        return update(intent, **changes)

    monkeypatch.setattr(executor.intents, 'update', dies_filing_the_intent)
    with pytest.raises(ProcessDies):
        executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
    stuck, = executor.intents.all(kind='OPEN')
    (number, status), = _proposals_of(store, stuck['intent_id'])
    # The number the intent recorded - none when it was the write of the number that failed.
    recorded = None if cause == 'the id write raises' else number
    assert stuck['payload'].get('proposal_id') == recorded
    assert stuck['status'] == 'SUBMITTING' and status == 'REJECTED'
    assert store.get(number).rejection_reason == reason_of(cause)
    executor.intents.journal.close()

    path = store.duckdb_path
    restarted = AutoExecutor(path, paper_trading=True, cooldown_seconds=0, sdk_factory=lambda: sdk)
    restarted._started_at = stuck['payload']['intent_created_at'] + 60.0
    try:
        restarted.manage_positions()
        intent = restarted.intents.get(stuck['intent_id'])
        assert intent['status'] == 'RESOLVED' and intent['payload']['never_submitted'] is True
        # Found by the number the intent recorded, or - with none recorded - by its identity.
        assert intent['payload']['never_submitted_proof'] == (
            f'proposal #{number} is REJECTED; approval never happened' if recorded
            else f'its proposal(s) [{number}] were never approved')
        assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) == []
        assert _proposals_of(store, stuck['intent_id']) == [(number, 'REJECTED')]
        assert sdk.approve_calls == [] and sdk.broker == {}
    finally:
        restarted.intents.journal.close()


# ---------------------------------------------------------------------------
# Which store is asked
# ---------------------------------------------------------------------------

def _executor_beside_an_sdk_store(tmp_path, monkeypatch):
    sdk = StoreSDK()
    executor, path = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    return executor, sdk, ProposalStore(str(tmp_path / 'the_sdks_own.duckdb')), path


def test_the_sdks_own_store_is_the_one_asked_when_the_sdk_exposes_one(tmp_path, monkeypatch):
    executor, sdk, the_sdks, _path = _executor_beside_an_sdk_store(tmp_path, monkeypatch)
    sdk._proposal_store = lambda: the_sdks
    try:
        assert executor._approval_proposal_store() is the_sdks
        assert executor._proposal_store is None, "the executor's own handle was not even opened"
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('exposed', [
    'nothing', 'not callable', 'raises', 'answers None', 'only get', 'db without try_transition',
    'try_transition without db'])
def test_the_executors_own_store_is_asked_when_the_sdk_exposes_no_real_one(tmp_path, monkeypatch, exposed):
    """What an SDK exposes can be a stand-in that only answers ``get`` (the suite's fakes),
    nothing at all (the model broker), or an accessor that fails. None of them is a store
    to withdraw from: the executor's handle on its own database is."""
    executor, sdk, the_sdks, path = _executor_beside_an_sdk_store(tmp_path, monkeypatch)

    def raises():
        raise ValueError('duckdb_path not configured')

    stand_in = {
        'nothing': None,
        'not callable': the_sdks,
        'raises': raises,
        'answers None': lambda: None,
        'only get': lambda: SimpleNamespace(get=the_sdks.get),
        'db without try_transition': lambda: SimpleNamespace(get=the_sdks.get, db=the_sdks.db),
        'try_transition without db': lambda: SimpleNamespace(get=the_sdks.get,
                                                             try_transition=the_sdks.try_transition),
    }[exposed]
    if stand_in is None:
        class WithoutAStore:
            def __getattr__(self, name):
                if name == '_proposal_store':
                    raise AttributeError(name)
                return getattr(sdk, name)

        executor._sdk = WithoutAStore()
        assert not hasattr(executor._get_sdk(), '_proposal_store')
    else:
        sdk._proposal_store = stand_in
    try:
        store = executor._approval_proposal_store()
        assert isinstance(store, ProposalStore) and store.duckdb_path == path and store is executor._proposal_store
    finally:
        executor.intents.journal.close()
