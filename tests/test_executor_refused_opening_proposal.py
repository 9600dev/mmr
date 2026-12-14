"""An opening the executor does not approve, and the proposal it created (BUG-13 - with the owner).

A strategy's order goes out through ``propose`` then ``approve``. Between the two the
executor asks once more whether the opening is still wanted: the deployment generation,
the kill switch, the live arm. When the answer is no - or when the step after ``propose``
fails - the intent is filed REJECTED and nothing is approved. The proposal the executor
had just created STAYS PENDING for its 24 h lifetime: whoever approves it later (an
operator, the dashboard, a loop reading `mmr proposals`) places a BUY under the REJECTED
intent's id; reconciliation skips REJECTED intents, so the fill is never attributed -
shares at the broker with no holding and no stop. That is BUG-13, and it is as it was.

A REPAIR WAS BUILT AND HANDED BACK. The executor withdrew every PENDING proposal that
carried the intent's ``client_intent_id`` (PENDING -> REJECTED) before it filed the
intent. The second review of that unit measured the one thing the repair cannot avoid:
the approval it makes impossible is not always an opening. With the account SHORT by
then - outside the strategy, which is long-only - the leftover's BUY is an order the
server classifies as an exit. It goes out today, and the repair refused it
(tests/test_executor_proposal_bookkeeping_exits.py states that order as it goes out
today). A fix may not refuse an exit-class order that is sent today without the owner's
word, and the two cannot be separated - a proposal is withdrawn or it is not, and what the
account will hold when somebody approves it later is not known when the opening is
refused. So the repair is not in this tree; it is in this unit's history, as built and
with the test of that state, in the commits before the one that handed it back
(``AutoExecutor._withdraw_unapproved_proposals``; this file as it was there holds the
table of causes and stores, what the helper answers and the order of the two writes).

What this file holds NOW:

* the two ways an opening ends REJECTED after ``propose`` and before ``approve`` that no
  pin reached - the write of the proposal's number raises, the authority check raises:
  a control (filed REJECTED, nothing approved) and a strict xfail (no proposal of the
  intent is left approvable). The three refusals are pinned in
  tests/test_executor_pending_proposal.py;
* the opening whose proposal somebody else approved before it was refused: an order may
  be on its way under the intent's id, and the intent is still filed REJECTED (strict
  xfail, the owner's decision 13a);
* three things any repair has to leave as they are today: an opening whose ``propose``
  raised asks no proposal store; an opening that reached ``approve`` leaves its proposal
  to the approver; a close that fails before ``approve`` is filed as it always was;
* which store the executor asks about a proposal - ``_approval_proposal_store``, read
  by the identity check of BUG-82: the one ``approve`` reads.

``StoreSDK`` and ``_world`` are also the scaffolding of
tests/test_executor_recorded_proposal_identity.py.
"""
from types import SimpleNamespace

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trader.data.proposal_store import ProposalStore
from trader.objects import Action
from trader.trading.proposal import TradeProposal
from trading_identity_support import paper_identity

REFUSAL = 'opening authority revoked before approval'
GENERATION = 'generation-1'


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


def _world(tmp_path, monkeypatch, world, sdk=None):
    """(executor, sdk, the store the test reads). Where the proposals live:

    * 'same file' - deployed: the SDK and the executor read one DuckDB file;
    * 'sdk accessor' - the SDK was handed another file (the suite's native fixtures) and
      exposes its store;
    * 'approved by somebody else' - one file, and an approver claims each proposal the
      moment it exists, before the executor has asked again whether the opening is wanted.
    """
    sdk = sdk or StoreSDK()
    executor, path = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    if world == 'same file':
        sdk.store = ProposalStore(path)
    elif world == 'approved by somebody else':
        sdk.store = ProposalStore(path)
        sdk.after_propose.append(lambda number: sdk.store.try_transition(number, 'PENDING', 'APPROVED'))
    else:
        assert world == 'sdk accessor'
        sdk.store = ProposalStore(str(tmp_path / 'the_sdks_own.duckdb'))
        sdk._proposal_store = lambda: sdk.store
    return executor, sdk, sdk.store


# The opening FAILS after propose returned its proposal and before approve is called:
# cause -> what the exception says (and so what the intent's error says).
EXCEPTION_CAUSES = {'the id write raises': 'journal write failed',
                    'the authority check raises': 'authority unavailable'}


def _arrange(cause, executor, sdk, monkeypatch):
    """Make the opening's authority change while its proposal is being created - or make
    the step after ``propose`` fail."""
    if cause == 'generation revoked':
        answers = iter([True, False])
        executor.authority_check = lambda strategy, generation: next(answers, False)
    elif cause == 'the authority check raises':
        answers = iter([True])

        def check(strategy, generation):
            for answer in answers:
                return answer                   # asked when the opening is decided...
            raise RuntimeError(EXCEPTION_CAUSES[cause])     # ...and again before it is approved

        executor.authority_check = check
    else:
        assert cause == 'the id write raises'
        executor.authority_check = lambda strategy, generation: True
        update, failed = executor.intents.update, []

        def the_number_is_not_written(intent, **changes):
            if changes.get('proposal_id') is not None and not failed:
                failed.append(changes['proposal_id'])
                raise OSError(EXCEPTION_CAUSES[cause])
            return update(intent, **changes)

        monkeypatch.setattr(executor.intents, 'update', the_number_is_not_written)


def _proposals_of(store, intent_id):
    """(number, status) of every proposal that carries ``intent_id``, by identity."""
    return [(int(number), status) for number, status in store.db.execute(
        "SELECT id, status FROM trade_proposals "
        "WHERE json_extract_string(metadata, '$.client_intent_id') = ? ORDER BY id", [intent_id], fetch='all')]


def _abandoned_opening(tmp_path, monkeypatch, cause, world='same file'):
    """A BUY that gets as far as its proposal and no further."""
    executor, sdk, store = _world(tmp_path, monkeypatch, world)
    _arrange(cause, executor, sdk, monkeypatch)
    executor._process_signal(make_work(quantity=4, deployment_generation=GENERATION))
    opening, = executor.intents.all(kind='OPEN')
    return executor, sdk, store, opening


# ---------------------------------------------------------------------------
# The two ways to the same leftover that no pin reached
# ---------------------------------------------------------------------------

_BUG_13 = ('decision needed: new (BUG-13, review of fix unit U29) - {what}. The repair as built withdraws the '
           'proposal before the intent is filed, and is handed back: approved later with the account SHORT by '
           'then, the leftover is an order the server classifies as an exit, which goes out today and which the '
           'repair refuses. Whether an abandoned opening\'s proposal may be withdrawn all the same is the '
           'owner\'s to say')


@pytest.mark.parametrize('cause', sorted(EXCEPTION_CAUSES))
def test_an_opening_that_fails_after_propose_is_filed_rejected_and_nothing_is_approved(tmp_path, monkeypatch, cause):
    """The half that works today, as the control for the xfail below. The proposal exists -
    found by the intent id it carries, also when it was the write of its number that
    failed - approve was never called, and the instrument is free."""
    executor, sdk, store, opening = _abandoned_opening(tmp_path, monkeypatch, cause)
    try:
        assert opening['status'] == 'REJECTED' and opening['payload']['error'] == EXCEPTION_CAUSES[cause]
        assert sdk.approve_calls == [] and sdk.broker == {}
        (number, _status), = _proposals_of(store, opening['intent_id'])
        assert opening['payload'].get('proposal_id') == (None if cause == 'the id write raises' else number)
        assert (store.get(number).action, store.get(number).quantity) == ('BUY', 4)
        assert executor.intents.all(strategy=OWNER, conid=CONID, active=True) == []
    finally:
        executor.intents.journal.close()


@pytest.mark.xfail(strict=True, reason=_BUG_13.format(
    what='an opening that FAILS after propose and before approve (the write of the proposal\'s number raises; '
         'the authority check raises) is filed REJECTED like one that was refused and leaves the same PENDING, '
         'approvable proposal behind'))
@pytest.mark.parametrize('cause', sorted(EXCEPTION_CAUSES))
def test_an_opening_that_fails_after_propose_leaves_no_approvable_proposal(tmp_path, monkeypatch, cause):
    executor, _sdk, store, opening = _abandoned_opening(tmp_path, monkeypatch, cause)
    try:
        statuses = [status for _number, status in _proposals_of(store, opening['intent_id'])]
        assert statuses and 'PENDING' not in statuses, f'the proposal the failed opening created is still {statuses}'
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# Somebody else approved the proposal before the opening was refused
# ---------------------------------------------------------------------------

def test_somebody_else_can_approve_the_proposal_before_the_opening_is_refused(tmp_path, monkeypatch):
    """The state of the xfail below exists, as a plain test: the proposal is APPROVED - not
    by the executor, which never called approve - when the executor refuses the opening."""
    executor, sdk, store, opening = _abandoned_opening(
        tmp_path, monkeypatch, 'generation revoked', world='approved by somebody else')
    try:
        assert _proposals_of(store, opening['intent_id']) == [(opening['payload']['proposal_id'], 'APPROVED')]
        assert opening['payload']['error'] == REFUSAL and sdk.approve_calls == [] and sdk.broker == {}
    finally:
        executor.intents.journal.close()


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: 13a (BUG-13, the part no withdrawal fixes) - when an opening is refused between propose and '
    'approve and a proposal of it has ALREADY reached approval (an approver claimed it first), an order may be on '
    'its way under the intent\'s id, and the intent is still filed REJECTED: the instrument reads as free and the '
    'fill will not be attributed. What the intent is filed as is the owner\'s question about an entry with no '
    'broker evidence'))
def test_an_opening_whose_proposal_reached_approval_before_it_was_refused_stays_reserved(tmp_path, monkeypatch):
    executor, _sdk, store, opening = _abandoned_opening(
        tmp_path, monkeypatch, 'generation revoked', world='approved by somebody else')
    try:
        assert [intent['intent_id'] for intent in
                executor.intents.all(strategy=OWNER, conid=CONID, active=True)] == [opening['intent_id']], \
            f"filed {opening['status']} while its proposal is APPROVED: the order will never be attributed"
    finally:
        executor.intents.journal.close()


# ---------------------------------------------------------------------------
# What any repair has to leave as it is today
# ---------------------------------------------------------------------------

def test_an_opening_whose_propose_raised_asks_no_proposal_store(tmp_path, monkeypatch):
    """``propose`` fails because the proposal database is locked: no proposal was created,
    and the store that just could not be written is not asked about this opening on the
    worker thread, ahead of the exits queued behind it (each such question waits out the
    store's lock retry, up to 110 s)."""
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')
    asked = []
    monkeypatch.setattr(executor, '_approval_proposal_store', lambda: asked.append('store') or store)

    def propose(**kwargs):
        raise OSError('database is locked')

    monkeypatch.setattr(sdk, 'propose', propose)
    try:
        executor._process_signal(make_work(quantity=4))
        opening, = executor.intents.all(kind='OPEN')
        assert opening['status'] == 'REJECTED' and opening['payload']['error'] == 'database is locked'
        assert opening['payload'].get('proposal_id') is None
        assert asked == [] and executor._proposal_store is None
        assert store.query() == []
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('approve', ['raises', 'answers a refusal'])
def test_an_opening_that_reached_approve_leaves_its_proposal_to_the_approver(tmp_path, monkeypatch, approve):
    """Once ``approve`` was called the proposal is the approver's: the trader may hold an
    order for it. The executor does not touch the row, whatever the answer."""
    executor, sdk, store = _world(tmp_path, monkeypatch, 'same file')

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
        assert sdk.approve_calls == [number]
        assert (store.get(number).status, store.get(number).rejection_reason) == ('PENDING', '')
    finally:
        executor.intents.journal.close()


def test_a_close_that_fails_before_approve_is_filed_as_it_always_was(tmp_path, monkeypatch):
    """A close whose proposal exists and whose number could not be written: REJECTED with
    the failure (the standing request is retried), and the holding is still there."""
    executor, sdk, _store = _world(tmp_path, monkeypatch, 'same file')
    try:
        executor._process_signal(make_work(quantity=4))
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 4
        _arrange('the id write raises', executor, sdk, monkeypatch)
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        close, = executor.intents.all(kind='CLOSE')
        assert close['status'] == 'REJECTED' and close['payload']['error'] == 'journal write failed'
        assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 4, 'the holding is still there'
    finally:
        executor.intents.journal.close()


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
    nothing at all (the model broker), or an accessor that fails. None of them is the
    proposal store: the executor's handle on its own database is asked."""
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
