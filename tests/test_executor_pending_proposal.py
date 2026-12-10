"""An opening that did not reach the broker, and the proposal it left behind.

Two situations, one question - may this opening still become an order?

1. THE OPENING WAS REFUSED JUST BEFORE APPROVAL (authority revoked, kill switch
   set, live arm dropped while the proposal was being created). The intent is
   filed REJECTED and nothing is approved. BUG-13 (strict xfails below): the
   proposal it created stays PENDING and approvable for its 24 h lifetime; a
   later approval places an order that carries the REJECTED intent's id, whose
   fill is never attributed - shares at the broker with no holding, no stop.

2. THE PROCESS DIED MID-SUBMISSION and a later process finds an OPEN intent with
   no broker order. It is retired ("never submitted") only on proof, in order:
   no proposal was ever created; its proposal never reached approval; or
   approval was reached and the trader affirms a retry is safe AND shows no
   order for the intent. Retired wrongly, a live order's fill is never
   attributed and the next BUY buys the same shares again.

   The ladder is walked here with the REAL ``ProposalStore`` (every proposal
   status reached through the store's own transitions) and the snapshot-bearing
   fake SDK, for an intent that recorded its proposal id and for one that did
   not (the crash pre-empted the write, so the proposal is found by the intent
   id in its metadata). The expected column is today's behaviour, written out
   by hand before the ladder's verdict moved into a pure function. Three rungs
   had never decided a test:

   * the trader's affirmation ABSENT from the snapshot is not the affirmation;
   * the affirmation with an order for the intent in the same snapshot is
     contradicted, and the order wins;
   * a proposal that reached approval and is found only by lookup.

   BUG-41 (strict xfails at the end): the ladder rejects a PENDING proposal with
   a compare-and-swap and ignores its result. If an approver wins that swap the
   intent is retired while its order goes out.
"""
import pandas as pd
import pytest

from test_auto_executor import native_submit_owner  # noqa: F401  (a fixture: the real SDK, store and Trader)
from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trader.data.proposal_store import ProposalStore
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.proposal import TradeProposal


@pytest.fixture(autouse=True)
def _a_fresh_bar(monkeypatch):
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE', raising=False)
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())


# ---------------------------------------------------------------------------
# 1. Refused just before approval
# ---------------------------------------------------------------------------

def _revoked_opening(tmp_path, monkeypatch, cause):
    """A BUY whose authority, kill switch or live arm changes while the real
    proposer is creating its proposal. Returns (executor, sdk, store, intent)."""
    from test_auto_executor import _native_open_proposal_boundary
    executor, sdk, store, _reads = _native_open_proposal_boundary(tmp_path, monkeypatch)
    real_propose = sdk.propose
    if cause != 'authority':
        executor.authority_check = lambda strategy, generation: True
        if cause == 'live-arm':
            executor.paper_trading = False
            monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')

        def propose(**kwargs):
            result = real_propose(**kwargs)
            if cause == 'kill-switch':
                monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
            else:
                monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE')
            return result

        sdk.propose = propose
    executor._process_signal(make_work(quantity=4, deployment_generation='generation-1'))
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    opening, = executor.intents.all(kind='OPEN')
    return executor, sdk, store, opening


@pytest.mark.parametrize('cause', ['authority', 'kill-switch', 'live-arm'])
def test_the_refusal_itself_holds_nothing_is_approved(tmp_path, monkeypatch, cause):
    """The half that works today, as the control for the two xfails."""
    executor, sdk, store, opening = _revoked_opening(tmp_path, monkeypatch, cause)
    try:
        assert opening['status'] == 'REJECTED'
        assert opening['payload']['error'] == 'opening authority revoked before approval'
        assert sdk.approve_calls == [] and sdk.broker == {}
        proposal = store.get(opening['payload']['proposal_id'])
        assert (proposal.action, proposal.quantity, proposal.source) == ('BUY', 4, 'strategy:orb_test')
        assert proposal.metadata['client_intent_id'] == opening['intent_id']
    finally:
        executor.intents.journal.close()


@pytest.mark.xfail(strict=True, reason='BUG-13: an opening refused just before approval leaves its proposal '
                                       'PENDING and approvable')
@pytest.mark.parametrize('cause', ['authority', 'kill-switch', 'live-arm'])
def test_a_refused_opening_leaves_no_approvable_proposal(tmp_path, monkeypatch, cause):
    executor, _sdk, store, opening = _revoked_opening(tmp_path, monkeypatch, cause)
    try:
        proposal = store.get(opening['payload']['proposal_id'])
        assert proposal.status in ('REJECTED', 'EXPIRED', 'FAILED'), f'the proposal is still {proposal.status}'
        assert [p.id for p in store.query(status='PENDING')] == []
    finally:
        executor.intents.journal.close()


@pytest.mark.xfail(strict=True, reason='BUG-13: the PENDING proposal a refused opening leaves behind is '
                                       'approved into an order whose fill no holding ever owns')
def test_the_leftover_of_a_refused_opening_cannot_be_approved_into_an_order(native_submit_owner):  # noqa: F811
    """Real ``MMR.approve``, real proposal store, the coordinated Trader. A
    second actor - an operator, the dashboard, a loop reading `mmr proposals` -
    approves what the executor refused."""
    ctx = native_submit_owner
    answers = iter([True, False])
    ctx.manager.authority_check = lambda strategy, generation: next(answers, False)
    ctx.manager._process_signal(ctx.work(quantity=4, deployment_generation='generation-1'))
    opening, = ctx.manager.intents.all(kind='OPEN')
    assert opening['status'] == 'REJECTED' and ctx.server.placed == []

    result = ctx.sdk.approve(opening['payload']['proposal_id'])

    assert not result.is_success(), 'the refused opening was approved'
    assert ctx.server.placed == [], 'and an order went to the broker'


# ---------------------------------------------------------------------------
# 2. The never-submitted ladder
# ---------------------------------------------------------------------------

class _ProcessDies(BaseException):
    """Bypasses the executor's own exception recovery, as a killed process does."""


def _stuck_opening(tmp_path, monkeypatch, *, died_in):
    """A BUY whose process died inside ``propose`` or inside ``approve``."""
    sdk = SnapshotSDK()
    executor, path = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    store = ProposalStore(path)

    def propose(**kwargs):
        if died_in == 'propose':
            raise _ProcessDies()
        pid = store.add(TradeProposal(symbol=kwargs['symbol'], action=kwargs['action'],
                                      quantity=kwargs.get('quantity'), source=kwargs.get('source', ''),
                                      metadata=dict(kwargs.get('metadata') or {})))
        sdk.propose_calls.append(kwargs)
        return pid, None, None

    def approve(pid, **kwargs):
        raise _ProcessDies()

    monkeypatch.setattr(sdk, 'propose', propose)
    monkeypatch.setattr(sdk, 'approve', approve)
    with pytest.raises(_ProcessDies):
        executor._process_signal(make_work(quantity=140))
    stuck, = executor.intents.all(kind='OPEN')
    assert stuck['status'] == 'SUBMITTING' and not stuck['payload'].get('order_ids')
    return executor, sdk, store, path, stuck


def _move_proposal(store, pid, state, order_ids=()):
    """Reach ``state`` through the store's own transition table."""
    if state == 'missing':
        assert store.delete(pid) is True
        return
    if state == 'PENDING':
        return
    if state in ('REJECTED', 'EXPIRED'):
        assert store.try_transition(pid, 'PENDING', state, rejection_reason='not by this executor')
        return
    assert store.try_transition(pid, 'PENDING', 'APPROVED')
    if state == 'EXECUTED':
        assert store.try_transition(pid, 'APPROVED', 'EXECUTED', order_ids=list(order_ids))
    elif state == 'FAILED':
        assert store.try_transition(pid, 'APPROVED', 'FAILED')
    else:
        assert state == 'APPROVED'


def _trader_says(sdk, monkeypatch, trader, *, order_for=None):
    """What the trader's intent-scoped snapshot carries."""
    sdk.retry_safe = trader == 'retry-safe'
    if trader == 'silent':
        answer = sdk.execution_snapshot

        def without_the_affirmation(intent_id='', order_ids=None):
            snapshot = answer(intent_id=intent_id, order_ids=order_ids)
            del snapshot['retry_safe']
            return snapshot

        monkeypatch.setattr(sdk, 'execution_snapshot', without_the_affirmation)
    if order_for is not None:
        # Completed-order history can keep the reference and lose the numeric
        # id: an order for THIS intent that hands the intent no order id.
        sdk.accepted.append(dict(orderId=0, permId=77001, orderRef=OWNER, conId=CONID, status='Submitted',
                                 action='BUY', totalQuantity=140.0, filled=0.0, avgFillPrice=0.0,
                                 clientIntentId=order_for, fillQuantityKnown=False))


def _later_process(path, sdk, stuck):
    restarted = AutoExecutor(path, paper_trading=True, cooldown_seconds=0, sdk_factory=lambda: sdk)
    # Started a minute after the intent was created: not this process's own submission.
    restarted._started_at = stuck['payload']['intent_created_at'] + 60.0
    return restarted


RESOLVED, STILL_RESERVED = 'RESOLVED', 'SUBMITTING'

# (id, proposal state, trader, an order for the intent in the snapshot, the intent afterwards,
#  words in the recorded proof, the proposal's status afterwards)
LADDER = [
    # -- the proposal never reached approval: resolved without asking the trader
    ('pending', 'PENDING', 'no', False, RESOLVED, 'never approved', 'REJECTED'),
    ('rejected', 'REJECTED', 'no', False, RESOLVED, None, 'REJECTED'),
    ('expired', 'EXPIRED', 'no', False, RESOLVED, None, 'EXPIRED'),
    # -- approval was reached: only the trader can say nothing was sent
    ('approved-trader-silent', 'APPROVED', 'silent', False, STILL_RESERVED, None, 'APPROVED'),
    ('approved-trader-says-no', 'APPROVED', 'no', False, STILL_RESERVED, None, 'APPROVED'),
    ('approved-trader-retry-safe', 'APPROVED', 'retry-safe', False, RESOLVED, 'RETRYABLE', 'APPROVED'),
    ('approved-retry-safe-but-order-seen', 'APPROVED', 'retry-safe', True, 'UNKNOWN', None, 'APPROVED'),
    ('failed-trader-says-no', 'FAILED', 'no', False, STILL_RESERVED, None, 'FAILED'),
    ('failed-trader-retry-safe', 'FAILED', 'retry-safe', False, RESOLVED, 'RETRYABLE', 'FAILED'),
    ('executed-no-ids-trader-silent', 'EXECUTED', 'silent', False, STILL_RESERVED, None, 'EXECUTED'),
    ('executed-no-ids-trader-retry-safe', 'EXECUTED', 'retry-safe', False, RESOLVED, 'RETRYABLE', 'EXECUTED'),
]


@pytest.mark.parametrize('recorded', [True, False], ids=['id-recorded', 'found-by-lookup'])
@pytest.mark.parametrize('state,trader,order_seen,after,proof,proposal_after',
                         [row[1:] for row in LADDER], ids=[row[0] for row in LADDER])
def test_an_opening_is_retired_as_never_sent_only_on_proof(
        tmp_path, monkeypatch, recorded, state, trader, order_seen, after, proof, proposal_after):
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    pid = stuck['payload']['proposal_id']
    _move_proposal(store, pid, state)
    if not recorded:
        executor.intents.update(stuck, proposal_id=None)      # the crash pre-empted the id write
    _trader_says(sdk, monkeypatch, trader, order_for=stuck['intent_id'] if order_seen else None)

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == after
    assert store.get(pid).status == proposal_after
    if after == RESOLVED:
        assert intent['payload']['never_submitted'] is True
        assert str(pid) in intent['payload']['never_submitted_proof']
        if proof is not None:
            assert proof in intent['payload']['never_submitted_proof']
        assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) == []
    else:
        assert 'never_submitted' not in intent['payload']
        assert [row['intent_id'] for row in restarted.intents.all(strategy=OWNER, conid=CONID, active=True)] == \
            [stuck['intent_id']]
        if state not in ('PENDING', 'REJECTED', 'EXPIRED'):
            # Found by lookup, the proposal that reached approval is adopted.
            assert intent['payload']['proposal_id'] == pid
    if state == 'PENDING':
        assert store.get(pid).rejection_reason == 'never approved; resolved on restart'
    assert sdk.approve_calls == [] and sdk.broker == {}, 'the ladder never sends anything'


def test_no_proposal_at_all_is_proof_by_itself(tmp_path, monkeypatch):
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='propose')
    assert stuck['payload'].get('proposal_id') is None and store.query() == []
    _trader_says(sdk, monkeypatch, 'silent')

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == RESOLVED and intent['payload']['never_submitted'] is True
    assert 'no proposal was ever created' in intent['payload']['never_submitted_proof']


@pytest.mark.parametrize('recorded', [True, False], ids=['id-recorded', 'found-by-lookup'])
@pytest.mark.parametrize('trader', ['retry-safe', 'no'])
def test_order_ids_the_proposal_recorded_outrank_the_traders_affirmation(tmp_path, monkeypatch, recorded, trader):
    """The reply was lost after placement but the proposal kept the ids: they
    go to the intent and ordinary replay judges them. `retry_safe` is not asked."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    pid = stuck['payload']['proposal_id']
    _move_proposal(store, pid, 'EXECUTED', order_ids=[4242, 0, -3])
    if not recorded:
        executor.intents.update(stuck, proposal_id=None)
    _trader_says(sdk, monkeypatch, trader)

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == 'UNKNOWN' and intent['payload']['order_ids'] == [4242]
    assert 'never_submitted' not in intent['payload']
    assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) != []


def test_a_recorded_proposal_missing_from_the_store_proves_nothing(tmp_path, monkeypatch):
    """Unlike "no proposal was ever created": this intent KNOWS it had one."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    _move_proposal(store, stuck['payload']['proposal_id'], 'missing')
    _trader_says(sdk, monkeypatch, 'retry-safe')

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']


@pytest.mark.parametrize('fault', ['no-store', 'store-raises', 'trader-raises'])
def test_proof_that_cannot_be_read_is_not_proof(tmp_path, monkeypatch, fault):
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    _move_proposal(store, stuck['payload']['proposal_id'], 'APPROVED')
    _trader_says(sdk, monkeypatch, 'retry-safe')
    restarted = _later_process(path, sdk, stuck)
    if fault == 'no-store':
        monkeypatch.setattr(restarted, '_proposal_store_or_none', lambda: None)
    elif fault == 'store-raises':
        class Broken:
            def get(self, proposal_id):
                raise OSError('proposal store unreadable')
        restarted._proposal_store = Broken()
    else:
        def unreachable(intent_id='', order_ids=None):
            raise ConnectionError('trader_service timed out')
        monkeypatch.setattr(sdk, 'execution_snapshot', unreachable)

    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']


@pytest.mark.parametrize('resolved', [True, False])
def test_what_the_verdict_means_for_the_next_buy(tmp_path, monkeypatch, resolved):
    """Resolved: the instrument is open for business. Not resolved: reserved."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    _move_proposal(store, stuck['payload']['proposal_id'], 'APPROVED')
    _trader_says(sdk, monkeypatch, 'retry-safe' if resolved else 'no')
    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()
    monkeypatch.undo()
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=70)).to_pydatetime())

    restarted._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=1)))

    if resolved:
        assert restarted.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140
    else:
        assert restarted.state.open_position(OWNER, CONID) is None and sdk.broker == {}
        last = restarted.state.db.execute(
            'SELECT decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')[-1]
        assert last == ('skip', 'unresolved execution intent reserves exposure')


def test_an_intent_of_this_very_process_is_not_judged_at_all(tmp_path, monkeypatch):
    """Its submission may still be in flight on another thread of this process."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='propose')
    executor.manage_positions()
    assert executor.intents.get(stuck['intent_id'])['status'] == STILL_RESERVED


# ---------------------------------------------------------------------------
# BUG-41: the lost compare-and-swap
# ---------------------------------------------------------------------------

class _RivalApproves(ProposalStore):
    """An approver wins PENDING -> APPROVED in the window between the ladder's
    read of the status and its own PENDING -> REJECTED swap."""

    def try_transition(self, id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('PENDING', 'REJECTED'):
            assert super().try_transition(id, 'PENDING', 'APPROVED'), 'the rival wins the swap'
        return super().try_transition(id, from_status, to_status, **kwargs)


@pytest.mark.xfail(strict=True, reason='BUG-41: _resolve_unsubmitted_open ignores a lost compare-and-swap and '
                                       'resolves the intent while its proposal is being approved')
@pytest.mark.parametrize('recorded', [True, False], ids=['id-recorded', 'found-by-lookup'])
def test_an_opening_whose_proposal_was_approved_under_the_ladder_stays_reserved(tmp_path, monkeypatch, recorded):
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    pid = stuck['payload']['proposal_id']
    if not recorded:
        executor.intents.update(stuck, proposal_id=None)
    _trader_says(sdk, monkeypatch, 'no')
    restarted = _later_process(path, sdk, stuck)
    restarted._proposal_store = _RivalApproves(path)

    restarted.manage_positions()

    assert store.get(pid).status == 'APPROVED', 'the rival holds the approval'
    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] != RESOLVED and 'never_submitted' not in intent['payload'], \
        'retired while its order is about to go out: the fill will never be attributed'
