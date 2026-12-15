"""An opening that did not reach the broker, and the proposal it left behind.

Two situations, one question - may this opening still become an order?

1. THE OPENING WAS REFUSED JUST BEFORE APPROVAL (authority revoked, kill switch
   set, live arm dropped while the proposal was being created). The intent is
   filed REJECTED and nothing is approved. BUG-13, pinned below as strict
   xfails until it was fixed: the proposal it created stayed PENDING and
   approvable for its 24 h lifetime; a later approval placed an order that
   carried the REJECTED intent's id, whose fill was never attributed - shares
   at the broker with no holding, no stop. The executor now withdraws the
   proposal with the refusal (the owner's answer of 2026-12-15: "Withdraw
   it"; tests/test_executor_refused_opening_proposal.py), and the two tests
   are ordinary tests. The cost the owner accepted - with the account SHORT
   by the time somebody approves the leftover, that BUY would have covered
   the short and is refused; the operator covers with an order of their own -
   is stated in tests/test_executor_proposal_bookkeeping_exits.py.

2. THE PROCESS DIED MID-SUBMISSION and a later process finds an OPEN intent with
   no broker order. It is retired ("never submitted") only on proof, in order:
   no proposal was ever created; its proposal never reached approval; or only
   the trader can say - approval was reached, or the recorded proposal is gone -
   and the trader states that the intent's claim ended with no reserved order
   AND shows no order for the intent. Retired wrongly, a live order's fill is
   never attributed and the next BUY buys the same shares again.

   The trader's statement is ``never_sent`` in the intent-scoped snapshot (the
   owner's decision 18; a claim that ended REJECTED or RETRYABLE with nothing
   reserved). The fake SDK of this file stands in for a trader that does not
   send the field yet and is read by its ``retry_safe``, as before; the rows
   named ``states-...`` add the field as the real trader sends it.

   An intent of the RUNNING process is never put to this ladder. Once its own
   submission call has returned without a broker order (UNKNOWN) it is judged
   by the trader's statement alone (decisions 18 and 19):
   tests/test_open_resolved_by_the_traders_journal.py.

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

   BUG-41 (strict xfails until the owner's decision 18 was built): the ladder
   rejected a PENDING proposal with a compare-and-swap and ignored its result.
   If an approver won that swap the intent was retired while its order went
   out. A lost swap is now read again: "an open stays unresolved while its
   proposal was claimed elsewhere".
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
    """The half that always worked, as the control for the two tests below
    (strict xfails until BUG-13 was fixed)."""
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


# The two pins of BUG-13: strict xfails until the refused opening withdrew its own proposal
# (the owner's answer of 2026-12-15, the module docstring).
@pytest.mark.parametrize('cause', ['authority', 'kill-switch', 'live-arm'])
def test_a_refused_opening_leaves_no_approvable_proposal(tmp_path, monkeypatch, cause):
    executor, _sdk, store, opening = _revoked_opening(tmp_path, monkeypatch, cause)
    try:
        proposal = store.get(opening['payload']['proposal_id'])
        assert proposal.status in ('REJECTED', 'EXPIRED', 'FAILED'), f'the proposal is still {proposal.status}'
        assert [p.id for p in store.query(status='PENDING')] == []
    finally:
        executor.intents.journal.close()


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
    """What the trader's intent-scoped snapshot carries.

    'retry-safe' / 'no' / 'silent': a trader that does not send ``never_sent``
    (its ``retry_safe`` is True, False, absent). 'states-never-sent:<STATUS>':
    the field as the real trader sends it, beside the claim it is about;
    'states-not-never-sent': the field, False, beside a ``retry_safe`` that an
    executor reading the old field would take for proof."""
    sdk.retry_safe = trader in ('retry-safe', 'states-not-never-sent')
    if trader.startswith('states-'):
        stated = sdk.execution_snapshot
        claim = trader.partition(':')[2]

        def with_the_statement(intent_id='', order_ids=None):
            snapshot = stated(intent_id=intent_id, order_ids=order_ids)
            snapshot['never_sent'] = bool(claim and intent_id)
            snapshot['intent_claim'] = ({'status': claim or 'SUBMITTING', 'reserved_orders': 0}
                                        if intent_id else None)
            return snapshot

        monkeypatch.setattr(sdk, 'execution_snapshot', with_the_statement)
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
    # -- the trader's own statement (decision 18): a claim that ended REJECTED is proof too (BUG-85)
    ('approved-trader-states-rejected', 'APPROVED', 'states-never-sent:REJECTED', False, RESOLVED, 'REJECTED',
     'APPROVED'),
    ('approved-trader-states-retryable', 'APPROVED', 'states-never-sent:RETRYABLE', False, RESOLVED, 'RETRYABLE',
     'APPROVED'),
    ('approved-states-rejected-but-order-seen', 'APPROVED', 'states-never-sent:REJECTED', True, 'UNKNOWN', None,
     'APPROVED'),
    # -- ...and when it states the field, the old one beside it is not read
    ('approved-trader-states-not-never-sent', 'APPROVED', 'states-not-never-sent', False, STILL_RESERVED, None,
     'APPROVED'),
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


def _opening_that_died_before_its_first_write(tmp_path, monkeypatch):
    """A BUY whose process died between creating the intent and the SUBMITTING
    write that follows it - the FIRST window of the crash sequence, before
    ``propose`` is even called. The intent is CREATED and has no
    ``submitted_at``: its creation time is the only timestamp it carries."""
    sdk = SnapshotSDK()
    executor, path = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    update = executor.intents.update

    def dies_on_the_first_write(intent, **changes):
        if changes.get('status') == 'SUBMITTING':
            raise _ProcessDies()
        return update(intent, **changes)

    monkeypatch.setattr(executor.intents, 'update', dies_on_the_first_write)
    with pytest.raises(_ProcessDies):
        executor._process_signal(make_work(quantity=140))
    monkeypatch.setattr(executor.intents, 'update', update)
    stuck, = executor.intents.all(kind='OPEN')
    assert stuck['status'] == 'CREATED' and 'submitted_at' not in stuck['payload']
    assert stuck['payload'].get('proposal_id') is None and sdk.propose_calls == []
    return executor, sdk, path, stuck


def test_an_opening_that_died_before_its_first_submission_write_is_retired_by_a_later_process(
        tmp_path, monkeypatch):
    """The ladder's first rung, in the window every other scenario here misses:
    they all die inside ``propose`` or ``approve``, after the SUBMITTING write,
    so the intent's creation time and its submission time sit milliseconds
    apart and either would tell a later process the intent is not its own.
    This intent was never submitted. Told apart by ``submitted_at`` it has no
    age at all: it is never judged again, and it reserves the instrument - no
    open, and every exit waiting for its size - until an operator resolves it
    by hand. (With the guard handed ``submitted_at`` in place of the creation
    time every test passed, here and in the 189 older files that reach the
    executor: review, 2026-12-11.)"""
    _executor, sdk, path, stuck = _opening_that_died_before_its_first_write(tmp_path, monkeypatch)

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == RESOLVED and intent['payload']['never_submitted'] is True
    assert 'no proposal was ever created' in intent['payload']['never_submitted_proof']
    assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) == []
    assert sdk.propose_calls == [] and sdk.approve_calls == [] and sdk.broker == {}, 'the ladder sends nothing'

    # ...and the instrument is open for business again.
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=70)).to_pydatetime())
    restarted._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert restarted.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140


@pytest.mark.parametrize('trader', ['no', 'retry-safe', 'states-never-sent:REJECTED'])
def test_the_process_that_created_such_an_opening_does_not_judge_it(tmp_path, monkeypatch, trader):
    """The control: within the process that created it the same intent may be
    about to be submitted on another thread. It keeps its reservation -
    whatever the trader says of it: its submission call has not returned."""
    executor, sdk, _path, stuck = _opening_that_died_before_its_first_write(tmp_path, monkeypatch)
    executor._started_at = stuck['payload']['intent_created_at'] - 5.0     # this process began before it created it
    _trader_says(sdk, monkeypatch, trader)

    executor.manage_positions()

    intent = executor.intents.get(stuck['intent_id'])
    assert intent['status'] == 'CREATED' and 'never_submitted' not in intent['payload']
    assert [row['intent_id'] for row in executor.intents.all(strategy=OWNER, conid=CONID, active=True)] == \
        [stuck['intent_id']]
    assert sdk.propose_calls == [] and sdk.broker == {}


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


@pytest.mark.parametrize('trader', ['no', 'silent', 'states-not-never-sent'])
def test_a_recorded_proposal_missing_from_the_store_proves_nothing(tmp_path, monkeypatch, caplog, trader):
    """Unlike "no proposal was ever created": this intent KNOWS it had one.
    The store's silence proves nothing - and, without the trader's proof, the
    intent stays reserved with the explanation it always had."""
    import logging
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    pid = stuck['payload']['proposal_id']
    _move_proposal(store, pid, 'missing')
    _trader_says(sdk, monkeypatch, trader)

    restarted = _later_process(path, sdk, stuck)
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        restarted.manage_positions()
        restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']
    explained = [record.getMessage() for record in caplog.records if 'cannot be proven unsent' in record.getMessage()]
    assert len(explained) == 1 and f'(proposal #{pid} is not in the proposal store)' in explained[0]


@pytest.mark.parametrize('trader,claim', [('retry-safe', 'RETRYABLE'), ('states-never-sent:REJECTED', 'REJECTED'),
                                          ('states-never-sent:RETRYABLE', 'RETRYABLE')])
def test_a_recorded_proposal_missing_from_the_store_is_no_longer_the_end_of_the_ladder(
        tmp_path, monkeypatch, trader, claim):
    """The owner's decision 18: whatever became of the proposal, the trader's
    journal knows whether the intent's claim ended with nothing reserved."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    pid = stuck['payload']['proposal_id']
    _move_proposal(store, pid, 'missing')
    _trader_says(sdk, monkeypatch, trader)

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == RESOLVED and intent['payload']['never_submitted'] is True
    assert intent['payload']['never_submitted_proof'] == (
        f'proposal #{pid} is not in the proposal store and the trader reports its intent claim {claim} with no '
        f'reserved order')
    assert sdk.approve_calls == [] and sdk.broker == {}


def test_a_missing_proposal_and_an_order_for_the_intent_is_not_retired(tmp_path, monkeypatch):
    """...and the order check stands there too: the statement beside an order
    for the intent is contradicted, and the order wins."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    _move_proposal(store, stuck['payload']['proposal_id'], 'missing')
    _trader_says(sdk, monkeypatch, 'states-never-sent:REJECTED', order_for=stuck['intent_id'])

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == 'UNKNOWN' and 'never_submitted' not in intent['payload']
    assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) != []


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


@pytest.mark.parametrize('died_in', ['propose', 'approve'])
@pytest.mark.parametrize('trader', ['no', 'retry-safe', 'states-never-sent:REJECTED'])
def test_an_intent_of_this_very_process_is_not_judged_at_all(tmp_path, monkeypatch, died_in, trader):
    """Its submission may still be in flight on another thread of this process:
    SUBMITTING, it is not judged - not by the store (its PENDING proposal is
    left alone) and not by the trader's statement."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in=died_in)
    _trader_says(sdk, monkeypatch, trader)
    executor.manage_positions()
    executor.manage_positions()
    intent = executor.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']
    assert [proposal.status for proposal in store.query()] == (['PENDING'] if died_in == 'approve' else [])


@pytest.mark.parametrize('kept_by', ['the-older', 'the-later'])
def test_TODAY_of_two_proposals_that_reached_approval_the_older_one_is_judged(tmp_path, monkeypatch, kept_by):
    """PINNED AS FOUND. The crash pre-empted the id write and the lookup finds
    TWO proposals carrying the intent's id that both reached approval. The
    ladder adopts the OLDER one and judges that one alone (the query is ordered
    by id; reversing the order passed every test).

    When the older proposal is the one that kept the broker's order ids, they
    go to the intent and replay judges them. When the LATER one kept them, they
    are never read: the intent is held on the trader's word about the older
    proposal alone. That half is for the owner - two approved proposals for one
    intent should not exist, and if they do, order ids on either are evidence."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    older = stuck['payload']['proposal_id']
    original = store.get(older)
    later = store.add(TradeProposal(symbol=original.symbol, action=original.action, quantity=original.quantity,
                                    source=original.source, metadata=dict(original.metadata)))
    assert later > older and store.get(later).metadata['client_intent_id'] == stuck['intent_id']
    _move_proposal(store, older, 'EXECUTED' if kept_by == 'the-older' else 'APPROVED', order_ids=[4242])
    _move_proposal(store, later, 'EXECUTED' if kept_by == 'the-later' else 'APPROVED', order_ids=[4242])
    executor.intents.update(stuck, proposal_id=None)          # the crash pre-empted the id write
    _trader_says(sdk, monkeypatch, 'no')

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['payload']['proposal_id'] == older, 'the older of the two is adopted'
    assert 'never_submitted' not in intent['payload']
    if kept_by == 'the-older':
        assert intent['status'] == 'UNKNOWN' and intent['payload']['order_ids'] == [4242]
    else:
        assert intent['status'] == STILL_RESERVED and not intent['payload'].get('order_ids')
    assert restarted.intents.all(strategy=OWNER, conid=CONID, active=True) != [], 'reserved either way'
    assert sdk.approve_calls == [] and sdk.broker == {}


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


# BUG-41: strict xfails until the lost compare-and-swap was read (the owner's decision 18).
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


# ---------------------------------------------------------------------------
# The ladder's verdict is trader/trading/submission_outcome.never_submitted_verdict;
# the executor reads the facts. These pin the hand-off and the contract (they
# need the new module).
# ---------------------------------------------------------------------------

import deal  # noqa: E402
from hypothesis import strategies as st  # noqa: E402

from trader.strategy import auto_executor as auto_executor_module  # noqa: E402
from trader.trading.submission_outcome import (  # noqa: E402
    approval_reached, never_submitted_verdict, predates_process,
)


@pytest.fixture
def asked(monkeypatch):
    """Every question the executor puts to the ladder, with its answer."""
    calls = []

    def spy(*facts):
        answer = never_submitted_verdict(*facts)
        calls.append(facts + (answer,))
        return answer

    monkeypatch.setattr(auto_executor_module, 'never_submitted_verdict', spy)
    return calls


class TestTheExecutorHandsTheLadderTheFactsAsReadSoFar:
    def _run(self, tmp_path, monkeypatch, *, state, recorded, trader, order_seen=False, order_ids=()):
        executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
        _move_proposal(store, stuck['payload']['proposal_id'], state, order_ids=order_ids)
        if not recorded:
            executor.intents.update(stuck, proposal_id=None)
        _trader_says(sdk, monkeypatch, trader, order_for=stuck['intent_id'] if order_seen else None)
        restarted = _later_process(path, sdk, stuck)
        restarted.manage_positions()
        return sdk

    def test_a_pending_proposal_never_reaches_the_trader(self, tmp_path, monkeypatch, asked):
        sdk = self._run(tmp_path, monkeypatch, state='PENDING', recorded=True, trader='retry-safe')
        assert asked == [(True, ('PENDING',), False, 'never_approved')]

    def test_a_looked_up_proposal_is_judged_again_as_a_recorded_one(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='APPROVED', recorded=False, trader='silent')
        assert asked == [
            (False, ('APPROVED',), 'ask_trader'),
            (True, ('APPROVED',), False, 'ask_trader'),
            # the affirmation is ABSENT from the snapshot: None, and no row was read
            (True, ('APPROVED',), False, True, None, False, 'unproven'),
        ]

    def test_an_affirmation_and_the_order_that_contradicts_it(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='FAILED', recorded=True, trader='retry-safe', order_seen=True)
        assert asked == [(True, ('FAILED',), False, 'ask_trader'),
                         (True, ('FAILED',), False, True, True, True, 'unproven')]

    def test_an_affirmation_with_no_order(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='EXECUTED', recorded=True, trader='retry-safe')
        assert asked == [(True, ('EXECUTED',), False, 'ask_trader'),
                         (True, ('EXECUTED',), False, True, True, False, 'retryable')]

    def test_without_an_affirmation_the_rows_are_not_even_read(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='APPROVED', recorded=True, trader='no', order_seen=True)
        assert asked[-1] == (True, ('APPROVED',), False, True, False, False, 'unproven')

    def test_the_traders_own_statement_is_the_fifth_fact_and_its_rows_are_read(self, tmp_path, monkeypatch, asked):
        """``never_sent`` as the trader sends it: handed on as read, and - a
        statement can be contradicted - the order rows beside it are read."""
        self._run(tmp_path, monkeypatch, state='APPROVED', recorded=True, trader='states-never-sent:REJECTED')
        assert asked[-1] == (True, ('APPROVED',), False, True, True, False, 'retryable')

    def test_the_traders_own_statement_is_contradicted_by_an_order(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='APPROVED', recorded=True, trader='states-never-sent:REJECTED',
                  order_seen=True)
        assert asked[-1] == (True, ('APPROVED',), False, True, True, True, 'unproven')

    def test_the_old_field_is_not_read_beside_the_traders_own(self, tmp_path, monkeypatch, asked):
        """A trader that states ``never_sent`` False is not overruled by its
        ``retry_safe``: the fall-back is for a trader that sends no field."""
        self._run(tmp_path, monkeypatch, state='APPROVED', recorded=True, trader='states-not-never-sent')
        assert asked[-1] == (True, ('APPROVED',), False, True, False, False, 'unproven')

    def test_recorded_order_ids_end_the_ladder_before_the_trader(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='EXECUTED', recorded=True, trader='retry-safe', order_ids=[4242])
        assert asked == [(True, ('EXECUTED',), True, 'order_ids_recorded')]

    def test_a_missing_proposal(self, tmp_path, monkeypatch, asked):
        """It is no longer the end of the ladder: the trader is asked."""
        self._run(tmp_path, monkeypatch, state='missing', recorded=True, trader='no')
        assert asked == [(True, (), False, 'ask_trader'),
                         (True, (), False, True, False, False, 'proposal_missing')]

    def test_a_missing_proposal_and_the_traders_proof(self, tmp_path, monkeypatch, asked):
        self._run(tmp_path, monkeypatch, state='missing', recorded=True, trader='retry-safe')
        assert asked == [(True, (), False, 'ask_trader'),
                         (True, (), False, True, True, False, 'retryable')]

    def test_an_intent_of_this_process_is_never_put_to_the_ladder(self, tmp_path, monkeypatch, asked):
        executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
        executor.manage_positions()
        assert asked == []
        # ...nor one whose creation time is not earlier than the process's start
        restarted = AutoExecutor(path, paper_trading=True, cooldown_seconds=0, sdk_factory=lambda: sdk)
        restarted._started_at = stuck['payload']['intent_created_at']
        restarted.manage_positions()
        assert asked == []

    @pytest.mark.parametrize('trader', ['no', 'retry-safe', 'states-never-sent:RETRYABLE',
                                        'states-never-sent:REJECTED'])
    def test_an_intent_whose_own_submission_returned_is_not_put_to_the_ladder_either(
            self, tmp_path, monkeypatch, asked, trader):
        """UNKNOWN in the process that sent it: judged by the trader's
        statement alone, and retired only on a claim that ended REJECTED. The
        store ladder is not walked in the running process - with or without
        the proof - and its proposal is not touched."""
        executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
        executor.intents.update(stuck, status='UNKNOWN', error='approve timed out')
        _trader_says(sdk, monkeypatch, trader)
        executor.manage_positions()
        assert asked == []
        assert store.get(stuck['payload']['proposal_id']).status == 'PENDING'
        assert executor.intents.get(stuck['intent_id'])['status'] == (
            RESOLVED if trader == 'states-never-sent:REJECTED' else 'UNKNOWN')

    def test_the_guard_is_asked_about_the_intents_creation_not_its_submission(self, tmp_path, monkeypatch, asked):
        """The guard in front of the ladder is handed this process's start and
        the intent's CREATION time. The two timestamps of a submitted intent
        are written milliseconds apart, so no process start used elsewhere in
        this file could tell them apart; here the journal says the submission
        came half a minute after the creation, and the later process started
        between the two. The intent was created before this process existed:
        it is judged, whatever its submission time says."""
        guarded = []

        def guard(started_at, created_at):
            guarded.append((started_at, created_at))
            return predates_process(started_at, created_at)

        monkeypatch.setattr(auto_executor_module, 'predates_process', guard)
        executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='propose')
        created = stuck['payload']['intent_created_at']
        executor.intents.update(stuck, submitted_at=created + 30.0)
        restarted = AutoExecutor(path, paper_trading=True, cooldown_seconds=0, sdk_factory=lambda: sdk)
        restarted._started_at = created + 10.0

        restarted.manage_positions()

        assert set(guarded) == {(created + 10.0, created)}
        assert asked == [(False, (), 'never_proposed')], 'and so it reached the ladder'
        assert restarted.intents.get(stuck['intent_id'])['status'] == RESOLVED


def _run_on_generated_calls(function, calls, count, record, seed=20261211):
    """deal's own Hypothesis run of a contracted function (``deal.cases``), over
    whole calls drawn from ``calls`` - a strategy of argument dicts.
    ``record(arguments, answer)`` is shown every call that was made.

    NOT over inputs drawn from the annotations, which is what ``deal.cases``
    does when left alone: it then generates only the arguments that have no
    default. For the ladder those are two of six, the statuses are arbitrary
    text - which reads as "reached approval" - and the trader is never asked:
    298 of 300 verdicts were ``ask_trader``, and the run passed with an absent
    affirmation read as one, or the order rows ignored (review, 2026-12-11). A
    run over generated inputs says something only about what it reaches - so
    the caller counts that, and asserts it.

    Seeded: the same calls every run, so what is asserted about them is not a
    matter of luck. No deadline: on a loaded machine a slow example is not a
    finding."""
    import inspect
    import operator

    import hypothesis
    one_call = st.shared(calls, key=f'one call of {function.__name__}')

    @deal.cases(function, count=count, seed=seed,
                kwargs={name: one_call.map(operator.itemgetter(name))
                        for name in inspect.signature(function).parameters},
                settings=hypothesis.settings(
                    database=None, max_examples=count, deadline=None, report_multiple_bugs=False, print_blob=True,
                    suppress_health_check=[hypothesis.HealthCheck.filter_too_much, hypothesis.HealthCheck.too_slow]))
    def run(case):
        record(dict(case.kwargs), case())

    run()


_PROPOSAL_STATUSES = ('PENDING', 'REJECTED', 'EXPIRED', 'APPROVED', 'EXECUTED', 'FAILED', 'A_STATUS_NOBODY_KNOWS')


def _mostly(value):
    return st.sampled_from([value, value, value, not value])


# What the ladder may be asked: all six facts, the statuses from the seven -
# and mostly past its first rungs (no order ids on the proposal, the trader
# asked), where the affirmation and the order rows decide.
_QUESTIONS = st.fixed_dictionaries(dict(
    proposal_recorded=st.booleans(),
    proposal_statuses=st.lists(st.sampled_from(_PROPOSAL_STATUSES), max_size=3).map(tuple),
    order_ids_recorded=_mostly(False), trader_asked=_mostly(True),
    never_sent=st.sampled_from([None, False, True]), order_observed=st.booleans()))
# Any other value of each fact (the statuses: nothing found, never approved, approved).
_ANOTHER = dict(
    proposal_recorded=lambda value: [not value], order_ids_recorded=lambda value: [not value],
    trader_asked=lambda value: [not value], order_observed=lambda value: [not value],
    never_sent=lambda value: [other for other in (None, False, True) if other is not value],
    proposal_statuses=lambda value: [(), ('PENDING',), ('APPROVED',)])
_STATUS_TEXTS = st.fixed_dictionaries(dict(status=st.one_of(
    st.sampled_from(_PROPOSAL_STATUSES), st.sampled_from(('pending', '', ' APPROVED')), st.text(max_size=8))))


def _what_the_generated_questions_reach(seed=20261211, count=1800):
    """``never_submitted_verdict`` on generated calls: how often each verdict
    was given, how often each fact DECIDED it (give that one fact another value
    and the bare ladder answers something else), and the two shapes in which a
    careless ladder retires an opening that may be at the broker."""
    import collections

    reached = collections.Counter()
    bare = deal.introspection.unwrap(never_submitted_verdict)

    def record(arguments, answer):
        reached[answer] += 1
        for fact, others in _ANOTHER.items():
            if any(bare(**dict(arguments, **{fact: other})) != answer for other in others(arguments[fact])):
                reached[f'decided by {fact}'] += 1
        if answer == 'unproven' and not arguments['order_observed'] and arguments['never_sent'] is None:
            reached['no affirmation in the snapshot, and no order shown'] += 1
        if answer == 'unproven' and arguments['order_observed'] and arguments['never_sent'] is True:
            reached['an affirmation contradicted by an order'] += 1

    _run_on_generated_calls(never_submitted_verdict, _QUESTIONS, count, record, seed)
    return reached


def _what_the_generated_statuses_reach(seed=20261211, count=100):
    """``approval_reached`` on generated statuses: both answers, and which of
    the seven statuses were asked about."""
    import collections

    reached = collections.Counter()

    def record(arguments, answer):
        reached[answer] += 1
        if arguments['status'] in _PROPOSAL_STATUSES:
            reached[arguments['status']] += 1

    _run_on_generated_calls(approval_reached, _STATUS_TEXTS, count, record, seed)
    return reached


def _objections(function, arguments, result):
    deal.introspection.init_all(function)
    messages = []
    for contract in deal.introspection.get_contracts(function):
        if isinstance(contract, deal.introspection.Ensure):
            try:
                contract.validate(**arguments, result=result)
            except contract.exception_type as violation:
                messages.append(violation.message)
    return messages


_APPROVED = dict(proposal_recorded=True, proposal_statuses=('APPROVED',), order_ids_recorded=False,
                 trader_asked=True, never_sent=True, order_observed=False)


_ONLY_ON_PROOF = ('an opening is declared never sent only if no proposal reached approval and none it recorded is '
                  'gone, or the trader states that its claim was never sent and shows no order for it')
_THE_PROOF_RETIRES = "the trader's proof - it states the claim never sent and no order is shown - retires the opening"
_MISSING = ('a recorded proposal the store no longer has is "missing" exactly when the trader, asked, does not prove '
            'that nothing was sent - and nothing else is "missing"')


class TestTheContractOnTheLadder:
    def test_the_real_answer_satisfies_it(self):
        assert never_submitted_verdict(**_APPROVED) == 'retryable'
        assert _objections(never_submitted_verdict, _APPROVED, 'retryable') == []

    @pytest.mark.parametrize('change,wrong,objection', [
        (dict(never_sent=None), 'retryable',
         "the absence of the trader's statement is never read as the statement"),
        (dict(never_sent=False), 'retryable',
         "the absence of the trader's statement is never read as the statement"),
        (dict(trader_asked=False), 'retryable',
         "the absence of the trader's statement is never read as the statement"),
        (dict(order_observed=True), 'retryable', 'an order for the intent contradicts the statement'),
        (dict(order_ids_recorded=True), 'retryable', 'an order for the intent contradicts the statement'),
        (dict(never_sent=False), 'never_approved', _ONLY_ON_PROOF),
        (dict(proposal_statuses=('PENDING', 'FAILED'), never_sent=None), 'never_approved', _ONLY_ON_PROOF),
        (dict(proposal_statuses=()), 'never_proposed',
         '"never proposed" needs an intent that recorded no proposal and a lookup that found none'),
        (dict(proposal_recorded=False, proposal_statuses=('REJECTED',)), 'never_proposed',
         '"never proposed" needs an intent that recorded no proposal and a lookup that found none'),
        (dict(), 'ask_trader', 'the trader is asked exactly when only it can answer, and once'),
        # ...and the other direction: what is proven is never left reserving the key
        (dict(), 'unproven', _THE_PROOF_RETIRES),
        (dict(proposal_statuses=('PENDING', 'EXPIRED')), 'unproven',
         'proposals that never reached approval are proof that nothing was sent'),
        (dict(proposal_recorded=False, proposal_statuses=()), 'proposal_missing',
         'an opening for which nothing was ever proposed is retired'),
        # ...and the verdicts that keep the reservation are told apart
        (dict(proposal_statuses=(), never_sent=False), 'unproven', _MISSING),
        (dict(), 'proposal_missing', _MISSING),
        (dict(order_ids_recorded=True), 'unproven',
         'order ids kept by a proposal that reached approval outrank the trader - and only those'),
        (dict(never_sent=None), 'order_ids_recorded',
         'order ids kept by a proposal that reached approval outrank the trader - and only those'),
        (dict(trader_asked=False), 'unproven', 'the trader is asked exactly when only it can answer, and once'),
        (dict(trader_asked=False, order_ids_recorded=True), 'ask_trader',
         'the trader is asked exactly when only it can answer, and once'),
        # -- a recorded proposal the store no longer has (decision 18): the trader is asked,
        #    its proof retires the opening, and without the proof it is "missing"
        (dict(proposal_statuses=(), trader_asked=False), 'proposal_missing', _MISSING),
        (dict(proposal_statuses=(), trader_asked=False), 'proposal_missing',
         'the trader is asked exactly when only it can answer, and once'),
        (dict(proposal_statuses=()), 'proposal_missing', _MISSING),
        (dict(proposal_statuses=()), 'proposal_missing', _THE_PROOF_RETIRES),
        (dict(proposal_statuses=(), never_sent=None), 'retryable', _ONLY_ON_PROOF),
        (dict(proposal_statuses=(), order_observed=True), 'retryable',
         'an order for the intent contradicts the statement'),
        (dict(proposal_statuses=(), order_observed=True), 'ask_trader',
         'the trader is asked exactly when only it can answer, and once'),
    ])
    def test_a_wrong_verdict_is_objected_to_by_name(self, change, wrong, objection):
        facts = dict(_APPROVED, **change)
        assert objection in _objections(never_submitted_verdict, facts, wrong)
        assert never_submitted_verdict(**facts) != wrong

    def test_a_verdict_outside_the_seven_is_objected_to(self):
        assert _objections(never_submitted_verdict, _APPROVED, 'resolved') != []

    def test_the_small_predicates_contracts_object_too(self):
        assert _objections(approval_reached, dict(status='PENDING'), True) != []
        assert _objections(approval_reached, dict(status='APPROVED'), False) != []
        assert _objections(approval_reached, dict(status='APPROVED'), True) == []
        in_flight = ['an intent with no readable creation time, or created by this process, is not one an earlier '
                     'process left']
        for started_at, created_at in ((10.0, 10.0), (10.0, 11.0), (10.0, None), (10.0, True), (None, 9.0)):
            assert _objections(predates_process, dict(started_at=started_at, created_at=created_at), True) == \
                in_flight
        assert _objections(predates_process, dict(started_at=10.0, created_at=9.0), True) == []
        assert _objections(predates_process, dict(started_at=10.0, created_at=None), False) == []
        # the other direction: an intent of an earlier process is not left unjudged
        assert _objections(predates_process, dict(started_at=10.0, created_at=9.0), False) == [
            'an intent created before this process started is always judged']
        # a NaN creation time: the contract permits today's answer and does not require it
        for answer in (True, False):
            assert _objections(predates_process, dict(started_at=10.0, created_at=float('nan')), answer) == []

    def test_the_contract_leaves_no_combination_open(self):
        """For every combination of what the ladder reads, exactly ONE verdict
        satisfies the contract - the one the ladder gives. So the contract is the
        whole decision table, not a set of one-way implications that "always
        unproven" (or any other cautious answer) would also satisfy."""
        import itertools

        from trader.trading.submission_outcome import VERDICTS
        statuses = ('PENDING', 'REJECTED', 'EXPIRED', 'APPROVED', 'EXECUTED', 'FAILED', 'A_STATUS_NOBODY_KNOWS')
        lists = [chosen for length in range(3) for chosen in itertools.product(statuses, repeat=length)]
        count = 0
        for recorded, listed, ids, asked, never_sent, observed in itertools.product(
                (False, True), lists, (False, True), (False, True), (None, False, True), (False, True)):
            facts = dict(proposal_recorded=recorded, proposal_statuses=listed, order_ids_recorded=ids,
                         trader_asked=asked, never_sent=never_sent, order_observed=observed)
            allowed = [verdict for verdict in VERDICTS
                       if _objections(never_submitted_verdict, facts, verdict) == []]
            assert allowed == [never_submitted_verdict(**facts)], facts
            count += 1
        assert count == 57 * 2 * 2 * 2 * 3 * 2

    def test_an_affirmation_whose_order_rows_were_not_read_proves_nothing(self):
        """The defaults are what an unread fact is taken to be, and none of them
        resolves anything: with the trader's affirmation but no word on the
        order rows, the opening stays reserved."""
        assert never_submitted_verdict(True, ('APPROVED',), False, True, True) == 'unproven'
        assert never_submitted_verdict(True, ('APPROVED',), False, True, True, False) == 'retryable'
        assert never_submitted_verdict(True, ('APPROVED',), False, True, True, order_observed=True) == 'unproven'
        # ...and with nothing read beyond the proposal's status, or the trader read but silent
        assert never_submitted_verdict(True, ('APPROVED',)) == 'ask_trader'
        assert never_submitted_verdict(True, ('APPROVED',), False, True) == 'unproven'
        assert never_submitted_verdict(False, ()) == 'never_proposed'
        # a recorded proposal that is gone: the trader is asked (decision 18), and what it
        # leaves unread resolves nothing there either
        assert never_submitted_verdict(True, ()) == 'ask_trader'
        assert never_submitted_verdict(True, (), False, True) == 'proposal_missing'
        assert never_submitted_verdict(True, (), False, True, True) == 'proposal_missing'
        assert never_submitted_verdict(True, (), False, True, True, False) == 'retryable'

    def test_the_contracts_hold_on_generated_inputs(self):
        """deal's own Hypothesis integration, over calls that REACH: the
        contracts object to none of the real answers - and those answers are
        all seven verdicts, decided by every one of the six facts. (Drawn from
        the annotations only two of the six facts were generated: 298 of 300
        verdicts were ``ask_trader`` and never one that retires an opening.)"""
        from trader.trading.submission_outcome import VERDICTS

        reached = _what_the_generated_questions_reach()
        assert {verdict: reached[verdict] for verdict in VERDICTS if reached[verdict] < 10} == {}, reached
        decided = [f'decided by {fact}' for fact in _ANOTHER]
        shapes = ['no affirmation in the snapshot, and no order shown', 'an affirmation contradicted by an order']
        assert {what: reached[what] for what in decided + shapes if reached[what] < 10} == {}, reached

        reached = _what_the_generated_statuses_reach()
        assert reached[True] >= 4 and reached[False] >= 3, reached
        assert all(reached[status] >= 1 for status in _PROPOSAL_STATUSES), reached


def test_TODAY_a_nan_creation_time_reads_as_an_earlier_process():
    """As found, not blessed, and deliberately not in tests/invariants: every
    comparison with NaN is False and the rule is "not created >= started", so
    an intent whose creation time is NaN is judged like one of an earlier
    process. No writer produces a NaN creation time today."""
    assert predates_process(1000.0, float('nan')) is True
    assert predates_process(float('nan'), 999.0) is True


# ---------------------------------------------------------------------------
# Found by mutating the lines that hand the ladder its facts (2026-12-10)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('older', ['REJECTED', 'EXPIRED', 'PENDING'])
def test_among_several_proposals_the_one_that_reached_approval_is_judged_not_the_oldest(
        tmp_path, monkeypatch, older):
    """The lookup finds two proposals carrying the intent's id: an older one
    that never reached approval and a later one that did. The later one is the
    intent's - approval WAS reached, so only the trader can prove nothing was
    sent. Judging the oldest instead retires the opening as "never approved"
    while an order may be working: with `approval_reached(row[1])` replaced by
    a constant, every test passed."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='approve')
    first = stuck['payload']['proposal_id']
    original = store.get(first)
    second = store.add(TradeProposal(symbol=original.symbol, action=original.action, quantity=original.quantity,
                                     source=original.source, metadata=dict(original.metadata)))
    assert second > first and store.get(second).metadata['client_intent_id'] == stuck['intent_id']
    _move_proposal(store, first, older)
    _move_proposal(store, second, 'APPROVED')
    executor.intents.update(stuck, proposal_id=None)          # the crash pre-empted the id write
    _trader_says(sdk, monkeypatch, 'no')

    restarted = _later_process(path, sdk, stuck)
    restarted.manage_positions()
    restarted.manage_positions()

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']
    assert intent['payload']['proposal_id'] == second, 'the proposal that reached approval is adopted'
    assert store.get(first).status == older and store.get(second).status == 'APPROVED'
    assert sdk.approve_calls == [] and sdk.broker == {}

    # ...and with the trader's proof it is that proposal the proof is about.
    sdk.retry_safe = True
    restarted._snapshot_cache = None
    restarted.manage_positions()
    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == RESOLVED and f'#{second}' in intent['payload']['never_submitted_proof']


def test_an_executor_that_does_not_know_when_it_started_judges_nothing(tmp_path, monkeypatch):
    """No start time, no way to tell an intent of an earlier process from one
    still in flight: the reservation is kept, and asking is not an error."""
    executor, sdk, store, path, stuck = _stuck_opening(tmp_path, monkeypatch, died_in='propose')
    restarted = _later_process(path, sdk, stuck)
    del restarted._started_at
    assert not hasattr(restarted, '_started_at')

    restarted._resolve_unsubmitted_open(restarted.intents.get(stuck['intent_id']))

    intent = restarted.intents.get(stuck['intent_id'])
    assert intent['status'] == STILL_RESERVED and 'never_submitted' not in intent['payload']
