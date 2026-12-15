"""An OPEN intent with no broker order is resolved by the trader's journal, and only then.

The owner's decisions 18 and 19 (2026-12-13): "an open stays unresolved while its proposal
was claimed elsewhere; open and close are resolved (the close retried) once the trader's
journal shows the claim ended with no reserved order"; "both cases resolved by decision
18's journal rule on the executor's next pass".

Where each rule is held:

* the ladder an EARLIER process's intent is put to, the lost compare-and-swap (BUG-41), the
  recorded proposal that is gone, and the hand-over of the trader's statement:
  tests/test_executor_pending_proposal.py;
* the lost reply of a clean refusal (BUG-85), through the real SDK and Trader, in the
  process that sent it and after a restart - and the two proofs that may NOT be taken ("the
  trader shows nothing for it", "no order is listed"): tests/test_intent_unknown_after_clean_refusal.py;
* a recorded number that names another intent's proposal (BUG-82):
  tests/test_proposal_number_identity.py;
* what an EXIT does beside such an opening, against the tree before:
  tests/test_open_journal_resolution_exits.py.

Here:

1. ``trader_proof``, the whole table - including the one cell the spec
   (tests/invariants/test_submission_outcome.py) deliberately does not state: an OPEN of
   the RUNNING process whose claim ended RETRYABLE. AS BUILT it proves nothing there, which
   is how such an opening always behaved (it keeps its key until strategy_service restarts;
   tests/test_executor_raised_refusal_filing.py). Decision 18's recommendation says so ("in
   the same process for REJECTED only"); decision 19 reads the other way. It is the owner's
   to decide, and one clause of the function.
2. In the process that sent it, the trader's statement beside an ORDER for the intent
   retires nothing.
3. An opening stopped between propose and approve whose proposal an approver had already
   claimed (BUG-13, the part the withdrawal could only report): it is UNKNOWN, not
   REJECTED - through the real SDK and Trader, the order that approval places is adopted by
   its receipt and its fill is the strategy's; an approval the trader refuses ends the
   claim with nothing reserved and the opening is retired on the next pass.
"""
import itertools

import pandas as pd
import pytest

from test_auto_executor import TS, _native_submit_read_intents, native_submit_owner  # noqa: F401 - the fixture
from test_intent_unknown_after_clean_refusal import (  # noqa: F401 - `owner` and `clock` are fixtures
    _a_cleanly_refused_open_whose_reply_was_lost, _buys, _the_trader_accepts_opens_again,
    _the_trader_refuses_every_open, clock, owner)
from trader.trading.submission_outcome import (
    CLAIM_STATUSES, CLOSE, NEVER_SENT, OPEN, PROTECTIVE, RESUME, UNPROVEN, trader_proof)


# ---------------------------------------------------------------------------
# 1. The whole table
# ---------------------------------------------------------------------------

def _expected(kind, same_process, claim_status, reserved_orders, order_observed):
    if order_observed is not False or reserved_orders != 0 or isinstance(reserved_orders, bool):
        return UNPROVEN
    if kind not in (OPEN, CLOSE):
        return UNPROVEN
    if claim_status == 'REJECTED':
        return NEVER_SENT
    if claim_status == 'RETRYABLE':
        if kind == CLOSE:
            return RESUME
        # The cell the owner has not decided: as built, only an earlier process's OPEN.
        return NEVER_SENT if same_process is False else UNPROVEN
    return UNPROVEN


def test_the_whole_table_of_trader_proof():
    cases = list(itertools.product(
        (OPEN, CLOSE, PROTECTIVE, 'SOMETHING_ELSE'), (False, True, None),
        (None,) + CLAIM_STATUSES + ('rejected', ''), (None, 0, 1, 2), (False, True, None)))
    assert len(cases) == 4 * 3 * 10 * 4 * 3
    answers = set()
    for case in cases:
        assert trader_proof(*case) == _expected(*case), case
        answers.add(trader_proof(*case))
    assert answers == {NEVER_SENT, RESUME, UNPROVEN}


def test_AS_BUILT_an_open_of_the_running_process_is_not_retired_on_a_retryable_claim():
    """Pinned as built, for the owner (see the module docstring): the same claim retires the
    opening an earlier process left, and resumes a close in either process."""
    assert trader_proof(OPEN, True, 'RETRYABLE', 0, False) == UNPROVEN
    assert trader_proof(OPEN, False, 'RETRYABLE', 0, False) == NEVER_SENT
    assert trader_proof(OPEN, True, 'REJECTED', 0, False) == NEVER_SENT
    assert trader_proof(CLOSE, True, 'RETRYABLE', 0, False) == RESUME
    assert trader_proof(CLOSE, False, 'RETRYABLE', 0, False) == RESUME


# ---------------------------------------------------------------------------
# 2. The statement beside an order, in the process that sent it
# ---------------------------------------------------------------------------

def test_the_traders_statement_beside_an_order_for_the_intent_retires_nothing(owner, monkeypatch, clock):  # noqa: F811
    """The trader's journal says the claim ended REJECTED with nothing reserved - and its
    view of the broker lists an order that carries the intent's id (completed-order history
    keeps the reference and can lose the numeric id). The statement is contradicted; the
    order wins, the key stays reserved, and no second BUY follows."""
    ctx = owner
    intent = _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    _the_trader_accepts_opens_again(ctx)
    broker_intent = intent['payload'].get('broker_intent_id') or intent['intent_id']
    snapshot = ctx.rpc.execution_snapshot

    def with_an_order_for_it(**kwargs):
        answer = dict(snapshot(**kwargs))
        if kwargs.get('intent_id'):
            assert answer['never_sent'] is True, 'the scenario did not come about'
        answer['orders'] = list(answer['orders']) + [dict(
            orderId=0, permId=77001, clientId=7, orderRef=ctx.owner, conId=ctx.contract.conId,
            status='Submitted', action='BUY', totalQuantity=4.0, filled=0.0, avgFillPrice=0.0,
            clientIntentId=broker_intent, fillQuantityKnown=False)]
        return answer

    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', with_an_order_for_it)
    for _ in range(4):
        ctx.manager.manage_positions()
    after = ctx.manager.intents.get(intent['intent_id'])
    assert after['status'] == 'UNKNOWN' and 'never_submitted' not in after['payload']

    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
    assert _buys(ctx) == [], 'a BUY followed an opening the trader lists an order for'


# ---------------------------------------------------------------------------
# 3. Stopped before approval, its proposal claimed elsewhere
# ---------------------------------------------------------------------------

def _an_opening_stopped_before_approval_whose_proposal_a_rival_approved(ctx, monkeypatch):
    """The executor creates the proposal; before it asks again whether the opening is still
    wanted, somebody else approves that proposal for real (``MMR.approve``). Then the
    deployment authority is withdrawn. Returns (the opening, the rival's result)."""
    propose, rival = ctx.sdk.propose, []

    def propose_and_a_rival_approves_it(**kwargs):
        answer = propose(**kwargs)
        rival.append(ctx.sdk.approve(answer[0]))
        return answer

    answers = iter([True, False])
    with monkeypatch.context() as patch:
        patch.setattr(ctx.sdk, 'propose', propose_and_a_rival_approves_it)
        patch.setattr(ctx.manager, 'authority_check', lambda strategy, generation: next(answers, False))
        ctx.manager._process_signal(ctx.work(quantity=4, deployment_generation='generation-1'))
    ctx.manager.authority_check = lambda strategy, generation: True
    opening, = _native_submit_read_intents(ctx)
    return opening, rival[0]


def test_the_order_of_a_proposal_claimed_elsewhere_is_adopted_and_its_fill_is_the_strategys(
        owner, clock):  # noqa: F811
    ctx = owner
    with pytest.MonkeyPatch.context() as monkeypatch:
        opening, rival = _an_opening_stopped_before_approval_whose_proposal_a_rival_approved(ctx, monkeypatch)
    assert rival.is_success() and _buys(ctx) == [4.0], 'the rival\'s approval did not place the order'
    number = opening['payload']['proposal_id']
    assert ctx.manager.intents.get(opening['intent_id'])['status'] != 'REJECTED', (
        'filed REJECTED while its order is at the broker: the fill will never be attributed')
    assert f'proposal #{number} is ' in opening['payload']['error']

    order, = ctx.server.placed
    ctx.fill(order)
    for _ in range(2):
        ctx.manager.manage_positions()
    after = ctx.manager.intents.get(opening['intent_id'])
    assert after['status'] == 'FILLED' and after['payload']['order_ids'] == [order.order.orderId]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4

    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, deployment_generation='generation-1',
                                         bar_ts=TS + pd.Timedelta(minutes=5)))
    assert _buys(ctx) == [4.0], 'a second opening order followed the one that was adopted'


def test_an_approval_elsewhere_that_the_trader_refuses_ends_the_claim_and_the_opening_is_retired(
        owner, clock):  # noqa: F811
    ctx = owner
    with pytest.MonkeyPatch.context() as monkeypatch:
        _the_trader_refuses_every_open(ctx, monkeypatch)
        opening, rival = _an_opening_stopped_before_approval_whose_proposal_a_rival_approved(ctx, monkeypatch)
    _the_trader_accepts_opens_again(ctx)
    assert not rival.is_success() and ctx.server.placed == []
    filed = ctx.manager.intents.get(opening['intent_id'])
    assert filed['status'] in ('UNKNOWN', 'RESOLVED'), filed['status']

    for _ in range(2):
        ctx.manager.manage_positions()
    after = ctx.manager.intents.get(opening['intent_id'])
    assert after['status'] == 'RESOLVED' and after['payload']['never_submitted'] is True
    assert 'REJECTED with no reserved order' in after['payload']['never_submitted_proof']

    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, deployment_generation='generation-1',
                                         bar_ts=TS + pd.Timedelta(minutes=5)))
    assert _buys(ctx) == [4.0], 'the next BUY was skipped behind an opening the trader proved unsent'
