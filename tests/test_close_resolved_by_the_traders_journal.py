"""A CLOSE intent with no broker order: resumed, re-attempted or left, by the same proof.

The owner's decisions 18 and 19 (2026-12-13): "open and close are resolved (the close
retried) once the trader's journal shows the claim ended with no reserved order" - the
question it answers: "Give the CLOSE the same rule: a close interrupted between propose and
approve is never retried today" - and "both cases resolved by decision 18's journal rule on
the executor's next pass".

A close cancels the holding's stop before it is proposed. Until this was built, a close
that was submitted and left no broker order was sent again only when the trader called it
``retry_safe`` (its claim ended RETRYABLE with nothing reserved). Everything else waited for
an operator, with no SELL and no stop: a close whose reply was lost while the trader refused
it cleanly; a close whose process stopped between propose and approve; a close whose
recorded proposal could no longer be resumed.

The rules (``AutoExecutor._resolve_unsubmitted_close``), and where each is held here:

1. the claim ended RETRYABLE with no reserved order -> the recorded proposal is resumed, as
   before (tests/test_approve_exit_orders.py and tests/test_executor_proposal_bookkeeping_exits.py
   hold the resume itself). When the resume cannot be made - it was tried, and the proposal
   reads REJECTED, EXPIRED or FAILED, or is gone - the attempt is filed as in 2: section 4;
2. the claim ended REJECTED with no reserved order and no order is listed -> filed exactly
   as a refusal the trader gave in so many words, and the close is attempted again: sections
   1 and 2;
3. for a close an EARLIER process left, the proposal-store ladder: section 3;
4. anything else waits: the table of section 5, which states the action for every cell and
   two properties over all of them.

What an exit of anybody else does beside such a close, against the tree before:
tests/test_close_journal_resolution_exits.py.
"""
import copy
import itertools
import logging
import time

import pytest

from test_approve_exit_orders import cancelled, placed, record_the_wire
from test_close_journal_resolution_exits import (
    ProcessStops, a_close_to_resume, ask_for_the_close, claim_of, closes, passes_and_fills, restart_the_executor,
    the_closes_refusal_is_lost, the_process_stops_between_propose_and_approve,
    the_replies_to_the_strategys_closes_are_lost, the_trader_refuses_the_strategys_closes)
from test_executor_proposal_bookkeeping_exits import EXECUTOR, _native
from test_open_journal_resolution_exits import BOUGHT, STOP, _a_holding_of_four
from trader.data.event_store import EventType


def _sells(ctx) -> list:
    return [float(trade.order.totalQuantity) for trade in ctx.server.placed
            if (trade.order.action, trade.order.orderType) == ('SELL', 'MKT')]


def _decisions(ctx) -> list:
    return [tuple(row) for row in ctx.executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [ctx.owner], fetch='all')]


def _rejections(ctx) -> list:
    return [event for event in ctx.executor.event_store.query_by_strategy(ctx.owner, limit=100)
            if event.event_type == EventType.ORDER_REJECTED]


def _rows(ctx) -> list:
    return [[row.id, row.action, row.status, row.order_ids] for row in sorted(ctx.proposals.query(), key=lambda r: r.id)]


def _backoff(ctx):
    entry = ctx.executor._volatile('_retry_backoff', dict).get(('close', ctx.owner, int(ctx.contract.conId)))
    return None if entry is None else entry[0]


# ---------------------------------------------------------------------------
# 1. The lost reply of a clean refusal is filed as the refusal that was returned
# ---------------------------------------------------------------------------

def _filed(ctx, intent_id) -> dict:
    """What a refused close attempt leaves behind: the intent row, the decision row, the
    event and the backoff entry."""
    intent = ctx.executor.intents.get(intent_id)
    failed = [row for row in _decisions(ctx) if row[:2] == ('SELL', 'close_failed')]
    events = _rejections(ctx)
    return dict(status=intent['status'], order_ids=intent['payload'].get('order_ids'),
                exit_request_active=intent['payload'].get('exit_request_active'),
                error_is_the_decision_reason=intent['payload']['error'] == failed[-1][2],
                error_is_the_event_reason=[event.metadata.get('note') for event in events]
                == [intent['payload']['error']],
                rejected_events=[(event.action, float(event.quantity)) for event in events],
                backoff_failures=_backoff(ctx))


def test_a_close_whose_refusal_was_lost_is_filed_as_the_refusal_that_was_returned(tmp_path, monkeypatch, caplog):
    """Two stacks. In one the trader's refusal of the close is RETURNED; in the other the
    same refusal is given and the reply is LOST. One pass later the lost one has left the
    same intent row, decision row, event and backoff entry - the same statements file both."""
    left = {}
    for how in ('returned', 'lost'):
        with monkeypatch.context() as patch:
            ctx = _native(tmp_path, patch, how, '0')
            try:
                _a_holding_of_four(ctx)
                the_trader_refuses_the_strategys_closes(ctx, patch, times=99)     # the cause lasts
                if how == 'lost':
                    the_replies_to_the_strategys_closes_are_lost(ctx, patch)
                patch.setattr(ctx.executor, 'RETRY_BACKOFF_S', (3600.0,) * 6)     # no second attempt in this test
                ask_for_the_close(ctx, 'sell signal')
                first, = closes(ctx)
                if how == 'lost':
                    assert first['status'] == 'UNKNOWN' and _backoff(ctx) is None and _rejections(ctx) == []
                    caplog.clear()
                    with caplog.at_level(logging.ERROR):
                        ctx.executor.manage_positions()
                    said = [record.getMessage() for record in caplog.records if 'CLOSE FAILED' in record.getMessage()]
                    assert len(said) == 1 and '(refused, nothing sent)' in said[0], said
                    assert 'claim ended REJECTED with no reserved order' in said[0]
                left[how] = _filed(ctx, first['intent_id'])
                assert _sells(ctx) == [] and len(closes(ctx)) == 1
            finally:
                ctx.stop()
    assert left['returned'] == dict(
        status='REJECTED', order_ids=None, exit_request_active=True, error_is_the_decision_reason=True,
        error_is_the_event_reason=True, rejected_events=[('SELL', 4.0)], backoff_failures=1)
    assert left['lost'] == left['returned']


def test_the_close_is_attempted_again_under_a_new_intent_and_proposal_and_sold_once(tmp_path, monkeypatch):
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        first = the_closes_refusal_is_lost(ctx, monkeypatch, 'sell signal')
        number = ctx.executor.intents.get(first)['payload']['proposal_id']

        passes_and_fills(ctx)

        old, new = closes(ctx)
        assert (old['intent_id'], old['status']) == (first, 'REJECTED')
        assert new['status'] == 'FILLED' and new['payload']['proposal_id'] != number
        assert ctx.proposals.get(new['payload']['proposal_id']).status == 'EXECUTED'
        assert _sells(ctx) == [4.0], 'not the one SELL of the four the strategy holds'
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId) is None
        assert float(ctx.server.inventory) == 100.0
    finally:
        ctx.stop()


# ---------------------------------------------------------------------------
# 2. The stop is put back between two refused attempts; the backoff is armed
# ---------------------------------------------------------------------------

def test_the_stop_is_put_back_between_two_attempts_and_the_third_goes_out_when_the_wait_is_over(
        tmp_path, monkeypatch):
    """The trader refuses the close twice and both replies are lost. The first refusal is
    retried at once; after the second the executor waits - and while it waits the holding
    has its stop again. When the wait is over the stop is cancelled and the SELL goes out."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '8')
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        the_trader_refuses_the_strategys_closes(ctx, monkeypatch, times=2)
        replies = the_replies_to_the_strategys_closes_are_lost(ctx, monkeypatch, times=2)
        monkeypatch.setattr(ctx.executor, 'RETRY_BACKOFF_S', (0.0, 3600.0, 3600.0, 3600.0, 3600.0, 3600.0))
        ask_for_the_close(ctx, 'sell signal')
        assert wire == [BOUGHT, STOP, cancelled(2)]

        for _pass in range(4):
            ctx.executor.manage_positions()
        assert len(replies) == 2 and _backoff(ctx) == 2
        assert [intent['status'] for intent in closes(ctx)] == ['REJECTED', 'REJECTED']
        the_stop_again = placed(3, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR)
        assert wire == [BOUGHT, STOP, cancelled(2), the_stop_again], 'no stop while the close waits, or a storm'

        waits = ctx.executor._volatile('_retry_backoff', dict)
        for key, (failures, _due) in list(waits.items()):
            waits[key] = (failures, time.monotonic() - 1.0)
        passes_and_fills(ctx)
        assert wire == [BOUGHT, STOP, cancelled(2), the_stop_again, cancelled(3),
                        placed(4, 'SELL', 'MKT', 4, owner=EXECUTOR)]
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId) is None
    finally:
        ctx.stop()


# ---------------------------------------------------------------------------
# 3. A restart between propose and approve
# ---------------------------------------------------------------------------

def test_a_restart_between_propose_and_approve_rejects_the_proposal_and_sells_once(tmp_path, monkeypatch):
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        first = the_process_stops_between_propose_and_approve(ctx, monkeypatch, 'sell signal')
        number = ctx.executor.intents.get(first)['payload']['proposal_id']

        passes_and_fills(ctx)

        old, new = closes(ctx)
        assert (old['intent_id'], old['status']) == (first, 'REJECTED')
        assert f'proposal #{number} was still PENDING' in old['payload']['error']
        assert ctx.proposals.get(number).status == 'REJECTED'
        assert ctx.proposals.get(new['payload']['proposal_id']).status == 'EXECUTED'
        assert _sells(ctx) == [4.0]
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId) is None
    finally:
        ctx.stop()


def test_the_process_that_wrote_the_proposal_does_not_walk_the_ladder(tmp_path, monkeypatch):
    """The same PENDING proposal and SUBMITTING close, in the process that left them (its
    approve raised out of the executor and it lives on): a proposal of this process may
    still be moving, so nothing is rejected and nothing is filed."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)

        def stops(proposal_id, **kwargs):
            raise ProcessStops()

        with monkeypatch.context() as patch:
            patch.setattr(ctx.sdk, 'approve', stops)
            with pytest.raises(ProcessStops):
                ask_for_the_close(ctx, 'sell signal')
        closing, = closes(ctx)
        for _pass in range(4):
            ctx.executor.manage_positions()
        after, = closes(ctx)
        assert after['status'] == 'SUBMITTING' and after['intent_id'] == closing['intent_id']
        assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'PENDING'
        assert _sells(ctx) == []
    finally:
        ctx.stop()


def test_a_rival_that_approves_at_the_swap_is_not_followed_by_a_second_sell(tmp_path, monkeypatch):
    """After the restart the executor reads the proposal PENDING - and before its
    PENDING -> REJECTED swap somebody approves it for real. The swap is lost; the row is read
    again; the order that approval placed is the close's own and is adopted. One SELL."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        first = the_process_stops_between_propose_and_approve(ctx, monkeypatch, 'sell signal')
        number = ctx.executor.intents.get(first)['payload']['proposal_id']
        swap, rival = ctx.proposals.try_transition, []

        def a_rival_approves_first(id, from_status, to_status, **kwargs):
            if (id, from_status, to_status) == (number, 'PENDING', 'REJECTED') and not rival:
                rival.append(None)
                rival[0] = ctx.sdk.approve(number)
            return swap(id, from_status, to_status, **kwargs)

        monkeypatch.setattr(ctx.proposals, 'try_transition', a_rival_approves_first)
        ctx.executor.manage_positions()
        assert rival[0].is_success() and _sells(ctx) == [4.0], 'the rival did not place the close'
        passes_and_fills(ctx)

        only, = closes(ctx)
        sold, = [trade for trade in ctx.server.placed if trade.order.orderType == 'MKT' and trade.order.action == 'SELL']
        assert only['intent_id'] == first and only['status'] == 'FILLED'
        assert only['payload']['order_ids'] == [sold.order.orderId], 'the rival\'s order was not adopted'
        assert ctx.proposals.get(number).status == 'EXECUTED'
        assert _sells(ctx) == [4.0], 'a second SELL followed the one the rival\'s approval placed'
        assert float(ctx.server.inventory) == 100.0
    finally:
        ctx.stop()


# ---------------------------------------------------------------------------
# 4. A resume that cannot be made
# ---------------------------------------------------------------------------

def _no_longer_resumable(ctx, number, how) -> None:
    if how == 'gone':
        assert ctx.proposals.delete(number, force=True)
    else:
        ctx.proposals.db.execute('UPDATE trade_proposals SET status = ? WHERE id = ?', [how, number], fetch='none')
        assert ctx.proposals.get(number).status == how


@pytest.mark.parametrize('how', ['REJECTED', 'EXPIRED', 'FAILED', 'gone'])
def test_a_resume_that_cannot_be_made_is_filed_once_it_was_tried_and_the_close_sold_once(tmp_path, monkeypatch, how):
    """The close's claim ended RETRYABLE with nothing reserved, so its recorded proposal is
    to be resumed - and that proposal reads REJECTED, EXPIRED or FAILED, or is gone. The
    resume is TRIED, as before, and ``approve`` refuses it before any claim; it would on
    every pass. On the next pass the attempt is filed REJECTED - the trader still states
    that nothing was sent - and the attempt after it is a new intent and a new proposal.
    (A row that reads REJECTED was filed so on the first pass already, before this was
    built: approve's answer "is REJECTED, not PENDING" reads as a refusal.)"""
    ctx = _native(tmp_path, monkeypatch, 'stack', '8')
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        closing = a_close_to_resume(ctx, monkeypatch, 'sell signal')
        number = closing['payload']['proposal_id']
        _no_longer_resumable(ctx, number, how)
        approve, approved = ctx.sdk.approve, []

        def recorded(proposal_id, **kwargs):
            approved.append((proposal_id, kwargs))
            return approve(proposal_id, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(ctx.sdk, 'approve', recorded)
            patch.setattr(ctx.executor, 'RETRY_BACKOFF_S', (3600.0,) * 6)
            ctx.executor.manage_positions()
            assert approved == [(number, {'resume': True})], 'the resume was not tried, as it always was'
            after_the_try, = closes(ctx)
            assert after_the_try['status'] == ('REJECTED' if how == 'REJECTED' else 'UNKNOWN')
            ctx.executor.manage_positions()
            assert approved == [(number, {'resume': True})], 'the proposal that cannot be resumed was tried again'

            filed, = closes(ctx)
            assert filed['status'] == 'REJECTED' and _backoff(ctx) == 1
            if how != 'REJECTED':
                error = filed['payload']['error']
                assert f'proposal #{number}' in error and 'cannot be resumed' in error
                assert 'claim ended RETRYABLE with no reserved order' in error
            # ... and while the executor waits before the next attempt, the holding has its stop again.
            assert wire == [BOUGHT, STOP, cancelled(2),
                            placed(3, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR)]
        ctx.executor._volatile('_retry_backoff', dict).clear()
        passes_and_fills(ctx)

        old, new = closes(ctx)
        assert old['status'] == 'REJECTED' and new['status'] == 'FILLED'
        assert new['payload']['proposal_id'] != number
        assert _sells(ctx) == [4.0], 'not one SELL in all'
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId) is None
    finally:
        ctx.stop()


def test_a_resume_nobody_has_tried_is_never_kept_back_by_what_the_executor_reads_of_the_store(
        tmp_path, monkeypatch):
    """What this executor reads of the proposal store is not what approve reads when the two
    are handed different files, and a resume that would succeed must go out. So the proposal
    store is not even asked before a resume has been tried: the first pass resumes."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        closing = a_close_to_resume(ctx, monkeypatch, 'sell signal')
        number = closing['payload']['proposal_id']

        class NothingHere:
            db, try_transition = None, None

            def get(self, proposal_id):
                return None

        monkeypatch.setattr(ctx.executor, '_approval_proposal_store', lambda: NothingHere())
        passes_and_fills(ctx)
        only, = closes(ctx)
        assert only['intent_id'] == closing['intent_id'] and only['status'] == 'FILLED'
        assert only['payload']['proposal_id'] == number and _sells(ctx) == [4.0]
    finally:
        ctx.stop()


def test_a_resume_that_can_be_made_is_made_and_nothing_is_filed(tmp_path, monkeypatch):
    """The control, and the wrong repair it excludes (filing a RETRYABLE claim: the resume
    and a new attempt would be two SELLs): the same intent, the same proposal, one SELL."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        closing = a_close_to_resume(ctx, monkeypatch, 'sell signal')
        passes_and_fills(ctx)
        only, = closes(ctx)
        assert only['intent_id'] == closing['intent_id'] and only['status'] == 'FILLED'
        assert only['payload']['proposal_id'] == closing['payload']['proposal_id']
        assert [row for row in _rows(ctx) if row[1] == 'SELL'] == [
            [closing['payload']['proposal_id'], 'SELL', 'EXECUTED', only['payload']['order_ids']]]
        assert _sells(ctx) == [4.0] and _rejections(ctx) == []
    finally:
        ctx.stop()


# ---------------------------------------------------------------------------
# 5. The table: the action in every cell, and two properties over all of them
# ---------------------------------------------------------------------------

SENT_IT, RESTARTED = 'the process that sent it', 'a restarted process'
PROPOSALS = ('PENDING', 'REJECTED', 'EXPIRED', 'APPROVED', 'EXECUTED with order ids', 'FAILED', 'gone',
             "another intent's row")
# name -> (the trader states never_sent, the claim's status, its reserved orders)
CLAIMS = {
    'no claim': (False, None, None),
    'CLAIMED, nothing reserved yet': (False, 'CLAIMED', 0),
    'RETRYABLE, nothing reserved': (True, 'RETRYABLE', 0),
    'REJECTED, nothing reserved': (True, 'REJECTED', 0),
    'UNKNOWN, one order reserved': (False, 'UNKNOWN', 1),
    'SUBMITTED, one order reserved': (False, 'SUBMITTED', 1),
}
CELLS = list(itertools.product((SENT_IT, RESTARTED), PROPOSALS, CLAIMS, (False, True)))
WAIT, RESUME, REFILE, ADOPT = 'wait', 'resume', 're-file', 'adopt'


def _action(process, proposal, claim, listed) -> str:
    """The rules, written out independently of the executor."""
    stated, status, reserved = CLAIMS[claim]
    ended_with_nothing_sent = stated and reserved == 0 and not listed
    if status == 'RETRYABLE' and reserved == 0:
        # what the trader calls retry-safe is resumed, as it always was - unless that was
        # tried (in every cell of the table it was) and cannot be made
        if ended_with_nothing_sent and proposal in ('REJECTED', 'EXPIRED', 'FAILED', 'gone'):
            return REFILE
        return RESUME
    if process == RESTARTED:
        if proposal == 'EXECUTED with order ids':
            return ADOPT
        if proposal in ('PENDING', 'REJECTED', 'EXPIRED'):
            return WAIT if listed or status is not None and status != 'REJECTED' else REFILE
    if ended_with_nothing_sent and status == 'REJECTED':
        return REFILE
    return WAIT


@pytest.fixture(scope='module')
def judged(tmp_path_factory):
    """One real stack and one real UNKNOWN close; every cell hands the executor a copy of
    it, the proposal the cell names and the trader's snapshot the cell names."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        ctx = _native(tmp_path_factory.mktemp('table'), monkeypatch, 'stack', '0')
        try:
            _a_holding_of_four(ctx)
            closing = a_close_to_resume(ctx, monkeypatch, 'sell signal')
            numbers = {}
            for name in PROPOSALS:
                if name == 'gone':
                    numbers[name] = 987654
                    continue
                owner_id = 'auto-somebody-else' if name == "another intent's row" else closing['intent_id']
                numbers[name], _leverage, _snapshot = ctx.sdk.propose(
                    symbol=ctx.contract.symbol, action='SELL', quantity=4, source=f'strategy:{ctx.owner}',
                    metadata={'client_intent_id': owner_id, 'con_id': ctx.contract.conId, 'strategy': ctx.owner},
                    sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency)
            yield ctx, closing, numbers
        finally:
            ctx.stop()


def _judge(judged, monkeypatch, process, proposal, claim, listed, status='UNKNOWN', tried=True) -> list:
    """What the executor does in one cell: the verdict it returns and what it filed, adopted
    or rejected on the way. ``tried``: this process has already tried to resume the close
    and the attempt came back without an order (every cell of the table)."""
    ctx, closing, numbers = judged
    executor, number = ctx.executor, numbers[proposal]
    intent = copy.deepcopy(closing)
    intent['status'] = status
    intent['payload']['proposal_id'] = number
    if proposal != 'gone':
        row_status = {'EXECUTED with order ids': 'EXECUTED', "another intent's row": 'PENDING'}.get(proposal, proposal)
        ctx.proposals.db.execute('UPDATE trade_proposals SET status = ?, order_ids = ? WHERE id = ?',
                                 [row_status, '[77]' if proposal == 'EXECUTED with order ids' else '[]', number],
                                 fetch='none')
    stated, claim_status, reserved = CLAIMS[claim]
    snapshot = {
        'complete': True, 'retry_safe': claim_status == 'RETRYABLE' and reserved == 0, 'never_sent': stated,
        'intent_claim': None if claim_status is None else {'status': claim_status, 'reserved_orders': reserved},
        'orders': [dict(orderId=77, permId=77001, clientId=7, conId=ctx.contract.conId, status='Submitted',
                        action='SELL', totalQuantity=4.0, filled=0.0, clientIntentId=intent['intent_id'])]
        if listed else []}
    did = []
    monkeypatch.setattr(executor, '_execution_snapshot', lambda *args, **kwargs: snapshot)
    monkeypatch.setattr(executor, '_refile_unsent_close', lambda judged_intent, proof: did.append(REFILE))
    monkeypatch.setattr(executor, '_reconcile_intent', lambda judged_intent: None)
    monkeypatch.setattr(executor.intents, 'update', lambda judged_intent, **fields: did.append(
        ADOPT if fields.get('order_ids') == [77] else f'wrote {sorted(fields)}'))
    monkeypatch.setattr(executor, '_started_at', time.time() + (3600 if process == RESTARTED else -3600))
    marked = executor._volatile('_resume_marked', dict)
    marked.clear()
    if tried:
        marked[intent['intent_id']] = 'the submission before the resume that was tried'
    verdict = executor._resolve_unsubmitted_close(intent, snapshot)
    after = None if proposal == 'gone' else ctx.proposals.get(number).status
    return [verdict, did, after]


@pytest.mark.parametrize('process,proposal,claim,listed', CELLS)
def test_the_action_in_every_cell(judged, monkeypatch, process, proposal, claim, listed):
    verdict, did, row = _judge(judged, monkeypatch, process, proposal, claim, listed)
    action = _action(process, proposal, claim, listed)
    assert (verdict, did) == {WAIT: ('wait', []), RESUME: ('resume', []), REFILE: ('settled', [REFILE]),
                              ADOPT: ('settled', [ADOPT])}[action]
    # The one write the judgement makes in the proposal store: a PENDING proposal of the
    # intent's own, never approved, is rejected on the way to a re-filing - by a restarted
    # process, and only then. The process that sent the close writes nothing there.
    rejected_here = proposal == 'PENDING' and action == REFILE and process == RESTARTED
    expected = {'EXECUTED with order ids': 'EXECUTED', "another intent's row": 'PENDING', 'gone': None}.get(
        proposal, proposal)
    assert row == ('REJECTED' if rejected_here else expected)


def test_the_table_meets_every_action_and_its_two_properties():
    actions = {cell: _action(*cell) for cell in CELLS}
    assert len(CELLS) == 2 * 8 * 6 * 2 and set(actions.values()) == {WAIT, RESUME, REFILE, ADOPT}
    for (process, proposal, claim, listed), action in actions.items():
        stated, status, reserved = CLAIMS[claim]
        # SAFETY: beside an order for the intent - listed, or reserved by its claim - the
        # attempt is never filed as unsent (a new attempt would be a second SELL).
        if listed or reserved:
            assert action != REFILE, (process, proposal, claim, listed)
        # ... and the running process never acts on the proposal store alone.
        if process == SENT_IT and not stated:
            assert action == WAIT, (process, proposal, claim, listed)
        # LIVENESS: where the trader's claim ended with nothing reserved and no order is
        # listed, the close does not wait: it is resumed, or filed and attempted again (or, after
        # a restart, given the order ids its own proposal recorded: those outrank the trader).
        if stated and reserved == 0 and not listed:
            assert action in (RESUME, REFILE) or (action, process) == (ADOPT, RESTARTED), (
                process, proposal, claim, listed)
        # A RETRYABLE claim is never filed while its proposal can still be resumed.
        if status == 'RETRYABLE' and proposal in ('PENDING', 'APPROVED'):
            assert action == RESUME, (process, proposal, claim, listed)


@pytest.mark.parametrize('process,proposal,listed', itertools.product((SENT_IT, RESTARTED), PROPOSALS, (False, True)))
def test_before_a_resume_has_been_tried_a_retryable_claim_is_always_resumed(
        judged, monkeypatch, process, proposal, listed):
    verdict, did, row = _judge(judged, monkeypatch, process, proposal, 'RETRYABLE, nothing reserved', listed,
                               tried=False)
    assert (verdict, did) == ('resume', [])
    assert row == {'EXECUTED with order ids': 'EXECUTED', "another intent's row": 'PENDING', 'gone': None}.get(
        proposal, proposal)


@pytest.mark.parametrize('process', [SENT_IT, RESTARTED])
def test_what_is_not_judged_is_answered_by_retry_safe_alone(judged, monkeypatch, process):
    """An emergency attempt, a receipt with fills on record, a WORKING intent and - in the
    process that sent it - a SUBMITTING one: 'resume' when the trader says retry-safe,
    'wait' otherwise, whatever else the cell holds. Nothing is filed for them."""
    ctx, closing, numbers = judged

    def judge(status='UNKNOWN', claim='REJECTED, nothing reserved', **payload):
        saved = copy.deepcopy(closing)
        closing['payload'].update(payload)
        try:
            return _judge(judged, monkeypatch, process, 'REJECTED', claim, False, status=status)[:2]
        finally:
            closing['payload'] = saved['payload']

    assert judge(emergency=True) == ['wait', []]
    assert judge(cumulative_filled=2.0) == ['wait', []]
    assert judge(order_ids=[5]) == ['wait', []]
    assert judge(status='WORKING') == ['wait', []]
    assert judge(status='WORKING', claim='RETRYABLE, nothing reserved') == ['resume', []]
    assert judge(emergency=True, claim='RETRYABLE, nothing reserved') == ['resume', []]
    submitting = judge(status='SUBMITTING')
    assert submitting == (['wait', []] if process == SENT_IT else ['settled', [REFILE]])


def test_in_the_running_process_a_close_the_trader_has_no_claim_for_waits(tmp_path, monkeypatch):
    """Not covered by the decision, and left as it was: approve refused the close's FIRST
    attempt before the trader was asked (its proposal was gone), so the trader's journal
    holds no claim. No claim proves nothing; the close stays UNKNOWN."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '0')
    try:
        _a_holding_of_four(ctx)
        propose = ctx.sdk.propose

        def propose_and_the_row_is_gone(**kwargs):
            answer = propose(**kwargs)
            assert ctx.proposals.delete(answer[0], force=True)
            return answer

        with monkeypatch.context() as patch:
            patch.setattr(ctx.sdk, 'propose', propose_and_the_row_is_gone)
            ask_for_the_close(ctx, 'sell signal')
        closing, = closes(ctx)
        assert closing['status'] == 'UNKNOWN' and claim_of(ctx, closing) is None
        for _pass in range(4):
            ctx.executor.manage_positions()
        after, = closes(ctx)
        assert after['status'] == 'UNKNOWN' and _sells(ctx) == []

        # ... and after a restart too: the recorded proposal is gone, so the trader decides.
        restart_the_executor(ctx)
        for _pass in range(4):
            ctx.executor.manage_positions()
        after, = closes(ctx)
        assert after['status'] == 'UNKNOWN' and _sells(ctx) == []
    finally:
        ctx.stop()
