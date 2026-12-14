"""An order that is at the broker and a proposal row that does not show it.

Three parts of BUG-36. Two were repaired (A, the log line; C, the texts):
each reports and neither places, changes or cancels an order. One (B) was
repaired and taken back, because it did.

A. THE LOST FINAL TRANSITION. ``MMR.approve`` ends with a compare-and-swap,
   APPROVED -> EXECUTED (or, when the opening half of a position-crossing
   order was refused, APPROVED -> FAILED carrying the reduction's order ids).
   If another writer retired the claim while the order was in flight - a
   ``reject`` that found no broker evidence yet is one way - the swap finds
   nothing to move. Its result used to be ignored and nothing was said. Now
   the row is read once and the loss is logged at ERROR. Nothing more is
   written: a terminal row is immutable.

   THE REPLY IS WHAT IT WAS, and what it should be is a decision for the
   owner. The first version of this repair also turned the success into
   ``UNKNOWN`` with the order ids, which is how the execution contract words a
   result that could not be recorded. Seen from the AutoExecutor that moved a
   close from the return that records the bar and arms the cooldown to the one
   that adopts an order by its receipt and records neither - and a BUY signal
   seconds after such a close, or on its bar, opened again where it is refused
   today (``tests/test_approve_exit_orders.py``, last section). A repair may
   report; it may not permit. So approve hands over the order ids as it always
   did, and the tests here that state the UNKNOWN reply are ``xfail(strict)``
   with 'decision needed'. The passing tests assert the log line, the order
   ids and the untouched row - nothing that depends on how that is decided.

   What this does NOT repair either is the reject itself (decision N5): the
   row still reads "never traded" beside the order.
   ``tests/test_approve_state_machine.py`` keeps that pinned.

B. ``reject --all`` lists the PENDING rows and then calls ``MMR.reject`` for
   each id - which re-reads the row and, finding it APPROVED (an approver
   claimed it since the listing), does its other job: retire a claim that has
   no broker evidence. A repair made the command perform only the PENDING ->
   REJECTED swap. It was TAKEN BACK. Described as touching rows and text, it
   decided orders: with the approval requirement on (the deployed setting)
   the server authorises an opening only by a row that reads APPROVED, so a
   reject that reaches a just-claimed OPENING before the trader does stops it
   today - and with the claim left alone the opening was placed. That takes a
   stop away from an operator's command; a repair may refuse or report, not
   permit. (It also sent an executor close that is stranded today. Both are
   measured in ``tests/test_approve_exit_orders.py``.) The command is what it
   was; the statement that a claimed row is left alone is ``xfail(strict)``
   here with the decision it waits for (N5), and what holds either way - a
   row that is terminal or gone is left as it is, the pending ones are
   rejected with the reason - is asserted.

C. The trader's stale-APPROVED warning and two docstrings recommended
   ``approve --resume``, a flag the CLI does not have. They name commands that
   exist and promise no path that does not.
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import logging
import re
from types import SimpleNamespace

import pandas as pd
import pytest

from approve_pipeline_fakes import AMD, BHP, ES_FUTURE, NVDA, SHOP, RecordingRpc, backdate, make_sdk, sent
from test_auto_executor import TS, _freeze_clock, native_submit_owner  # noqa: F401  (fixtures)
from test_sdk_submission_receipt_persistence import _receipt_proposal, receipt_owner  # noqa: F401  (fixture)
from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.objects import Action

TTL_HOURS = 24
STALE = dt.timedelta(days=100)


def _errors(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.name == 'trader.sdk' and record.levelno >= logging.ERROR]


# --------------------------------------------------------------------------
# A. the lost final transition
# --------------------------------------------------------------------------

# What approve ANSWERS when its final transition is lost is undecided; the
# tests that state the UNKNOWN reply carry this marker.
_THE_REPLY_IS_A_DECISION = pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (U05 review; decide with N5 and with U29, which owns AutoExecutor._submit_intent) - '
    'BUG-36 A, the reply. approve answers plain success for an order its proposal row does not show. Answered '
    'UNKNOWN with the order ids instead, an AutoExecutor close leaves through the return that adopts an order '
    'by its receipt, which records neither the bar nor the cooldown, and the next BUY signal opens again '
    'inside the cooldown, or on the bar, of that close (tests/test_approve_exit_orders.py). Either that '
    're-open is accepted, or the bar and the cooldown are recorded whenever a receipt is adopted - which '
    'tests/test_executor_submission_filing.py::test_an_order_seen_at_the_broker_outranks_whatever_the_reply_'
    'said forbids today'))


def _retire_the_claim(store, proposal_id, how) -> None:
    """What another writer does to the row while the order is in flight."""
    if how == 'failed':                     # MMR.reject of a claim with no broker evidence (yet)
        assert store.try_transition(proposal_id, 'APPROVED', 'FAILED', rejection_reason='another writer')
    elif how == 'rejected':                 # the transition table allows it
        store.update_status(proposal_id, 'REJECTED', rejection_reason='another writer')
    elif how == 'executed':                 # another approver's resume recorded ITS receipt first
        assert store.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=[9001])
    else:                                   # the row is gone (a non-terminal row deletes freely)
        assert store.delete(proposal_id)


def _lose_the_final_transition(store, proposal_id, how, final_status='EXECUTED', and_then=None) -> None:
    real = store.try_transition
    done = []

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('APPROVED', final_status) and not done:
            done.append(True)
            _retire_the_claim(store, id, how)
            if and_then is not None:
                and_then()
        return real(id, from_status, to_status, **kwargs)

    store.try_transition = another_writer_wins


_AFTERWARDS = {'failed': 'FAILED', 'rejected': 'REJECTED', 'executed': 'EXECUTED', 'deleted': 'missing'}
_EVERY_LOSS = [(how, resume) for how in sorted(_AFTERWARDS) for resume in (False, True)]
_EVERY_LOSS_IDS = [f"{how}-{'resume' if resume else 'first-approval'}" for how, resume in _EVERY_LOSS]


def _a_lost_final_transition(tmp_duckdb_path, caplog, how, resume):
    """One approval - a first one, or the resume of a claim whose request
    never arrived - whose final compare-and-swap is lost to another writer."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    proposal_id, _, _ = sdk.propose('ES', 'SELL', quantity=3.0, **ES_FUTURE.hints)
    store = sdk._proposal_store()
    if resume:
        rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
        assert not sdk.approve(proposal_id).is_success()
        rpc.faults.clear()
    _lose_the_final_transition(store, proposal_id, how)

    with caplog.at_level(logging.ERROR):
        reply = sdk.approve(proposal_id, resume=resume)

    (order,) = rpc.trader.orders_for(proposal_id)
    return SimpleNamespace(reply=reply, ids=[order['order_id']], proposal_id=proposal_id, store=store, rpc=rpc)


@pytest.mark.parametrize('how, resume', _EVERY_LOSS, ids=_EVERY_LOSS_IDS)
def test_a_lost_final_transition_is_logged_and_the_order_ids_are_handed_over(tmp_duckdb_path, caplog, how, resume):
    """Whatever the other writer made of the row, on a first approval and on
    a resume alike: one ERROR line says the ledger does not show the order
    and what the row reads; the caller is handed the order ids and is never
    told "never sent"; and approve writes nothing more to the row."""
    lost = _a_lost_final_transition(tmp_duckdb_path, caplog, how, resume)
    proposal_id, ids, status = lost.proposal_id, lost.ids, _AFTERWARDS[how]

    (line,) = _errors(caplog)
    assert f'proposal #{proposal_id}' in line and str(ids) in line and f'is {status}, not APPROVED' in line
    assert 'could not be marked EXECUTED' in line and '`mmr orders`' in line and '`mmr reconcile`' in line
    assert lost.reply.obj == ids and lost.reply.not_submitted is False
    # The row is exactly what the other writer left: no second transition, no
    # order ids written beside its status, no metadata added.
    row = lost.store.get(proposal_id)
    if how == 'deleted':
        assert row is None
    else:
        assert (row.status, row.order_ids) == (status, [9001] if how == 'executed' else [])
        assert row.rejection_reason == ('' if how == 'executed' else 'another writer')
        assert 'submission_outcome' not in row.metadata
    assert len(sent(lost.rpc)) == (2 if resume else 1) and len(lost.rpc.trader.orders) == 1


@_THE_REPLY_IS_A_DECISION
@pytest.mark.parametrize('how, resume', _EVERY_LOSS, ids=_EVERY_LOSS_IDS)
def test_a_lost_final_transition_is_answered_unknown_with_the_order_ids(tmp_duckdb_path, caplog, how, resume):
    """The reply the first version of the repair gave, kept as the statement
    of what is being decided: not a success, not "never sent"; UNKNOWN, naming
    the order ids and what the row reads."""
    lost = _a_lost_final_transition(tmp_duckdb_path, caplog, how, resume)

    assert not lost.reply.is_success() and lost.reply.not_submitted is False
    assert lost.reply.obj == lost.ids
    assert str(lost.reply.error) == (
        f'UNKNOWN: proposal #{lost.proposal_id}: order(s) {lost.ids} were submitted; the proposal is '
        f'{_AFTERWARDS[how]}, not APPROVED, and could not be marked EXECUTED - reconcile broker orders before '
        f'retrying')


_SPLIT = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [71]},
          'opening': {'status': 'SUBMITTED', 'quantity': 5.0, 'order_ids': [72]}}
_REPLACED = ['cancelled working STP SELL 7 NVDA stop 90 (order 12) — reducing orders may not exceed the position']


def _a_split_placement_whose_final_transition_is_lost(tmp_duckdb_path, caplog):
    """A position-crossing order placed as two halves, whose reduction
    cancelled a working stop; the claim is retired before approve records it."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)

    def split(**kwargs):
        placed = SuccessFail.success(obj=[SimpleNamespace(orderId=71), SimpleNamespace(orderId=72)])
        placed.execution_outcome = dict(_SPLIT)
        placed.warnings = list(_REPLACED)
        return placed

    rpc.place = split
    _lose_the_final_transition(sdk._proposal_store(), proposal_id, 'failed')

    with caplog.at_level(logging.ERROR):
        return sdk.approve(proposal_id)


def test_a_lost_final_transition_keeps_the_split_outcome_and_what_the_placement_replaced(tmp_duckdb_path, caplog):
    """Whatever became of the row, the reply still carries both order ids,
    the outcome of each half, and the exits the server says were replaced.
    (None of it is a fill.)"""
    reply = _a_split_placement_whose_final_transition_is_lost(tmp_duckdb_path, caplog)

    assert reply.obj == [71, 72] and reply.execution_outcome == _SPLIT
    assert reply.warnings == _REPLACED and reply.not_submitted is False
    (line,) = _errors(caplog)
    assert '[71, 72]' in line and 'is FAILED, not APPROVED' in line


@_THE_REPLY_IS_A_DECISION
def test_the_unknown_reply_keeps_the_split_outcome_and_what_the_placement_replaced(tmp_duckdb_path, caplog):
    reply = _a_split_placement_whose_final_transition_is_lost(tmp_duckdb_path, caplog)

    assert not reply.is_success() and 'UNKNOWN: ' in str(reply.error) and '[71, 72]' in str(reply.error)
    assert reply.obj == [71, 72] and reply.execution_outcome == _SPLIT
    assert reply.warnings == _REPLACED


def _what_approve_answers(reply) -> tuple:
    return (reply.is_success(), reply.not_submitted, None if reply.error is None else str(reply.error),
            reply.obj, getattr(reply, 'execution_outcome', None), list(reply.warnings or []))


@pytest.mark.parametrize('branch', ['placed', 'opening half refused, reduction placed'])
def test_a_row_that_cannot_be_read_for_the_log_line_does_not_change_the_answer(tmp_path, caplog, branch):
    """The log line reads the row once. That read is part of a REPORT: if the
    store cannot be read at that moment, approve answers exactly what it
    answers when it can - the same success flag, ids, text and flag - and the
    line says the row was unreadable. (Unguarded, the read raised into
    approve's own handler and the answer became an UNKNOWN failure.)

    Stated as a comparison with the same approval whose read works, so that it
    holds whatever that answer is decided to be."""
    final = 'EXECUTED' if branch == 'placed' else 'FAILED'

    def approval(read_fails: bool):
        rpc = RecordingRpc()
        sdk = make_sdk(str(tmp_path / f'read_fails_{read_fails}.duckdb'), rpc)
        proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
        store = sdk._proposal_store()
        real_get = store.get

        def the_store_cannot_be_read():
            def unreadable(_proposal_id):
                raise OSError('IO Error: could not read the proposal store')
            store.get = unreadable

        if branch != 'placed':
            def partial(**kwargs):
                refused = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, opening remainder refused')
                refused.obj = dict(_PARTIAL)
                refused.warnings = list(_REPLACED)
                return refused
            rpc.place = partial
        _lose_the_final_transition(store, proposal_id, 'failed', final_status=final,
                                   and_then=the_store_cannot_be_read if read_fails else None)
        caplog.clear()
        with caplog.at_level(logging.ERROR):
            reply = sdk.approve(proposal_id)
        store.get = real_get
        (line,) = _errors(caplog)
        row = store.get(proposal_id)
        assert (row.status, row.order_ids, row.rejection_reason) == ('FAILED', [], 'another writer')
        return reply, line

    readable, said = approval(read_fails=False)
    unreadable, said_unreadable = approval(read_fails=True)

    assert _what_approve_answers(unreadable) == _what_approve_answers(readable)
    assert 'is FAILED, not APPROVED' in said
    assert 'is unreadable (OSError: IO Error: could not read the proposal store), not APPROVED' in said_unreadable
    assert ('could not be marked EXECUTED' if branch == 'placed' else 'could not be marked FAILED') in said_unreadable


_PARTIAL = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [91]},
            'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}


@pytest.mark.parametrize('resume', [False, True], ids=['first-approval', 'resume'])
@pytest.mark.parametrize('lost', [True, False], ids=['transition-lost', 'transition-recorded'])
def test_a_partial_placement_whose_row_could_not_be_recorded_is_logged(tmp_duckdb_path, caplog, lost, resume):
    """The opening half was refused and the reduction placed: approve files
    the row FAILED with the reduction's order ids. When that swap is lost the
    reply is the PARTIAL one it always was (no success; the reduction's ids in
    it), the loss is logged at ERROR, and the row stays as the other writer
    left it. When it is not lost there is no such line - the control."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    store = sdk._proposal_store()
    if resume:
        rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
        assert not sdk.approve(proposal_id).is_success()
        rpc.faults.clear()

    def partial(**kwargs):
        refused = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, opening remainder refused')
        refused.obj = dict(_PARTIAL)
        refused.warnings = list(_REPLACED)
        return refused

    rpc.place = partial
    if lost:
        _lose_the_final_transition(store, proposal_id, 'failed', final_status='FAILED')

    with caplog.at_level(logging.ERROR):
        reply = sdk.approve(proposal_id, resume=resume)

    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error).startswith('PARTIAL: ') and reply.obj == _PARTIAL and reply.warnings == _REPLACED
    row = store.get(proposal_id)
    assert row.status == 'FAILED'
    if lost:
        (line,) = _errors(caplog)
        assert f'proposal #{proposal_id}' in line and '[91]' in line and 'is FAILED, not APPROVED' in line
        assert 'could not be marked FAILED with the reduction recorded' in line
        assert (row.order_ids, row.rejection_reason) == ([], 'another writer')
    else:
        assert _errors(caplog) == []
        assert row.order_ids == [91] and row.metadata['submission_outcome'] == _PARTIAL


@pytest.mark.parametrize('ids', [None, 91, 'ninety-one', [91]],
                         ids=['None', 'a number', 'a word', 'a list (the control)'])
def test_a_reduction_whose_id_list_is_not_a_list_does_not_change_the_partial_answer(tmp_duckdb_path, caplog, ids):
    """The ERROR line for a lost final transition is a REPORT (BUG-344). It
    built its list of order ids as an argument of the log call, outside its
    own guard: a reduction whose ``order_ids`` was ``None`` raised there, into
    approve's handler, and the trader's PARTIAL answer became "UNKNOWN: could
    not record the submission result". Whatever the field holds, the reply is
    the trader's - its text, its receipt, what it replaced - and ONE line is
    logged. (Today's trader always sends a list: the last case.)"""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    store = sdk._proposal_store()
    receipt = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': ids},
               'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}

    def partial(**kwargs):
        refused = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, opening remainder refused')
        refused.obj = dict(receipt)
        refused.warnings = list(_REPLACED)
        return refused

    rpc.place = partial
    _lose_the_final_transition(store, proposal_id, 'failed', final_status='FAILED')

    with caplog.at_level(logging.ERROR):
        reply = sdk.approve(proposal_id)

    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error) == 'PARTIAL: flip split: reduction 2 submitted, opening remainder refused'
    assert reply.obj == receipt and reply.warnings == _REPLACED
    (line,) = _errors(caplog)
    assert f'proposal #{proposal_id}' in line and 'is FAILED, not APPROVED' in line
    assert 'could not be marked FAILED with the reduction recorded' in line
    assert f'order(s) {ids if isinstance(ids, list) else repr(ids)} were submitted' in line
    row = store.get(proposal_id)
    assert (row.status, row.order_ids, row.rejection_reason) == ('FAILED', [], 'another writer')


def test_a_recorded_approval_is_a_plain_success_and_logs_nothing(tmp_duckdb_path, caplog):
    """The control for all of the above: the swap finds the row APPROVED."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)

    with caplog.at_level(logging.ERROR):
        reply = sdk.approve(proposal_id)

    (order,) = rpc.trader.orders_for(proposal_id)
    assert reply.is_success() and reply.obj == [order['order_id']] and reply.error is None
    assert _errors(caplog) == []
    row = sdk._proposal_store().get(proposal_id)
    assert (row.status, row.order_ids) == ('EXECUTED', reply.obj)


def _a_reject_lands_during_an_approval(ctx, monkeypatch, caplog):
    """The interleaving that loses the transition in practice, against the
    real Trader and its journal: an operator's ``reject`` reads its evidence
    before the trader has journalled the intent, retires the claim, and the
    order is then placed. (That the reject may do this at all is decision N5.)
    Returns approve's reply, the id of the order that IS at the broker, and
    the proposal's number."""
    from trader.messaging.trader_service_api import TraderServiceApi
    ctx.server.require_proposal_approval = False          # the code default: the server reads no proposal
    proposal_id = _receipt_proposal(ctx)
    rpc = ctx.sdk._client.rpc()
    api = TraderServiceApi(ctx.server)
    real_place = rpc.place_expressive_order
    rpc.execution_snapshot = lambda **kwargs: asyncio.run(api.execution_snapshot(**kwargs))
    rpc.get_trades = lambda: {}
    rejected = []

    def reject_lands_first(**kwargs):
        rejected.append(ctx.sdk.reject(proposal_id, 'operator: looks stale'))
        return real_place(**kwargs)

    monkeypatch.setattr(rpc, 'place_expressive_order', reject_lands_first)
    with caplog.at_level(logging.ERROR):
        reply = ctx.sdk.approve(proposal_id)

    assert rejected == [True]
    (trade,) = ctx.server.placed
    return reply, [trade.order.orderId], proposal_id


def test_real_server_a_reject_that_lands_during_an_approval_is_logged_not_swallowed(
        receipt_owner, monkeypatch, caplog):  # noqa: F811
    """The order is at the broker and the row reads FAILED with no order ids.
    It used to pass in silence; now one ERROR line names the order, and the
    caller is still handed its id."""
    reply, ids, proposal_id = _a_reject_lands_during_an_approval(receipt_owner, monkeypatch, caplog)

    (line,) = _errors(caplog)
    assert f'proposal #{proposal_id}' in line and str(ids) in line
    assert 'is FAILED, not APPROVED' in line and 'could not be marked EXECUTED' in line
    assert reply.obj == ids and reply.not_submitted is False
    row = receipt_owner.proposals.get(proposal_id)
    assert (row.status, row.order_ids, row.rejection_reason) == ('FAILED', [], 'operator: looks stale')


@_THE_REPLY_IS_A_DECISION
def test_real_server_a_reject_that_lands_during_an_approval_is_answered_unknown(
        receipt_owner, monkeypatch, caplog):  # noqa: F811
    reply, ids, proposal_id = _a_reject_lands_during_an_approval(receipt_owner, monkeypatch, caplog)

    assert not reply.is_success() and reply.not_submitted is False and reply.obj == ids
    assert str(reply.error).startswith(f'UNKNOWN: proposal #{proposal_id}: order(s) {ids} were submitted; '
                                       f'the proposal is FAILED, not APPROVED')


# -- what the executor makes of it: one order, never a second ----------------

def _lose_it_at_the_real_seam(ctx, monkeypatch):
    place = ctx.rpc.place_expressive_order

    def placed_then_the_claim_is_retired(**kwargs):
        result = place(**kwargs)
        assert ctx.proposals.try_transition(kwargs['proposal_id'], 'APPROVED', 'FAILED',
                                            rejection_reason='operator: looks stale')
        return result

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', placed_then_the_claim_is_retired)
    return place


def _orders(ctx, action) -> list:
    return [trade for trade in ctx.server.placed if trade.order.action == action]


def test_an_executor_close_whose_final_transition_is_lost_is_sold_once_and_the_loss_is_logged(
        native_submit_owner, monkeypatch, caplog):  # noqa: F811
    """An exit is never held up by this report. The executor's close is
    placed and its order is filed under the close's intent in the same call;
    the loss is one ERROR line in the executor's log. One SELL, never a
    second, and the holding ends flat. (What the executor answers the NEXT
    signal after such a close is tests/test_approve_exit_orders.py, last
    section.)"""
    ctx = native_submit_owner
    ctx.manager._process_signal(ctx.work())
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4

    place = _lose_it_at_the_real_seam(ctx, monkeypatch)
    with caplog.at_level(logging.ERROR):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)

    sell, = _orders(ctx, 'SELL')
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    assert closing['payload']['order_ids'] == [sell.order.orderId], 'the order is not filed under its intent'
    assert closing['status'] not in ('REJECTED', 'UNKNOWN')
    assert len(_errors(caplog)) == 1 and f'[{sell.order.orderId}]' in _errors(caplog)[0]
    for _pass in range(4):
        ctx.manager.manage_positions()
    assert len(_orders(ctx, 'SELL')) == 1
    ctx.fill(sell)
    for _pass in range(4):
        ctx.manager.manage_positions()

    assert len(_orders(ctx, 'SELL')) == 1 and float(sell.order.totalQuantity) == 4.0
    assert ctx.server.inventory == 100
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None


def test_an_executor_opening_whose_final_transition_is_lost_is_bought_once(
        native_submit_owner, monkeypatch):  # noqa: F811
    ctx = native_submit_owner
    place = _lose_it_at_the_real_seam(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work())
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)

    buy, = _orders(ctx, 'BUY')
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
    assert opening['payload']['order_ids'] == [buy.order.orderId]
    for _pass in range(3):
        ctx.manager.manage_positions()
    # A later BUY signal must not open a second lot beside the working one.
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))
    assert len(_orders(ctx, 'BUY')) == 1
    ctx.fill(buy)
    for _pass in range(3):
        ctx.manager.manage_positions()

    assert len(_orders(ctx, 'BUY')) == 1 and ctx.server.inventory == 104
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4


# --------------------------------------------------------------------------
# B. reject --all
# --------------------------------------------------------------------------

def _reject_all(sdk, reason='cleanup'):
    """`mmr reject --all` as the command runs it: log records are switched off
    (``main()`` does that for every command without ``--debug``), so what is
    printed is the command's own output and nothing else."""
    logging.disable(logging.CRITICAL)
    try:
        cli._handle_reject(sdk, argparse.Namespace(all=True, reason=reason, proposal_id=None))
    finally:
        logging.disable(logging.NOTSET)


def _moved_since_the_listing(sdk, proposal_id, to) -> None:
    store = sdk._proposal_store()
    if to == 'APPROVED':
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    elif to == 'EXECUTED':
        assert sdk.approve(proposal_id).is_success()
    elif to == 'FAILED':
        store.update_status(proposal_id, 'FAILED', rejection_reason='elsewhere')
    elif to == 'REJECTED':
        assert store.try_transition(proposal_id, 'PENDING', 'REJECTED', rejection_reason='elsewhere')
    elif to == 'EXPIRED':
        assert store.try_transition(proposal_id, 'PENDING', 'EXPIRED', rejection_reason='elsewhere')
    else:
        assert store.delete(proposal_id)


_A_CLAIMED_ROW_IS_A_DECISION = pytest.mark.xfail(strict=True, reason=(
    'decision needed: N5 (BUG-36, the undecided part) - `mmr reject --all` calls MMR.reject for every id it '
    'listed, and a row an approver has claimed since is retired to FAILED when the trader shows no evidence '
    'yet: the command prints "Proposal #N rejected" and has asked the trader. Leaving the claimed row alone '
    '(BUG-36 B) was taken back on 2026-12-11: with the approval requirement on, the retired claim is what '
    'stops an OPENING the reject reaches before the trader does, and the pending-only command sent it '
    '(tests/test_approve_exit_orders.py, the two `reject --all` sections)'))


@pytest.mark.parametrize('to', [pytest.param('APPROVED', marks=_A_CLAIMED_ROW_IS_A_DECISION),
                                'EXECUTED', 'FAILED', 'REJECTED', 'EXPIRED', 'deleted'])
def test_reject_all_touches_only_rows_that_are_still_pending(tmp_duckdb_path, monkeypatch, capsys, to):
    """Exhaustive over what can have become of a row between the listing and
    its turn: `reject --all` leaves it exactly as it finds it and says it was
    not rejected; the rows that are still PENDING are rejected with the
    reason; and the trader is asked nothing.

    True for every row that has reached a terminal state or is gone. For a
    row that has been CLAIMED (APPROVED) it is the statement of BUG-36 B and
    does not hold: the claim is marked FAILED, the command prints "Proposal
    #1 rejected" and the trader is asked for evidence. That case is a
    decision (the marker above)."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    moved, _, _ = sdk.propose('AMD', 'BUY', quantity=9.0, **AMD.hints)
    other, _, _ = sdk.propose('SHOP', 'SELL', quantity=12.0, **SHOP.hints)
    store = sdk._proposal_store()
    real_query = store.query
    asked_the_trader_before = []

    def listed_and_then_it_moves(*args, **kwargs):
        rows = real_query(*args, **kwargs)
        _moved_since_the_listing(sdk, moved, to)
        asked_the_trader_before.append(len(rpc.calls))
        return rows

    store.query = listed_and_then_it_moves
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)

    _reject_all(sdk)

    store.query = real_query
    row = store.get(moved)
    if to == 'deleted':
        assert row is None
    else:
        assert row.status == to
        assert row.rejection_reason == ('elsewhere' if to in ('FAILED', 'REJECTED', 'EXPIRED') else '')
        assert (row.order_ids != []) == (to == 'EXECUTED')
    assert (store.get(other).status, store.get(other).rejection_reason) == ('REJECTED', 'cleanup')
    assert [len(rpc.calls)] == asked_the_trader_before, 'reject --all asked the trader something'
    said = {json.loads(line)['message']: json.loads(line)['success']
            for line in capsys.readouterr().out.strip().splitlines()}
    assert said == {f'Proposal #{moved} could not be rejected (no longer pending?)': False,
                    f'Proposal #{other} rejected': True}
    assert cli._exit_code == 1, 'a row that was not rejected is a failed command'


def test_reject_all_rejects_every_pending_row_with_the_reason(tmp_duckdb_path, capsys):
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    ids = [sdk.propose(instrument.symbol, 'BUY', quantity=3.0, **instrument.hints)[0]
           for instrument in (AMD, BHP, SHOP)]

    _reject_all(sdk, reason='end of day')

    store = sdk._proposal_store()
    assert [(store.get(i).status, store.get(i).rejection_reason) for i in ids] == [('REJECTED', 'end of day')] * 3
    out = capsys.readouterr().out
    assert all(f'Proposal #{i} rejected' in out for i in ids) and sent(rpc) == []


def test_reject_of_one_id_still_retires_a_stale_claim_that_has_no_broker_evidence(tmp_duckdb_path, capsys):
    """Unchanged, and deliberately so: `mmr reject N` on an APPROVED row is
    the command the stale-claim warning names. It looks for broker evidence
    and, finding none, marks the claim FAILED."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=9.0, **AMD.hints)
    store = sdk._proposal_store()
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    backdate(store, proposal_id, STALE)

    cli._handle_reject(sdk, argparse.Namespace(all=False, reason='', proposal_id=proposal_id))

    assert store.get(proposal_id).status == 'FAILED'
    assert f'Proposal #{proposal_id} (stale APPROVED, no broker evidence) marked FAILED' in capsys.readouterr().out
    assert [name for name, _args, _kwargs in rpc.calls if name == 'execution_snapshot'], 'the evidence was not read'


# --------------------------------------------------------------------------
# C. the remedy texts name commands that exist
# --------------------------------------------------------------------------

def _stale_claim_warning(receipt_owner, caplog) -> str:  # noqa: F811
    """The WARNING the trader's sweep really logs for a stale APPROVED row."""
    ctx = receipt_owner
    ctx.server.proposal_ttl = dt.timedelta(hours=TTL_HOURS)
    proposal_id = _receipt_proposal(ctx)
    assert ctx.proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
    backdate(ctx.proposals, proposal_id, STALE)
    with caplog.at_level(logging.WARNING):
        assert ctx.server.sweep_stale_proposals()['stale_approved'] == [proposal_id]
    (line,) = [record.getMessage() for record in caplog.records if 'stale APPROVED proposal' in record.getMessage()]
    assert str(proposal_id) in line
    return line


def _remedy_texts(warning: str) -> dict:
    from trader.data import proposal_expiry
    from trader.data.proposal_store import ProposalStore
    return {'the sweep warning': warning,
            'ProposalStore.stale_approved': ProposalStore.stale_approved.__doc__ or '',
            'proposal_expiry': proposal_expiry.__doc__ or ''}


def test_every_command_a_stale_claim_remedy_names_is_one_the_cli_parses(receipt_owner, caplog):  # noqa: F811
    """For the line the sweep logs and the two docstrings that describe the
    same situation: every `mmr ...` command they name is parsed by the CLI's
    own parser, and none of them mentions a resume."""
    parser = cli.build_parser()
    for where, text in _remedy_texts(_stale_claim_warning(receipt_owner, caplog)).items():
        commands = re.findall(r'`+mmr ([^`]+)`+', text)
        assert {command.split()[0] for command in commands} == {'orders', 'reconcile', 'reject'}, where
        for command in commands:
            argv = ['74' if token == '<id>' else token for token in command.split()]
            try:
                parser.parse_args(argv)
            except SystemExit:
                pytest.fail(f'{where} names `mmr {command}`, which the CLI does not parse')
        assert 'resume' not in text.lower(), where


def test_the_remedy_promises_no_path_that_does_not_exist(receipt_owner, caplog):  # noqa: F811
    """What an operator can actually do with a stale claim: with no order at
    the broker `mmr reject <id>` marks it FAILED (tested above); a claim whose
    order was sent stays APPROVED - reject refuses it and nothing completes
    it. All three texts say both and none says more."""
    for where, text in _remedy_texts(_stale_claim_warning(receipt_owner, caplog)).items():
        flat = ' '.join(text.split())
        assert 'marks the claim FAILED' in flat, where
        assert 'whose order was sent stays APPROVED' in flat.replace('sent, stays', 'sent stays'), where
