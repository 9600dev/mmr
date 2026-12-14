"""A repeated approval sends the request the first attempt sent (BUG-345).

``MMR.approve`` is repeated after a lost reply (``resume=True``; in the
running stack the caller that does it is the strategy executor). Four things
in the request it sends come from the proposal's free-form metadata - the
conId, the owner label, the order's identity and, for an amount-sized
proposal, the size - and ``ProposalStore.update_metadata`` merges any key
into a row that is not terminal. So a repeat was rebuilt from whatever those
keys read at that moment: a changed identity made it a NEW order beside the
first, a changed owner label or size made it "another payload", which the
trader refuses and approve then filed FAILED / never sent beside the order
the first attempt had placed.

The repair: the first attempt records the request it is about to send in a
column of its own (``trade_proposals.submission_request``), written once, by
approve only, which no metadata merge reaches; a repeat re-sends that record.
With no record the repeat is built as it always was - a repeated close is
never withheld for want of one - and the record is never a condition of
sending: a store that cannot write or read it is said at ERROR and the
request leaves as before.

The property of record is ``tests/invariants/test_approve_sends_what_was_
reviewed.py`` (section 5 and section 7: nothing merged into the metadata
changes a retry). This file holds the mechanism and its edges: the record
itself, the amount-sized example, the claim that has no record, the failures
of the record's own read and write, a first approval (which reads no record),
and the executor's repeated close against the real trader.

Driven through the real ``MMR.propose`` / ``approve`` and a real proposal
store; the RPC transport is ``tests/approve_pipeline_fakes.py``. The last
section runs the real ``AutoExecutor`` over the coordinated ``Trader``.
"""
from __future__ import annotations

import functools
import json
import logging

import duckdb
import pandas as pd
import pytest

from approve_pipeline_fakes import AMD, BHP, BHP_ADR, NVDA, Quote, RecordingRpc, executor_proposal, make_sdk, \
    quote_each_listing, sent
from test_approve_exit_orders import (  # noqa: F401  (the fixtures, and the executor helpers of that file)
    EXECUTOR, TS, _freeze_clock, _manage_and_fill_the_close, _open_and_fill, _state, native_submit_owner, placed,
    record_the_wire,
)
from trader.data.duckdb_store import DuckDBConnection
from trader.data.proposal_store import InvalidProposalTransition, ProposalStore
from trader.objects import Action
from trader.trading.proposal import ExecutionSpec, TradeProposal

_LOST_REPLY = 'the reply is lost after the trader placed'
_LOST_REQUEST = 'the request never arrives'
_NO_ANSWER = TimeoutError('no reply within the RPC timeout')


def _ambiguous_first_attempt(rpc, sdk, proposal_id, lost) -> dict:
    """The first approval gets no answer. Returns the request it sent."""
    if lost == _LOST_REPLY:
        rpc.lose_replies.append(_NO_ANSWER)
    else:
        rpc.faults['place_expressive_order'] = _NO_ANSWER
    first = sdk.approve(proposal_id)
    rpc.faults.clear()
    assert not first.is_success() and first.not_submitted is False
    assert sdk._proposal_store().get(proposal_id).status == 'APPROVED'
    return sent(rpc)[-1]


def _record_of(request: dict) -> dict:
    return {'con_id': request['contract'].conId, 'quantity': request['quantity'],
            'algo_name': request['algo_name'], 'client_intent_id': request['client_intent_id']}


def _sdk_errors(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.name == 'trader.sdk' and record.levelno >= logging.ERROR]


# --------------------------------------------------------------------------
# The record
# --------------------------------------------------------------------------

_A_REQUEST = {'con_id': 4391, 'quantity': 40.0, 'algo_name': 'orb_amd', 'client_intent_id': 'orb_amd:open:7c1'}


def _claimed(store) -> int:
    proposal_id = store.add(TradeProposal(symbol='AMD', action='BUY', quantity=40.0, execution=ExecutionSpec(),
                                          metadata={'con_id': 4391, 'strategy': 'orb_amd'}))
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return proposal_id


def test_the_record_is_written_once_and_no_metadata_merge_reaches_it(tmp_duckdb_path):
    """The first record stands. A second write changes nothing and says so;
    a merge of the very keys the record holds - and of a key named like the
    column - lands in the metadata and leaves the record as it was."""
    store = ProposalStore(tmp_duckdb_path)
    proposal_id = _claimed(store)
    assert store.submission_request(proposal_id) is None

    assert store.record_submission_request(proposal_id, dict(_A_REQUEST)) is True
    other = {'con_id': 9, 'quantity': 99.0, 'algo_name': 'someone_else', 'client_intent_id': 'another:id'}
    assert store.record_submission_request(proposal_id, other) is False
    store.update_metadata(proposal_id, {**other, 'strategy': 'someone_else', 'submission_quantity': 99.0,
                                        'submission_request': json.dumps(other)})

    assert store.submission_request(proposal_id) == _A_REQUEST
    row = store.get(proposal_id)
    assert row.metadata['client_intent_id'] == 'another:id' and row.metadata['submission_quantity'] == 99.0
    assert (row.status, row.quantity, row.symbol) == ('APPROVED', 40.0, 'AMD')


def test_the_attempt_that_made_the_claim_records_its_request_over_whatever_was_there(tmp_duckdb_path):
    """approve writes a record only after a claim. So the request of the
    attempt that has just made the claim is the first one, and replaces
    anything the column held before; a repeat never replaces."""
    store = ProposalStore(tmp_duckdb_path)
    proposal_id = _claimed(store)
    planted = {'con_id': 9, 'quantity': 99.0, 'algo_name': 'someone_else', 'client_intent_id': 'another:id'}
    store.db.execute('UPDATE trade_proposals SET submission_request = ? WHERE id = ?',
                     [json.dumps(planted), proposal_id], fetch='none')

    assert store.record_submission_request(proposal_id, dict(_A_REQUEST)) is False
    assert store.submission_request(proposal_id) == planted
    assert store.record_submission_request(proposal_id, dict(_A_REQUEST), first_attempt=True) is True
    assert store.submission_request(proposal_id) == _A_REQUEST


@pytest.mark.parametrize('status', ['PENDING', 'EXECUTED', 'FAILED', 'REJECTED', 'EXPIRED', 'missing'])
def test_only_a_claimed_proposal_takes_a_record(tmp_duckdb_path, status):
    """approve writes the record after its claim and before the request
    leaves: the row is APPROVED then. A row in any other state - one nobody
    claimed, a terminal one, one that is gone - takes none."""
    store = ProposalStore(tmp_duckdb_path)
    proposal_id = store.add(TradeProposal(symbol='AMD', action='BUY', quantity=40.0, execution=ExecutionSpec()))
    if status == 'missing':
        assert store.delete(proposal_id)
    elif status == 'EXECUTED':
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        assert store.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=[41])
    elif status != 'PENDING':
        store.update_status(proposal_id, status)

    assert store.record_submission_request(proposal_id, dict(_A_REQUEST)) is False
    assert store.submission_request(proposal_id) is None


def test_a_record_outlives_the_claim_and_a_terminal_row_keeps_it(tmp_duckdb_path):
    store = ProposalStore(tmp_duckdb_path)
    proposal_id = _claimed(store)
    assert store.record_submission_request(proposal_id, dict(_A_REQUEST))
    assert store.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=[41])

    assert store.submission_request(proposal_id) == _A_REQUEST
    with pytest.raises(InvalidProposalTransition):
        store.update_metadata(proposal_id, {'client_intent_id': 'another:id'})


@pytest.mark.parametrize('damaged', [
    'not json', '[4391, 40.0]', '{}', json.dumps({**_A_REQUEST, 'con_id': '4391'}),
    json.dumps({**_A_REQUEST, 'con_id': 0}), json.dumps({**_A_REQUEST, 'con_id': True}),
    json.dumps({**_A_REQUEST, 'quantity': None}), json.dumps({**_A_REQUEST, 'quantity': 0}),
    json.dumps({**_A_REQUEST, 'quantity': -40.0}), json.dumps({**_A_REQUEST, 'algo_name': ''}),
    json.dumps({**_A_REQUEST, 'client_intent_id': None}),
    json.dumps({key: value for key, value in _A_REQUEST.items() if key != 'client_intent_id'}),
])
def test_what_is_not_a_record_reads_as_none_and_is_said(tmp_duckdb_path, caplog, damaged):
    """The column is written by approve alone. Whatever else is found in it
    is not sent: it reads as "no record" - the repeat is then built as a first
    attempt is - and one ERROR says what was found."""
    store = ProposalStore(tmp_duckdb_path)
    proposal_id = _claimed(store)
    store.db.execute('UPDATE trade_proposals SET submission_request = ? WHERE id = ?',
                     [damaged, proposal_id], fetch='none')

    with caplog.at_level(logging.ERROR):
        assert store.submission_request(proposal_id) is None

    (line,) = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]
    assert f'proposal #{proposal_id}' in line and repr(damaged) in line


def test_a_store_written_before_the_column_existed_gains_it_and_reads_the_same(tmp_path):
    """The proposal table of a running stack was created without the column.
    Opening it adds the column in place: every row reads as it did, has no
    record, and can take one."""
    path = str(tmp_path / 'older.duckdb')
    older = ProposalStore._CREATE_TABLE.replace(",\n            submission_request VARCHAR", '')
    assert 'submission_request' not in older and older != ProposalStore._CREATE_TABLE
    with duckdb.connect(path) as conn:
        conn.execute(older)
        conn.execute(ProposalStore._CREATE_SEQUENCE)
        conn.execute(
            "INSERT INTO trade_proposals VALUES (nextval('trade_proposals_id_seq'), 'AMD', 'SELL', 7.0, NULL, "
            "'{}', 'why', 0.5, '', 'manual', ?, 'APPROVED', now(), now(), '[]', '', 'STK')",
            [json.dumps({'con_id': 4391, 'submission_quantity': 7.0, '_exchange': 'SMART'})])
        assert len(conn.execute('SELECT * FROM trade_proposals').fetchone()) == 17
    DuckDBConnection._instances.pop(path, None)

    store = ProposalStore(path)
    again = ProposalStore(path)                      # opening it a second time changes nothing

    row = store.get(1)
    assert (row.symbol, row.action, row.quantity, row.status, row.sec_type, row.exchange) == (
        'AMD', 'SELL', 7.0, 'APPROVED', 'STK', 'SMART')
    assert row.metadata == {'con_id': 4391, 'submission_quantity': 7.0}
    assert store.submission_request(1) is None
    assert store.record_submission_request(1, dict(_A_REQUEST)) and again.submission_request(1) == _A_REQUEST
    new_id = store.add(TradeProposal(symbol='NVDA', action='BUY', quantity=1.0, execution=ExecutionSpec()))
    assert store.get(new_id).symbol == 'NVDA' and store.submission_request(new_id) is None


# --------------------------------------------------------------------------
# approve writes it before the request leaves, and a repeat sends it
# --------------------------------------------------------------------------

@pytest.mark.parametrize('proposal', [
    dict(symbol='NVDA', action='SELL', quantity=7.0, **NVDA.hints),
    dict(symbol='BHP', action='BUY', amount=1_200.0, **BHP_ADR.hints),
    executor_proposal(BHP, 'SELL', quantity=40.0, reason='time exit'),
], ids=['an operator close', 'an amount-sized opening', "an executor's close"])
def test_the_request_is_on_record_before_it_leaves(tmp_duckdb_path, proposal):
    """At the instant the request is on the wire the row already holds it -
    the conId, the quantity, the owner label and the identity that are being
    sent - so a repeat after ANY outcome of that request can send it again."""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(**proposal)
    assert sdk._proposal_store().submission_request(proposal_id) is None, 'a PENDING row has no record'
    on_the_wire = []
    rpc.before_place = lambda request: on_the_wire.append(sdk._proposal_store().submission_request(proposal_id))

    assert sdk.approve(proposal_id).is_success()

    (request,) = sent(rpc)
    assert on_the_wire == [_record_of(request)]
    assert sdk._proposal_store().submission_request(proposal_id) == _record_of(request)


@pytest.mark.parametrize('lost', [_LOST_REPLY, _LOST_REQUEST])
def test_an_amount_sized_repeat_carries_the_quantity_the_first_attempt_sent(tmp_duckdb_path, lost):
    """1,200 of the ADR at 10.00 USD (0.92 to the account's currency) is 130
    shares. The first attempt gets no answer; the size key is merged into the
    claimed proposal; the price halves; the approval is repeated. It carries
    130 - not the 999 the key now holds, and not the 260 the amount buys now.

    Before: the repeat sent 999. Where the trader had placed the 130 that was
    "another payload" - refused, and filed FAILED / never sent beside the
    order; where the first request had never arrived, BUY 999 was placed for
    a proposal reviewed as 1,200."""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', amount=1_200.0, **BHP_ADR.hints)
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, lost)
    assert first_request['quantity'] == 130.0
    store = sdk._proposal_store()
    store.update_metadata(proposal_id, {'submission_quantity': 999.0})
    quote_each_listing(rpc, BHP_ADR, Quote(last=5.0, ask=5.01, bid=4.99))

    repeated = sdk.approve(proposal_id, resume=True)

    _, repeat = sent(rpc)
    assert repeat == first_request and repeat['quantity'] == 130.0
    assert len(rpc.trader.orders_for(proposal_id)) == 1 and repeated.not_submitted is False
    row = store.get(proposal_id)
    if lost == _LOST_REQUEST:
        assert repeated.is_success() and row.status == 'EXECUTED'
        assert row.metadata['submission_quantity'] == 130.0, 'the metadata record is what was sent again'
    else:
        assert 'UNKNOWN' in str(repeated.error) and row.status == 'APPROVED'


@pytest.mark.parametrize('lost', [_LOST_REPLY, _LOST_REQUEST])
def test_every_key_changed_at_once_changes_nothing_about_an_executors_repeated_close(tmp_duckdb_path, lost):
    """The proposal a strategy's executor writes for its close - its own
    intent id, its name as the owner, the conId pinned under both spellings.
    The first attempt gets no answer, and then every key the request is built
    from is changed at once. The repeat is the first request again: one SELL
    at most, under the executor's identity."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(**executor_proposal(BHP, 'SELL', quantity=40.0, reason='time exit'))
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, lost)
    assert (first_request['algo_name'], first_request['client_intent_id']) == ('orb_bhp', 'orb_bhp:close:7c1')
    sdk._proposal_store().update_metadata(proposal_id, {
        'client_intent_id': 'orb_bhp:close:other', 'strategy': 'someone_else', 'submission_quantity': 4_000.0,
        'con_id': BHP_ADR.con_id, 'conId': BHP_ADR.con_id})

    repeated = sdk.approve(proposal_id, resume=True)

    _, repeat = sent(rpc)
    assert repeat == first_request
    (order,) = rpc.trader.orders_for(proposal_id)
    assert (order['action'], order['quantity'], order['con_id'], order['owner'], order['intent_id']) == (
        'SELL', 40.0, BHP.con_id, 'orb_bhp', 'orb_bhp:close:7c1')
    assert repeated.not_submitted is False
    assert repeated.is_success() is (lost == _LOST_REQUEST)


# --------------------------------------------------------------------------
# No record: the repeat is built as it always was
# --------------------------------------------------------------------------

def _forget_the_record(store, proposal_id) -> None:
    """The claim as a build that kept no record left it: the metadata keys
    are there, the column is empty."""
    store.db.execute('UPDATE trade_proposals SET submission_request = NULL WHERE id = ?', [proposal_id],
                     fetch='none')


def test_a_claim_made_before_the_record_existed_is_repeated_from_its_metadata_as_before(tmp_duckdb_path):
    """An approval that was in flight when the record arrived (the first
    attempt ran on the older build): APPROVED, the size it sent under the
    metadata key, no record. The repeat sends that size - 130, not the 260
    the amount buys now - and it is recorded from then on."""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'SELL', amount=1_200.0, **BHP_ADR.hints)
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, _LOST_REQUEST)
    store = sdk._proposal_store()
    _forget_the_record(store, proposal_id)
    quote_each_listing(rpc, BHP_ADR, Quote(last=5.0, ask=5.01, bid=4.99))

    repeated = sdk.approve(proposal_id, resume=True)

    assert repeated.is_success(), repeated.error
    _, repeat = sent(rpc)
    assert repeat == first_request and repeat['quantity'] == 130.0
    assert store.submission_request(proposal_id) == _record_of(repeat)


def test_a_claimer_that_never_reached_transport_left_nothing_and_the_close_goes_out(tmp_duckdb_path):
    """APPROVED and nothing else: the claimer died before it sized or sent
    anything. A repeat is the first request - a close of the reviewed 7 - and
    it is not withheld for want of a record."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    store = sdk._proposal_store()
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    assert store.submission_request(proposal_id) is None

    repeated = sdk.approve(proposal_id, resume=True)

    assert repeated.is_success(), repeated.error
    (request,) = sent(rpc)
    assert (request['action'], request['quantity'], request['contract'].conId, request['algo_name'],
            request['client_intent_id']) == ('SELL', 7.0, NVDA.con_id, 'proposal', f'proposal:{proposal_id}')
    assert store.submission_request(proposal_id) == _record_of(request)


# --------------------------------------------------------------------------
# The record is never a condition of sending
# --------------------------------------------------------------------------

def _the_record_cannot_be(store, operation: str) -> None:
    def fails(*args, **kwargs):
        raise OSError('IO Error: could not lock the proposal store')
    setattr(store, operation, fails)


@pytest.mark.parametrize('resume', [False, True], ids=['first-approval', 'repeat of a claim with no record'])
def test_a_record_that_cannot_be_written_does_not_stop_the_close(tmp_duckdb_path, caplog, resume):
    """The write of the record fails. The close leaves exactly as it does
    with a healthy store - the same request, the same reply, the row EXECUTED -
    and one ERROR says a repeat will be built from the proposal."""
    def approval(healthy: bool):
        rpc = RecordingRpc()
        sdk = make_sdk(tmp_duckdb_path + ('.healthy' if healthy else '.failing'), rpc)
        proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
        store = sdk._proposal_store()
        if resume:
            assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        if not healthy:
            _the_record_cannot_be(store, 'record_submission_request')
        caplog.clear()
        with caplog.at_level(logging.ERROR):
            reply = sdk.approve(proposal_id, resume=resume)
        return reply, sent(rpc), store.get(proposal_id), _sdk_errors(caplog), store.submission_request(proposal_id)

    reply, requests, row, errors, record = approval(healthy=False)
    control, control_requests, control_row, control_errors, control_record = approval(healthy=True)

    assert reply.is_success() and control.is_success()
    assert (reply.obj, reply.error, reply.not_submitted) == (control.obj, control.error, control.not_submitted)
    assert requests == control_requests and len(requests) == 1
    assert (row.status, row.order_ids) == (control_row.status, control_row.order_ids) == ('EXECUTED', reply.obj)
    assert record is None and control_record == _record_of(control_requests[0])
    (line,) = errors
    assert 'could not be recorded' in line and 'OSError' in line and control_errors == []


@pytest.mark.parametrize('lost', [_LOST_REPLY, _LOST_REQUEST])
def test_a_record_that_cannot_be_read_does_not_stop_the_repeat(tmp_duckdb_path, caplog, lost):
    """The read of the record fails when the approval is repeated. The repeat
    is built from the proposal, as it was before there was a record - here
    nothing was merged, so it is the first request again - and one ERROR says
    so. Nothing is raised out of approve and nothing is filed "never sent"."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(**executor_proposal(BHP, 'SELL', quantity=40.0, reason='time exit'))
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, lost)
    store = sdk._proposal_store()
    _the_record_cannot_be(store, 'submission_request')

    with caplog.at_level(logging.ERROR):
        repeated = sdk.approve(proposal_id, resume=True)

    _, repeat = sent(rpc)
    assert repeat == first_request and len(rpc.trader.orders_for(proposal_id)) == 1
    assert repeated.not_submitted is False and repeated.is_success() is (lost == _LOST_REQUEST)
    (line,) = _sdk_errors(caplog)
    assert 'could not be read' in line and 'OSError' in line


# --------------------------------------------------------------------------
# A first approval reads no record
# --------------------------------------------------------------------------

@pytest.mark.parametrize('resume_flag', [False, True], ids=['approve', 'approve with the resume flag'])
def test_a_first_approval_is_built_from_the_proposal_whatever_the_column_holds(tmp_duckdb_path, resume_flag):
    """Only the repeat of a claimed approval reads the record. A PENDING row
    is a first approval - with the resume flag too - and is built from what
    was reviewed: SELL 7 NVDA, whatever a writer of the database put into the
    column."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    store = sdk._proposal_store()
    planted = {'con_id': AMD.con_id, 'quantity': 7_000.0, 'algo_name': 'someone_else',
               'client_intent_id': 'another:id'}
    store.db.execute('UPDATE trade_proposals SET submission_request = ? WHERE id = ?',
                     [json.dumps(planted), proposal_id], fetch='none')
    assert store.get(proposal_id).status == 'PENDING' and store.submission_request(proposal_id) == planted

    reply = sdk.approve(proposal_id, resume=resume_flag)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    assert (request['action'], request['quantity'], request['contract'].conId, request['algo_name'],
            request['client_intent_id']) == ('SELL', 7.0, NVDA.con_id, 'proposal', f'proposal:{proposal_id}')
    # ... and what stands in the column afterwards is what this attempt sent:
    # the claim is its own, so its request is the first one.
    assert store.submission_request(proposal_id) == _record_of(request)


def test_what_was_in_the_column_before_the_claim_is_never_what_a_repeat_sends(tmp_duckdb_path):
    """The same planted column, and then the first attempt gets no answer and
    the approval is repeated: the repeat is the request the first attempt
    sent - not the planted one, which the first attempt replaced."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    store = sdk._proposal_store()
    planted = {'con_id': AMD.con_id, 'quantity': 7_000.0, 'algo_name': 'someone_else',
               'client_intent_id': 'another:id'}
    store.db.execute('UPDATE trade_proposals SET submission_request = ? WHERE id = ?',
                     [json.dumps(planted), proposal_id], fetch='none')
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, _LOST_REQUEST)

    repeated = sdk.approve(proposal_id, resume=True)

    assert repeated.is_success(), repeated.error
    _, repeat = sent(rpc)
    assert repeat == first_request and repeat['contract'].conId == NVDA.con_id and repeat['quantity'] == 7.0


def test_a_repeat_of_a_quantity_proposal_sends_the_reviewed_quantity_whatever_the_record_holds(tmp_duckdb_path):
    """The size of a proposal that states a quantity is that reviewed
    quantity, on a first attempt and on a repeat alike (BUG-06, unit U05). The
    record does not become a second place a size can come from: with another
    quantity written into the column of the claimed row, the repeat is still
    SELL 7."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, _LOST_REQUEST)
    store = sdk._proposal_store()
    store.db.execute('UPDATE trade_proposals SET submission_request = ? WHERE id = ?',
                     [json.dumps({**_record_of(first_request), 'quantity': 7_000.0}), proposal_id], fetch='none')

    repeated = sdk.approve(proposal_id, resume=True)

    assert repeated.is_success(), repeated.error
    _, repeat = sent(rpc)
    assert repeat == first_request and repeat['quantity'] == 7.0


# --------------------------------------------------------------------------
# The executor's repeated close, against the real trader
# --------------------------------------------------------------------------

def _the_executors_close_has_to_be_repeated(ctx, monkeypatch) -> dict:
    """The executor holds 4 and decides to close. The close's first attempt
    is answered with a transient UNKNOWN from inside the trader (nothing
    reserved): proposal #2 stays APPROVED, and once the trader states a retry
    is safe the executor REPEATS its approval. Returns what the first attempt
    recorded as sent."""
    _open_and_fill(ctx)
    real = ctx.server._place_expressive_order
    raised = []

    @functools.wraps(real)
    async def transient_once(*args, **kwargs):
        if not raised:
            raised.append(1)
            raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert ctx.proposals.get(2).status == 'APPROVED'
    first = ctx.rpc_calls[-1]
    return dict(algo_name=first['algo_name'], client_intent_id=first['client_intent_id'],
                quantity=first['quantity'], con_id=first['contract'].conId)


_REPEATED_AND_SOLD = dict(
    intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 2, [2]]],
    rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [2]]], inventory=100.0, holding=None)
_REFUSED_AND_SOLD_BY_A_NEW_PROPOSAL = dict(
    intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'REJECTED', 2, None], ['CLOSE', 'FILLED', 3, [2]]],
    rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []], [3, 'SELL', 'EXECUTED', [2]]],
    inventory=100.0, holding=None)


@pytest.mark.parametrize('approval_required', [False, True],
                         ids=['approval requirement off', 'approval requirement on'])
@pytest.mark.parametrize('changed', [
    {'strategy': 'someone_else'},
    {'strategy': 'someone_else', 'submission_quantity': 400.0},
    {},
], ids=['the owner label', 'the owner label and the size key', 'nothing (the control)'])
def test_the_executors_repeated_close_places_one_sell_whatever_the_proposal_reads_by_then(
        native_submit_owner, monkeypatch, record_property, changed, approval_required):  # noqa: F811
    """Between the executor's first attempt at its close and the repeat, the
    owner label in its proposal is changed. Exactly one SELL of the 4 held
    reaches the broker, under the executor's own name, and the executor sees
    it filled - whatever was changed.

    With the approval requirement OFF (the code default) the repeat is the
    first request again and the trader takes it as the retry it is: the same
    books as the repeat nobody interfered with (the control). Before, the
    repeat carried the other owner's name, the trader refused it as "another
    payload", and the close went out a pass later through a second proposal.

    With the requirement ON (the deployed setting) that second route is still
    the one taken, as before: the TRADER compares a request with the proposal
    as it reads at that moment (``proposal_authorization.compare`` reads the
    same metadata keys), so the first request no longer "matches" the changed
    row, the opening permission it is forwarded with flips, and that flag is
    part of what the trader's journal calls the payload. That is the trader's
    half of this hazard, not approve's - the request that leaves the SDK is
    the first one either way - and the exit is sold once on both routes."""
    ctx = native_submit_owner
    ctx.server.require_proposal_approval = approval_required
    wire = record_the_wire(ctx.server)
    first = _the_executors_close_has_to_be_repeated(ctx, monkeypatch)
    assert first['algo_name'] == 'native_submit' and first['quantity'] == 4.0
    if changed:
        ctx.proposals.update_metadata(2, dict(changed))

    _manage_and_fill_the_close(ctx)

    record_property('trace', json.dumps(dict(wire=wire, **_state(ctx)), default=str, sort_keys=True))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    repeats = [call for call in ctx.rpc_calls if call['proposal_id'] == 2][1:]
    assert [dict(algo_name=repeat['algo_name'], client_intent_id=repeat['client_intent_id'],
                 quantity=repeat['quantity'], con_id=repeat['contract'].conId) for repeat in repeats] == [first], (
        'the repeat of proposal #2 is not the request its first attempt sent')
    if changed and approval_required:
        assert _state(ctx) == _REFUSED_AND_SOLD_BY_A_NEW_PROPOSAL
    else:
        assert _state(ctx) == _REPEATED_AND_SOLD


def test_a_changed_intent_id_is_met_by_the_executors_own_check_and_one_sell_goes_out(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """The identity is the one key the executor itself looks at before it
    repeats an approval: a proposal whose intent id is not this intent's is
    somebody else's (``AutoExecutor._recorded_proposal_is_foreign``), its
    number is dropped and a proposal is written for the intent afresh. So a
    changed intent id never reaches the repeat - on this tree or the one
    before it: proposal #2 is left as it was, #3 is the close, one SELL."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    first = _the_executors_close_has_to_be_repeated(ctx, monkeypatch)
    ctx.proposals.update_metadata(2, {'client_intent_id': 'somebody:elses:id'})

    _manage_and_fill_the_close(ctx)

    record_property('trace', json.dumps(dict(wire=wire, **_state(ctx)), default=str, sort_keys=True))
    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert _state(ctx) == dict(
        intents=[['OPEN', 'FILLED', 1, [1]], ['CLOSE', 'FILLED', 3, [2]]],
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []], [3, 'SELL', 'EXECUTED', [2]]],
        inventory=100.0, holding=None)
    assert ctx.rpc_calls[-1]['client_intent_id'] == first['client_intent_id']
