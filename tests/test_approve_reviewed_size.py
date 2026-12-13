"""The size approve sends is the size that was reviewed, and its record says so.

``MMR.approve`` writes ``metadata['submission_quantity']`` just before the
request leaves: the quantity that attempt sent. Two things read it back - a
RESUME of the same approval, and the rebalancer (``rebalance.fills.submitted_
quantity``: what an EXECUTED proposal sent). The key lives in the metadata
blob, which is the proposer's: ``propose`` stores caller metadata verbatim and
``update_metadata`` merges any key into a row that is not terminal.

BUG-06 was approve reading that key AHEAD of the reviewed quantity: a proposal
shown as 1 share sent 5000. The spec of record is ``tests/invariants/
test_approve_sends_what_was_reviewed.py`` (the order costs no more than what
was reviewed). This file holds what the repair has to keep exact:

  * the key is not read at all on a first approval - whatever it holds, of any
    JSON type, on a quantity proposal and on an amount proposal, however it
    arrived, and with the resume flag set on a row that is not being resumed;
  * the record that ends up on the row is the quantity that was SENT (a forged
    value is overwritten before transport), so the rebalancer reads the truth;
  * a resume of a QUANTITY proposal sends the column, whatever was merged into
    the claimed row meanwhile;
  * a resume of an AMOUNT proposal repeats the quantity the first attempt
    sized - the one case in which the key is read. (That is also the recorded
    residual: a key written into an APPROVED amount-sized row is still what a
    resume sends. Nothing here asserts it as wanted.)

Driven through the real ``MMR.propose`` / ``approve`` and a real proposal
store; the RPC transport is ``tests/approve_pipeline_fakes.py``. The last
section is the same statement against the real server (the coordinated
``Trader`` behind ``TraderServiceApi``) for an order that reduces a position:
with ``require_proposal_approval`` on, a reduction is placed whatever the
stored proposal says, so on the running configuration the defect was an EXIT
that sold the whole holding where part of it had been reviewed.
"""
from __future__ import annotations

from fractions import Fraction

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from approve_pipeline_fakes import (
    AAPL_CALL, AMD, BHP, BHP_ADR, CATALOGUE, ES_FUTURE, FX, NAN, NVDA, Quote, RecordingRpc, make_sdk,
    quote_each_listing, sent,
)
from test_sdk_submission_receipt_persistence import receipt_owner  # noqa: F401  (fixture: the real server)
from trader.rebalance.fills import submitted_quantity
from trader.trading.proposal import ExecutionSpec

_SETTINGS = settings(max_examples=40, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])

instruments = st.sampled_from(CATALOGUE)
sides = st.sampled_from(['BUY', 'SELL'])
quantities = st.one_of(
    st.integers(min_value=1, max_value=50_000).map(float),
    st.floats(min_value=0.001, max_value=50_000, allow_nan=False, allow_infinity=False))
amounts = st.floats(min_value=20_000, max_value=2_000_000).map(lambda value: round(value, 2))
# Whatever a writer of the store can put under the key: the metadata blob is
# JSON, so any JSON value - a number that is no quantity among them.
anything_json_holds = st.one_of(
    st.none(), st.booleans(), st.integers(min_value=-10**6, max_value=10**9),
    st.floats(allow_nan=True, allow_infinity=True), st.text(max_size=8),
    st.lists(st.integers(0, 9), max_size=3), st.dictionaries(st.text(max_size=3), st.integers(0, 9), max_size=2))
arrivals = st.sampled_from(['at propose', 'merged while PENDING'])


@pytest.fixture(scope='module')
def store_path(tmp_path_factory):
    """One proposal store for the module: every example adds its own rows."""
    return str(tmp_path_factory.mktemp('reviewed_size') / 'proposals.duckdb')


def _propose_with_the_key(sdk, instrument, side, forged, when, **size) -> int:
    key = {'submission_quantity': forged}
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, metadata=dict(key) if when == 'at propose' else None,
                                    **size, **instrument.hints)
    if when == 'merged while PENDING':
        sdk._proposal_store().update_metadata(proposal_id, dict(key))
    stored = sdk._proposal_store().get(proposal_id).metadata['submission_quantity']
    assert stored == forged or (stored != stored and forged != forged), 'the scenario: the key is on the row'
    return proposal_id


# --------------------------------------------------------------------------
# A first approval never reads the key
# --------------------------------------------------------------------------

@_SETTINGS
@example(instrument=AMD, side='BUY', quantity=1.0, forged=5000, when='at propose', resume_flag=False)
@example(instrument=NVDA, side='SELL', quantity=1.0, forged=777, when='merged while PENDING', resume_flag=False)
@example(instrument=BHP, side='SELL', quantity=40.0, forged=None, when='at propose', resume_flag=False)
@example(instrument=BHP_ADR, side='BUY', quantity=15.0, forged=0, when='merged while PENDING', resume_flag=True)
@example(instrument=ES_FUTURE, side='SELL', quantity=3.0, forged=-3.0, when='at propose', resume_flag=False)
@example(instrument=AAPL_CALL, side='BUY', quantity=2.0, forged='2000', when='merged while PENDING',
         resume_flag=False)
@example(instrument=AMD, side='SELL', quantity=9.0, forged=NAN, when='at propose', resume_flag=True)
@given(instrument=instruments, side=sides, quantity=quantities, forged=anything_json_holds, when=arrivals,
       resume_flag=st.booleans())
def test_a_quantity_proposal_sends_and_records_its_reviewed_quantity_whatever_the_key_holds(
        store_path, instrument, side, quantity, forged, when, resume_flag):
    """For ALL quantity proposals and ALL values of the key: exactly one
    request leaves, for the reviewed quantity, and the record on the row
    afterwards is that quantity - what the rebalancer reads back.

    Before the repair the key was the size: 5000 and 777 were sent for
    proposals reviewed as 1; ``None`` and 0 made approval refuse the reviewed
    order ("No valid quantity"); a string raised inside approve. ``resume_
    flag`` on a PENDING row is not a resume and changes none of this.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id = _propose_with_the_key(sdk, instrument, side, forged, when, quantity=quantity)
    assert sdk.proposal_detail(proposal_id)['trusted']['quantity'] == quantity

    reply = sdk.approve(proposal_id, resume=resume_flag)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    assert request['quantity'] == quantity
    row = sdk._proposal_store().get(proposal_id)
    assert row.status == 'EXECUTED'
    assert row.metadata['submission_quantity'] == quantity, 'the record is what was sent, not what was forged'
    assert submitted_quantity(row) == quantity


@_SETTINGS
@example(instrument=AMD, side='BUY', amount=100_000.0, forged=5000.0, when='at propose', resume_flag=False)
@example(instrument=BHP, side='SELL', amount=80_000.0, forged=1, when='merged while PENDING', resume_flag=True)
@example(instrument=ES_FUTURE, side='BUY', amount=900_000.0, forged=None, when='at propose', resume_flag=False)
@given(instrument=instruments, side=sides, amount=amounts, forged=anything_json_holds, when=arrivals,
       resume_flag=st.booleans())
def test_a_pending_amount_proposal_is_sized_from_its_amount_whatever_the_key_holds(
        store_path, instrument, side, amount, forged, when, resume_flag):
    """For ALL amount proposals and ALL values of the key: the order sent is
    the order the same proposal sends WITHOUT the key - sized from the reviewed
    amount at the quote of its own listing - and the record on the row is that
    quantity.

    Stated as a differential so that it says "ignored" and not merely "no
    more than the amount": a key of 1 on a 80,000 budget, sent as it was
    before the repair, costs less than the amount and is still not the order
    that was reviewed.
    """
    rpc = RecordingRpc()
    quote_each_listing(rpc, instrument, Quote())        # this listing's price, and no other's
    sdk = make_sdk(store_path, rpc)
    with_the_key = _propose_with_the_key(sdk, instrument, side, forged, when, amount=amount)
    without, _, _ = sdk.propose(instrument.symbol, side, amount=amount, **instrument.hints)

    replies = [sdk.approve(with_the_key, resume=resume_flag), sdk.approve(without)]

    assert all(reply.is_success() for reply in replies), [reply.error for reply in replies]
    forged_request, control = sent(rpc)
    assert forged_request['quantity'] == control['quantity'] >= 1
    assert (forged_request['contract'].conId, forged_request['action']) == (instrument.con_id, side)
    # ... which is the whole-unit sizing of the amount at the last trade:
    cost_of_one = Fraction(Quote().last) * Fraction(FX[instrument.currency]) * Fraction(instrument.unit)
    assert control['quantity'] * cost_of_one <= Fraction(amount) * (1 + Fraction(1, 10**9))
    assert Fraction(amount) < (control['quantity'] + 1) * cost_of_one * (1 + Fraction(1, 10**9))
    row = sdk._proposal_store().get(with_the_key)
    assert row.metadata['submission_quantity'] == forged_request['quantity']
    assert submitted_quantity(row) == forged_request['quantity']


# --------------------------------------------------------------------------
# A resume
# --------------------------------------------------------------------------

_LOST = st.sampled_from(['the reply is lost after the trader placed', 'the request never arrives'])


def _ambiguous_first_attempt(rpc, sdk, proposal_id, lost) -> dict:
    if lost == 'the reply is lost after the trader placed':
        rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    else:
        rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    first = sdk.approve(proposal_id)
    rpc.faults.clear()
    assert not first.is_success() and first.not_submitted is False
    assert sdk._proposal_store().get(proposal_id).status == 'APPROVED'
    (request,) = sent(rpc)
    return request


@_SETTINGS
@example(instrument=BHP, side='BUY', quantity=40.0, merged=99.0, lost='the reply is lost after the trader placed')
@example(instrument=NVDA, side='SELL', quantity=7.0, merged=None, lost='the reply is lost after the trader placed')
@example(instrument=AMD, side='SELL', quantity=7.0, merged=7000, lost='the request never arrives')
@given(instrument=instruments, side=sides, quantity=quantities, merged=anything_json_holds, lost=_LOST)
def test_a_resume_of_a_quantity_proposal_repeats_the_reviewed_quantity_whatever_was_merged_meanwhile(
        store_path, instrument, side, quantity, merged, lost):
    """For ALL quantity proposals whose first submission is ambiguous and ALL
    values merged under the key while the row is APPROVED: the resume sends the
    request the first attempt sent, at most one order is at the broker, and
    nothing is filed "never sent".

    Before the repair a resume read the key first: a merged 99 was a different
    payload under the same intent id, which the trader refuses and approve
    then filed FAILED / never sent beside the first order; a merged ``None``
    was "No valid quantity", filed the same way; where the first request had
    never arrived, a merged 7000 was simply placed.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, quantity=quantity, **instrument.hints)
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, lost)
    assert first_request['quantity'] == quantity
    store = sdk._proposal_store()
    store.update_metadata(proposal_id, {'submission_quantity': merged})

    resumed = sdk.approve(proposal_id, resume=True)

    _, retry = sent(rpc)
    assert retry == first_request, 'the retry is the request that was first sent'
    assert len(rpc.trader.orders_for(proposal_id)) == 1
    assert resumed.not_submitted is False
    row = store.get(proposal_id)
    if lost == 'the request never arrives':
        # The resume is the first request the trader sees: placed, recorded.
        assert resumed.is_success() and row.status == 'EXECUTED'
        assert row.metadata['submission_quantity'] == quantity == submitted_quantity(row)
    else:
        # The trader already holds an order for the intent: UNKNOWN, claim kept.
        assert 'UNKNOWN' in str(resumed.error) and row.status == 'APPROVED'


def test_a_resume_of_an_amount_proposal_repeats_the_quantity_the_first_attempt_sized(tmp_duckdb_path):
    """The one case in which the key is read. 1,200 of the ADR at 10.00 USD
    (0.92 to the account's currency) is 130 shares; the reply is lost; the
    price halves; the resume sends 130 again - not the 260 the amount buys now.
    (The spec states this for all amounts and price moves; this is the exact
    figure.)"""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', amount=1_200.0, **BHP_ADR.hints)
    first_request = _ambiguous_first_attempt(rpc, sdk, proposal_id, 'the request never arrives')
    assert first_request['quantity'] == 130.0
    assert sdk._proposal_store().get(proposal_id).metadata['submission_quantity'] == 130.0
    quote_each_listing(rpc, BHP_ADR, Quote(last=5.0, ask=5.01, bid=4.99))

    resumed = sdk.approve(proposal_id, resume=True)

    assert resumed.is_success(), resumed.error
    _, retry = sent(rpc)
    assert retry == first_request and retry['quantity'] == 130.0
    assert submitted_quantity(sdk._proposal_store().get(proposal_id)) == 130.0


def test_a_resume_with_no_recorded_quantity_sizes_the_amount_at_the_current_quote(tmp_duckdb_path):
    """A claimer that died before transport recorded nothing: there is no
    earlier request to repeat, so the resume sizes the amount as a first
    attempt would (unchanged by the repair)."""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'SELL', amount=1_200.0, **BHP_ADR.hints)
    store = sdk._proposal_store()
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    assert 'submission_quantity' not in store.get(proposal_id).metadata

    resumed = sdk.approve(proposal_id, resume=True)

    assert resumed.is_success(), resumed.error
    (request,) = sent(rpc)
    assert request['quantity'] == 130.0 == store.get(proposal_id).metadata['submission_quantity']


# --------------------------------------------------------------------------
# The same, for an exit, against the real server
# --------------------------------------------------------------------------

def _closing_proposal(ctx, quantity, metadata) -> int:
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        metadata={'con_id': ctx.contract.conId, **metadata})
    return proposal_id


def _at_the_broker(ctx) -> list:
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity))
            for trade in ctx.server.placed]


@pytest.mark.parametrize('when', ['at propose', 'merged while PENDING'])
def test_a_reviewed_partial_exit_does_not_sell_the_whole_holding(receipt_owner, when):  # noqa: F811
    """Two shares held, ``require_proposal_approval`` on (the deployed
    setting), a proposal reviewed as SELL 1. The server places a reduction
    whatever the stored proposal says - it is an exit - so the size that
    leaves the SDK is the size that trades. Before the repair a key of 2 sold
    the whole holding."""
    ctx = receipt_owner
    assert ctx.server.require_proposal_approval is True and ctx.server.inventory == 2
    key = {'submission_quantity': 2.0}
    proposal_id = _closing_proposal(ctx, 1, key if when == 'at propose' else {})
    if when == 'merged while PENDING':
        ctx.proposals.update_metadata(proposal_id, dict(key))
    assert ctx.sdk.proposal_detail(proposal_id)['trusted']['quantity'] == 1

    reply = ctx.sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    assert _at_the_broker(ctx) == [('SELL', 'MKT', 1.0)]
    assert ctx.calls[0]['quantity'] == 1.0
    assert ctx.proposals.get(proposal_id).metadata['submission_quantity'] == 1.0


@pytest.mark.parametrize('quantity', [1, 2], ids=['part of the holding', 'the whole holding'])
def test_an_exit_with_no_key_is_sent_as_it_always_was(receipt_owner, quantity):  # noqa: F811
    """The control: a closing proposal that carries no such key - every
    proposal the CLI, the rebalancer and the executor write - is one SELL of
    its reviewed quantity, and its row records that quantity."""
    ctx = receipt_owner
    proposal_id = _closing_proposal(ctx, quantity, {'strategy': 'orb_audit'})

    reply = ctx.sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    assert _at_the_broker(ctx) == [('SELL', 'MKT', float(quantity))]
    row = ctx.proposals.get(proposal_id)
    assert row.status == 'EXECUTED' and row.metadata['submission_quantity'] == float(quantity)
