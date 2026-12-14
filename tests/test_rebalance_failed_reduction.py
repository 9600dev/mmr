"""The shares a FAILED proposal's submitted reduction sold are journaled (BUG-37, owner decision 44 d).

`mmr approve` of an order that crosses the account's position goes out as a reduction and an opening
remainder. When the remainder is refused, the reduction stands: the SDK stores the server's reply as
``metadata['submission_outcome']`` - its ``reduction`` says ``SUBMITTED`` with the order ids and the
quantity that were placed - and ends the proposal FAILED carrying the reduction's order id. The
rebalancer read EXECUTED proposals only, so what that reduction sold was never journaled and the sleeve
went on counting the shares.

The rules, one section each:

  1. a FAILED proposal whose block says a reduction was SUBMITTED is matched like an EXECUTED one, for
     the block's order ids: each execution journaled once, signed by the PROPOSAL's side, all or nothing
     with every other order of the sleeve;
  2. an order nobody observed is settled by its receipts when they account for the REDUCTION's quantity
     (15 of a 25-share proposal), not the proposal's;
  3. a FAILED proposal with order ids and no such block, and every other status with one, is ignored;
  4. the journal check is the same match: an unjournaled reduction refuses, a working one refuses.

The block is a structured marker that only ``approve`` writes;
tests/test_rebalance_failed_reduction_real_approve.py drives the real ``MMR.approve`` against the real
server path and reads the row it leaves. This file uses the rebalancer's fakes and nothing else.
"""
from __future__ import annotations

import dataclasses
import datetime as dt

import pytest

from rebalance_fakes import FakeGateway, evidence, executed, filled_order, journaled, observed, receipt
from trader.rebalance.fills import (
    ExecutionsIncomplete, check_journal_current, executed_order_ids, match_executions, reconcile_sleeve,
    submitted_quantity, submitted_reduction,
)
from trader.rebalance.plan import Refusal
from trader.rebalance.ports import ProposalRecord

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)


def _block(order_ids=(901,), quantity=15.0, status='SUBMITTED') -> dict:
    """``submission_outcome`` as the server's PARTIAL reply spells it (Trader._place_flip_split)."""
    return {'reduction': {'status': status, 'quantity': quantity, 'order_ids': list(order_ids)},
            'opening': {'status': 'REJECTED', 'quantity': 10.0,
                        'error': 'opening exposure requires an approved proposal matching this exact order'}}


def _with(rec: ProposalRecord, **metadata) -> ProposalRecord:
    return dataclasses.replace(rec, metadata={**rec.metadata, **metadata})


def _failed_sale(pid: int = 2, quantity: float = 25, order_ids=(901,), block: dict | None = None,
                 status: str = 'FAILED') -> ProposalRecord:
    """SELL 25 AAPL of which the 15 the account held went out as order 901; the 10-share opening was refused."""
    rec = executed(pid, 'AAPL', 'SELL', quantity, status=status, order_ids=list(order_ids),
                   source='rebalance:s2p:2026-09-28')
    return _with(rec, submission_outcome=_block() if block is None else block)


def _bought() -> tuple[ProposalRecord, tuple]:
    return executed(1, 'AAPL', 'BUY', 25, order_ids=[900]), filled_order(900, 'AAPL', 'BUY', 25, 200.0, exec_id='b1')


def _sleeve(sale: ProposalRecord, orders, receipts, *, journal_the_purchase: bool = True) -> FakeGateway:
    bought, (bought_order, bought_receipt) = _bought()
    return FakeGateway(proposals=[bought, sale],
                       evidence=evidence([bought_order, *orders], [bought_receipt, *receipts]),
                       positions={}, prices={'AAPL': 200.0},
                       rows=[journaled('b1', 'AAPL', 25, order_id=900, proposal_id=1)] if journal_the_purchase else [])


# ---------------------------------------------------------------------------
# the reader: None, or exactly what the block says
# ---------------------------------------------------------------------------

def test_the_block_approve_writes_is_read_as_its_order_ids_and_its_quantity():
    assert submitted_reduction(_failed_sale()) == ((901,), 15.0)
    assert submitted_reduction(_failed_sale(block=_block(order_ids=(901, 907), quantity=15))) == ((901, 907), 15.0)
    answer = submitted_reduction(_failed_sale(block=_block(quantity=15)))        # an integer quantity is a number
    assert answer == ((901,), 15.0) and type(answer[1]) is float
    assert submitted_reduction(_failed_sale(block={'reduction': _block()['reduction']})) == ((901,), 15.0)


NOT_A_SUBMITTED_REDUCTION = {
    'no metadata key': None,
    'not a mapping': 'SUBMITTED',
    'a list': [_block()],
    'no reduction': {'opening': _block()['opening']},
    'reduction not a mapping': {'reduction': 'SUBMITTED'},
    'reduction a list': {'reduction': [901]},
    'no status': {'reduction': {'quantity': 15.0, 'order_ids': [901]}},
    'status REJECTED': _block(status='REJECTED'),
    'status UNKNOWN': _block(status='UNKNOWN'),
    'status lower case': _block(status='submitted'),
    'status True': _block(status=True),
    'no order ids': {'reduction': {'status': 'SUBMITTED', 'quantity': 15.0}},
    'order ids empty': _block(order_ids=()),
    'order ids not a list': {'reduction': {'status': 'SUBMITTED', 'quantity': 15.0, 'order_ids': 901}},
    'order ids a string': {'reduction': {'status': 'SUBMITTED', 'quantity': 15.0, 'order_ids': '901'}},
    'an id zero': _block(order_ids=(0,)),
    'an id negative': _block(order_ids=(-901,)),
    'an id text': _block(order_ids=('901',)),
    'an id a bool': _block(order_ids=(True,)),
    'an id a float': _block(order_ids=(901.0,)),
    'an id None': _block(order_ids=(None,)),
    'one good id and one bad': _block(order_ids=(901, 0)),
    'no quantity': {'reduction': {'status': 'SUBMITTED', 'order_ids': [901]}},
    'quantity NaN': _block(quantity=float('nan')),
    'quantity infinite': _block(quantity=float('inf')),
    'quantity zero': _block(quantity=0.0),
    'quantity negative': _block(quantity=-15.0),
    'quantity text': _block(quantity='15'),
    'quantity a bool': _block(quantity=True),
    'quantity None': _block(quantity=None),
}


@pytest.mark.parametrize('shape', sorted(NOT_A_SUBMITTED_REDUCTION))
def test_a_block_that_does_not_say_a_reduction_was_submitted_is_no_reduction(shape):
    block = NOT_A_SUBMITTED_REDUCTION[shape]
    rec = executed(2, 'AAPL', 'SELL', 25, status='FAILED', order_ids=[901])
    if shape != 'no metadata key':
        rec = _with(rec, submission_outcome=block)
    assert submitted_reduction(rec) is None
    # ... and the proposal is then as it is today: ignored, its order asked about by nobody
    assert executed_order_ids([rec]) == ({}, [])
    assert submitted_quantity(rec, 901) == submitted_quantity(rec) == 25.0


def test_a_record_without_metadata_is_no_reduction():
    rec = dataclasses.replace(executed(2, 'AAPL', 'SELL', 25, status='FAILED', order_ids=[901]), metadata=None)
    assert submitted_reduction(rec) is None and executed_order_ids([rec]) == ({}, [])


# ---------------------------------------------------------------------------
# 1. matched like an EXECUTED one: once, signed by the proposal's side, all or nothing
# ---------------------------------------------------------------------------

def test_rule_1_the_reductions_execution_is_journaled_once_on_the_proposals_side():
    sale = _failed_sale()
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    assert order.action == sale.action == 'SELL'             # the reduction's order and its proposal agree
    gateway = _sleeve(sale, [order], [sold])
    gateway.calls.clear()

    report = reconcile_sleeve('s2p', gateway, now=NOW)

    assert ('execution_evidence', {'order_ids': [900, 901]}) in gateway.calls      # the broker is asked about it
    assert report.inserted == 1 and gateway.journal['s2p']['AAPL'] == 10.0
    assert [(f.exec_id, f.ticker, f.quantity, f.order_id, f.proposal_id, f.sleeve) for f in gateway.recorded] == [
        ('s1', 'AAPL', -15.0, '901', 2, 's2p')]
    assert [f.exec_id for f in report.unjournaled] == ['s1'] and report.proposals_without_order_ids == ()
    again = reconcile_sleeve('s2p', gateway, now=NOW + dt.timedelta(days=1))
    assert again.inserted == 0 and len(gateway.recorded) == 1 and gateway.journal['s2p']['AAPL'] == 10.0


def test_rule_1_the_order_ids_matched_are_the_blocks():
    """`approve` writes the same ids to the row and to the block. The block is what says SUBMITTED."""
    mapping, without = executed_order_ids([_failed_sale(order_ids=(), block=_block(order_ids=(901, 907)))])
    assert sorted(mapping) == [901, 907] and without == []
    assert all(rec.id == 2 for rec in mapping.values())


def test_rule_1_a_sale_in_two_executions_is_two_rows_and_a_bought_reduction_is_positive():
    sale = _failed_sale()
    gateway = _sleeve(sale, [observed(901, 'AAPL', 'SELL', 'Filled', filled=15)],
                      [receipt('s1', 901, 10, 201.0, cum_qty=10), receipt('s2', 901, 5, 202.0, cum_qty=15)])
    assert reconcile_sleeve('s2p', gateway, now=NOW).inserted == 2
    assert [(f.exec_id, f.quantity) for f in gateway.recorded] == [('s1', -10.0), ('s2', -5.0)]
    # the mirror: a BUY that crosses a short (the reduction covers; the opening half is refused)
    cover = _with(executed(3, 'MSFT', 'BUY', 25, status='FAILED', order_ids=[911]),
                  submission_outcome=_block(order_ids=(911,)))
    res = match_executions('s2p', [cover], evidence([observed(911, 'MSFT', 'BUY', 'Filled', filled=15)],
                                                    [receipt('c1', 911, 15, 400.0)]), now=NOW)
    assert [(f.exec_id, f.ticker, f.quantity, f.proposal_id) for f in res.fills] == [('c1', 'MSFT', 15.0, 3)]


def test_rule_1_all_or_nothing_a_reduction_that_does_not_settle_journals_nothing_for_any_order():
    sale = _failed_sale()
    # the broker says 15 filled and the receipts cover 10: the reduction's evidence is not in yet
    gateway = _sleeve(sale, [observed(901, 'AAPL', 'SELL', 'Filled', filled=15)], [receipt('s1', 901, 10, 201.0)],
                      journal_the_purchase=False)
    with pytest.raises(Refusal) as refused:
        reconcile_sleeve('s2p', gateway, now=NOW)
    assert refused.value.code == 'EXECUTIONS_INCOMPLETE' and 'order 901 (proposal #2)' in refused.value.message
    assert gateway.recorded == [] and gateway.journal == {}              # not the purchase either


def test_rule_1_all_or_nothing_an_executed_order_that_does_not_settle_keeps_the_reduction_out_too():
    sale = _failed_sale()
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    other = executed(3, 'MSFT', 'BUY', 7, order_ids=[903])               # never observed, no receipt
    gateway = _sleeve(sale, [order], [sold])
    gateway.proposals.append(other)
    with pytest.raises(Refusal) as refused:
        reconcile_sleeve('s2p', gateway, now=NOW)
    assert refused.value.code == 'EXECUTIONS_INCOMPLETE' and 'order 903' in refused.value.message
    assert gateway.recorded == [] and gateway.journal['s2p']['AAPL'] == 25.0


def test_rule_1_a_broker_order_on_the_other_side_is_a_mismatch_as_for_any_order():
    sale = _failed_sale()
    gateway = _sleeve(sale, [observed(901, 'AAPL', 'BUY', 'Filled', filled=15)], [receipt('s1', 901, 15, 201.0)])
    with pytest.raises(Refusal) as refused:
        reconcile_sleeve('s2p', gateway, now=NOW)
    assert refused.value.code == 'EXECUTION_MISMATCH' and gateway.recorded == []


# ---------------------------------------------------------------------------
# 2. receipts alone settle the REDUCTION's quantity
# ---------------------------------------------------------------------------

def test_rule_2_receipts_alone_settle_an_unobserved_reduction_at_the_reductions_quantity():
    """15 of a 25-share proposal: the order was sent for 15. Nobody observed it, so nothing of the
    broker's says which side it was on either - the row is on the PROPOSAL's side."""
    sale = _failed_sale()
    assert sale.quantity == 25 and sale.metadata['submission_quantity'] == 25.0
    assert submitted_quantity(sale) == 25.0 and submitted_quantity(sale, 901) == 15.0
    res = match_executions('s2p', [sale], evidence([], [receipt('s1', 901, 15, 201.0)]), now=NOW)
    assert [(f.exec_id, f.ticker, f.quantity, f.order_id, f.proposal_id) for f in res.fills] == [
        ('s1', 'AAPL', -15.0, '901', 2)]
    assert res.receipt_only_orders == (901,) and len(res.warnings) == 1
    assert 'whole submitted quantity 15' in res.warnings[0]


@pytest.mark.parametrize('covered', [10, 25])
def test_rule_2_receipts_that_do_not_cover_exactly_the_reduction_settle_nothing(covered):
    """25 is the PROPOSAL's quantity: an order sent for 15 cannot have filled 25."""
    sale = _failed_sale()
    with pytest.raises(ExecutionsIncomplete, match=f'receipts cover {covered} of the submitted 15'):
        match_executions('s2p', [sale], evidence([], [receipt('s1', 901, covered, 201.0)]), now=NOW)


def test_rule_2_an_order_id_that_is_not_the_reductions_keeps_the_proposals_quantity():
    sale = _failed_sale()
    assert submitted_quantity(sale, 999) == 25.0
    # an EXECUTED proposal is read as it was, block or no block (both halves were submitted)
    whole = _failed_sale(status='EXECUTED', order_ids=(901, 902))
    assert submitted_quantity(whole, 901) == submitted_quantity(whole, 902) == submitted_quantity(whole) == 25.0
    assert sorted(executed_order_ids([whole])[0]) == [901, 902]


def test_rule_2_a_broker_that_does_not_say_the_side_leaves_it_to_the_proposal():
    sale = _failed_sale()
    silent = observed(901, '', '', 'Filled', filled=15)
    res = match_executions('s2p', [sale], evidence([silent], [receipt('s1', 901, 15, 201.0)]), now=NOW)
    assert [(f.ticker, f.quantity) for f in res.fills] == [('AAPL', -15.0)]


# ---------------------------------------------------------------------------
# 3. everything else is ignored as it was
# ---------------------------------------------------------------------------

def test_rule_3_a_failed_proposal_with_order_ids_and_no_block_is_ignored():
    bare = executed(2, 'AAPL', 'SELL', 25, status='FAILED', order_ids=[901])
    assert 'submission_outcome' not in bare.metadata
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = _sleeve(bare, [order], [sold])
    gateway.calls.clear()
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert ('execution_evidence', {'order_ids': [900]}) in gateway.calls           # 901 is asked about by nobody
    assert report.inserted == 0 and gateway.recorded == [] and gateway.journal['s2p']['AAPL'] == 25.0
    check_journal_current('s2p', gateway, now=NOW)                                  # and nothing is refused for it


@pytest.mark.parametrize('status', ['PENDING', 'APPROVED', 'REJECTED', 'EXPIRED'])
def test_rule_3_a_block_on_a_proposal_that_is_not_failed_is_not_inventory(status):
    """APPROVED with the block is the crossing order whose opening half ended UNKNOWN: completed by
    other acts, not journaled by this rule."""
    rec = _failed_sale(status=status)
    assert submitted_reduction(rec) == ((901,), 15.0)                     # the block is there
    assert executed_order_ids([rec]) == ({}, [])
    assert submitted_quantity(rec, 901) == 25.0
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = _sleeve(rec, [order], [sold])
    assert reconcile_sleeve('s2p', gateway, now=NOW).inserted == 0 and gateway.journal['s2p']['AAPL'] == 25.0


def test_rule_3_a_sleeve_with_nothing_but_an_ignored_failed_proposal_is_not_checked_at_all():
    gateway = FakeGateway(proposals=[executed(2, 'AAPL', 'SELL', 25, status='FAILED', order_ids=[901])],
                          fail_evidence=True)
    check_journal_current('s2p', gateway, now=NOW)
    assert 'execution_evidence' not in gateway.method_names


# ---------------------------------------------------------------------------
# 4. the journal check is the same match
# ---------------------------------------------------------------------------

def test_rule_4_an_unjournaled_reduction_refuses_until_reconcile_has_run():
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = _sleeve(_failed_sale(), [order], [sold])
    with pytest.raises(Refusal) as refused:
        check_journal_current('s2p', gateway, now=NOW)
    assert refused.value.code == 'UNRECONCILED_EXECUTIONS' and 'AAPL -15' in refused.value.message
    assert 'sold and not journaled: still counted as held' in refused.value.message
    assert gateway.recorded == []                                         # the check writes nothing
    reconcile_sleeve('s2p', gateway, now=NOW)
    check_journal_current('s2p', gateway, now=NOW)                        # current now


def test_rule_4_a_failed_proposals_reduction_alone_is_enough_for_the_sleeve_to_be_checked():
    order, sold = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = FakeGateway(proposals=[_failed_sale()], evidence=evidence([order], [sold]),
                          rows=[journaled('seed', 'AAPL', 25)])
    with pytest.raises(Refusal) as refused:
        check_journal_current('s2p', gateway, now=NOW)
    assert refused.value.code == 'UNRECONCILED_EXECUTIONS'


def test_rule_4_a_reduction_that_is_still_working_refuses():
    resting = observed(901, 'AAPL', 'SELL', 'PreSubmitted', filled=0, total=15)
    gateway = _sleeve(_failed_sale(), [resting], [])
    with pytest.raises(Refusal) as refused:
        check_journal_current('s2p', gateway, now=NOW)
    assert refused.value.code == 'ORDERS_WORKING'
    assert 'order 901 (proposal #2, PreSubmitted, 0/15 filled)' in refused.value.message
    report = reconcile_sleeve('s2p', gateway, now=NOW)                    # reconcile itself reports it and writes nothing
    assert report.inserted == 0 and [w.order_id for w in report.working] == [901]
    assert [(u.proposal_id, u.order_id) for u in report.unfilled] == [(2, 901)]


def test_rule_4_a_reduction_whose_evidence_does_not_settle_leaves_the_journal_unconfirmed():
    gateway = _sleeve(_failed_sale(), [], [])                             # never observed, no receipt
    with pytest.raises(Refusal) as refused:
        check_journal_current('s2p', gateway, now=NOW)
    assert refused.value.code == 'JOURNAL_UNCONFIRMED' and 'order 901 (proposal #2)' in refused.value.message
