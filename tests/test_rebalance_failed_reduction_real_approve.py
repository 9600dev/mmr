"""The row the real ``MMR.approve`` leaves, read by the rebalancer's real adapter (BUG-37, decision 44 d).

tests/test_rebalance_failed_reduction.py states the rule over the rebalancer's fakes, with the block
``metadata['submission_outcome']`` written out by hand. Here nothing writes it but ``MMR.approve``: the
real proposal store, approval API, order splitter and server journal of
tests/test_sdk_submission_receipt_persistence.py (an offline broker transport; no order is filled),
and ``SdkGateway.proposals_in_group`` turns the stored row into the record ``reconcile`` matches.
"""
from __future__ import annotations

import datetime as dt
import math

from rebalance_fakes import evidence, observed, receipt
from test_sdk_submission_receipt_persistence import receipt_owner    # noqa: F401 - the fixture
from trader.rebalance.fills import executed_order_ids, match_executions, submitted_quantity, submitted_reduction
from trader.rebalance.sdk_gateway import SdkGateway
from trader.trading.proposal import ExecutionSpec

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)


def _approve_a_sleeve_order(ctx, action: str, quantity: float):
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action=action, quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        source='rebalance:s2p:2026-09-28', group='sleeve_s2p',
        metadata={'con_id': ctx.contract.conId, 'strategy': 's2p'})
    reply = ctx.sdk.approve(proposal_id)
    (record,) = [r for r in SdkGateway(ctx.sdk).proposals_in_group('sleeve_s2p') if r.id == proposal_id]
    return reply, record


def test_the_row_approve_leaves_when_the_opening_half_is_refused_is_a_submitted_reduction(receipt_owner):  # noqa: F811
    """The account holds 2; SELL 3 is approved; the server places the 2-share reduction and refuses the
    1-share opening. Nothing here writes the block but `MMR.approve`."""
    ctx = receipt_owner
    ctx.server.risk_gate = None                              # the opening half is refused; the reduction stands
    reply, record = _approve_a_sleeve_order(ctx, 'SELL', 3)
    (reduction_id,) = [trade.order.orderId for trade in ctx.server.placed]
    assert not reply.is_success() and 'PARTIAL' in str(reply.error)
    assert (record.status, tuple(record.order_ids), record.quantity) == ('FAILED', (reduction_id,), 3.0)

    assert submitted_reduction(record) == ((reduction_id,), 2.0)
    assert executed_order_ids([record]) == ({reduction_id: record}, [])
    assert submitted_quantity(record, reduction_id) == 2.0 and submitted_quantity(record) == 3.0
    symbol = record.symbol
    for orders in ([observed(reduction_id, symbol, 'SELL', 'Filled', filled=2)], []):      # observed, and receipts alone
        res = match_executions('s2p', [record], evidence(orders, [receipt('s1', reduction_id, 2, 201.0)]), now=NOW)
        assert [(f.ticker, f.quantity, f.order_id, f.proposal_id) for f in res.fills] == [
            (symbol, -2.0, str(reduction_id), record.id)]
        assert math.isclose(sum(f.quantity for f in res.fills), -2.0)


def test_the_row_approve_leaves_when_nothing_was_placed_is_ignored(receipt_owner, monkeypatch):  # noqa: F811
    """FAILED with no order at the broker (the pre-placement failure): no block, no order id, no inventory."""
    ctx = receipt_owner

    def unavailable(*args, **kwargs):
        raise ConnectionError('exact contract catalogue unavailable')

    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=3,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        source='rebalance:s2p:2026-09-28', group='sleeve_s2p',
        metadata={'con_id': ctx.contract.conId, 'strategy': 's2p'})
    monkeypatch.setattr(ctx.sdk, 'resolve', unavailable)
    assert not ctx.sdk.approve(proposal_id).is_success() and not ctx.server.placed
    (record,) = SdkGateway(ctx.sdk).proposals_in_group('sleeve_s2p')
    assert record.status == 'FAILED' and submitted_reduction(record) is None
    assert executed_order_ids([record]) == ({}, [])
