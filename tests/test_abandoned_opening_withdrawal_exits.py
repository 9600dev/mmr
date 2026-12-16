"""Withdrawing the proposal of an abandoned opening changes no exit (BUG-13, the owner's answer of 2026-12-15).

The executor now rejects the proposal of an opening it abandoned between ``propose`` and
``approve`` (tests/test_executor_refused_opening_proposal.py). The system's first rule is
that an exit is never refusable, so this file sends exits through the real stack IN THE
STATE THE CHANGE TOUCHES - a strategy holds 4 of the account's 104 and its pyramid add of 4
has just been refused between propose and approve, which is when the add's proposal is
withdrawn - and writes out what the broker received:

* a plain close: an operator's SELL of the hundred shares that are the account's own;
* a partial close: an operator's SELL of ten of them;
* an exit beside a working stop: the strategy's SELL signal, its own stop working;
* the reduction half of a position-crossing order: an operator's SELL of 110 against the
  104 the account holds;
* a strategy's close: its time exit.

``stale_state_support.native_stack``: MMR's own propose and approve, the proposal store, the
RPC handlers, the Trader's coordinator, journals and placement sink, and a real
AutoExecutor, on one trading database; only the IB transport is a fake.

THE COMPARISON WITH THE TREE BEFORE THE CHANGE. ``trace`` is everything a scenario leaves
behind. This file, run in a tree of the commit before the withdrawal (05c81f0f), gives the
same orders and cancels on the wire, in the same order, the same exit-class stamps, the same
calls for protection, the same cancel calls, the same inventory and holding, and the same
row for every proposal but one: the abandoned add's own, which reads PENDING there and
REJECTED here - with the refusal as its reason. ``WIRE`` and ``STAMPS`` below were written
from that tree's run and are asserted here.

THE ONE ORDER THAT DIFFERS is not an exit of anything the account holds when the opening
is abandoned: a later approval of the LEFTOVER ITSELF. If the account has gone short in
that stock by then, that BUY would have covered the short, and it is now refused
('Proposal #N is REJECTED, not PENDING'). The owner accepted exactly that: "Cost: in the
rare short-account case the operator covers with an order of his own instead of approving
the leftover." It is stated, with the operator's own cover going out, in
tests/test_executor_proposal_bookkeeping_exits.py
(``test_the_abandoned_openings_own_approval_is_refused_also_when_the_account_is_short_by_then``).
"""
import pytest

from test_approve_exit_orders import cancelled, placed, record_the_wire
from test_executor_proposal_bookkeeping_exits import (
    EXECUTOR, REFUSAL, _holding_of_four_with_a_refused_add, _native, _native_exit, _operators_proposal, _stamps)


def _operator_sells(quantity):
    def scenario(ctx, monkeypatch):
        number = _operators_proposal(ctx, 'SELL', quantity, 'the operator sells')
        before = len(ctx.server.placed)
        assert ctx.sdk.approve(number).is_success()
        for trade in ctx.server.placed[before:]:
            ctx.fill(trade)
        for _pass in range(2):
            ctx.executor.manage_positions()
    return scenario


def _the_strategy_leaves_by(exit_by):
    return lambda ctx, monkeypatch: _native_exit(ctx, monkeypatch, exit_by)


# name -> (the stop percentage, what happens after the add was refused)
EXITS = {
    'a plain close - the operator sells the hundred that are the account\'s own': ('0', _operator_sells(100)),
    'a partial close - the operator sells ten': ('0', _operator_sells(10)),
    'an exit beside a working stop - the strategy\'s sell signal': ('8', _the_strategy_leaves_by('sell signal')),
    'the reduction half of a crossing order - the operator sells 110 of 104': ('0', _operator_sells(110)),
    'a strategy\'s close - its time exit': ('0', _the_strategy_leaves_by('time exit')),
}


def trace(tmp_path, monkeypatch, name):
    """Run one scenario; everything it leaves behind, in plain values."""
    protective_pct, exit_ = EXITS[name]
    ctx = _native(tmp_path, monkeypatch, 'stack', protective_pct)
    try:
        wire = record_the_wire(ctx.server)
        _holding_of_four_with_a_refused_add(ctx)
        add, = [intent for intent in ctx.executor.intents.all(kind='OPEN') if intent['status'] == 'REJECTED']
        leftover = add['payload']['proposal_id']
        exit_(ctx, monkeypatch)
        position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
        return dict(
            wire=[list(row) for row in wire],
            stamps=[list(stamp) for stamp in _stamps(ctx, ctx.server.placed)],
            other_rows=[[row.id, row.action, row.quantity, row.status, list(row.order_ids)]
                        for row in sorted(ctx.proposals.query(), key=lambda row: row.id) if row.id != leftover],
            leftover=[ctx.proposals.get(leftover).action, ctx.proposals.get(leftover).quantity,
                      ctx.proposals.get(leftover).status, ctx.proposals.get(leftover).rejection_reason,
                      list(ctx.proposals.get(leftover).order_ids)],
            add=[add['status'], add['payload'].get('error'), add['payload'].get('order_ids')],
            inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None,
            protection_calls=[[call['action'], call['quantity'], call['order_type'], call['aux_price']]
                              for call in ctx.protection_calls],
            cancels=list(ctx.cancel_calls))
    finally:
        ctx.stop()


OPERATOR = 'proposal|mmr:proposal:{}'
BOUGHT = placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)

# Every order and cancel the broker received, as recorded in the tree BEFORE the change.
WIRE = {
    'a plain close - the operator sells the hundred that are the account\'s own': [
        BOUGHT, placed(2, 'SELL', 'MKT', 100, owner=OPERATOR.format(3))],
    'a partial close - the operator sells ten': [
        BOUGHT, placed(2, 'SELL', 'MKT', 10, owner=OPERATOR.format(3))],
    'an exit beside a working stop - the strategy\'s sell signal': [
        BOUGHT, placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR),
        cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    'the reduction half of a crossing order - the operator sells 110 of 104': [
        BOUGHT, placed(2, 'SELL', 'MKT', 104, owner=OPERATOR.format(3)),
        placed(3, 'SELL', 'MKT', 6, owner=OPERATOR.format(3))],
    'a strategy\'s close - its time exit': [BOUGHT, placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
}
# What the trader stamped each order it sent: (action, quantity, exit-class).
STAMPS = {
    'a plain close - the operator sells the hundred that are the account\'s own': [
        ['BUY', 4.0, False], ['SELL', 100.0, True]],
    'a partial close - the operator sells ten': [['BUY', 4.0, False], ['SELL', 10.0, True]],
    'an exit beside a working stop - the strategy\'s sell signal': [
        ['BUY', 4.0, False], ['SELL', 4.0, True], ['SELL', 4.0, True]],
    'the reduction half of a crossing order - the operator sells 110 of 104': [
        ['BUY', 4.0, False], ['SELL', 104.0, True], ['SELL', 6.0, False]],
    'a strategy\'s close - its time exit': [['BUY', 4.0, False], ['SELL', 4.0, True]],
}


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_beside_a_withdrawn_proposal_reaches_the_broker_as_it_did_before(tmp_path, monkeypatch, name):
    done = trace(tmp_path, monkeypatch, name)

    # The add was abandoned, as it always was...
    assert done['add'] == ['REJECTED', REFUSAL, None]
    # ...and what the broker received is what it received before the change.
    assert done['wire'] == WIRE[name]
    assert done['stamps'] == STAMPS[name]
    # Every exit is at the broker in full: an order for each share that was asked to be sold.
    asked = {'a plain close - the operator sells the hundred that are the account\'s own': 100,
             'a partial close - the operator sells ten': 10,
             'the reduction half of a crossing order - the operator sells 110 of 104': 110}.get(name, 4)
    assert sum(row[4] for row in done['wire'] if row[0] == 'PLACE' and row[2:4] == ['SELL', 'MKT']) == asked
    # The one thing that differs from the tree before the change (where this line, and no other, fails):
    # the abandoned add's proposal is withdrawn, with the reason.
    assert done['leftover'] == ['BUY', 4.0, 'REJECTED', REFUSAL, []]
