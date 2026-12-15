"""No exit changes because a cut-down exit now says so (BUG-206, fix unit C27).

The repair adds a record and a sentence at the one place where reduction
coordination cuts an exit down around other working orders. That place is on
the path of every exit, so this file sends exits through the real stack IN THE
STATES THE REPAIR NEWLY REPORTS - another owner's working stop holds part of
the position; an earlier send IB has not confirmed holds part of it; both the
caller's own stop and another owner's are working - and states what reaches
the broker: every order sent (type, side, size, owner), every cancel, and the
verdict of the reply.

The table was measured on the tree BEFORE the repair (510c430e, and again on
937432df, the trunk the repair was brought back onto) by running this very
file there; it passes unchanged on both. A difference here is a
change to an exit, which this unit must not make: the order placed, its size
and the success verdict are today's.

The exits: a plain close (as `mmr close` sends it: reduce-only), a partial
close at a limit, a protective stop, an operator's close beside its own stop
AND another owner's, the reduction half of a position-crossing order on both
doors, a strategy's close on the approve door, an approved operator close
beside an unconfirmed send - and a strategy's close through the real
AutoExecutor, ``MMR.approve`` and the RPC handler.

Real stack (tests/staged_broker.py; the executor case on
tests/test_executor_close_identity.py's ``native``).
"""
import asyncio

import pytest

from staged_broker import audit, staged_stack
from test_executor_close_identity import (  # noqa: F401  (native is a fixture)
    HELD, NATIVE_OWNER, _native_holding_of_four, _native_sell, native)

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'
STRATEGY = 'orb_audit'


async def _stop(stack, quantity, owner, stop=7.5):
    result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=stop, order_ref=owner)
    assert result.is_success(), result.error
    return result.obj.order.orderId


async def _strategy_stop_for_80(stack):
    await _stop(stack, 80, STRATEGY)


async def _operator_stop_for_80(stack):
    await _stop(stack, 80, '')


async def _own_stop_for_100_and_a_strategy_stop_for_40(stack):
    await _stop(stack, 40, STRATEGY)
    await _stop(stack, 60, '', stop=7.25)        # the operator's own: 60 fit beside the strategy's 40


async def _an_unconfirmed_send_holds_30(stack):
    trader = stack.trader

    async def unobserved(contract, action):
        trader._unobserved_reservation_detail = [
            {'intent_id': 'direct:earlier', 'client_id': 7, 'order_id': 41, 'quantity': 30.0}]
        return 30.0

    trader.unobserved_reduction_quantity = unobserved


# name -> (the state, the exit, what the broker is sent for it, the cancels written, the verdict)
EXITS = {
    'a plain close, reduce-only, beside a strategy stop for 80': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True,
            reduce_only=True),
        [('MKT', 'SELL', 20.0, 'global')], 0, True),
    'a partial close at a limit beside a strategy stop for 80': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=50, limit_price=10.5, market_order=False),
        [('LMT', 'SELL', 20.0, 'global')], 0, True),
    'a protective stop for everything beside a strategy stop for 80': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25),
        [('STP', 'SELL', 20.0, '')], 0, True),
    'a close beside its own stop and a strategy stop': (
        _own_stop_for_100_and_a_strategy_stop_for_40,
        lambda stack: stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True),
        [('MKT', 'SELL', 60.0, 'global')], 1, True),
    'the reduction half of a crossing order, direct door': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=130, limit_price=None, market_order=True),
        [('MKT', 'SELL', 20.0, 'global')], 0, True),
    'the reduction half of a crossing order, approve door': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 130, MARKET, algo_name=OPERATOR),
        [('MKT', 'SELL', 20.0, OPERATOR)], 0, False),
    "a strategy's close beside the operator's stop for 80": (
        _operator_stop_for_80,
        lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 100, MARKET, algo_name=STRATEGY),
        [('MKT', 'SELL', 20.0, STRATEGY)], 0, True),
    'an approved close beside an unconfirmed send for 30': (
        _an_unconfirmed_send_holds_30,
        lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 100, MARKET, algo_name=OPERATOR),
        [('MKT', 'SELL', 70.0, OPERATOR)], 0, True),
    'a close that fits beside a strategy stop for 80': (
        _strategy_stop_for_80,
        lambda stack: stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=20, limit_price=None, market_order=True),
        [('MKT', 'SELL', 20.0, 'global')], 0, True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_the_exit_that_reaches_the_broker_is_the_one_it_was(tmp_path, name):
    state, exit_, sent, cancels, succeeds = EXITS[name]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await state(stack)
        before = len(stack.broker.sent)

        reply = await exit_(stack)

        assert [(s.order_type, s.action, s.quantity, s.owner) for s in stack.broker.sent[before:]] == sent
        assert len(stack.broker.cancels) == cancels
        assert reply.is_success() is succeeds, reply.error
        # what is working for AUDIT never exceeds the 100 held
        assert stack.broker.working_reduction(audit()) <= 100
    finally:
        stack.close()


def test_a_strategys_close_through_the_executor_is_cut_and_filed_as_it_was(native):
    """The strategy holds 4 of the 104; the operator's take-profit for 102 is working. The
    executor's close of 4 - the real AutoExecutor, ``MMR.propose`` / ``approve``, the RPC
    handler - goes out for the 2 that are left, the operator's order is not touched, and the
    executor files the reply as it did: the close intent is WORKING and its proposal EXECUTED."""
    ctx = native
    _native_holding_of_four(ctx)
    resting = asyncio.run(ctx.api.place_standalone_order(HELD, 'SELL', 102, 'LMT', limit_price=12.5))
    assert resting.is_success(), resting.error

    sells = [trade for trade in _native_sell(ctx) if trade is not resting.obj]

    assert [(trade.order.orderType, float(trade.order.totalQuantity)) for trade in sells] == [('MKT', 2.0)]
    assert resting.obj.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'PendingCancel')
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    proposal = ctx.proposals.get(closing['payload']['proposal_id'])
    assert (closing['status'], proposal.status, len(proposal.order_ids or [])) == ('WORKING', 'EXECUTED', 1)
