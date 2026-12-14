"""Exits while the account's ceiling on opening orders is reached (decision 27 (4)).

``max_opening_orders_per_hour`` refuses an OPENING once the account's opening
submissions of the last hour have reached it. That is the state this file
puts the account in - ceiling 1, one opening already submitted - and then
sends exits through the real stack (RPC handler, Trader, executioner, gate,
durable intent in the server order journal, the real event store; only the
broker is a recording fake):

  * a plain close of the whole holding;
  * a partial close;
  * an exit beside the owner's working stop;
  * the reduction half of a position-crossing order;
  * a strategy's close, under the strategy's own label.

Each reaches the broker whole, on both order paths, exactly as it does with
no ceiling at all (the five tests of what reaches the broker assert nothing
about the ceiling: run on a tree that does not know the limit they give the
same answers - that is the differential this unit was accepted on). An exit
is neither counted toward the ceiling nor asked about it.

The other side is stated last: in that same state an opening IS refused, and
so is the opening half of the crossing order - after its reduction went out.
"""

from __future__ import annotations

import datetime as dt

import pytest

import staged_broker
from gate_harness import PATHS, opening_submissions, submissions
from staged_broker import staged_stack
from trader.trading.risk_gate import RiskLimits

REFUSAL = 'account order rate limit exceeded: 1 >= 1/hour'


def _events(trader):
    return trader.event_store.query_since(dt.datetime(2000, 1, 1))


async def _order(stack, path, contract, action, quantity, *, limit, label, intent):
    """One order through ``path`` at the RPC handler. ``limit=None`` is a market order."""
    if path == 'expressive':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await stack.api.place_expressive_order(
            contract, action, quantity, spec, algo_name=label, client_intent_id=intent)
    return await stack.api.place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, algo_name=label, client_intent_id=intent)


async def _at_the_ceiling(stack, path):
    """Ceiling 1, and the hour's one opening is submitted: BUY 1 OTHER under
    the label 'opener'. Returns how many orders the broker has seen so far.

    The limit is assigned in place, as ``set_risk_limits`` assigns it."""
    limits = RiskLimits()
    limits.max_opening_orders_per_hour = 1
    stack.trader.risk_gate.limits = limits
    opened = await _order(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                          label='opener', intent='the-hours-open')
    assert opened.is_success(), opened.error
    return len(stack.broker.sent)


def _sent(stack, since):
    return [(sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.aux_price)
            for sent in stack.broker.sent[since:]]


# --------------------------------------------------------------------------
# What reaches the broker (nothing here is about the ceiling)
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_plain_close_goes_out_whole(tmp_path, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        close = await _order(stack, path, staged_broker.audit(), 'SELL', 1500, limit=None,
                             label='manual', intent='the-close')
        assert close.is_success(), close.error
        assert _sent(stack, before) == [('SELL', 1500.0, 'MKT', None, None)]
        assert stack.broker.cancels == []
        row = submissions(_events(stack.trader))[-1]
        assert (row.action, row.quantity, row.metadata.get('exit_class')) == ('SELL', 1500.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_partial_close_goes_out_at_the_size_it_was_asked_for(tmp_path, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        first = await _order(stack, path, staged_broker.audit(), 'SELL', 400, limit=9.97,
                             label='manual', intent='close-0')
        second = await _order(stack, path, staged_broker.audit(), 'SELL', 100, limit=None,
                              label='manual', intent='close-1')
        assert first.is_success(), first.error
        assert second.is_success(), second.error
        assert _sent(stack, before) == [('SELL', 400.0, 'LMT', 9.97, None), ('SELL', 100.0, 'MKT', None, None)]
        assert [row.metadata.get('exit_class') for row in submissions(_events(stack.trader))[-2:]] == [True, True]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_beside_the_owners_working_stop_replaces_it_as_it_always_did(tmp_path, path):
    """Held 1,500 with the owner's stop working on all of them. The stop is
    placed (an exit: it is not asked about the ceiling either), and the two
    closes cancel it to make room for themselves and are left working."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 1500, 'STP', aux_price=8.25, order_ref='strat')
        assert stop.is_success(), stop.error
        stop_id = stop.obj.order.orderId
        first = await _order(stack, path, staged_broker.audit(), 'SELL', 500, limit=0.01,
                             label='strat', intent='close-0')
        rest = await _order(stack, path, staged_broker.audit(), 'SELL', 1000, limit=None,
                            label='strat', intent='close-1')
        assert first.is_success(), first.error
        assert rest.is_success(), rest.error
        assert _sent(stack, before) == [('SELL', 1500.0, 'STP', None, 8.25),
                                        ('SELL', 500.0, 'LMT', 0.01, None),
                                        ('SELL', 1000.0, 'MKT', None, None)]
        assert stack.broker.cancels == [stop_id]
        working = stack.broker.working(staged_broker.audit())
        assert [(sent.order_type, sent.action, sent.quantity) for sent in working] == [
            ('LMT', 'SELL', 500.0), ('MKT', 'SELL', 1000.0)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_reduction_of_a_position_crossing_order_goes_out_first_and_whole(tmp_path, path):
    """Held 5, SELL 8: the 5 that close are sent first, as a market order of 5."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        await _order(stack, path, staged_broker.audit(), 'SELL', 8, limit=None,
                     label='manual', intent='the-flip')
        assert _sent(stack, before)[:1] == [('SELL', 5.0, 'MKT', None, None)]
        reduction = [row for row in submissions(_events(stack.trader)) if row.symbol == 'AUDIT'][0]
        assert (reduction.quantity, reduction.metadata.get('exit_class')) == (5.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_strategys_close_goes_out_under_the_strategys_label(tmp_path, path):
    """The strategy whose opening spent the hour's ceiling closes its holding."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        close = await _order(stack, path, staged_broker.audit(), 'SELL', 1500, limit=None,
                             label='opener', intent='strategy-close')
        assert close.is_success(), close.error
        assert _sent(stack, before) == [('SELL', 1500.0, 'MKT', None, None)]
        assert stack.broker.sent[-1].order_ref.startswith('opener')
        row = submissions(_events(stack.trader))[-1]
        assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == ('opener', 1500.0, True)
    finally:
        stack.close()


# --------------------------------------------------------------------------
# ... and in that same state an opening is refused, and exits spend nothing
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_opening_under_any_label_is_refused_and_exits_do_not_use_the_ceiling_up(tmp_path, path):
    """Ceiling 2 this time. One opening; then three exits; then an opening
    under another label is still within the ceiling (the exits were not
    counted) and the one after it - a third label - is refused, nothing sent."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        await _at_the_ceiling(stack, path)
        stack.trader.risk_gate.limits.max_opening_orders_per_hour = 2
        for index in range(3):
            closed = await _order(stack, path, staged_broker.audit(), 'SELL', 100, limit=None,
                                  label=f'closer-{index}', intent=f'close-{index}')
            assert closed.is_success(), closed.error
        second = await _order(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                              label='second-label', intent='open-1')
        assert second.is_success(), second.error
        before = len(stack.broker.sent)
        third = await _order(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                             label='third-label', intent='open-2')
        assert not third.is_success()
        assert 'account order rate limit exceeded: 2 >= 2/hour' in str(third.error)
        assert stack.broker.sent[before:] == [] and stack.broker.cancels == []
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [
            'opener', 'second-label']
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_opening_half_of_a_crossing_order_is_refused_after_its_reduction_went_out(tmp_path, path):
    """Held 5, SELL 8 at the ceiling: 5 close and are placed; the 3 that would
    open a short are an opening like any other and are refused for the ceiling."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        before = await _at_the_ceiling(stack, path)
        result = await _order(stack, path, staged_broker.audit(), 'SELL', 8, limit=None,
                              label='manual', intent='the-flip')
        assert _sent(stack, before) == [('SELL', 5.0, 'MKT', None, None)]
        assert 'PARTIAL' in str(result.error) and REFUSAL in str(result.error)
    finally:
        stack.close()
