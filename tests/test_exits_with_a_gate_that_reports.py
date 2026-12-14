"""Exits in the states fix unit C97 newly REPORTS (it refuses nothing).

The unit makes the stack say three things about its risk gate that it did not say:
a limit was changed on the running service, the gate has no trading-filter object, and
an opening was judged without one (said at ERROR, once). This file puts the real stack
in all three states at once - the RPC handler, the Trader, the executioner, the real
``RiskGate`` with no filter, the durable intent journal and the real event store; only
the broker is a recording fake - and then sends exits through both order paths:

  * a plain close of the whole holding;
  * a partial close;
  * an exit beside the owner's working stop;
  * the reduction half of a position-crossing order;
  * a strategy's close, under the strategy's own label.

Nothing asserted here is about the reports: every test states what reaches the broker,
and gives the same answers on a tree that does not have the unit (that is the
differential it was accepted on). The reports themselves are in
tests/test_configuration_in_force.py.
"""

from __future__ import annotations

import datetime as dt

import pytest

import staged_broker
from gate_harness import PATHS, submissions
from staged_broker import staged_stack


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


async def _reporting(stack, path):
    """The three states: no filter object on the gate, two limits changed through the
    running service's own call, and one opening already judged without a filter (BUY 1
    OTHER under the label 'opener'). Returns how many orders the broker has seen so far."""
    assert stack.trader.risk_gate.trading_filter is None
    stack.api.set_risk_limits(max_open_orders=40, max_daily_loss=9_000.0)
    opened = await _order(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                          label='opener', intent='the-open')
    assert opened.is_success(), opened.error
    return len(stack.broker.sent)


def _sent(stack, since):
    return [(sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.aux_price)
            for sent in stack.broker.sent[since:]]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_plain_close_goes_out_whole(tmp_path, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _reporting(stack, path)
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
        before = await _reporting(stack, path)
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
    """Held 1,500 with the owner's stop working on all of them. The stop is placed, and the
    two closes cancel it to make room for themselves and are left working."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _reporting(stack, path)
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
        before = await _reporting(stack, path)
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
    """The strategy whose opening was judged without a filter closes its holding."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _reporting(stack, path)
        close = await _order(stack, path, staged_broker.audit(), 'SELL', 1500, limit=None,
                             label='opener', intent='strategy-close')
        assert close.is_success(), close.error
        assert _sent(stack, before) == [('SELL', 1500.0, 'MKT', None, None)]
        assert stack.broker.sent[-1].order_ref.startswith('opener')
        row = submissions(_events(stack.trader))[-1]
        assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == ('opener', 1500.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_whole_crossing_order_and_an_opening_are_sent_as_they_were(tmp_path, path):
    """The other side, stated so that "nothing is refused" is not taken on trust: in the
    same states the opening half of the crossing order and a plain opening go out too."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        before = await _reporting(stack, path)
        crossing = await _order(stack, path, staged_broker.audit(), 'SELL', 8, limit=None,
                                label='manual', intent='the-flip')
        opening = await _order(stack, path, staged_broker.other(), 'BUY', 3, limit=20.0,
                               label='manual', intent='one-more')
        assert opening.is_success(), opening.error
        sent = _sent(stack, before)
        assert sent[0] == ('SELL', 5.0, 'MKT', None, None) and sent[-1] == ('BUY', 3.0, 'LMT', 20.0, None)
        assert sum(quantity for action, quantity, *_ in sent if action == 'SELL') == 8.0, (sent, crossing.error)
    finally:
        stack.close()
