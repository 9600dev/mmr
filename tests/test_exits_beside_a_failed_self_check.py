"""Exits in the states fix unit C98 newly REPORTS (it refuses and permits nothing).

The unit makes the stack say that one of its own self-checks (a runtime contract on a
decision an order passes through) failed while an order was being placed: an ERROR, a
count on the pulse, a block in ``status()``. This file puts the real stack - the RPC
handler, the Trader, the executioner, the durable intent journal, the real risk gate
and event store; only the broker is a recording fake - in the state the report is
about: three placements have just met a failed self-check (one on each order path, one
of them caught at the placement chokepoint), so the count stands at three and the
record is there. Then, with the real checks back, it sends exits through both paths:

  * a plain close of the whole holding;
  * a partial close;
  * an exit beside the owner's working stop;
  * the reduction half of a position-crossing order;
  * a strategy's close, under the strategy's own label;

and, last, exits that THEMSELVES meet a failed self-check - which are not sent, as
they were not before the unit (whether they should be is owner decision 94).

The same again with ``require_proposal_approval`` on - the operator's own setting -
where the RPC handler asks the split before the order request begins and a failed
split is reported at the resolver (the last section).

Nothing here names the report: every test states what reaches the broker, and gives
the same answers on a tree that does not have the unit (the differential it was
accepted on). The report itself is in tests/test_failed_self_checks.py.
"""

from __future__ import annotations

import datetime as dt

import deal
import pytest

import staged_broker
from gate_harness import PATHS, submissions
from staged_broker import staged_stack
from trader.trading import order_split, order_structure, reduction_capacity

WRONG = {
    'split': (order_split.split_order, lambda action, held, quantity: order_split.SplitPlan(quantity + 1.0, 0.0)),
    'structure': (order_structure.structural_rejection,
                  lambda action, quantity, order_type, limit_price, stop_price: ''),
    'capacity': (reduction_capacity.reserved_capacity, lambda orders: 0.0),
}


def _events(trader):
    return trader.event_store.query_since(dt.datetime(2000, 1, 1))


def _broken(patch, name):
    function, wrong = WRONG[name]
    patch.setattr(getattr(function, '__deal_contract'), 'func', wrong)


async def _order(stack, path, contract, action, quantity, *, limit, label, intent):
    """One order through ``path`` at the RPC handler. ``limit=None`` is a market order."""
    if path == 'expressive':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await stack.api.place_expressive_order(
            contract, action, quantity, spec, algo_name=label, client_intent_id=intent)
    return await stack.api.place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, algo_name=label, client_intent_id=intent)


async def _after_three_failed_self_checks(stack, monkeypatch):
    """Three placements in OTHER (held 50) that each meet a failed self-check: the split
    on the approve path, the structural check on a standalone stop, and the reduction
    arithmetic at the chokepoint on the direct path (beside a stop that is then
    cancelled again). None is sent. Returns how many orders the broker has seen."""
    other = staged_broker.other()
    with monkeypatch.context() as patch:
        _broken(patch, 'split')
        first = await _order(stack, 'expressive', other, 'SELL', 10, limit=None, label='manual', intent='failed-0')
    with monkeypatch.context() as patch:
        _broken(patch, 'structure')
        second = await stack.api.place_standalone_order(other, 'SELL', 10, 'STP', aux_price=15.0, order_ref='manual')
    stop = await stack.api.place_standalone_order(other, 'SELL', 50, 'STP', aux_price=15.0, order_ref='elsewhere')
    assert stop.is_success(), stop.error
    with monkeypatch.context() as patch:
        _broken(patch, 'capacity')
        third = await _order(stack, 'direct', other, 'SELL', 10, limit=None, label='manual', intent='failed-2')
    for reply in (first, second, third):
        assert not reply.is_success() and reply.not_submitted is True
    assert [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent] == [('SELL', 50.0, 'STP')]
    assert stack.broker.cancels == []
    return len(stack.broker.sent)


def _sent(stack, since):
    return [(sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.aux_price)
            for sent in stack.broker.sent[since:]]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_plain_close_goes_out_whole(tmp_path, monkeypatch, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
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
async def test_a_partial_close_goes_out_at_the_size_it_was_asked_for(tmp_path, monkeypatch, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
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
async def test_an_exit_beside_the_owners_working_stop_replaces_it_as_it_always_did(tmp_path, monkeypatch, path):
    """Held 1,500 with the owner's stop working on all of them: the two closes cancel it
    to make room for themselves and are left working - the reduction arithmetic whose
    contract failed a moment ago is asked again, and answers."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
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
async def test_the_reduction_of_a_position_crossing_order_goes_out_first_and_whole(tmp_path, monkeypatch, path):
    """Held 5, SELL 8: the 5 that close are sent first, as a market order of 5."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
        await _order(stack, path, staged_broker.audit(), 'SELL', 8, limit=None,
                     label='manual', intent='the-flip')
        assert _sent(stack, before)[:1] == [('SELL', 5.0, 'MKT', None, None)]
        reduction = [row for row in submissions(_events(stack.trader)) if row.symbol == 'AUDIT'][0]
        assert (reduction.quantity, reduction.metadata.get('exit_class')) == (5.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_strategys_close_goes_out_under_the_strategys_label(tmp_path, monkeypatch, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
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
async def test_a_protective_stop_is_placed_and_an_opening_is_judged_as_it_was(tmp_path, monkeypatch, path):
    """The third order path, and the other side: a standalone stop on the holding goes
    out, and an opening is still an opening (sent here: nothing in the way of it)."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_three_failed_self_checks(stack, monkeypatch)
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 1500, 'STP', aux_price=8.25, order_ref='manual')
        opening = await _order(stack, path, staged_broker.other(), 'BUY', 3, limit=20.0,
                               label='manual', intent='one-more')
        assert stop.is_success(), stop.error
        assert opening.is_success(), opening.error
        assert _sent(stack, before) == [('SELL', 1500.0, 'STP', None, 8.25), ('BUY', 3.0, 'LMT', 20.0, None)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# An exit that itself meets a failed self-check: as before the unit, not sent
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('broken', ['split', 'structure', 'capacity'])
async def test_an_exit_that_meets_a_failed_self_check_is_answered_as_it_was_and_the_next_one_goes_out(
        tmp_path, monkeypatch, path, broken):
    """Decision 94 is the owner's: such an exit is refused today and is refused here.
    Its claim is left as it was left before (REJECTED, no order), nothing is cancelled,
    the stop beside it stays working - and the same exit, repeated with the check
    answering again, goes out whole."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 700, 'STP', aux_price=8.25, order_ref='elsewhere')
        assert stop.is_success(), stop.error
        before = len(stack.broker.sent)
        with monkeypatch.context() as patch:
            _broken(patch, broken)
            refused = await _order(stack, path, staged_broker.audit(), 'SELL', 800, limit=None,
                                   label='manual', intent='the-exit')
        assert not refused.is_success() and refused.not_submitted is True
        assert _sent(stack, before) == [] and stack.broker.cancels == []
        assert stack.journal('the-exit')['status'] == 'REJECTED' and stack.journal('the-exit')['orders'] == []
        assert [(sent.order_type, sent.quantity) for sent in stack.broker.working(staged_broker.audit())] == [
            ('STP', 700.0)]

        again = await _order(stack, path, staged_broker.audit(), 'SELL', 800, limit=None,
                             label='manual', intent='the-exit-again')
        assert again.is_success(), again.error
        assert _sent(stack, before) == [('SELL', 800.0, 'MKT', None, None)]
        assert stack.broker.cancels == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# With `require_proposal_approval` on (the operator's own setting)
# ---------------------------------------------------------------------------
#
# With the requirement on, the RPC handler asks the split resolver before the order
# request begins, and a failed split is reported THERE (Trader.split_for_order). The
# state that report is about: two exits in OTHER have just met the failed split at the
# handler - one on each path - and neither was sent. Then, with the real split back and
# the requirement still on, the same five exits go out through both paths.

async def _after_two_failed_splits_with_proposals_required(stack, monkeypatch):
    stack.trader.require_proposal_approval = True
    other = staged_broker.other()
    with monkeypatch.context() as patch:
        _broken(patch, 'split')
        first = await _order(stack, 'direct', other, 'SELL', 10, limit=None, label='manual', intent='failed-0')
        with pytest.raises(deal.PostContractError):
            await _order(stack, 'expressive', other, 'SELL', 10, limit=None, label='manual', intent='failed-1')
    assert not first.is_success() and first.not_submitted is True
    assert first.error.startswith('Direct order rejected: require_proposal_approval is true. ')
    assert stack.broker.sent == [] and stack.broker.cancels == []
    assert stack.journal('failed-0') is None and stack.journal('failed-1') is None
    return len(stack.broker.sent)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_proposals_required_a_plain_close_and_a_strategys_close_go_out_whole(
        tmp_path, monkeypatch, path):
    for number, label in enumerate(('manual', 'opener')):
        stack = staged_stack(tmp_path / label, held=1500, other_held=50, gate=True)
        try:
            before = await _after_two_failed_splits_with_proposals_required(stack, monkeypatch)
            close = await _order(stack, path, staged_broker.audit(), 'SELL', 1500, limit=None,
                                 label=label, intent=f'the-close-{number}')
            assert close.is_success(), close.error
            assert _sent(stack, before) == [('SELL', 1500.0, 'MKT', None, None)]
            assert stack.broker.cancels == []
            assert stack.broker.sent[-1].order_ref.startswith(label)
            row = submissions(_events(stack.trader))[-1]
            assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == (label, 1500.0, True)
        finally:
            stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_proposals_required_a_partial_close_goes_out_at_the_size_it_was_asked_for(
        tmp_path, monkeypatch, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_two_failed_splits_with_proposals_required(stack, monkeypatch)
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
async def test_with_proposals_required_an_exit_beside_the_owners_working_stop_replaces_it(
        tmp_path, monkeypatch, path):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        before = await _after_two_failed_splits_with_proposals_required(stack, monkeypatch)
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
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_proposals_required_the_reduction_of_a_crossing_order_is_all_that_goes_out(
        tmp_path, monkeypatch, path):
    """Held 5, SELL 8, no approved proposal: the 5 that close are sent, the 3 that would
    open are not - as before the report."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        before = await _after_two_failed_splits_with_proposals_required(stack, monkeypatch)
        await _order(stack, path, staged_broker.audit(), 'SELL', 8, limit=None,
                     label='manual', intent='the-flip')
        assert _sent(stack, before) == [('SELL', 5.0, 'MKT', None, None)]
        reduction = [row for row in submissions(_events(stack.trader)) if row.symbol == 'AUDIT'][0]
        assert (reduction.quantity, reduction.metadata.get('exit_class')) == (5.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_proposals_required_an_exit_that_meets_the_failed_split_is_answered_as_it_was(
        tmp_path, monkeypatch, path):
    """The exit of the review: held 1,500, a 700 stop working, SELL 800 with the split
    contract failing. It is not sent (decision 94 is the owner's), nothing is cancelled,
    the stop stays working, no intent is claimed - and repeated with the split answering
    again it goes out whole beside the stop."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 700, 'STP', aux_price=8.25, order_ref='elsewhere')
        assert stop.is_success(), stop.error
        stack.trader.require_proposal_approval = True
        before = len(stack.broker.sent)
        with monkeypatch.context() as patch:
            _broken(patch, 'split')
            if path == 'direct':
                refused = await _order(stack, path, staged_broker.audit(), 'SELL', 800, limit=None,
                                       label='manual', intent='the-exit')
                assert not refused.is_success() and refused.not_submitted is True
                assert refused.error.startswith('Direct order rejected: require_proposal_approval is true. ')
            else:
                with pytest.raises(deal.PostContractError, match='the split lost or invented shares'):
                    await _order(stack, path, staged_broker.audit(), 'SELL', 800, limit=None,
                                 label='manual', intent='the-exit')
        assert _sent(stack, before) == [] and stack.broker.cancels == []
        assert stack.journal('the-exit') is None
        assert [(sent.order_type, sent.quantity) for sent in stack.broker.working(staged_broker.audit())] == [
            ('STP', 700.0)]

        again = await _order(stack, path, staged_broker.audit(), 'SELL', 800, limit=None,
                             label='manual', intent='the-exit-again')
        assert again.is_success(), again.error
        assert _sent(stack, before) == [('SELL', 800.0, 'MKT', None, None)]
        assert stack.broker.cancels == []
    finally:
        stack.close()
