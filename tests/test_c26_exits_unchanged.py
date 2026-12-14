"""Fix unit C26 (BUG-207, BUG-217) changes no exit: what reaches the broker.

C26 changes what reduction coordination RECORDS after its cancel step and
what a reply SAYS about that record: an order another API client placed is
no longer recorded as an exit MMR cancelled (never re-placed, never reported
as cancelled), and an order whose cancel was requested and not confirmed is
named by the failure. It also changes the WORDS of one deferral (decision
158, the words only). That is three states of the book:

* another API client's order under the exit's owner name, "cancelled" by a
  request that cannot reach it and believed ended (here: staged);
* the broker holding back the confirmation of a cancel;
* the owner's own working order that IB has not acknowledged yet, behind
  which every exit of that owner is deferred.

This file sends exits through the real stack in exactly those states - a
plain close, a partial close, an exit beside a working stop, the reduction
half of a position-crossing order, a strategy's close, a `protect`, and the
direct door's close - and states, for each, every frame that reaches the
broker (the cancels and the orders, in order), the verdict, the journal's
status for the request and the "nothing was sent" flag.

It asserts nothing about the new sentences and imports nothing the unit
added, so that it runs UNCHANGED on the tree before the unit: it passed
there (ecfa2eff, a scratch worktree) and passes here, cell for cell. That is
the comparison. The only cell in which the unit changes what is written to
the broker is the last test of the first state: after a `protect` IB rejects, the copy of the
other client's order is no longer placed - which is the repair, is not an
exit of MMR's, and is stated with the tree it holds on.

The stack is the wire harness of ``tests/test_coordination_wire_identity``:
the real ``Trader`` placement paths, exit classification and flip split, the
chokepoint, the coordinator, the reservation journal and the lifecycle
tracker over a real ``ib_async`` session whose frames are decoded.
"""
import asyncio
from decimal import Decimal

import pytest
from ib_async._pb import PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER
from test_coordination_wire_identity import (  # noqa: F401  (``desk`` is a fixture)
    AAA, CANCEL_ORDER, OTHER_CLIENT, OWN, _decode, _require, desk)
from trader.messaging.trader_service_api import TraderServiceApi

THEIRS = 55
REFUSAL = 'UNKNOWN: competing reduction cancellation not confirmed'
MARKET = {'order_type': 'MARKET'}


def _wire(d, since=0):
    """(cancels written, orders written after ``since``): everything that
    reached the broker, in order within each kind."""
    return (list(d.gateway.cancels),
            [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
             for request in d.gateway.placed[since:]])


async def _staged_by_client_9(d, quantity=100, owner=''):
    """Client 9's SELL (a limit at 12.5) under ``owner``'s name, reported
    PendingSubmit with ``transmit`` off. ib_async marks it Cancelled locally
    when MMR asks to cancel it, so the coordinator believes its cancel."""
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, order_id=THEIRS, status='PendingSubmit', owner=owner)
    theirs.transmit = False
    await d.connect_time_read()
    _require((OTHER_CLIENT, THEIRS) in d.believed_working(AAA) and (OWN, THEIRS) not in d.ib.wrapper.trades,
             f'premise: client 9\'s staged order is believed working ({d.believed_working(AAA)})')
    return theirs


def _the_broker_holds_back_cancel_confirmations(d):
    """A cancel request is written and never answered."""
    forward = d.ib.client.conn.sendMsg

    def answering(frame):
        message_id, payload = _decode(frame)
        if message_id != CANCEL_ORDER:
            return forward(frame)
        from ib_async._pb import CancelOrderRequest_pb2
        d.gateway.frames.append(frame)
        d.gateway.requests.append(message_id)
        d.gateway.cancels.append(CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId)
        return None

    d.ib.client.conn.sendMsg = answering
    d.trader.executioner._cancel_wait_timeout = 0.2


def _the_broker_rejects(d, kind):
    forward = d.ib.client.conn.sendMsg

    def answering(frame):
        message_id, payload = _decode(frame)
        if message_id == PLACE_ORDER:
            request = PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
            if request.order.orderType == kind:
                d.gateway.frames.append(frame)
                d.gateway.requests.append(message_id)
                d.gateway.placed.append(request)
                asyncio.get_running_loop().call_soon(
                    d.ib.wrapper.error, request.orderId, 201, 'Order rejected - reason: test', '')
                return None
        return forward(frame)

    d.ib.client.conn.sendMsg = answering


async def _approve(d, quantity, owner='global', intent='the-exit'):
    result = await d.trader.place_expressive_order(AAA, 'SELL', quantity, MARKET, algo_name=owner,
                                                   client_intent_id=intent)
    await asyncio.sleep(0)
    return result


async def _direct(d, quantity, intent='the-exit'):
    result = await TraderServiceApi(d.trader).place_order_simple(
        AAA, 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        algo_name='global', client_intent_id=intent)
    await asyncio.sleep(0)
    return result


def _filed(d, intent='the-exit'):
    row = d.trader.server_order_journal().get(intent)
    return row['status'], len(row['orders'])


# ---------------------------------------------------------------------------
# State 1: another client's staged order under the exit's owner name
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_plain_close_beside_another_clients_staged_order(desk):
    d = desk()
    await _staged_by_client_9(d)

    result = await _approve(d, 100)

    assert result.is_success(), result.error
    assert _wire(d) == ([THEIRS], [('SELL', Decimal(100), 'MKT')])
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
async def test_a_partial_close_beside_another_clients_staged_order(desk):
    d = desk()
    await _staged_by_client_9(d)

    result = await _approve(d, 40)

    assert result.is_success(), result.error
    assert _wire(d) == ([THEIRS], [('SELL', Decimal(40), 'MKT')])
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
async def test_a_close_beside_its_own_working_stop_and_another_clients_staged_order(desk):
    d = desk()
    stop = await d.protect(AAA, 60, owner='')
    await _staged_by_client_9(d, 40)
    before = len(d.gateway.placed)

    result = await _approve(d, 100)

    assert result.is_success(), result.error
    cancels, placed = _wire(d, before)
    assert sorted(cancels) == sorted([stop.order.orderId, THEIRS]) and len(cancels) == 2
    assert placed == [('SELL', Decimal(100), 'MKT')]
    assert stop.orderStatus.status == 'Cancelled'
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
async def test_the_reduction_half_of_a_position_crossing_order_beside_another_clients_staged_order(desk):
    """SELL 150 against 100 held: the closing 100 goes out; the opening 50
    has no approved proposal behind it on this harness and is refused."""
    d = desk()
    await _staged_by_client_9(d)

    result = await _approve(d, 150)

    cancels, placed = _wire(d)
    assert cancels == [THEIRS]
    assert placed[0] == ('SELL', Decimal(100), 'MKT'), placed
    assert [order for order in placed if order[1] != Decimal(100)] in ([], [('SELL', Decimal(50), 'MKT')]), placed
    reduction = (result.obj if isinstance(result.obj, dict) else getattr(result, 'execution_outcome', {}))['reduction']
    assert (reduction['status'], reduction['quantity']) == ('SUBMITTED', 100)


@pytest.mark.asyncio
async def test_a_strategys_close_beside_its_stop_and_another_clients_staged_order_under_its_name(desk):
    d = desk()
    stop = await d.protect(AAA, 100, owner='orb_aaa')
    await _staged_by_client_9(d, 100, owner='orb_aaa')
    before = len(d.gateway.placed)

    result = await _approve(d, 100, owner='orb_aaa')

    assert result.is_success(), result.error
    cancels, placed = _wire(d, before)
    assert sorted(cancels) == sorted([stop.order.orderId, THEIRS]) and len(cancels) == 2
    assert placed == [('SELL', Decimal(100), 'MKT')]
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
async def test_the_direct_doors_close_beside_another_clients_staged_order(desk):
    d = desk()
    await _staged_by_client_9(d)

    result = await _direct(d, 100)

    assert result.is_success(), result.error
    assert _wire(d) == ([THEIRS], [('SELL', Decimal(100), 'MKT')])
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['STP', 'TRAIL', 'LMT'])
async def test_a_protective_order_beside_another_clients_staged_order(desk, kind):
    d = desk()
    await _staged_by_client_9(d)

    result = await d.exit(AAA, 100, '', kind=kind)

    assert result.is_success(), result.error
    assert _wire(d) == ([THEIRS], [('SELL', Decimal(100), kind)])


# ---------------------------------------------------------------------------
# State 2: the broker holds back the confirmation of a cancel
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', ['a plain close', 'a partial close', 'a position-crossing order', 'the direct door'])
async def test_an_operators_exit_whose_stops_cancel_is_not_confirmed(desk, exit_):
    """The operator's stop holds all 100. Each exit needs room from it, asks
    for its cancel and is not placed: one cancel on the wire, no order."""
    d = desk()
    stop = await d.protect(AAA, 100, owner='')
    _the_broker_holds_back_cancel_confirmations(d)
    before = len(d.gateway.placed)

    if exit_ == 'the direct door':
        result = await _direct(d, 100)
    else:
        result = await _approve(d, {'a plain close': 100, 'a partial close': 40}.get(exit_, 150))

    assert not result.is_success() and REFUSAL in str(result.error), result.error
    assert _wire(d, before) == ([stop.order.orderId], [])
    assert stop.orderStatus.status == 'PendingCancel'
    assert _filed(d) == ('RETRYABLE', 0)
    assert getattr(result, 'not_submitted', False) is True


@pytest.mark.asyncio
async def test_a_strategys_close_whose_stops_cancel_is_not_confirmed_and_its_repeat(desk):
    """... and the same request repeated once the broker has confirmed the
    cancel goes out in full: nothing the failed attempt left behind is in
    its way."""
    d = desk()
    stop = await d.protect(AAA, 100, owner='orb_aaa')
    _the_broker_holds_back_cancel_confirmations(d)
    before = len(d.gateway.placed)

    result = await _approve(d, 100, owner='orb_aaa')

    assert not result.is_success() and str(result.error) == REFUSAL, result.error
    assert _wire(d, before) == ([stop.order.orderId], [])
    assert _filed(d) == ('RETRYABLE', 0) and getattr(result, 'not_submitted', False) is True

    d.ib.wrapper.orderStatus(stop.order.orderId, 'Cancelled', Decimal(0), Decimal(100), Decimal(0),
                             stop.order.permId, 0, Decimal(0), OWN, '')
    again = await _approve(d, 100, owner='orb_aaa', intent='the-exit')

    assert again.is_success(), again.error
    assert _wire(d, before) == ([stop.order.orderId], [('SELL', Decimal(100), 'MKT')])
    assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['STP', 'TRAIL', 'LMT'])
async def test_a_protective_order_whose_predecessors_cancel_is_not_confirmed(desk, kind):
    d = desk()
    stop = await d.protect(AAA, 100, owner='')
    _the_broker_holds_back_cancel_confirmations(d)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind=kind)

    assert not result.is_success() and REFUSAL in str(result.error), result.error
    assert _wire(d, before) == ([stop.order.orderId], [])
    assert stop.orderStatus.status == 'PendingCancel'
    assert _filed(d) == ('RETRYABLE', 0)


# ---------------------------------------------------------------------------
# An own stop is put back after an IB rejection exactly as before
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_an_own_stop_is_put_back_after_a_rejected_replacement_beside_another_clients_staged_order(desk):
    """The operator's stop (60) and client 9's staged order (40); a trailing
    stop for 100 replaces both and IB rejects it. The operator's stop goes
    back as it always did: SELL 60 STP."""
    d = desk()
    stop = await d.protect(AAA, 60, owner='')
    await _staged_by_client_9(d, 40)
    _the_broker_rejects(d, 'TRAIL')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    assert not result.is_success() and 'IB REJECTED protective TRAIL' in str(result.error), result.error
    cancels, placed = _wire(d, before)
    assert stop.order.orderId in cancels
    assert placed[:1] == [('SELL', Decimal(100), 'TRAIL')]
    assert ('SELL', Decimal(60), 'STP') in placed[1:], placed
    assert 'Previous protective order(s) re-placed as' in result.error
    # The one frame the unit takes away: the copy of client 9's order
    # (SELL 40 LMT under MMR's name). Stated per tree, so that this file
    # runs on both.
    import trader.trading.executioner as executioner
    copies = [order for order in placed[1:] if order[2] == 'LMT']
    if hasattr(executioner, 'CancelRequestForAnotherClientsOrder'):
        assert copies == [], f'a copy of API client 9\'s order was placed: {copies}'
    else:
        assert [order[:1] + order[2:] for order in copies] == [('SELL', 'LMT')], placed


# ---------------------------------------------------------------------------
# State 3 (the words of decision 158): the owner's own order, not yet acknowledged
# ---------------------------------------------------------------------------

def _ib_does_not_acknowledge(d, kind):
    forward = d.ib.client.conn.sendMsg

    def answering(frame):
        message_id, payload = _decode(frame)
        if message_id == PLACE_ORDER:
            request = PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
            if request.order.orderType == kind:
                d.gateway.frames.append(frame)
                d.gateway.requests.append(message_id)
                d.gateway.placed.append(request)
                return None
        return forward(frame)

    d.ib.client.conn.sendMsg = answering


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', ['a plain close', 'a partial close', 'a position-crossing order', 'the direct door',
                                   'a strategy\'s close', 'a protective stop'])
async def test_an_exit_behind_its_owners_own_unacknowledged_order_is_deferred_as_before(desk, exit_):
    """The owner's SELL 100 limit has been written and IB has said nothing
    about it yet. The journal entry and the working order are both counted
    (decision 158 is the owner's), so every exit of that owner is DEFERRED
    and nothing reaches the broker. The unit changes the words of that
    deferral and nothing else."""
    d = desk()
    owner = 'orb_aaa' if exit_ == 'a strategy\'s close' else ''
    _ib_does_not_acknowledge(d, 'LMT')
    sent = await d.trader.place_standalone_order(AAA, 'SELL', 100, 'LMT', limit_price=12.5, order_ref=owner)
    _require(sent.is_success() and sent.obj.orderStatus.status == 'PendingSubmit',
             f'premise: the limit was written and has no status yet ({sent.error})')
    before = len(d.gateway.placed)

    if exit_ == 'the direct door':
        result = await _direct(d, 100)
    elif exit_ == 'a protective stop':
        result = await d.exit(AAA, 100, owner, kind='STP')
    else:
        quantity = {'a partial close': 40, 'a position-crossing order': 150}.get(exit_, 100)
        result = await _approve(d, quantity, owner=owner or 'global')

    error = str(result.error)
    assert not result.is_success() and 'DEFERRED: SELL' in error and 'not placed: all 100 held are reserved by' in error
    assert _wire(d, before) == ([], [])
    assert sent.obj.orderStatus.status == 'PendingSubmit'
    assert _filed(d) == ('RETRYABLE', 0)
    assert getattr(result, 'not_submitted', False) is True
