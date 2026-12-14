"""Decision 158 (BUG-209), the words only: an exit put off behind the
caller's OWN order that IB has not acknowledged yet says so.

Every order is written into the server's journal before it is sent, so that
a send whose outcome is unknown still holds its shares. Until IB's first
status for the order arrives, the journal entry and the working order itself
are both counted. Measured on the wire harness (real Trader, chokepoint,
coordinator, journal and tracker over a real ib_async session): 100 held,
the operator's SELL 100 limit just sent and not yet acknowledged, then
SELL 40 at market - the close is answered

    DEFERRED: SELL 40 not placed: all 100 held are reserved by working
    reductions owned elsewhere [] and 100 by unconfirmed earlier sends
    (unconfirmed sends: .../7/100 (100); inspect them with `mmr
    reservations`; once the broker confirms a send never reached IB, release
    it with `mmr reservations settle ...`); that owner must retire them ...

It blames an owner who is not there and points the operator at releasing a
reservation that is simply waiting for its acknowledgement.

Whether the entry should be counted once is the owner's (decision 158), and
NOTHING about the sums changes here: the close is deferred exactly as
before, nothing reaches the broker, the request is filed as before. Only the
words: the deferral names the order, says it is waiting for IB's
acknowledgement and that the request can be repeated, and no longer points
at `mmr reservations settle` for it. Any other deferral - another owner's
order, a send that is in no working order - reads as it did.
"""
import asyncio
from decimal import Decimal

import pytest
from ib_async._pb import PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER
from test_coordination_wire_identity import AAA, OWN, _decode, _require, desk  # noqa: F401  (``desk`` is a fixture)

FILING_WORDS = ('UNKNOWN:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                'risk gate', 'margin', 'leverage')


def _ib_does_not_acknowledge(d, kind):
    """An order of this kind is written and IB says nothing about it (yet)."""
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


async def _an_own_limit_just_sent(d, quantity=100):
    _ib_does_not_acknowledge(d, 'LMT')
    result = await d.trader.place_standalone_order(AAA, 'SELL', quantity, 'LMT', limit_price=12.5, order_ref='')
    _require(result.is_success(), f'premise: the limit was sent ({result.error})')
    trade = result.obj
    _require(trade.orderStatus.status == 'PendingSubmit' and trade.order.clientId == OWN,
             f'premise: the limit has no status from IB yet ({trade.orderStatus.status})')
    return trade


@pytest.mark.asyncio
async def test_an_exit_behind_the_callers_own_unacknowledged_order_names_it(desk):
    d = desk()
    limit = await _an_own_limit_just_sent(d)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 40, 'global')

    error = str(result.error)
    # deferred exactly as before: nothing reaches the broker, filed as before
    assert not result.is_success() and error.startswith('DEFERRED: SELL 40 not placed: all 100 held are reserved by')
    assert d.gateway.cancels == [] and d.gateway.placed[before:] == []
    assert limit.orderStatus.status == 'PendingSubmit'
    row = d.trader.server_order_journal().get('the-exit')
    assert (row['status'], row['orders']) == ('RETRYABLE', []) and result.not_submitted is True
    # the words
    assert 'owned elsewhere' not in error and 'that owner must retire' not in error, error
    assert f"this owner's own working order(s) [{limit.order.orderId} (100, intent " in error, error
    assert 'which IB has not acknowledged yet' in error and 'repeat the request' in error, error
    assert 'reservations settle' not in error, error
    assert '100 by unconfirmed earlier sends' in error, error
    assert [word for word in FILING_WORDS if word in error] == [], error


@pytest.mark.asyncio
async def test_the_repeat_goes_through_once_ib_has_acknowledged_the_order(desk):
    """What the deferral promises. The limit is acknowledged; the same close,
    repeated, replaces it (it is the operator's own): one cancel, one order."""
    d = desk()
    limit = await _an_own_limit_just_sent(d)
    first = await d.exit(AAA, 40, 'global')
    _require(not first.is_success() and 'DEFERRED' in str(first.error), f'premise: {first.error}')
    before = len(d.gateway.placed)

    d.ib.wrapper.orderStatus(limit.order.orderId, 'Submitted', Decimal(0), Decimal(100), Decimal(0),
                             500000 + limit.order.orderId, 0, Decimal(0), OWN, '')
    await asyncio.sleep(0)
    again = await d.exit(AAA, 40, 'global')

    assert again.is_success(), again.error
    assert d.gateway.cancels == [limit.order.orderId]
    assert [(r.order.action, Decimal(r.order.totalQuantity), r.order.orderType) for r in d.gateway.placed[before:]] == [
        ('SELL', Decimal(40), 'MKT')]


@pytest.mark.asyncio
async def test_control_a_deferral_behind_another_owners_order_reads_as_it_did(desk):
    d = desk()
    stop = await d.protect(AAA, 100, owner='orb_other')

    result = await d.exit(AAA, 40, 'global')

    assert not result.is_success()
    assert (f'DEFERRED: SELL 40 not placed: all 100 held are reserved by working reductions owned elsewhere '
            f'[{stop.order.orderId} (owner orb_other)]; that owner must retire them (or cancel them explicitly) '
            f'before this close') in str(result.error), result.error


@pytest.mark.asyncio
async def test_control_a_send_that_is_in_no_working_order_still_names_the_way_to_release_it(desk):
    """An unconfirmed send whose order is NOT working (here: its Trade is
    gone from the session) is not "waiting for an acknowledgement": the
    deferral reads as it did, with the reservation tooling."""
    d = desk()
    limit = await _an_own_limit_just_sent(d)
    d.trader._execution_history_ready = False       # as after a reconnect: absence proves nothing yet
    del d.ib.wrapper.trades[(OWN, limit.order.orderId)]
    _require(d.believed_working(AAA) == [], f'premise: no working order ({d.believed_working(AAA)})')

    result = await d.exit(AAA, 40, 'global')

    error = str(result.error)
    assert not result.is_success() and 'DEFERRED' in error, error
    assert "this owner's own working order" not in error, error
    assert 'unconfirmed earlier sends' in error and 'reservations settle' in error, error
