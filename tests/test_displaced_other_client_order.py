"""BUG-217: an order this client did not place is never recorded as an exit
MMR cancelled, never re-placed by the put-back, and never reported as
cancelled.

To make room for a new exit, reduction coordination cancels the caller's own
working exits and keeps a record of them, so that a replacement IB rejects
can put them back (``Trader._restore_displaced``) and a replacement that goes
out can name them (``describe_displaced``). "The caller's own" is decided by
owner NAME, and a blank ``orderRef`` counts as the operator's: an order
another API client placed with a blank reference is picked too. The cancel
MMR writes for it carries a bare order number on MMR's own connection and
cannot reach that client's order (BUG-11, pinned in
``tests/test_coordination_wire_identity.py``, and NOT changed here: which
cancels are written, and when, is the owner's decision 12).

What was wrong is what happened AFTER such a "cancel" was believed - because
the order was only staged (ib_async marks a PendingSubmit order that was
never transmitted ``Cancelled`` locally), or because the session learned
inside the wait that its owner had ended it. The order joined the record of
exits MMR cancelled:

* a `protect` whose replacement IB then rejected "restored" it: a live copy
  of the other client's order, placed as MMR's own (measured: client 9 has
  SELL 100 LMT 12.5 staged, the operator's trailing stop is rejected, MMR
  sends SELL 100 LMT 12.5 under its own name - 200 shares of sells against
  100 held - and answers "Previous protective order(s) re-placed as [101]");
* a `protect` that was accepted answered "cancelled working LMT SELL 100 AAA
  ... (order 55)" while that order was still at the broker.

Now: the record holds such an order as what it is (a cancel request written
for another client's order number), the put-back refuses it and says that
order N belongs to API client M and was not re-placed, and the success reply
says that a cancel request was sent for order number N and cannot reach API
client M's order.

Since unit D38 (owner decision 12; integration, batch 13) coordination no
longer writes that cancel at all: an order this client did not place holds
its shares, and an exit or a protective order that does not fit beside it is
DEFERRED before anything is written. The three tests that drove the staged
book through a placement state that now (the comment in each says what it
held before). The rules above are still held directly - the put-back,
``describe_displaced``, ``_account_for_displaced`` - and by the book in which
the other client's order ends during the re-read.

Everything here runs the real ``Trader`` placement paths, chokepoint and
coordinator over a real ``ib_async`` session (the wire harness of
``tests/test_coordination_wire_identity.py``). The last tests are the
controls: an own stop is cancelled, recorded, named and put back exactly as
before, and a client id that cannot be read keeps the rule there was.
"""
import asyncio
from decimal import Decimal

import pytest
from ib_async._pb import PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER
from test_coordination_other_client_same_name import _once_coordination_has_begun
from test_coordination_wire_identity import (  # noqa: F401  (``desk`` is a fixture)
    AAA, OTHER_CLIENT, OWN, _decode, _require, desk)
from trader.trading.executioner import (
    CancelRequestForAnotherClientsOrder, describe_displaced)

THEIRS = 55          # client 9's order number; this client has no order of that number


def _written(d, since=0):
    """(side, quantity, order type) of each PlaceOrderRequest written after ``since``."""
    return [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
            for request in d.gateway.placed[since:]]


def _the_broker_rejects(d, kind):
    """From now on IB answers an order of this kind with error 201: rejected.
    (ib_async ends an order TWS has not accepted on it: status Cancelled.)"""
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


async def _staged_by_client_9(d):
    """Client 9's SELL 100 LMT 12.5 (blank orderRef, so the operator's class),
    reported PendingSubmit with ``transmit`` off: staged, not sent to an
    exchange. Returns the order."""
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, status='PendingSubmit')
    theirs.transmit = False
    await d.connect_time_read()
    staged = d.ib.wrapper.trades[(OTHER_CLIENT, THEIRS)]
    _require(staged.order.transmit is False and staged.orderStatus.status == 'PendingSubmit'
             and d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS)] and (OWN, THEIRS) not in d.ib.wrapper.trades,
             f'premise: client 9\'s staged order #{THEIRS} is believed working and we have no order of that '
             f'number ({staged.orderStatus.status}, {d.believed_working(AAA)})')
    return theirs


async def _working_and_ended_by_its_owner_during_our_wait(d):
    """Client 9's SELL 100 LMT 12.5 #55 is working when the operator's exit
    begins; while the exit waits for the cancel it wrote, the session is told
    that the order's owner ended it."""
    d.trader.executioner._cancel_wait_timeout = 2.0
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS)
    await d.connect_time_read()
    _require(d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS)] and (OWN, THEIRS) not in d.ib.wrapper.trades,
             f'premise: client 9\'s #{THEIRS} is believed working ({d.believed_working(AAA)})')

    def learn():
        d.gateway.ends_elsewhere(theirs)
        d.ib.wrapper.orderStatus(THEIRS, 'Cancelled', Decimal(0), Decimal(0), Decimal(0), theirs.permId, 0,
                                 Decimal(0), OTHER_CLIENT, '')

    return _once_coordination_has_begun(d, learn)


# ---------------------------------------------------------------------------
# A rejected `protect`: no copy of the other client's order is placed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', ['staged', 'its owner ended it during our wait'])
async def test_a_rejected_protect_never_places_a_copy_of_another_clients_order(desk, book):
    """The operator's trailing stop for the 100 held is rejected by IB. The
    order coordination "cancelled" to make room for it was client 9's: MMR
    writes ONE order (the trailing stop IB rejected) and no other - it used
    to send SELL 100 LMT under its own name - and the reply says whose
    order 55 is, not that it was re-placed."""
    d = desk()
    if book == 'staged':
        await _staged_by_client_9(d)
    else:
        begun = await _working_and_ended_by_its_owner_during_our_wait(d)
    _the_broker_rejects(d, 'TRAIL')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    _require(book == 'staged' or begun, 'premise: coordination began for this placement')
    if book == 'staged':
        # Integration, batch 13 (unit D38, owner decision 12: "They hold their shares: never cancelled by MMR;
        # an MMR exit deferred or cut down around them"; the owner's answer of 2026-12-15 that a protective
        # stop is no exception; the unit's plan, state C7: another client's STAGED order holds its shares by
        # the letter). Client 9's staged order holds all 100, so the trailing stop is DEFERRED before
        # anything is written: no cancel for order 55, no trailing stop for IB to reject, and so nothing to
        # put back. (This case held: the stop was placed, IB rejected it, and the reply said "order 55
        # belongs to API client 9 and was not re-placed".) What the test is about stands, and more simply:
        # MMR places no order at all, so no copy of client 9's.
        assert not result.is_success() and str(result.error).startswith('DEFERRED: SELL 100 not placed'), result.error
        assert _written(d, before) == [], (
            f'beside API client 9\'s staged order MMR placed {_written(d, before)}')
        assert d.gateway.cancels == []
    else:
        _require(not result.is_success() and 'IB REJECTED protective TRAIL' in str(result.error),
                 f'premise: the trailing stop was placed and IB rejected it ({result.error})')
        assert _written(d, before) == [('SELL', Decimal(100), 'TRAIL')], (
            f'after the rejection MMR placed {_written(d, before)[1:]}: a copy of API client 9\'s order as its own')
    assert 're-placed as' not in result.error, result.error
    if book == 'staged':
        # (batch 13, D38: the deferral names the order and who placed it, in the trader's words.)
        assert (f'reserved by working reductions owned elsewhere [{THEIRS} (owner operator) placed by API client '
                f'{OTHER_CLIENT}]') in result.error, result.error
        assert 'MMR never cancels an order it did not place' in result.error, result.error
    else:
        # Integration, batch 12 (unit D37b, decision 12, rule 3: "ONE all-clients open-order read is made -
        # before anything is cancelled"): the coordinator's first wait, where this case tells the session
        # that client 9 ended its order (``_once_coordination_has_begun``), is now that read and no longer
        # the cancel wait. Its answer no longer lists order 55, so nothing is cancelled for the trailing stop
        # and there is no order of client 9's for the reply to speak of. (This case held, as the staged one
        # still does: the reply says whose order 55 is.)
        assert f'order {THEIRS}' not in result.error, result.error
    assert 'UNPROTECTED' not in result.error, result.error      # nothing of ours was lost: none was cancelled


@pytest.mark.asyncio
async def test_the_put_back_refuses_a_record_that_carries_another_clients_id(desk):
    """The second line of defence, on its own: whatever the record was handed,
    ``_restore_displaced`` places nothing for an order whose client id is
    another client's, and does not count it as lost protection either."""
    d = desk()
    theirs = await _staged_by_client_9(d)
    before = len(d.gateway.placed)

    restored, lost = await d.trader._restore_displaced([(AAA, theirs, 100.0)])
    await asyncio.sleep(0)

    assert _written(d, before) == []
    assert (restored, lost) == ([], [])


# ---------------------------------------------------------------------------
# An accepted placement: the reply does not say the order was cancelled
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['TRAIL', 'MKT'])
async def test_an_accepted_exit_does_not_report_another_clients_order_as_cancelled(desk, kind):
    """`protect` (a trailing stop) and a close through `approve`, accepted, in
    the staged book. Client 9's order is still at the broker; the reply said
    "cancelled working LMT SELL 100 AAA limit 12.5 (order 55)". It now says
    what was done: a cancel request for that NUMBER, which cannot reach it."""
    d = desk()
    await _staged_by_client_9(d)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind=kind)

    # Integration, batch 13 (unit D38, owner decision 12; the unit's plan, state C7: "Another client's STAGED
    # order ... Today a close is sent beside it - by accident ... After, by the letter of 'they hold their
    # shares', it defers"; "No longer sent: any cancel request for an order another client placed"). The
    # exit is not accepted in this book any more: it is DEFERRED naming client 9's order, before anything is
    # written. (These five lines held: success; [('SELL', 100, kind)] written; cancels == [55], BUG-11; 200
    # working at the broker; one warning, "a cancel request was sent for order number 55; it cannot reach
    # API client 9's order ...".) What the test is about stands: nothing says order 55 was cancelled.
    assert not result.is_success() and str(result.error).startswith('DEFERRED: SELL 100 not placed'), result.error
    assert (f'reserved by working reductions owned elsewhere [{THEIRS} (owner operator) placed by API client '
            f'{OTHER_CLIENT}]') in result.error, result.error
    assert _written(d, before) == []                                         # no exit is written
    assert d.gateway.cancels == []                                           # ... and no cancel (BUG-11 is closed)
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100               # theirs is still there, alone
    warnings = list(result.warnings or [])
    assert not [line for line in warnings if line.startswith('cancelled working')], warnings
    assert warnings == [], warnings
    assert 'cancelled working' not in result.error and 'a cancel request was sent' not in result.error, result.error


def test_the_line_for_another_clients_order_is_not_the_line_for_a_cancelled_exit():
    """``describe_displaced`` on its own: one own stop, one entry of the other kind."""
    from trader.common.ib_compat import new_limit_order, new_stop_order
    mine = new_stop_order('SELL', 60, 8.25, orderId=12, clientId=OWN)
    theirs = new_limit_order('SELL', 40, 12.5, orderId=THEIRS, clientId=OTHER_CLIENT)

    lines = describe_displaced([(AAA, mine, 60.0), CancelRequestForAnotherClientsOrder((AAA, theirs, 40.0))])

    assert lines[0].startswith('cancelled working STP SELL 60 AAA stop 8.25 (order 12)')
    assert lines[1].startswith(f'a cancel request was sent for order number {THEIRS}; it cannot reach API client '
                               f'{OTHER_CLIENT}\'s order')
    assert 'cancelled working' not in lines[1]


# ---------------------------------------------------------------------------
# A failure that does not put anything back does not call it CANCELLED either
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_failure_that_restores_nothing_does_not_list_another_clients_order_as_cancelled(desk):
    """``_account_for_displaced(restore=False)`` is the sentence of every
    failed placement that re-places nothing: "Working exit order(s) [...]
    were CANCELLED ... and were NOT re-placed". Client 9's order was not
    cancelled; it is named for what it is."""
    d = desk()
    mine = await d.protect(AAA, 60, owner='')
    theirs = await _staged_by_client_9_beside(d, 40)
    record = [(AAA, mine.order, 60.0), CancelRequestForAnotherClientsOrder((AAA, theirs, 40.0))]

    text = await d.trader._account_for_displaced(record, 'AAA', restore=False, outcome_known=True)

    assert f'Working exit order(s) [{mine.order.orderId}] were CANCELLED' in text, text
    assert f'order {THEIRS} belongs to API client {OTHER_CLIENT} and was not re-placed' in text, text

    only_theirs = await d.trader._account_for_displaced(record[1:], 'AAA', restore=False, outcome_known=True)
    assert 'CANCELLED' not in only_theirs and str(THEIRS) in only_theirs, only_theirs


async def _staged_by_client_9_beside(d, quantity):
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, order_id=THEIRS, status='PendingSubmit')
    theirs.transmit = False
    await d.connect_time_read()
    return theirs


# ---------------------------------------------------------------------------
# Controls: nothing changes for an order this client placed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_control_an_own_stop_is_put_back_after_a_rejected_replacement(desk):
    d = desk()
    stop = await d.protect(AAA, 100, owner='')
    _the_broker_rejects(d, 'TRAIL')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    assert not result.is_success() and 'IB REJECTED protective TRAIL' in result.error, result.error
    assert d.gateway.cancels[:1] == [stop.order.orderId]
    assert _written(d, before) == [('SELL', Decimal(100), 'TRAIL'), ('SELL', Decimal(100), 'STP')]
    assert 'Previous protective order(s) re-placed as' in result.error, result.error
    assert 'belongs to API client' not in result.error


@pytest.mark.asyncio
async def test_control_an_own_stop_is_reported_cancelled_by_an_accepted_replacement(desk):
    d = desk()
    stop = await d.protect(AAA, 100, owner='')

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    assert result.is_success(), result.error
    (line,) = result.warnings
    # (the harness' gateway reports a cancelled order with nothing remaining)
    assert line.startswith('cancelled working STP SELL ') and f'(order {stop.order.orderId})' in line, line


@pytest.mark.asyncio
@pytest.mark.parametrize('own_id', [None, 'seven', True])
async def test_control_a_client_id_that_cannot_be_read_keeps_the_rule_there_was(desk, own_id):
    """The trader cannot say which API client it is (never the case on a
    constructed Trader; a stub may be). Nothing can then be told apart, and
    the record is kept as it always was: by owner name."""
    d = desk()
    await _staged_by_client_9(d)
    d.trader.trading_runtime_ib_client_id = own_id
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    # Integration, batch 13 (unit D38, owner decision 12, rule 2 of the unit: "An identity that cannot be read
    # - ... a trader that cannot state its own client id - is not 'placed by this client'": MMR cancels only
    # what it can show it placed). With no client id of its own to compare, the trader can show of no order
    # that it placed it: client 9's staged order holds its shares, the trailing stop is DEFERRED and nothing
    # is cancelled - so no record of a displaced order is made, by owner name or otherwise. (This held:
    # success, and one warning 'cancelled working LMT SELL 100 AAA limit 12.5 (order 55)'.) The name of the
    # test is kept for its id; the rule it was a control for has no case left to act on.
    assert not result.is_success() and str(result.error).startswith('DEFERRED: SELL 100 not placed'), result.error
    assert f'reserved by working reductions owned elsewhere [{THEIRS} (owner operator)]' in result.error, result.error
    assert _written(d, before) == [] and d.gateway.cancels == []
    assert [line.split(' — ')[0] for line in (result.warnings or [])] == []
