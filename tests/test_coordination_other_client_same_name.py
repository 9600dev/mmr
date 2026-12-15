"""An exit beside another client's order under its own owner name: what the
code does for the exit, and for a working stop of ours, in the books where
the fix first built for BUG-11 changed it.

DECIDED 2026-12-13 (owner decision 12: "They hold their shares: never
cancelled by MMR; an MMR exit deferred or cut down around them ...; identity
by client+order id or permId") and built as fix unit D38. The four kinds of
book below are states F5a, C7, F5b / C9 and F3 of that unit's brief, and each
test now states what the decision makes of it; the text from "AS IT WAS
WRITTEN" on is the record of why they were written and what they said before.

AS IT WAS WRITTEN: pinned as found, pending the owner's decision 3 ("orders
this client did not place").

BUG-11 -- reduction coordination picks the orders it may displace by owner
name alone, so an order ANOTHER API client placed under that name is sent a
cancel, which IB applies to our own order of that number -- is pinned as
strict xfails in ``tests/test_coordination_wire_identity.py`` and in section
5 of ``tests/invariants/test_reduction_coordination_books.py``.

A fix was built for it in 2026-12 (fix unit U08, the commit "reduction
coordination cancels only orders this client placed": "own" is the exit's
owner class AND an order this client placed; another client's order under
the exit's name holds its shares like any order owned elsewhere, so the exit
is DEFERRED naming it, or goes out for what it leaves free) and WITHDRAWN
after an adversarial review, by a revert. The review drove the tree before
the fix and the tree with it on identical inputs: nothing differed for a
book without such an order, and the stray cancel was gone wherever there had
been one. But in four kinds of book the fix changed what happens to an EXIT,
or to a WORKING STOP OF OURS, in ways its brief had not stated:

1. The session learns, while the exit is being coordinated, that the other
   client's order has ended (a status pushed to a master client, a
   completed-orders reply, an execution snapshot replaying broker history).
   Today the close is SENT in that pass. The fix deferred it once; it went
   out on the retry (for an executor exit five seconds later, or more).
2. The other client's order is reported staged: PendingSubmit, never
   transmitted. Today the close is SENT in full. The fix deferred it for as
   long as that order was listed.
3. The connect-time read lists the other client's order BEFORE our stop from
   an earlier session, and the other order holds part of the position. Today
   the pass fails on the other client's order and OUR STOP STAYS WORKING.
   The fix cancelled our stop and sent the exit for what the other order
   left free (when the exit was a new stop: for fewer shares than the stop
   it replaced).
4. The same row order when, once our stop has been cancelled, nothing turns
   out to be free or the position cannot be read. Today our stop stays
   working. With the fix it was cancelled and NOTHING was sent.

"An exit is never refusable" is a pointwise rule: a fix may not refuse or
delay an exit that today's code sends, nor cancel a working protective order
that stays working today. Whether these four are an acceptable price for
never cancelling an order this client did not place is the owner's to say,
together with the rest of decision 3 (how other clients' orders are counted
and how fresh MMR's view of them must be). Until then each is stated here as
what the code does today, on the real stack over a real ib_async session
(``tests/ib3_harness`` under the wire harness of
``test_coordination_wire_identity``).

What these tests deliberately do NOT state is the cancel today's code writes
for the other client's order on the way. That is the defect, and its pins
are the strict xfails named above. The tests of 1, 3 and 4 pass with or
without that cancel (checked against a coordinator that waits behind the
order without asking for its cancel): none of them is a reason to keep it.
2 is different. There today's send exists only BECAUSE the cancel is asked
for, so no fix that stops asking can keep that send without also deciding
what an order another client has staged counts for.

Each test of 1 to 4 FAILS on the withdrawn fix, and its docstring says what
was measured there on the same inputs. Whoever lands a fix for BUG-11
rewrites these to the behaviour the owner decided, in that change, and says
so: they are neither to be satisfied by accident nor deleted as out of date.
The last test is a comparison that holds on both trees.

Every book here needs a second API client placing orders on the account
under one of MMR's owner names (a blank orderRef counts as the operator's).
That is not a supported configuration.
"""
import asyncio
from decimal import Decimal

import pytest
from ib_async.order import OrderState

from test_coordination_wire_identity import (  # noqa: F401  (``desk`` is a fixture)
    AAA, BBB, OTHER_CLIENT, OWN, REQ_ALL_OPEN_ORDERS, REQ_COMPLETED_ORDERS, TWS, _decode, _require, desk)

THEIRS, OURS = 55, 12        # order numbers: client 9's order, and this client's stop from an earlier session


def _written(d, since=0):
    """(side, quantity, order type) of each PlaceOrderRequest written after
    ``since``. Quantities compare as numbers: the wire carries '100.0' for an
    exit the coordinator re-sized and '100' for one it left alone."""
    return [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
            for request in d.gateway.placed[since:]]


def _once_coordination_has_begun(d, happen):
    """Arrange for ``happen`` to run ONCE, on the event loop's next turn after
    reduction coordination has begun for the exit under test.

    Coordination begins by asking the trader how much unconfirmed earlier
    sends still hold (``unobserved_reduction_quantity``, which nothing else
    awaits), and runs from that answer to its first wait without yielding.
    So ``happen`` runs at the coordinator's first wait -- today, the first
    poll of the cancel wait -- and never before the book has been read.

    Nothing here depends on a cancel being written: a coordinator that waited
    behind the order without cancelling it would be told at the same moment,
    and one that answers without waiting has answered before ``happen`` runs.
    Returns a list that is non-empty once coordination has begun."""
    asked = d.trader.unobserved_reduction_quantity
    begun = []

    async def asking(contract, action):
        answer = await asked(contract, action)
        if not begun:
            begun.append(True)
            asyncio.get_running_loop().call_soon(happen)
        return answer

    d.trader.unobserved_reduction_quantity = asking
    return begun


def _position_unreadable_once_a_cancel_is_confirmed(d):
    """From the coordinator's SECOND question on, the position cannot be read.

    It asks for unconfirmed sends at the start, and again when every cancel
    it wrote has been confirmed; the position read that follows is the one
    that sizes the exit."""
    asked = d.trader.unobserved_reduction_quantity
    position = d.trader._signed_position
    questions = []

    async def asking(contract, action):
        questions.append(action)
        return await asked(contract, action)

    d.trader.unobserved_reduction_quantity = asking
    d.trader._signed_position = lambda conid: None if len(questions) >= 2 else position(conid)


def _completed_orders_are_answered_with(d, order):
    """From now on IB answers a completed-orders request with ``order``,
    reported Cancelled: its owner cancelled it, and nothing was pushed to us."""
    forward = d.ib.client.conn.sendMsg

    def answering(frame):
        message_id, _payload = _decode(frame)
        if message_id != REQ_COMPLETED_ORDERS:
            return forward(frame)
        d.gateway.frames.append(frame)
        d.gateway.requests.append(message_id)
        loop = asyncio.get_running_loop()
        loop.call_soon(d.ib.wrapper.completedOrder, AAA, order, OrderState(status='Cancelled'))
        loop.call_soon(d.ib.wrapper.completedOrdersEnd)
        return None

    d.ib.client.conn.sendMsg = answering


# ---------------------------------------------------------------------------
# 1. The session learns, while the exit is coordinated, that the order ended
# ---------------------------------------------------------------------------

_PUSHED, _COMPLETED, _REPLAYED = (
    'a status pushed to this client', 'a completed-orders reply', 'an execution snapshot replaying broker history')


@pytest.mark.asyncio
@pytest.mark.parametrize('how', [_PUSHED, _COMPLETED, _REPLAYED])
async def test_today_a_close_is_sent_in_the_pass_that_learns_the_other_clients_order_has_ended(desk, how):
    """Client 9's SELL 100 #55 (blank orderRef, so the operator's class) holds
    the whole position when the operator's close begins. While the close is
    being coordinated the session learns that the order has ended:

    * its status is pushed to this client (IB does that for a master client;
      none is configured);
    * a completed-orders reply lists it;
    * the executor's ``execution_snapshot`` RPC runs while the lifecycle
      tracker says a broker replay is required (as after a replay that timed
      out): production code asks IB for completed orders, and the answer
      lists the order, which its owner cancelled after our connect-time read.
      Nothing is poked into ib_async on this route.

    The close is sent, in full, in that same pass: one SELL 100 MKT.

    Until the second half of D37 (owner decision 12) it followed a cancel
    written for #55, with client 9's order recorded as the protection the
    close displaced. Now the close does not fit behind an order this client
    did not place, so every client's open orders are read again BEFORE
    anything is cancelled; the news arrives during that read (or is that
    read's answer), the pass starts again with nothing competing, and the
    close goes out with no cancel written for anybody's order. (State F5a
    of D38: an order that has ended before the re-read stops holding its
    shares and the close is sent in that pass; one that is still listed is
    owned elsewhere and the close is DEFERRED behind it.)

    The withdrawn fix answered at once, before the news could arrive:
    'DEFERRED: SELL 100 not placed: all 100 held are reserved by working
    reductions owned elsewhere [55 (owner operator, placed by API client
    9)]', nothing written; the close went out on the retry. Its brief named
    the first route only."""
    d = desk()
    # Long enough that a busy machine cannot make the news late. The
    # coordinator leaves its wait as soon as it sees the order ended.
    d.trader.executioner._cancel_wait_timeout = 2.0
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS)
    await d.connect_time_read()
    trade = d.ib.wrapper.trades[(OTHER_CLIENT, THEIRS)]
    _require(d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS)] and (OWN, THEIRS) not in d.ib.wrapper.trades,
             f'premise: client 9\'s #{THEIRS} is believed working and we have no order of that number '
             f'({d.believed_working(AAA)})')
    snapshots = []

    if how == _REPLAYED:
        d.gateway.ends_elsewhere(theirs)                 # cancelled by its owner; we are told nothing
        _completed_orders_are_answered_with(d, theirs)

        def learn():
            d.trader.order_tracker.begin_replay()
            snapshots.append(asyncio.get_running_loop().create_task(d.trader.execution_snapshot()))
    else:
        def learn():
            d.gateway.ends_elsewhere(theirs)
            if how == _PUSHED:
                d.ib.wrapper.orderStatus(THEIRS, 'Cancelled', Decimal(0), Decimal(0), Decimal(0), theirs.permId, 0,
                                         Decimal(0), OTHER_CLIENT, '')
            else:
                d.ib.wrapper.completedOrder(AAA, theirs, OrderState(status='Cancelled'))

    begun = _once_coordination_has_begun(d, learn)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')
    for snapshot in snapshots:
        await asyncio.wait_for(snapshot, 20)

    _require(begun, 'premise: coordination began for this close (it asked for unconfirmed sends)')
    assert result.is_success(), (
        f'the close was not sent in the pass in which the session learned that client 9\'s order had ended: '
        f'{result.error}')
    assert _written(d, before) == [('SELL', 100, 'MKT')]
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100
    # ... after one all-clients read and no cancel (D37, rule 3: the read comes before any cancel).
    assert d.gateway.cancels == [] and d.gateway.requests.count(REQ_ALL_OPEN_ORDERS) == 2, (
        d.gateway.cancels, d.gateway.requests)
    # ... and it was sent for the reason this case is about, not for another.
    _require(trade.orderStatus.status == 'Cancelled'
             and (how != _REPLAYED or REQ_COMPLETED_ORDERS in d.gateway.requests),
             f'premise: the session was told, by this route, that client 9\'s order had ended '
             f'({trade.orderStatus.status}, requests {d.gateway.requests})')


# ---------------------------------------------------------------------------
# 2. The other client's order is staged: PendingSubmit, never transmitted
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('number', ['a number of its own', 'the number of our BBB stop'])
async def test_a_close_waits_behind_an_order_another_client_has_staged_but_not_transmitted(desk, number):
    """Client 9's SELL 100 (blank orderRef) is reported PendingSubmit with
    ``transmit`` off: staged in TWS, not sent to an exchange. (ib_async
    decodes ``transmit`` when the field is present; whether a gateway reports
    another client's staged order this way is not established: paper
    measurement M-C3.)

    State C7 of D38 - NOT covered by the owner's answer; built as the letter
    of it ("they hold their shares"): the order is one this client did not
    place and it is listed, so the operator's close is DEFERRED naming it,
    nothing is written, and our BBB stop of the same number is untouched.
    The close waits for as long as the staged order is listed.

    Until D38 the close was SENT in full. It got there because ib_async marks
    an order ``Cancelled`` LOCALLY when asked to cancel one that is
    PendingSubmit and was never transmitted, so the coordinator believed its
    own cancel at once -- a cancel that named client 9's number on OUR
    connection; when that number was also our BBB stop's, it was the BBB
    stop that was cancelled (BUG-11)."""
    d = desk()
    bbb_stop = await d.protect(BBB, 50, owner='orb_bbb')
    order_id = THEIRS if number == 'a number of its own' else bbb_stop.order.orderId
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=order_id, status='PendingSubmit')
    theirs.transmit = False
    await d.connect_time_read()
    staged = d.ib.wrapper.trades[(OTHER_CLIENT, order_id)]
    _require(staged.order.transmit is False and staged.orderStatus.status == 'PendingSubmit'
             and d.believed_working(AAA) == [(OTHER_CLIENT, order_id)],
             f'premise: client 9\'s staged order #{order_id} is believed working ({staged.orderStatus.status}, '
             f'transmit {staged.order.transmit}, {d.believed_working(AAA)})')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success() and str(result.error).startswith('DEFERRED: SELL 100 not placed'), result.error
    assert f'[{order_id} (owner operator) placed by API client {OTHER_CLIENT}]' in result.error, result.error
    assert _written(d, before) == [] and d.gateway.cancels == []
    assert bbb_stop.orderStatus.status == 'PreSubmitted' and staged.orderStatus.status == 'PendingSubmit'


# ---------------------------------------------------------------------------
# 3 and 4. Client 9's order is listed BEFORE our stop from an earlier session
# ---------------------------------------------------------------------------

async def _their_order_listed_before_our_earlier_stop(d, their_owner, their_size, our_size, manual=None):
    """The connect-time read reports client 9's order #55, then this client's
    stop #12 from an earlier session (the operator's), then -- if asked for --
    a manual TWS stop that has no order id. Returns our stop's Trade."""
    d.gateway.other_order(AAA, 'SELL', their_size, order_id=THEIRS, owner=their_owner)
    d.gateway.other_order(AAA, 'SELL', our_size, client_id=OWN, order_id=OURS, owner='', order_type='STP')
    if manual:
        d.gateway.other_order(AAA, 'SELL', manual, client_id=TWS, order_id=0, owner='', order_type='STP')
    await d.connect_time_read()
    mine = d.ib.wrapper.trades[(OWN, OURS)]
    rows = [(trade.order.clientId, trade.order.orderId) for trade in d.trader.working_trades(AAA)]
    _require(rows[:2] == [(OTHER_CLIENT, THEIRS), (OWN, OURS)] and mine.orderStatus.status == 'Submitted',
             f'premise: client 9\'s order is listed before our working stop ({rows}, {mine.orderStatus.status})')
    return mine


# (their size, our stop's size, a manual order without an order id, the exit, the position read fails):
# the cancels written, the orders written, and how the answer begins (None: it succeeds)
_OUR_STOP_IS_LISTED_SECOND = {
    'a-close-beside-theirs-40-and-our-stop-100': (
        (40, 100, None, 'MKT', False), ([OURS], [('SELL', 60, 'MKT')], None)),
    'a-new-stop-beside-theirs-40-and-our-stop-100': (
        (40, 100, None, 'STP', False), ([OURS], [('SELL', 60, 'STP')], None)),
    'a-close-beside-theirs-60-our-stop-50-and-a-manual-order-40': (
        (60, 50, 40, 'MKT', False), ([], [], 'DEFERRED: SELL 100 not placed')),
    'a-close-and-the-position-is-unreadable-once-a-cancel-is-confirmed': (
        (40, 100, None, 'MKT', True), ([OURS], [], 'UNKNOWN: broker inventory unreadable after cancellation')),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('book,expected', list(_OUR_STOP_IS_LISTED_SECOND.values()),
                         ids=list(_OUR_STOP_IS_LISTED_SECOND))
async def test_our_stop_listed_after_another_clients_order_under_the_same_name_gives_way_only_for_free_shares(
        desk, book, expected):
    """The connect-time read lists client 9's order (#55, blank orderRef)
    BEFORE this client's stop from an earlier session (#12, the operator's):
    possible for every own GTC stop after a reconnect. An operator exit for
    the whole position needs room from both.

    State F5b of D38 (owner decision 12: "cut down around them"). Client 9's
    order is owned elsewhere whatever its name: it holds its shares and no
    cancel is ever written for it.

    * a close, theirs 40 / ours 100: 60 are free once our stop gives way -
      CancelOrderRequest(12), then SELL 60 MKT;
    * a new stop through `protect`, same book: CancelOrderRequest(12), then
      SELL 60 STP -- our protection goes from 100 shares to the 60 that
      client 9's order leaves;
    * a close, theirs 60 / ours 50 / a manual stop for 40 that has no order
      id: the two orders this client did not place hold all 100, so the
      close is DEFERRED naming both BEFORE any cancel and our stop stays
      working;
    * a close, theirs 40 / ours 100, the position unreadable once a cancel
      has been confirmed: CancelOrderRequest(12), then 'UNKNOWN: broker
      inventory unreadable after cancellation' -- our stop gone, nothing
      sent, and the answer names the stop. State C9 of D38, NOT covered by
      the owner's answer: the standing rule for a failure after a cancel
      (reported; only an IB rejection restores).

    Until D38 the coordinator came to client 9's order first, wrote a cancel
    for its number under OUR client id, failed on it after 8 s and never
    reached our stop: in all four books no cancel named #12 and nothing was
    sent."""
    (their_size, our_size, manual, kind, unreadable), (cancels, written, begins) = book, expected
    d = desk()
    mine = await _their_order_listed_before_our_earlier_stop(d, '', their_size, our_size, manual)
    if unreadable:
        _position_unreadable_once_a_cancel_is_confirmed(d)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global', kind=kind)

    assert d.gateway.cancels == cancels, (
        f'CancelOrderRequests {d.gateway.cancels}, orders written {_written(d, before)}: {result.error}')
    assert _written(d, before) == written
    assert mine.orderStatus.status == ('Cancelled' if cancels else 'Submitted')
    if begins is None:
        assert result.is_success(), result.error
    else:
        assert not result.is_success() and str(result.error).startswith(begins), result.error
    if begins and begins.startswith('DEFERRED'):
        assert (f'[{THEIRS} (owner operator) placed by API client {OTHER_CLIENT}, '
                'manual order (permId ') in result.error, result.error
    if begins and begins.startswith('UNKNOWN'):
        assert f'[{OURS}]' in result.error, f'the answer does not name our cancelled stop: {result.error}'


# ---------------------------------------------------------------------------
# The comparison: the neighbouring books, the same on both trees
# ---------------------------------------------------------------------------

_NEIGHBOURS = {
    'theirs-is-another-owners-and-the-position-is-unreadable': ('orb_theirs', 40, 100, None, False, True),
    'theirs-has-the-same-name-and-is-listed-after-our-stop': ('', 40, 100, None, True, True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('their_owner,their_size,our_size,manual,ours_first,unreadable', list(_NEIGHBOURS.values()),
                         ids=list(_NEIGHBOURS))
async def test_as_found_in_the_neighbouring_books_our_stop_is_cancelled_and_nothing_is_sent(
        desk, their_owner, their_size, our_size, manual, ours_first, unreadable):
    """PINNED AS FOUND, not endorsed -- and the same on the withdrawn fix.

    What that fix did in case 4 of the list at the top (cancel our stop,
    then find that the position cannot be read) is what the code already
    does one book over: beside client 9's order of ANOTHER owner, and beside
    one under the exit's own name that is listed AFTER our stop. State C9 of
    D38: not covered by the owner's answer, the standing rule.

    (The third neighbour this test had - theirs another owner's 60, our
    stop 50 and a manual stop for 40 without an order id, where our stop was
    cancelled and the recount then found nothing free - is state F3 of D38
    and is the test below: nothing is free BEFORE any cancel now.)

    * theirs is another owner's (40), then our stop (100), and the position
      cannot be read once the cancel is confirmed: our stop is cancelled;
    * our stop (100, placed this session), THEN theirs under the same name
      (40), the position unreadable once a cancel is confirmed: our stop is
      cancelled, and the pass fails on the position read. (Until D38 it
      failed on client 9's order, after a cancel written for its number:
      BUG-11.)

    In each of them no order is written, and the answer is UNKNOWN (the
    book has been touched), never a clean refusal."""
    d = desk()
    if ours_first:
        mine = await d.protect(AAA, our_size, owner='')
        d.gateway.other_order(AAA, 'SELL', their_size, order_id=THEIRS, owner=their_owner)
        await d.connect_time_read()
        rows = [(trade.order.clientId, trade.order.orderId) for trade in d.trader.working_trades(AAA)]
        _require(rows == [(OWN, mine.order.orderId), (OTHER_CLIENT, THEIRS)],
                 f'premise: our stop is listed before client 9\'s order ({rows})')
    else:
        mine = await _their_order_listed_before_our_earlier_stop(d, their_owner, their_size, our_size, manual)
    if unreadable:
        _position_unreadable_once_a_cancel_is_confirmed(d)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success() and 'UNKNOWN' in result.error, result.error
    assert _written(d, before) == []
    assert mine.order.orderId in d.gateway.cancels and mine.orderStatus.status == 'Cancelled'


@pytest.mark.asyncio
async def test_beside_orders_this_client_did_not_place_that_hold_everything_our_stop_is_not_cancelled(desk):
    """State F3 of D38. Client 9's order of another owner (60), then our
    earlier-session stop (50) and a manual stop for 40 that has no order id:
    the two orders this client did not place hold all 100 shares.

    Until D38 the first pass did not see the manual order: our stop was
    cancelled, the recount (which did see it) found nothing free, and the
    answer was 'UNKNOWN: reduction already filled or reserved' -- our stop
    gone and nothing sent. Now the close is DEFERRED before any cancel,
    naming both orders, and our stop stays working (owner decision 12: "an
    MMR exit deferred or cut down around them")."""
    d = desk()
    mine = await _their_order_listed_before_our_earlier_stop(d, 'orb_theirs', 60, 50, 40)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success() and str(result.error).startswith('DEFERRED: SELL 100 not placed'), result.error
    assert f'{THEIRS} (owner orb_theirs) placed by API client {OTHER_CLIENT}' in result.error, result.error
    assert 'manual order (permId ' in result.error and 'UNKNOWN' not in result.error, result.error
    assert result.error.count('MMR never cancels an order it did not place: cancel it where it was placed') == 1
    assert _written(d, before) == [] and d.gateway.cancels == []
    assert mine.orderStatus.status == 'Submitted'
