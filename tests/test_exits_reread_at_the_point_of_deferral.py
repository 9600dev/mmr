"""Exits at the point where they would be deferred or cut down behind an order
this client did not place: the all-clients open-order view is read again
there, and only there (owner decision 12, the rest of fix unit D37).

The first half of the unit gave the Trader a view of the orders this client
did not place - what the latest complete all-clients open-order answer of the
connection lists - and that view was refreshed only by a connect and by a
reconcile. An order of another client that ended between two such reads went
on holding its shares against every exit until the next one. This half makes
the read where the decision is taken:

  rule 3  the exit does not fit, and at least one competing order was not
          placed by this client: ONE all-clients read, before anything is
          cancelled; when its answer changes what competes, the pass starts
          again from its first read, once;
  rule 4  in every other pass no read is made: nothing placed elsewhere
          competes, or the exit fits;
  rule 5  a read that fails or does not complete in its bound changes
          nothing: the pass goes on with the view it had, and a DEFERRED
          answer says that the re-read did not complete;
  rule 7  the bound of the read is a term of the direct RPC's deadline
          (``tests/test_placement_deadline_real_trader.py``).

Every scenario below goes through the real stack over a real ib_async session
(the desk of ``tests/test_coordination_wire_identity.py``: the real ``Trader``
placement paths, the chokepoint, the coordinator, the reservation journal;
the broker a script that answers as IB does) and states what reached the
broker on the tree BEFORE this half (measured on a worktree of its base,
where this file runs unchanged with ``MMR_D37B_TREE=before``) and on the
tree with it. What may differ, and nothing else:

  * an exit that was DEFERRED, or cut down, behind an order of another
    client that has ended is sent, in full or around what is left ("so an
    order that has ended stops holding shares");
  * one all-clients request is written in a pass of rule 3, before any
    cancel ("after a fresh re-read of every client's open orders");
  * a DEFERRED answer after a re-read that did not complete says so ("If
    the re-read fails, today's view is used and the reply says so").

No exit that was sent before is missing, smaller or of another kind; no
cancel is written that was not written before.

With ONE exception, stated on its own (``SEEN_AT_THE_REREAD``): the answer of
that read also LISTS what another client has placed since the last
all-clients read, and from then on such an order holds its shares like any
other order this client did not place - the exit is cut down around it, or
deferred behind it, where the tree before sent it beside an order it could
not see ("an MMR exit deferred or cut down around them after a fresh re-read
of every client's open orders"; the brief's S5: such an order "is not seen
until one is made - by a connect, a reconcile, or a pass of rule 3").

And one rule the review of this half added (2026-12-15), with tables of its
own (``MOVED_WHILE_THE_READ_WAS_OUT``, ``ON_A_CONNECTION_THAT_NO_LONGER_RECORDS``):
NOTHING read before the wait is believed after it. The read can be out for
its whole bound, and the book moves meanwhile - our own stop fills in part,
the position shrinks, ib_async files every order an answer lists whether or
not the Trader recorded that answer. Whether the exit fits, is deferred, or
may displace this owner's own working exits is decided on the orders, the
remaining quantities and the position as they are AFTER the read, answered
or not. Decided on the reading from before it, our working stop was
cancelled for an exit that then had nothing left to send. Those exits are
DEFERRED now, before any cancel, with our stop still working - the answer
the same book gets, on both trees, when it is the book at the moment of the
request.
"""
import asyncio
import logging
import os
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
from ib_async import Contract, Order, OrderStatus, Trade
from ib_async.order import OrderState

from ib3_harness import PLACE_ORDER
from test_deferral_names_own_unacknowledged_order import _an_own_limit_just_sent
from test_coordination_wire_identity import (  # noqa: F401 - ``desk`` is a fixture
    AAA, CANCEL_ORDER, OTHER_CLIENT, OWN, REQ_ALL_OPEN_ORDERS, TWS, desk)
from trader.listeners.ibreactive import single_flight
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner as executioner_module
from trader.trading.executioner import TradeExecutioner, WorkingOrdersUnreadableError

TREE = os.environ.get('MMR_D37B_TREE', 'now')
THEIRS, ALSO_THEIRS = 41, 42
NOTE = 'the open-order re-read did not complete; orders that have ended may still be counted'
READ, CANCEL, ORDER = 'all-clients read', 'cancel', 'order'
_ON_THE_WIRE = {REQ_ALL_OPEN_ORDERS: READ, CANCEL_ORDER: CANCEL, PLACE_ORDER: ORDER}


def _mark(d):
    return len(d.gateway.placed), len(d.gateway.requests)


def _outcome(d, result, mark):
    """(how the reply reads, the orders written, what was written in which
    order - all-clients reads, cancels, orders -, whether the reply says the
    re-read did not complete)."""
    placed, requests = mark
    if result.is_success():
        reply = 'placed'
    else:
        error = str(result.error)
        reply = next((word for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL') if word in error), 'refused')
    written = [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
               for request in d.gateway.placed[placed:]]
    wire = [_ON_THE_WIRE[message] for message in d.gateway.requests[requests:] if message in _ON_THE_WIRE]
    return reply, written, wire, NOTE in str(result.error or '')


async def _listed_at_connect(d, quantity=100, owner='orb_theirs', **order):
    """Client 9's SELL ``quantity`` #41, listed by the connect-time read."""
    order.setdefault('order_id', THEIRS)
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, owner=owner, **order)
    await d.connect_time_read()
    return theirs


async def _ended_since(d, quantity=100, owner='orb_theirs', **order):
    """... and it has ended at the broker since. We are told nothing, and no
    all-clients read has been made since: the state every such order is in
    between two connects."""
    theirs = await _listed_at_connect(d, quantity, owner, **order)
    d.gateway.ends_elsewhere(theirs)
    return theirs


def _ib_does_not_answer_an_open_order_read(d, bound=0.2):
    """IB is silent on open-order requests; the exit's re-read is given
    ``bound`` seconds here instead of four."""
    d.gateway._answer_open_orders = lambda every_client: None
    d.trader.executioner.OPEN_ORDER_REREAD_TIMEOUT_S = bound


# --------------------------------------------------------------------------- the other client's order has ended

async def a_plain_close(d):
    await _ended_since(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


async def a_partial_close(d):
    await _ended_since(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 40, 'global'), mark)


async def a_close_beside_our_own_working_stop(d):
    """Our stop for 60 (the operator's) and client 9's ended SELL 40: the
    close displaces our stop and used to be cut to the 60 the other order
    left; now it goes out for the position. The read comes before the cancel."""
    await d.protect(AAA, 60, owner='')
    await _ended_since(d, quantity=40)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


async def the_reduction_half_of_a_position_crossing_order(d):
    """SELL 150 against 100 held, on the direct path: the reduction is the
    100, the remainder an opening the harness' policy decides."""
    await _ended_since(d)
    mark = _mark(d)
    result = await TraderServiceApi(d.trader).place_order_simple(
        AAA, 'SELL', None, 150, None, market_order=True, client_intent_id='crossing')
    await asyncio.sleep(0)
    return _outcome(d, result, mark)


async def a_strategys_close(d):
    await _ended_since(d, owner='')
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), mark)


async def a_protective_stop(d):
    await _ended_since(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, '', kind='STP'), mark)


async def a_close_beside_one_order_that_ended_and_one_that_did_not(d):
    """Client 9's SELL 60 #41 has ended; its SELL 100 #42 is working. The
    read retires the first, the pass starts again and is deferred behind the
    second - after one read, not two."""
    d.gateway.other_order(AAA, 'SELL', 100, order_id=ALSO_THEIRS, owner='orb_theirs')
    await _ended_since(d, quantity=60)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


# --------------------------------------------------------------------------- the re-read does not complete

async def a_close_when_the_reread_does_not_complete(d):
    """Whether client 9's order has ended cannot be learned: today's view is
    used - the close is DEFERRED, as it always was - and the answer says so."""
    await _ended_since(d)
    _ib_does_not_answer_an_open_order_read(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


async def a_close_beside_our_stop_when_the_reread_does_not_complete(d):
    """Our stop 60 and client 9's SELL 40: the close displaces our stop and
    goes out for the 60 the other order leaves, as it always did."""
    await d.protect(AAA, 60, owner='')
    await _ended_since(d, quantity=40)
    _ib_does_not_answer_an_open_order_read(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


# --------------------------------------------------------------------------- the other client's order is working

async def a_close_beside_their_working_order(d):
    await _listed_at_connect(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


async def a_close_beside_our_stop_and_their_working_order(d):
    await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=40)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


# --------------------------------------------------------------------------- the read lists an order placed since

async def a_close_beside_our_stop_and_an_order_placed_elsewhere_since(d):
    """Our stop 60, client 9's working SELL 40 - and its SELL 30 #42, placed
    since the connect-time read. Before: our stop cancelled and SELL 60 sent
    beside 70 of client 9's (130 working against 100 held). Now the read
    lists #42: the close goes out for the 30 the two orders leave."""
    await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=40)
    d.gateway.other_order(AAA, 'SELL', 30, order_id=ALSO_THEIRS, owner='orb_theirs')
    mark = _mark(d)
    outcome = _outcome(d, await d.exit(AAA, 100, 'global'), mark)
    return outcome, d.gateway.working_at_the_broker(AAA, 'SELL')


async def a_close_beside_our_stop_when_orders_placed_elsewhere_since_hold_every_share(d):
    """Our stop 60, client 9's working SELL 40 - and its SELL 60 #42, placed
    since. Before: our stop cancelled and SELL 60 sent (160 working against
    100 held). Now nothing is free: DEFERRED before anything is cancelled,
    and our stop stays working."""
    await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=40)
    d.gateway.other_order(AAA, 'SELL', 60, order_id=ALSO_THEIRS, owner='orb_theirs')
    mark = _mark(d)
    outcome = _outcome(d, await d.exit(AAA, 100, 'global'), mark)
    return outcome, d.gateway.working_at_the_broker(AAA, 'SELL')


# --------------------------------------------------------------------------- rule 4: no read

async def a_close_beside_our_own_stop_alone(d):
    await d.protect(AAA, 100, owner='')
    await d.connect_time_read()
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark)


async def a_close_that_fits_beside_their_working_order(d):
    """40 of 100 beside client 9's SELL 50: nothing to coordinate."""
    await _listed_at_connect(d, quantity=50)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 40, 'global'), mark)


async def a_close_beside_another_strategys_stop_this_client_placed(d):
    """Deferred behind an order of ANOTHER OWNER that this client placed in
    an earlier session: nothing an all-clients answer could say about it."""
    d.gateway.other_order(AAA, 'SELL', 100, client_id=OWN, order_id=12, owner='orb_other', order_type='STP')
    await d.connect_time_read()
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), mark)


async def a_close_beside_a_manual_order_that_ended(d):
    """A manual TWS order has no API order id. Until D38 the coordinator
    did not count it while the new order had no number either (BUG-10):
    nothing competed, so nothing was read. Since D38 (owner decision 12) it
    holds its shares like any order this client did not place: the close
    does not fit, every client's orders are read again, the answer no
    longer lists it, and the close goes out in full."""
    await _ended_since(d, quantity=100, owner='', client_id=TWS, order_id=0, order_type='STP')
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), mark)


# --------------------------------------------------------------------------- the book moves while the read is out

def _while_the_read_is_out(d, happens, answered=True):
    """``happens()`` runs when IB has the all-clients request and before it
    answers - or, with ``answered`` off, IB never answers and the read is
    given 0.2 s here. On the tree before this half no read is made, so
    nothing happens: the book is the one at the moment of the request."""
    answer = d.gateway._answer_open_orders

    def then(every_client):
        happens()
        if answered:
            answer(every_client)

    d.gateway._answer_open_orders = then
    if not answered:
        d.trader.executioner.OPEN_ORDER_REREAD_TIMEOUT_S = 0.2


def _our_stop_fills_twenty(d, stop):
    """20 of our stop for 60 fill: 80 held, 40 of the stop still working."""
    d.positions[AAA.conId] = 80
    d.ib.wrapper.orderStatus(stop.order.orderId, 'Submitted', Decimal(20), Decimal(40), Decimal(8),
                             stop.order.permId, 0, Decimal(8), OWN, '')


def _ours(stop):
    return stop.orderStatus.status, Decimal(str(stop.orderStatus.remaining))


async def our_stop_fills_in_part_while_the_read_is_out(d, owner='', answered=True):
    """100 held, our stop SELL 60, client 9's working SELL 90, a close of
    100. Before: no read, the book does not move - 10 are free, our stop is
    displaced for them. Now the read is out when 20 of our stop fill: 80
    held, client 9's 90 hold them all. Our stop's 40 stay working."""
    stop = await d.protect(AAA, 60, owner=owner)
    await _listed_at_connect(d, quantity=90)
    _while_the_read_is_out(d, lambda: _our_stop_fills_twenty(d, stop), answered)
    mark = _mark(d)
    outcome = _outcome(d, await d.exit(AAA, 100, owner or 'global'), mark)
    return outcome, _ours(stop)


async def our_stop_fills_in_part_while_a_read_that_is_never_answered_is_out(d):
    return await our_stop_fills_in_part_while_the_read_is_out(d, answered=False)


async def our_stop_fills_in_part_while_the_read_for_a_partial_close_is_out(d):
    """The same book and a close of 50: before, cut to the 10 that were
    free, our stop displaced for them."""
    stop = await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=90)
    _while_the_read_is_out(d, lambda: _our_stop_fills_twenty(d, stop))
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 50, 'global'), mark), _ours(stop)


async def a_strategys_stop_fills_in_part_while_the_read_for_its_close_is_out(d):
    return await our_stop_fills_in_part_while_the_read_is_out(d, owner='orb_aaa')


async def their_order_fills_in_part_while_the_read_is_out(d):
    """No order of ours. Client 9's SELL 100 fills 30 while the read is
    out: 70 held, 70 of theirs working. Nothing is free - a deferral, not
    "already filled or reserved; reconcile"."""
    theirs = await _listed_at_connect(d)

    def fills_thirty_and_the_answer_says_so(every_client):
        d.positions[AAA.conId] = 70
        wrapper = d.ib.wrapper
        wrapper.openOrder(theirs.orderId, AAA, theirs, OrderState(status='Submitted'))
        wrapper.orderStatus(theirs.orderId, 'Submitted', Decimal(30), Decimal(70), Decimal(10), theirs.permId, 0,
                            Decimal(10), theirs.clientId, '')
        wrapper.openOrderEnd()

    d.gateway._answer_open_orders = fills_thirty_and_the_answer_says_so
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark), None


async def the_same_book_when_the_fill_came_before_the_request(d):
    """The control: the state the first scenario ends in, as the book at
    the moment of the request. DEFERRED on both trees, nothing cancelled."""
    stop = await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=90)
    _our_stop_fills_twenty(d, stop)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'global'), mark), _ours(stop)


# --------------------------------------------------------------------------- an answer that is taken and not recorded

async def _an_open_order_read_was_given_up_on_this_connection(d):
    """An own-orders read (the one ``execution_snapshot`` makes) is not
    answered in its bound and is given up. From then on the Trader records
    no all-clients answer of this connection (``_no_request_given_up``) -
    and ib_async still files every order such an answer lists."""
    answer = d.gateway._answer_open_orders
    d.gateway._answer_open_orders = lambda every_client: None
    try:
        with pytest.raises(asyncio.TimeoutError):
            await single_flight(d.ib, 'openOrders', d.ib.reqOpenOrdersAsync, 0.2)
    finally:
        d.gateway._answer_open_orders = answer


async def _their_forty_listed_and_their_sixty_placed_since_on_such_a_connection(d):
    await _listed_at_connect(d, quantity=40)
    await _an_open_order_read_was_given_up_on_this_connection(d)
    d.gateway.other_order(AAA, 'SELL', 60, order_id=ALSO_THEIRS, owner='orb_theirs')


async def a_close_beside_our_stop_when_the_answer_is_not_recorded_and_lists_a_new_order(d, kind='MKT', owner='global'):
    """100 held, our stop 60, client 9's SELL 40 - and its SELL 60 #42,
    placed since. The answer is taken (ib_async files #42) and not recorded.
    Before: no read, #42 not seen - our stop displaced, 60 sent beside 100
    of client 9's. Now: #42 competes from the read on, nothing is free:
    DEFERRED before any cancel, our stop working, and the answer says that
    the re-read did not complete (nothing was retired on it)."""
    stop = await d.protect(AAA, 60, owner='')
    await _their_forty_listed_and_their_sixty_placed_since_on_such_a_connection(d)
    mark = _mark(d)
    outcome = _outcome(d, await d.exit(AAA, 100, owner, kind=kind), mark)
    return outcome, stop.orderStatus.status


async def a_protective_stop_beside_our_stop_when_the_answer_is_not_recorded_and_lists_a_new_order(d):
    return await a_close_beside_our_stop_when_the_answer_is_not_recorded_and_lists_a_new_order(d, kind='STP', owner='')


async def the_reduction_half_of_a_crossing_order_when_the_answer_is_not_recorded_and_lists_a_new_order(d):
    """SELL 150 against 100 held, on the direct path, in the same book: the
    reduction is the 100."""
    stop = await d.protect(AAA, 60, owner='')
    await _their_forty_listed_and_their_sixty_placed_since_on_such_a_connection(d)
    mark = _mark(d)
    result = await TraderServiceApi(d.trader).place_order_simple(
        AAA, 'SELL', None, 150, None, market_order=True, client_intent_id='crossing')
    await asyncio.sleep(0)
    return _outcome(d, result, mark), stop.orderStatus.status


async def a_strategys_close_when_the_answer_is_not_recorded_and_lists_a_new_order(d):
    """No order of ours: the strategy's close went out for the 60 client
    9's listed order left, beside the 60 it could not see."""
    await _their_forty_listed_and_their_sixty_placed_since_on_such_a_connection(d)
    mark = _mark(d)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), mark), None


SELL = 'SELL'
DEFERRED = ('DEFERRED', [], [], False)

#: scenario -> what reached the broker BEFORE this half, and NOW.
EXITS = {
    # --- sent where it was held back or cut: the other client's order had ended
    a_plain_close: (DEFERRED, ('placed', [(SELL, 100, 'MKT')], [READ, ORDER], False)),
    a_partial_close: (DEFERRED, ('placed', [(SELL, 40, 'MKT')], [READ, ORDER], False)),
    a_close_beside_our_own_working_stop: (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False),
                                          ('placed', [(SELL, 100, 'MKT')], [READ, CANCEL, ORDER], False)),
    the_reduction_half_of_a_position_crossing_order: (DEFERRED, ('placed', [(SELL, 100, 'MKT')], [READ, ORDER], False)),
    a_strategys_close: (DEFERRED, ('placed', [(SELL, 100, 'MKT')], [READ, ORDER], False)),
    a_protective_stop: (DEFERRED, ('placed', [(SELL, 100, 'STP')], [READ, ORDER], False)),
    # --- the same answer, after one read
    a_close_beside_one_order_that_ended_and_one_that_did_not: (DEFERRED, ('DEFERRED', [], [READ], False)),
    a_close_beside_their_working_order: (DEFERRED, ('DEFERRED', [], [READ], False)),
    a_close_beside_our_stop_and_their_working_order: (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False),
                                                      ('placed', [(SELL, 60, 'MKT')], [READ, CANCEL, ORDER], False)),
    # --- the read does not complete: today's view, and the DEFERRED answer says so
    a_close_when_the_reread_does_not_complete: (DEFERRED, ('DEFERRED', [], [READ], True)),
    a_close_beside_our_stop_when_the_reread_does_not_complete: (
        ('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False),
        ('placed', [(SELL, 60, 'MKT')], [READ, CANCEL, ORDER], False)),
    # --- rule 4: nothing placed elsewhere competes, or the exit fits - identical, no read
    a_close_beside_our_own_stop_alone: (('placed', [(SELL, 100, 'MKT')], [CANCEL, ORDER], False),) * 2,
    a_close_that_fits_beside_their_working_order: (('placed', [(SELL, 40, 'MKT')], [ORDER], False),) * 2,
    a_close_beside_another_strategys_stop_this_client_placed: (DEFERRED,) * 2,
    a_close_beside_a_manual_order_that_ended: (('placed', [(SELL, 100, 'MKT')], [ORDER], False),
                                               ('placed', [(SELL, 100, 'MKT')], [READ, ORDER], False)),
}


#: scenario -> (what reached the broker, SELL quantity working at the broker afterwards), BEFORE and NOW.
#: The one kind of exit that is smaller, or not sent, where it was sent before: the read listed an
#: order another client placed since the last all-clients read, and it holds its shares.
SEEN_AT_THE_REREAD = {
    a_close_beside_our_stop_and_an_order_placed_elsewhere_since: (
        (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False), 130),
        (('placed', [(SELL, 30, 'MKT')], [READ, CANCEL, ORDER], False), 100)),
    a_close_beside_our_stop_when_orders_placed_elsewhere_since_hold_every_share: (
        (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False), 160),
        (('DEFERRED', [], [READ], False), 160)),
}

_DISPLACED_FOR_TEN = (('placed', [(SELL, 10, 'MKT')], [CANCEL, ORDER], False), ('Cancelled', 0))
_DEFERRED_OUR_STOP_WORKING = (('DEFERRED', [], [READ], False), ('Submitted', 40))

#: scenario -> (what reached the broker, our stop afterwards: status and what is left of it), BEFORE and NOW.
#: BEFORE no read is made and the book does not move. NOW it moves while the read is out, and the exit
#: is judged on the book AFTER the read: deferred with our stop working - never our stop cancelled on
#: the position there was before the wait, and nothing sent.
MOVED_WHILE_THE_READ_WAS_OUT = {
    our_stop_fills_in_part_while_the_read_is_out: (_DISPLACED_FOR_TEN, _DEFERRED_OUR_STOP_WORKING),
    our_stop_fills_in_part_while_a_read_that_is_never_answered_is_out: (
        _DISPLACED_FOR_TEN, (('DEFERRED', [], [READ], True), ('Submitted', 40))),
    our_stop_fills_in_part_while_the_read_for_a_partial_close_is_out: (_DISPLACED_FOR_TEN, _DEFERRED_OUR_STOP_WORKING),
    a_strategys_stop_fills_in_part_while_the_read_for_its_close_is_out: (_DISPLACED_FOR_TEN, _DEFERRED_OUR_STOP_WORKING),
    their_order_fills_in_part_while_the_read_is_out: ((DEFERRED, None), (('DEFERRED', [], [READ], False), None)),
    the_same_book_when_the_fill_came_before_the_request: ((DEFERRED, ('Submitted', 40)), _DEFERRED_OUR_STOP_WORKING),
}

#: scenario -> (what reached the broker, our stop's status afterwards), BEFORE and NOW. The answer of the
#: read is taken, not recorded, and lists an order placed elsewhere since: it holds its shares from then on
#: (as in SEEN_AT_THE_REREAD), nothing is retired, and the DEFERRED answer says the re-read did not complete.
ON_A_CONNECTION_THAT_NO_LONGER_RECORDS = {
    a_close_beside_our_stop_when_the_answer_is_not_recorded_and_lists_a_new_order: (
        (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False), 'Cancelled'),
        (('DEFERRED', [], [READ], True), 'PreSubmitted')),
    a_protective_stop_beside_our_stop_when_the_answer_is_not_recorded_and_lists_a_new_order: (
        (('placed', [(SELL, 60, 'STP')], [CANCEL, ORDER], False), 'Cancelled'),
        (('DEFERRED', [], [READ], True), 'PreSubmitted')),
    the_reduction_half_of_a_crossing_order_when_the_answer_is_not_recorded_and_lists_a_new_order: (
        (('placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER], False), 'Cancelled'),
        (('DEFERRED', [], [READ], True), 'PreSubmitted')),
    a_strategys_close_when_the_answer_is_not_recorded_and_lists_a_new_order: (
        (('placed', [(SELL, 60, 'MKT')], [ORDER], False), None),
        (('DEFERRED', [], [READ], True), None)),
}
AFTER_THE_READ = {**MOVED_WHILE_THE_READ_WAS_OUT, **ON_A_CONNECTION_THAT_NO_LONGER_RECORDS}
EVERY_SCENARIO = {**EXITS, **SEEN_AT_THE_REREAD, **AFTER_THE_READ}


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario', list(EVERY_SCENARIO), ids=lambda scenario: scenario.__name__)
async def test_an_exit_at_the_point_where_it_would_be_deferred_or_cut(desk, scenario):  # noqa: F811
    before, now = EVERY_SCENARIO[scenario]
    assert await scenario(desk()) == (before if TREE == 'before' else now)


def test_an_exit_is_smaller_or_held_back_only_around_an_order_the_read_listed():
    """The exception, as a table: before, the exit went out beside an order
    of another client it could not see, and more was working at the broker
    than is held; now it is sent for what that order leaves, or - nothing
    being left - deferred with our own stop still working (no cancel)."""
    for (before, working_before), (now, working_now) in SEEN_AT_THE_REREAD.values():
        assert working_before > 100 and before[0] == 'placed'
        assert now[2][0] == READ and now[2].count(READ) == 1
        if now[0] == 'placed':
            assert working_now == 100 and now[1][0][1] < before[1][0][1]
        else:
            assert now == ('DEFERRED', [], [READ], False), 'nothing cancelled, nothing sent'


def test_after_the_read_an_exit_is_deferred_before_any_cancel_and_our_stop_stays_working():
    """The two tables of the review, as a rule: in every one of their
    scenarios the exit is DEFERRED now, one read was written and NOTHING
    else - no cancel, no order - and our own stop is working afterwards
    with what was left of it. No scenario ends with a stop of ours cancelled
    and nothing in its place. Only where the answer was not taken, or not
    recorded, does the DEFERRED answer say that the re-read did not complete."""
    for scenario, (_before, (now, ours)) in AFTER_THE_READ.items():
        assert now[:3] == ('DEFERRED', [], [READ]), scenario.__name__
        assert ours is None or (ours if isinstance(ours, str) else ours[0]) in ('Submitted', 'PreSubmitted'), (
            scenario.__name__)
    said = {scenario for scenario, (_before, (now, _ours)) in AFTER_THE_READ.items() if now[3]}
    assert said == {our_stop_fills_in_part_while_a_read_that_is_never_answered_is_out,
                    *ON_A_CONNECTION_THAT_NO_LONGER_RECORDS}


def test_every_difference_is_one_the_owners_answer_states():
    """The table itself. Where the trees differ: (1) one all-clients read is
    written, first - before any cancel and any order; (2) the cancels and
    their place are the same; (3) what is sent is what was sent before, or
    the exit that was held back, or more of it up to what was asked - never
    less, never another side or kind; (4) only a DEFERRED answer gains the
    sentence about the re-read."""
    differ = {scenario.__name__: pair for scenario, pair in EXITS.items() if pair[0] != pair[1]}
    assert len(differ) == 12 and len(EXITS) == 15
    for name, (before, now) in differ.items():
        assert now[2][0] == READ and now[2].count(READ) == 1, name
        assert now[2][1:] == before[2] or (before[1] == [] and now[2][1:] == [ORDER]), name
        assert now[2].count(CANCEL) == before[2].count(CANCEL), name
        for was_side, was_quantity, was_kind in before[1]:
            (side, quantity, kind), = now[1]
            assert (was_side, was_kind) == (side, kind) and was_quantity <= quantity, name
        assert not now[3] or now[0] == 'DEFERRED', name
    same = [pair for pair in EXITS.values() if pair[0] == pair[1]]
    assert len(same) == 3 and all(READ not in now[2] for _before, now in same)


# --------------------------------------------------------------------------- the rules, one by one

needs_this_half = pytest.mark.skipif(TREE == 'before', reason='states the tree with the second half of D37')


@needs_this_half
@pytest.mark.asyncio
async def test_the_pass_starts_again_once_and_names_only_what_is_still_working(desk):  # noqa: F811
    """Rule 3. One read; the order that ended is no longer named, the one
    that is working is."""
    d = desk()
    d.gateway.other_order(AAA, 'SELL', 100, order_id=ALSO_THEIRS, owner='orb_theirs')
    await _ended_since(d, quantity=60)
    requests = len(d.gateway.requests)

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success() and 'DEFERRED' in result.error
    assert f'[{ALSO_THEIRS} (owner orb_theirs) placed by API client {OTHER_CLIENT}]' in result.error, result.error
    assert d.gateway.requests[requests:].count(REQ_ALL_OPEN_ORDERS) == 1
    assert NOTE not in result.error


@needs_this_half
@pytest.mark.asyncio
async def test_an_order_placed_elsewhere_since_the_last_read_counts_from_the_reread_on(desk):  # noqa: F811
    """Rule 3, the other direction: the answer LISTS an order ib_async had
    not heard of - client 9's SELL 30 #42, placed since the connect - beside
    the #41 that has ended. The pass starts again with it: our stop is
    displaced and the close goes out for the 70 the new order leaves."""
    d = desk()
    await d.protect(AAA, 60, owner='')
    await _ended_since(d, quantity=40)
    d.gateway.other_order(AAA, 'SELL', 30, order_id=ALSO_THEIRS, owner='orb_theirs')
    mark = _mark(d)

    outcome = _outcome(d, await d.exit(AAA, 100, 'global'), mark)

    assert outcome == ('placed', [(SELL, 70, 'MKT')], [READ, CANCEL, ORDER], False)
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


@needs_this_half
@pytest.mark.asyncio
async def test_the_deferred_answer_says_the_reread_did_not_complete_in_words_no_reply_is_filed_by(desk):  # noqa: F811
    """Rule 5. The sentence ends the DEFERRED answer; it says nothing about
    the outcome, so it has none of the words a reader files a reply by."""
    d = desk()
    theirs = await _ended_since(d)
    _ib_does_not_answer_an_open_order_read(d)
    trade = d.ib.wrapper.trades[(OTHER_CLIENT, THEIRS)]
    view = d.trader._all_clients_view

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success()
    assert str(result.error).startswith('DEFERRED: SELL 100 not placed: all 100 held are reserved by working '
                                        f'reductions owned elsewhere [{THEIRS} (owner orb_theirs) placed by API '
                                        f'client {OTHER_CLIENT}]')
    # ... after the words D38 gives a deferral behind an order this client did not place.
    assert str(result.error).endswith('before this close; MMR never cancels an order it did not place: cancel it '
                                      f'where it was placed; {NOTE}'), result.error
    assert executioner_module.OPEN_ORDER_REREAD_NOTE == NOTE
    assert not any(word in NOTE.lower() for word in (
        'unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus', 'risk gate',
        'margin', 'leverage'))
    # ... and the view is the one there was: nothing was retired on a read that did not complete.
    assert d.trader._all_clients_view is view and d.trader.ended_elsewhere(trade) is False
    assert d.gateway.placed == [] and d.gateway.cancels == [] and theirs is not None


@needs_this_half
@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['the trader has no reader', 'the reader raises', 'the answer is not recorded'])
async def test_a_reread_that_cannot_be_made_or_used_changes_nothing_and_never_fails_the_exit(desk, how):  # noqa: F811
    """Rule 5: whatever goes wrong with the read, the pass goes on with the
    view it had - here to the close around what client 9's order leaves."""
    d = desk()
    await d.protect(AAA, 60, owner='')
    await _ended_since(d, quantity=40)
    if how == 'the trader has no reader':
        d.trader.reread_all_open_orders = None
    elif how == 'the reader raises':
        async def broken(timeout):
            raise ConnectionError('socket closed')
        d.trader.reread_all_open_orders = broken
    else:
        d.trader._record_all_clients_answer = lambda ib, trades: None
    mark = _mark(d)

    reply, written, wire, _said = _outcome(d, await d.exit(AAA, 100, 'global'), mark)

    assert (reply, written, [step for step in wire if step != READ]) == (
        'placed', [(SELL, 60, 'MKT')], [CANCEL, ORDER])


@needs_this_half
def test_the_bound_of_the_reread_is_a_documented_wait_of_the_placement_path():
    """Rule 7: four seconds, and a term of the deadline the direct RPC
    derives from the documented waits."""
    assert TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S == 4.0
    without = (TradeExecutioner.CANCEL_WAIT_TIMEOUT_S + TradeExecutioner.RECEIPT_TIMEOUT_S
               + TradeExecutioner.AUDIT_TIMEOUT_S + 2.0)
    assert TradeExecutioner.placement_deadline_s() == without + TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S == 27.0
    assert TradeExecutioner.placement_deadline_s() < 30.0, "the SDK's own RPC timeout"


# --------------------------------------------------------------------------- what the review found held by no test

@needs_this_half
@pytest.mark.asyncio
@pytest.mark.parametrize('their_order_has_ended,read', [(False, 'every_working_order'),
                                                        (True, 'unobserved_reduction_quantity')])
async def test_a_book_that_cannot_be_read_after_the_reread_is_a_clean_deferral(desk, their_order_has_ended, read):  # noqa: F811
    """Nothing has been cancelled or sent when the book is read again after
    the re-read, so a book that cannot be read then is DEFERRED - retryable -
    exactly as at the pass's first read: not UNKNOWN (which nothing retries),
    and not the reader's own error."""
    d = desk()
    stop = await d.protect(AAA, 60, owner='')
    await (_ended_since if their_order_has_ended else _listed_at_connect)(d, quantity=40)
    reread = d.trader.reread_all_open_orders

    async def then_the_book_is_unreadable(timeout):
        answer = await reread(timeout)

        def unreadable(*_args):
            raise WorkingOrdersUnreadableError('UNKNOWN: broker open orders are not readable')

        if read == 'every_working_order':
            d.trader.every_working_order = unreadable
        else:
            async def asked(*_args):
                unreadable()
            d.trader.unobserved_reduction_quantity = asked
        return answer

    d.trader.reread_all_open_orders = then_the_book_is_unreadable
    mark = _mark(d)

    result = await d.exit(AAA, 100, 'global')

    assert not result.is_success()
    assert str(result.error).startswith('DEFERRED: SELL 100 not placed: broker open orders are not readable; '
                                        'retry once the broker order book is readable'), result.error
    assert 'UNKNOWN' not in str(result.error)
    assert _outcome(d, result, mark)[1:3] == ([], [READ]) and d.gateway.cancels == []
    assert stop.orderStatus.status == 'PreSubmitted'


def _clamp_warnings(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.WARNING and record.getMessage().startswith('reduction SELL 100 clamped to 60')]


@needs_this_half
@pytest.mark.asyncio
async def test_the_warning_for_a_cut_exit_says_the_reread_did_not_complete(desk, caplog):  # noqa: F811
    """Rule 5, for an exit that was CUT: in this half the WARNING is the one
    place that says the cut was made on a view no read confirmed."""
    d = desk()
    with caplog.at_level(logging.WARNING):
        outcome = await a_close_beside_our_stop_when_the_reread_does_not_complete(d)

    assert outcome == ('placed', [(SELL, 60, 'MKT')], [READ, CANCEL, ORDER], False)
    said = _clamp_warnings(caplog)
    assert len(said) == 1 and said[0].endswith(f'unconfirmed sends; {NOTE}'), said


@needs_this_half
@pytest.mark.asyncio
async def test_the_warning_for_an_exit_cut_after_a_complete_reread_does_not_say_so(desk, caplog):  # noqa: F811
    d = desk()
    with caplog.at_level(logging.WARNING):
        outcome = await a_close_beside_our_stop_and_their_working_order(d)

    assert outcome == ('placed', [(SELL, 60, 'MKT')], [READ, CANCEL, ORDER], False)
    said = _clamp_warnings(caplog)
    assert len(said) == 1 and said[0].endswith('unconfirmed sends') and NOTE not in said[0], said


@needs_this_half
@pytest.mark.asyncio
async def test_the_deferral_beside_this_owners_own_unacknowledged_order_says_the_reread_did_not_complete(desk):  # noqa: F811
    """Rule 5, in the book where the coordinator used to give its OTHER
    DEFERRED answer. The operator's SELL 100 limit is just sent and not
    acknowledged; client 9's SELL 40 under the operator's own name is listed
    by an all-clients read, so the pass reads again - and IB does not answer.

    Until D38 client 9's order was the operator's "own" by its name, nothing
    was owned elsewhere, and the answer was the one for this owner's own
    unacknowledged order. Since D38 (owner decision 12, state F5) an order
    another API client placed is owned elsewhere under whatever name: the
    answer names it, names the unconfirmed send, and still ends with the
    sentence about the re-read. (The own-unacknowledged answer is given only
    when nothing is owned elsewhere - and then no read was made that could
    fail: tests/test_deferral_names_own_unacknowledged_order.py.)"""
    d = desk()
    limit = await _an_own_limit_just_sent(d)
    await _listed_at_connect(d, quantity=40, owner='')
    _ib_does_not_answer_an_open_order_read(d)
    mark = _mark(d)

    result = await d.exit(AAA, 40, 'global')

    error = str(result.error)
    assert not result.is_success() and _outcome(d, result, mark)[1:3] == ([], [READ])
    assert error.startswith('DEFERRED: SELL 40 not placed: all 100 held are reserved by working reductions owned '
                            f'elsewhere [{THEIRS} (owner operator) placed by API client {OTHER_CLIENT}] and 100 by '
                            'unconfirmed earlier sends'), error
    assert f'/{OWN}/{limit.order.orderId} (100' in error, error
    assert error.endswith(f'cancel it where it was placed; {NOTE}'), error


def _a_coordinator_whose_trader_has_the_client_id(client_id):
    """The stub-trader idiom of tests/invariants/test_reduction_coordination.py:
    100 held, client 9's working SELL 100 of another owner."""
    contract = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
    theirs = Trade(contract, Order(orderId=THEIRS, clientId=OTHER_CLIENT, action='SELL', totalQuantity=100.0,
                                   orderType='STP', auxPrice=1.0, orderRef='orb_theirs'),
                   OrderStatus(orderId=THEIRS, status='Submitted', remaining=100.0))
    trader = MagicMock()
    trader.unobserved_reduction_quantity = AsyncMock(return_value=0.0)
    trader._signed_position = MagicMock(return_value=100.0)
    trader.working_trades = lambda contract: [theirs]
    trader.every_working_order = trader.working_trades      # the list coordination reads (D38): the same book
    trader.ended_elsewhere = MagicMock(return_value=False)
    trader.reread_all_open_orders = AsyncMock(return_value=[theirs])
    trader.trading_runtime_ib_client_id = client_id
    coordinator = TradeExecutioner()
    coordinator.connect(trader)
    order = Order(action='SELL', totalQuantity=100.0, orderType='MKT', orderRef='global')
    return coordinator, trader, contract, order


@needs_this_half
@pytest.mark.asyncio
@pytest.mark.parametrize('client_id', [None, True, '7', 7.0, MagicMock()],
                         ids=['none', 'a bool', 'text', 'a float', 'a mock'])
async def test_a_trader_whose_client_id_cannot_be_read_makes_no_reread(client_id):
    """Rule 4. Who placed an order is told apart by this trader's client id.
    One that cannot be read tells nothing apart: every order is treated as
    it always was, and no all-clients read is made for it."""
    coordinator, trader, contract, order = _a_coordinator_whose_trader_has_the_client_id(client_id)

    with pytest.raises(RuntimeError, match='^DEFERRED: SELL 100 not placed') as refused:
        await coordinator._coordinate_reduction(contract, order)

    trader.reread_all_open_orders.assert_not_awaited()
    assert NOTE not in str(refused.value)


@needs_this_half
@pytest.mark.asyncio
async def test_the_same_trader_with_a_client_id_makes_the_one_reread():
    """The control for the test above: with a whole-number client id the
    same book is one of rule 3."""
    coordinator, trader, contract, order = _a_coordinator_whose_trader_has_the_client_id(OWN)

    with pytest.raises(RuntimeError, match='^DEFERRED: SELL 100 not placed'):
        await coordinator._coordinate_reduction(contract, order)

    trader.reread_all_open_orders.assert_awaited_once()
