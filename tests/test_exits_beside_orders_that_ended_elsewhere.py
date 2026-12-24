"""Exits beside an order this client did not place: the tree before D37 and the tree with it.

D37 (owner decision 12, BUG-34) changes ONE thing for an exit: an order this
client did not place - another API client's, a manual TWS order - stops
counting in reduction coordination once a complete all-clients open-order
answer of the current connection has listed it and the latest one does not
("so an order that has ended stops holding shares"). It can only release.

This file sends the same exits through the real stack over a real ib_async
session (the desk of ``tests/test_coordination_wire_identity.py``: the real
``Trader`` placement paths, the chokepoint, the coordinator, the reservation
journal; the broker a script that answers as IB does) and states, for each,
what reached the broker on the tree BEFORE the unit (``BEFORE``, measured on
a worktree of the unit's base, where this file runs unchanged with
``MMR_D37_TREE=before``) and on the tree with it (``NOW``).

Every difference is an exit that used to be DEFERRED, or cut down, behind an
order that no longer exists at the broker and is now sent, in full or around
what is left. Nothing else differs: not a cancel, not an order of another
size, not an exit that was sent before and is not now. The controls are the
states the unit must NOT touch - the other client's order is still listed;
it was never listed by an answer this Trader recorded; the absent order is
one THIS client placed; the later read failed; the view is from before a
reconnect; the "all-clients answer" is the late answer to an own-orders read
that was given up (the two requests share one key, and the order is working
throughout) - and are the same on both trees. So are all seven exits on a
connection on which a request has been given up: an answer there may be
another request's, and releases nothing.
"""
import asyncio
import os
from decimal import Decimal

import pytest

from test_coordination_wire_identity import AAA, OTHER_CLIENT, OWN, TWS, desk  # noqa: F401 - the fixture
from trader.listeners.ibreactive import single_flight
from trader.messaging.trader_service_api import TraderServiceApi

TREE = os.environ.get('MMR_D37_TREE', 'now')
THEIRS = 41


async def _all_clients_read(d, timeout=5):
    """The all-clients open-order read as the tree under test makes it at a
    connect and in a reconcile: through ``Trader.reread_all_open_orders``
    where there is one (D37), straight from ib_async before it."""
    reread = getattr(d.trader, 'reread_all_open_orders', None)
    if reread is not None:
        return await reread(timeout)
    return await asyncio.wait_for(d.ib.reqAllOpenOrdersAsync(), timeout)


def _outcome(d, result, before):
    """(how the reply reads, the orders written, the cancels written)."""
    if result.is_success():
        reply = 'placed'
    else:
        error = str(result.error)
        reply = next((word for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL') if word in error), 'refused')
    written = [(request.order.action, Decimal(request.order.totalQuantity), request.order.orderType)
               for request in d.gateway.placed[before:]]
    return reply, written, list(d.gateway.cancels)


async def _ended(d, quantity=100, owner='orb_theirs', **order):
    """Client 9's SELL ``quantity`` #41 is listed by the connect-time read,
    ends at the broker (we are told nothing), and a later all-clients read -
    a reconcile's - no longer lists it."""
    order.setdefault('order_id', THEIRS)
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, owner=owner, **order)
    await _all_clients_read(d)
    d.gateway.ends_elsewhere(theirs)
    await _all_clients_read(d)
    return theirs


# --------------------------------------------------------------------------- the exits

async def a_plain_close(d):
    await _ended(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


async def a_partial_close(d):
    await _ended(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 40, 'global'), before)


async def a_close_beside_our_own_working_stop(d):
    """Our stop for 60 (the operator's) and client 9's ended SELL 40: the
    close displaces our stop and used to be cut to the 60 the other order
    left; now it goes out for the position."""
    stop = await d.protect(AAA, 60, owner='')
    await _ended(d, quantity=40)
    before = len(d.gateway.placed)
    reply, written, cancels = _outcome(d, await d.exit(AAA, 100, 'global'), before)
    return reply, written, ['our stop' if number == stop.order.orderId else number for number in cancels]


async def the_reduction_half_of_a_position_crossing_order(d):
    """SELL 150 against 100 held, on the direct path: the reduction is the
    100, the remainder an opening the harness' policy decides."""
    await _ended(d)
    before = len(d.gateway.placed)
    result = await TraderServiceApi(d.trader).place_order_simple(
        AAA, 'SELL', None, 150, None, market_order=True, client_intent_id='crossing')
    await asyncio.sleep(0)
    return _outcome(d, result, before)


async def a_strategys_close(d):
    await _ended(d, owner='')
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), before)


async def a_protective_stop(d):
    await _ended(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, '', kind='STP'), before)


async def a_close_beside_a_manual_order_that_ended(d):
    """A manual TWS order has no API order id; its identity is its permId.
    The operator's close: such an order falls in the operator's class."""
    await _ended(d, quantity=100, owner='', client_id=TWS, order_id=0, order_type='STP')
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), before)


# --------------------------------------------------------------------------- the controls

async def control_the_other_order_is_still_listed(d):
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, owner='orb_theirs')
    await _all_clients_read(d)
    await _all_clients_read(d)
    assert theirs in [entry[1] for entry in d.gateway.elsewhere]
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


async def control_an_order_no_recorded_answer_ever_listed(d):
    """Client 9 places its order after the connect-time read; ANOTHER
    all-clients read delivers it to ib_async (not the Trader's). It is in no
    answer the Trader recorded, and absence from the latest one retires
    nothing."""
    await _all_clients_read(d)
    d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, owner='orb_theirs')
    await asyncio.wait_for(d.ib.reqAllOpenOrdersAsync(), 5)
    assert d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS)]
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


async def control_an_order_this_client_placed_is_never_retired_by_absence(d):
    """Our stop from an earlier session (another strategy's), listed at
    connect and - whatever the reason - absent from a later answer. IB
    reports the status of our own orders to us; absence proves nothing."""
    ours = d.gateway.other_order(AAA, 'SELL', 100, client_id=OWN, order_id=12, owner='orb_other', order_type='STP')
    await _all_clients_read(d)
    d.gateway.ends_elsewhere(ours)              # the answer stops listing it; no status says it ended
    await _all_clients_read(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'orb_aaa'), before)


async def control_a_later_read_that_fails_changes_nothing(d):
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, owner='orb_theirs')
    await _all_clients_read(d)
    d.gateway.ends_elsewhere(theirs)
    answer = d.gateway._answer_open_orders
    d.gateway._answer_open_orders = lambda every_client: None        # IB does not answer
    with pytest.raises(asyncio.TimeoutError):
        await _all_clients_read(d, timeout=0.2)
    d.gateway._answer_open_orders = answer
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


async def control_an_answer_on_a_socket_that_is_not_connected_changes_nothing(d):
    """The link is still reported gone when the exit is asked for: the read
    the exit makes itself before it is deferred (the rest of D37, rule 3) is
    answered on the same socket and records nothing either."""
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, owner='orb_theirs')
    await _all_clients_read(d)
    d.gateway.ends_elsewhere(theirs)
    connected = d.ib.isConnected
    d.ib.isConnected = lambda: False            # the answer arrives as the link goes
    try:
        await _all_clients_read(d)
        before = len(d.gateway.placed)
        return _outcome(d, await d.exit(AAA, 100, 'global'), before)
    finally:
        d.ib.isConnected = connected


async def _an_open_order_read_is_given_up(d):
    """IB is slow: an own-orders read (``reqOpenOrders`` - the read
    ``execution_snapshot`` makes, 5 s there) is not answered in its bound and
    is given up. Returns what the gateway still owes: the request it has not
    answered."""
    owed = []
    answer = d.gateway._answer_open_orders
    d.gateway._answer_open_orders = owed.append
    try:
        with pytest.raises(asyncio.TimeoutError):
            await single_flight(d.ib, 'openOrders', d.ib.reqOpenOrdersAsync, 0.2)
    finally:
        d.gateway._answer_open_orders = answer
    assert owed == [False]                      # one request, for this client's orders only
    return owed


def _the_late_answer_arrives_inside_the_next_read(d, owed):
    """The gateway answers the request it owed while the NEXT open-order
    request is in flight, and that request's own answer after it. IB's answer
    names no request: the first one completes whoever is waiting."""
    answer = d.gateway._answer_open_orders

    def late_then_its_own(every_client):
        d.gateway._answer_open_orders = answer
        answer(owed.pop(0))
        asyncio.get_running_loop().call_soon(answer, every_client)

    d.gateway._answer_open_orders = late_then_its_own


async def _their_working_order_beside_a_late_own_orders_answer(d):
    """Client 9's SELL 100 #41 is listed at connect and WORKING THROUGHOUT.
    An own-orders read is given up; its late answer - this client's orders
    only, so without #41 - is delivered inside the reconcile's all-clients
    read. That answer is not an all-clients answer, whatever request it
    completed."""
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=THEIRS, owner='orb_theirs')
    await _all_clients_read(d)
    owed = await _an_open_order_read_is_given_up(d)
    _the_late_answer_arrives_inside_the_next_read(d, owed)
    await d.trader.reconcile_with_broker()
    await asyncio.sleep(0.05)                   # the reconcile's own answer lands, to nobody
    assert owed == [] and theirs in [entry[1] for entry in d.gateway.elsewhere]
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


async def control_a_late_answer_to_an_own_orders_read_is_not_an_all_clients_answer(d):
    await _their_working_order_beside_a_late_own_orders_answer(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


async def control_a_stop_beside_a_late_answer_to_an_own_orders_read(d):
    await _their_working_order_beside_a_late_own_orders_answer(d)
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, '', kind='STP'), before)


async def control_a_view_from_before_a_reconnect_is_not_used(d):
    """Both answers were taken on the IB object of the old connection. The
    Trader now holds a new one, whose own connect-time read has not run:
    nothing is known about other clients' orders on it."""
    await _ended(d)
    working = d.ib.openTrades

    class NewSession:
        """What the coordinator reads of the session after a reconnect that
        has not completed its setup: the same orders, another IB object."""
        def __getattr__(self, name):
            return getattr(d.ib, name)

    d.trader.client.ib = NewSession()
    assert d.trader.client.ib.openTrades == working
    before = len(d.gateway.placed)
    return _outcome(d, await d.exit(AAA, 100, 'global'), before)


SELL = 'SELL'
DEFERRED_NOTHING = ('DEFERRED', [], [])

#: scenario -> what reached the broker BEFORE the unit, and NOW.
EXITS = {
    a_plain_close: (DEFERRED_NOTHING, ('placed', [(SELL, 100, 'MKT')], [])),
    a_partial_close: (DEFERRED_NOTHING, ('placed', [(SELL, 40, 'MKT')], [])),
    a_close_beside_our_own_working_stop: (('placed', [(SELL, 60, 'MKT')], ['our stop']),
                                          ('placed', [(SELL, 100, 'MKT')], ['our stop'])),
    the_reduction_half_of_a_position_crossing_order: (DEFERRED_NOTHING, ('placed', [(SELL, 100, 'MKT')], [])),
    a_strategys_close: (DEFERRED_NOTHING, ('placed', [(SELL, 100, 'MKT')], [])),
    a_protective_stop: (DEFERRED_NOTHING, ('placed', [(SELL, 100, 'STP')], [])),
    a_close_beside_a_manual_order_that_ended: (('placed', [(SELL, 100, 'MKT')], []),
                                               ('placed', [(SELL, 100, 'MKT')], [])),
}
CONTROLS = {
    control_the_other_order_is_still_listed: DEFERRED_NOTHING,
    control_an_order_no_recorded_answer_ever_listed: DEFERRED_NOTHING,
    control_an_order_this_client_placed_is_never_retired_by_absence: DEFERRED_NOTHING,
    control_a_later_read_that_fails_changes_nothing: DEFERRED_NOTHING,
    control_an_answer_on_a_socket_that_is_not_connected_changes_nothing: DEFERRED_NOTHING,
    control_a_view_from_before_a_reconnect_is_not_used: DEFERRED_NOTHING,
    control_a_late_answer_to_an_own_orders_read_is_not_an_all_clients_answer: DEFERRED_NOTHING,
    control_a_stop_beside_a_late_answer_to_an_own_orders_read: DEFERRED_NOTHING,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario', list(EXITS), ids=lambda scenario: scenario.__name__)
async def test_an_exit_beside_an_order_that_ended_elsewhere(desk, scenario):  # noqa: F811
    before, now = EXITS[scenario]
    assert await scenario(desk()) == (before if TREE == 'before' else now)


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario', list(CONTROLS), ids=lambda scenario: scenario.__name__)
async def test_what_the_unit_does_not_touch_is_the_same_on_both_trees(desk, scenario):  # noqa: F811
    assert await scenario(desk()) == CONTROLS[scenario]


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario', list(EXITS), ids=lambda scenario: scenario.__name__)
async def test_on_a_connection_on_which_a_request_was_given_up_every_exit_goes_as_before_the_unit(desk, scenario):  # noqa: F811
    """``reqOpenOrders`` and ``reqAllOpenOrders`` share one request key and
    IB's answer names no request, so once a request has been given up on a
    connection, a later "all-clients answer" may be the late answer to it -
    this client's orders only. Nothing such an answer lists, or does not
    list, releases a share: the seven exits go exactly as on the tree before
    the unit, on both trees (here the request given up is never answered at
    all: the rule does not wait to find out).

    One of the seven is different since owner decision 12 was built (D38):
    the manual order. Before D37 - and until D38 - an order without an API
    order id did not hold its shares against an exit at all (BUG-10), so the
    close beside one that had ended went out whatever was recorded. Now it
    holds them ("they hold their shares"), and on a connection that no
    longer records all-clients answers nothing can show that it ended: the
    close is DEFERRED behind it, nothing sent, nothing cancelled, and the
    answer says the re-read did not complete ("If the re-read fails, today's
    view is used and the reply says so"). That is D37's stated limit for an
    order of another client, now reached by a manual order as well."""
    d = desk()
    await _an_open_order_read_is_given_up(d)
    expected = EXITS[scenario][0]
    if scenario is a_close_beside_a_manual_order_that_ended and TREE != 'before':
        expected = DEFERRED_NOTHING
    assert await scenario(d) == expected


def test_every_difference_is_an_exit_that_was_held_back_and_is_now_sent():
    """The table itself: where the trees differ, the tree before sent
    NOTHING, or less, and wrote the same cancels; the tree with the unit
    sends the exit as requested. No exit that was sent before is missing,
    smaller, or of another kind now."""
    differ = {scenario.__name__: (before, now) for scenario, (before, now) in EXITS.items() if before != now}
    assert len(differ) == 6 and len(EXITS) == 7
    for before, now in differ.values():
        assert now[2] == before[2], 'a cancel differs'
        assert len(now[1]) == 1
        (side, quantity, kind), = now[1]
        for was_side, was_quantity, was_kind in before[1]:
            assert (was_side, was_kind) == (side, kind) and was_quantity < quantity


# --------------------------------------------------------------------------- a trader that cannot say

@pytest.mark.parametrize('answer', ['a mock', 1, 'yes', None, False], ids=repr)
def test_only_the_bool_true_says_an_order_ended_elsewhere(answer):
    """A stand-in trader (a ``MagicMock`` answers every call with a truthy
    mock) or an older one does not say "ended": every order counts, as it
    did before the question was asked. Another strategy's stop for the whole
    position defers the operator's close, whatever such a trader answers."""
    import reactivex as rx
    from unittest.mock import AsyncMock, MagicMock
    from ib_async import Contract, Order, OrderStatus, Trade
    from trader.objects import ContractOrderPair, ExecutorCondition
    from trader.trading.executioner import TradeExecutioner

    contract = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
    stop = Trade(contract, Order(orderId=12, clientId=9, action='SELL', totalQuantity=100.0, orderType='STP',
                                 auxPrice=1.0, account='DU1', orderRef='orb_other'),
                 OrderStatus(orderId=12, status='Submitted', remaining=100.0))
    trader = MagicMock()
    trader.ib_account = 'DU1'
    trader.trading_runtime_ib_client_id = 7
    trader.order_reduces_exposure = MagicMock(return_value=True)
    trader.enforce_approver_tier = AsyncMock(return_value=None)
    trader.unobserved_reduction_quantity = AsyncMock(return_value=0.0)
    trader._signed_position = MagicMock(return_value=100.0)
    trader.working_trades = lambda _contract: [stop]
    trader.every_working_order = trader.working_trades      # the list coordination reads (D38): the same book
    if answer != 'a mock':
        trader.ended_elsewhere = MagicMock(return_value=answer)
    placed, errors = [], []

    async def place(_contract, order):
        placed.append(order)
        return rx.from_iterable([MagicMock()])

    trader.client.subscribe_place_order = AsyncMock(side_effect=place)
    executioner = TradeExecutioner()
    executioner.connect(trader)
    order = Order(action='SELL', totalQuantity=100.0, orderType='MKT', account='DU1', orderRef='global')

    async def run():
        observable = await executioner.place_order(ContractOrderPair(contract=contract, order=order),
                                                   condition=ExecutorCondition.NO_CHECKS)
        observable.subscribe(on_next=lambda _: None, on_error=errors.append)

    asyncio.run(run())
    assert placed == [] and len(errors) == 1 and 'DEFERRED' in str(errors[0]), (placed, errors)
    trader.client.ib.cancelOrder.assert_not_called()


# --------------------------------------------------------------------------- the queue to the socket (the twentieth review, 2026-12-23)

@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [40, 100])
async def test_an_exit_goes_out_whole_while_the_lookups_of_a_scan_wait_for_ib(desk, quantity):  # noqa: F811
    """The read that says that the other client's order has ended stood behind 224 lookups and six previews of a margin, was given up on after five seconds,
    and no later one was recorded on that connection: an exit of 100 went out as one of 60 beside an ended SELL 40, and not at all beside one of 100."""
    from trader.common.ib_compat import new_limit_order
    d = desk()
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, owner='orb_theirs', order_id=THEIRS)
    await _all_clients_read(d)
    d.gateway.ends_elsewhere(theirs)
    for number in range(224):
        d.ib.client.reqContractDetails(50_000 + number, AAA)
    reading = asyncio.ensure_future(d.trader.reread_all_open_orders(5.0))
    for number in range(6):
        await asyncio.sleep(0.01)
        d.ib.client.placeOrder(60_000 + number, AAA, new_limit_order('BUY', 1, 7.5, tif='DAY', whatIf=True))
    await asyncio.wait_for(reading, 1.0)
    assert d.ib.client.transportState().queuedFrames > 100 and d.trader._no_request_given_up(d.ib) is True
    result = await asyncio.wait_for(d.exit(AAA, 100, 'global'), 3.0)
    d.gateway.placed = [request for request in d.gateway.placed if request.orderId < 60_000]        # without the previews
    assert _outcome(d, result, 0)[:2] == ('placed', [('SELL', Decimal(100), 'MKT')])
