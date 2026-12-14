"""An exit in flight when the socket closes: what it is told, what it leaves
reserved, and how many orders reach the wire.

``Trader.reconnect()`` takes no order lock, and a peer can close the socket at
any moment, so a placement can meet a closed socket at every ``await`` it has.
The rules that then apply are pinned one by one elsewhere (the intent journal,
the phantom-reservation rule, 'one intent is never sent twice'); what no test
did was close a socket under an order, or run the reconnect beside one.

Here an exit goes through the real path - ``place_expressive_order``, the real
executioner, the durable intent journal, the order tracker - and out through
real ib_async, and the socket is closed at a named instant
(``tests/reconnect_harness.py``; nothing below ib_async is real, so "sent"
means a PlaceOrderRequest frame the gateway decoded). The account holds a long
position in USD and a short one in AUD: the exits are a SELL and a BUY to
cover.

For each instant: the class of the reply, what the journal holds, and the
frames on the wire. Three statements of the form "for ALL instants":

* at most one order is sent for one intent, however often it is retried;
* an answer that says "nothing was sent" is true;
* a later exit is not deferred behind a send that never left the process.

The third was not promised until 2026-12-13 (the register's UNSURE-02): a
send ib_async refused on a closed socket was answered UNKNOWN and kept its
reservation until an operator settled it. The owner's decision 17b - "a
synchronous Not-connected from the send proves nothing left the process" -
made it a statement like the other two: such a send is answered "not sent",
its reservation is released, and the next exit of the same shares goes out.
"""
import asyncio

import pytest

from reconnect_harness import CLIENT_ID, LinkWorld, stock

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MARKET = {'order_type': 'MARKET'}
EXITS = [pytest.param(AAPL, 'SELL', 100, id='sell the long'),
         pytest.param(BHP, 'BUY', 40, id='cover the short')]


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.gateway.acknowledge_orders = True
    world.start()
    yield world
    world.close()


def _exit(world, contract, action, quantity, intent):
    return world.run(world.trader.place_expressive_order(contract, action, quantity, MARKET,
                                                         client_intent_id=intent))


def _sent(world, intent=None):
    """(connection index, order id) of every order frame the gateway received
    (for one intent, when given)."""
    return [(session.index, frame['orderId'])
            for session in world.gateway.sessions for frame in session.asked('placeOrder')
            if intent is None or frame['orderRef'].endswith(f'|mmr:{intent}')]


def _journal(world, intent):
    row = world.trader.server_order_journal().get(intent)
    return row['status'], [order['orderId'] for order in row['orders']]


def _reserved(world, contract, action) -> float:
    return world.run(world.trader.unobserved_reduction_quantity(contract, action))


# ------------------------------------------------- 1. the socket is already down at id allocation

@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_socket_already_down_the_exit_is_refused_with_nothing_reserved_and_nothing_sent(
        world, contract, action, quantity):
    world.gateway.connects.extend(['refuse'] * 3)
    world.drop()
    world.settle()

    refused = _exit(world, contract, action, quantity, 'exit-while-down')

    assert not refused.is_success()
    assert refused.not_submitted is True, 'this answer can say so: no order id was even allocated'
    assert _journal(world, 'exit-while-down') == ('REJECTED', [])
    assert _sent(world) == [] and _reserved(world, contract, action) == 0.0

    # the link comes back
    world.reconnected()
    assert world.set_up()
    again = _exit(world, contract, action, quantity, 'exit-while-down')
    assert not again.is_success() and again.error == refused.error, 'a REJECTED intent replays its refusal'
    assert _sent(world) == [], 'the refused intent was sent after all'
    assert _journal(world, 'exit-while-down') == ('REJECTED', [])
    fresh = _exit(world, contract, action, quantity, 'exit-after-the-outage')
    assert fresh.is_success()
    assert [connection for connection, _ in _sent(world, 'exit-after-the-outage')] == [1]
    assert len(_sent(world)) == 1


def test_a_replayed_refusal_still_says_that_nothing_was_sent(world):
    """The first answer carries not_submitted, and so does the same stored
    refusal replayed for the same intent id: the journal row still shows that
    no order was ever reserved. (Until BUG-181 was repaired the replay did
    not, and this test pinned that by name: (True, False).)"""
    world.gateway.connects.append('refuse')
    world.drop()
    world.settle()
    first = _exit(world, AAPL, 'SELL', 100, 'exit-while-down')
    replayed = _exit(world, AAPL, 'SELL', 100, 'exit-while-down')
    assert (first.not_submitted, replayed.not_submitted) == (True, True)
    assert _journal(world, 'exit-while-down') == ('REJECTED', []) and _sent(world) == []


# ------------------------------------------- 2. it closes between the reservation and the send

def _cut_after_the_reservation(world, contract, action, quantity, intent, close):
    trader = world.trader
    real = trader.reserve_broker_order

    async def reserve_then_the_socket_closes(order, is_exit=False, contract=None):
        await real(order, is_exit=is_exit, contract=contract)
        close()

    trader.reserve_broker_order = reserve_then_the_socket_closes
    try:
        return _exit(world, contract, action, quantity, intent)
    finally:
        trader.reserve_broker_order = real


CLOSERS = [pytest.param('the gateway closes it', id='peer close'),
           pytest.param('reconnect() closes it', id='forced reconnect')]


def _closer(world, how):
    return world.drop if how == 'the gateway closes it' else world.trader.reconnect


@pytest.mark.parametrize('how', CLOSERS)
@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_UNSURE_02_an_exit_cut_between_reservation_and_send_is_told_it_was_not_sent_and_holds_no_shares(
        world, contract, action, quantity, how):
    """The owner's decision 17b (2026-12-13): "a synchronous Not-connected
    from the send proves nothing left the process". ib_async refuses a send
    on a closed socket before the frame is queued and before it records the
    Trade, so the exit that met one is answered as what it is - not sent -
    and leaves nothing reserved.

    Until then this test pinned the contract of that day by name (UNSURE-02):
    the answer was UNKNOWN, the reservation stayed, and because a claim older
    than the next session's replay is never released by absence, the next
    exit of those shares was DEFERRED until an operator ran `mmr reservations
    settle` - although no frame had ever left the process."""
    cut = _cut_after_the_reservation(world, contract, action, quantity, 'exit-cut', _closer(world, how))

    assert not cut.is_success()
    assert cut.not_submitted is True
    assert 'UNKNOWN' not in cut.error and 'DEFERRED' not in cut.error
    assert _journal(world, 'exit-cut') == ('REJECTED', [])
    assert _sent(world) == [], 'nothing left the process'
    assert world.ib.trades() == []                          # ib_async records a Trade only after its send

    world.reconnected()
    assert world.set_up()
    assert _reserved(world, contract, action) == 0.0, 'a send that never left still holds its shares'
    # the same intent replays its refusal and is never sent ...
    again = _exit(world, contract, action, quantity, 'exit-cut')
    assert not again.is_success() and again.error == cut.error, 'a REJECTED intent replays its refusal'
    assert _journal(world, 'exit-cut') == ('REJECTED', []) and _sent(world) == []
    # ... and a new exit of the same shares goes out, once, on the live connection
    later = _exit(world, contract, action, quantity, 'exit-next-bar')
    assert later.is_success(), later.error
    assert [connection for connection, _ in _sent(world)] == [1], 'exactly one order, on the live connection'
    assert len(_sent(world, 'exit-next-bar')) == 1 and _sent(world, 'exit-cut') == []
    # No settlement was needed: the cut send is on nobody's list.
    assert [row['intent_id'] for row in world.run(world.trader.list_order_reservations())] == ['exit-next-bar']


def test_an_exit_whose_send_was_refused_by_a_closed_socket_is_told_nothing_was_sent(world):
    cut = _cut_after_the_reservation(world, AAPL, 'SELL', 100, 'exit-cut', world.drop)
    assert _sent(world) == []
    assert cut.not_submitted is True


def test_after_the_reconnect_the_next_exit_is_not_deferred_behind_a_send_that_never_left(world):
    _cut_after_the_reservation(world, BHP, 'BUY', 40, 'exit-cut', world.drop)
    world.reconnected()
    world.advance(300)
    assert _sent(world) == []
    later = _exit(world, BHP, 'BUY', 40, 'exit-next-bar')
    assert later.is_success(), later.error


# --------------------------------------------- 3. it closes while the order is on its way

@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_the_order_leaves_and_the_socket_closes_before_any_answer(world, contract, action, quantity):
    """The frame reached the gateway; no status ever came back. The reply is
    success (the order may be working) and the claim stays. After the
    reconnect the gateway here says nothing about that order - neither open
    nor completed - and while its fate is unknown neither the same intent nor
    a new one sends a second order for those shares."""
    world.gateway.hangup_on['placeOrder'] = 1

    result = _exit(world, contract, action, quantity, 'exit-in-flight')

    assert result.is_success()
    status, order_ids = _journal(world, 'exit-in-flight')
    assert status == 'SUBMITTED' and len(order_ids) == 1
    assert _sent(world) == [(0, order_ids[0])]
    assert result.obj[0].orderStatus.status == 'Disconnected'       # ib_async's transport marker, not a broker status

    world.reconnected()
    again = _exit(world, contract, action, quantity, 'exit-in-flight')
    assert not again.is_success() and 'already claimed' in again.error
    assert _reserved(world, contract, action) == quantity
    later = _exit(world, contract, action, quantity, 'exit-next-bar')
    assert not later.is_success() and later.error.startswith('DEFERRED:')
    assert _sent(world) == [(0, order_ids[0])], 'a second order was sent for the same shares'


# ----------------------------------------------------------- 4. it closes after the order was accepted

def test_the_order_is_accepted_and_then_the_socket_closes(world):
    """The order is working at the broker when the link goes. The session's
    own record of it turns 'Disconnected' - a fact about the transport, which
    must not be read as the order having ended - and until the broker reports
    on it again its shares stay claimed and its intent stays spent."""
    result = _exit(world, AAPL, 'SELL', 100, 'exit-accepted')
    trade = result.obj[0]
    assert result.is_success() and trade.orderStatus.status == 'Submitted'
    order_id = trade.order.orderId
    assert _journal(world, 'exit-accepted') == ('SUBMITTED', [order_id]) and _sent(world) == [(0, order_id)]

    world.drop()
    world.settle()

    # the session marks it Disconnected; the book still counts it as open, and the
    # tracker keeps the BROKER's last word
    assert trade.orderStatus.status == 'Disconnected'
    assert world.trader.book.get_open_order_count() == 1
    assert world.trader.order_tracker.latest_status(order_id, trade=trade) == 'Submitted'

    world.reconnected()
    assert not _exit(world, AAPL, 'SELL', 100, 'exit-accepted').is_success()
    assert _reserved(world, AAPL, 'SELL') == 100
    assert _sent(world) == [(0, order_id)]


# ------------------------------------------------- 5. it closes after a cancel, before its answer

def test_the_socket_closes_after_the_exits_own_stop_was_asked_to_cancel(world):
    """The exit must first retire the working stop that reserves the same
    shares. The cancel goes out, the socket closes before it is confirmed:
    the exit itself is never sent, and its answer says so."""
    stop = world.run(world.trader.place_standalone_order(
        AAPL, 'SELL', 100, 'STP', aux_price=138.25, client_intent_id='protective-stop'))
    assert stop.is_success()
    (_, stop_id), = _sent(world)
    world.gateway.hangup_on['cancelOrder'] = 1

    result = _exit(world, AAPL, 'SELL', 100, 'exit-after-cancel')

    assert not result.is_success()
    assert result.error == 'UNKNOWN: competing reduction cancellation not confirmed'
    assert result.not_submitted is True
    assert _journal(world, 'exit-after-cancel') == ('RETRYABLE', [])
    assert world.gateway.sessions[0].asked('cancelOrder') == [stop_id]
    assert _sent(world) == [(0, stop_id)], 'the exit was sent although its stop was not known to be cancelled'


# ----------------------------------------------- the real reconnect beside a placement that is held

def _park(world, where):
    """Hold the next placement at a named point. Returns (parked, release)."""
    trader = world.trader
    parked, release = asyncio.Event(), asyncio.Event()
    if where == 'between the reservation and the send':
        real = trader.reserve_broker_order

        async def held(order, is_exit=False, contract=None):
            await real(order, is_exit=is_exit, contract=contract)
            parked.set()
            await release.wait()

        trader.reserve_broker_order = held
    else:                                                   # 'before an order id is allocated'
        real = trader.unobserved_reduction_quantity

        async def held(contract, action):
            parked.set()
            await release.wait()
            return await real(contract, action)

        trader.unobserved_reduction_quantity = held
    return parked, release


PARKED_AT = ['before an order id is allocated', 'between the reservation and the send']


@pytest.mark.parametrize('where', PARKED_AT)
@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_placement_held_across_a_whole_reconnect_sends_one_order_on_the_new_connection(
        world, where, contract, action, quantity):
    """The reconnect does not wait for the order lock: it closes the socket,
    reconnects and re-subscribes while the placement holds the lock. When the
    placement goes on, its one order goes out on the live connection - never
    on the dead IB object, never twice."""
    trader, gateway = world.trader, world.gateway
    old_ib = world.ib
    parked, release = _park(world, where)
    placement = world.loop.create_task(
        trader.place_expressive_order(contract, action, quantity, MARKET, client_intent_id='exit-held'))
    world.run(parked.wait())
    assert trader._order_lock.locked()

    trader.reconnect()                                      # what a 1101 or a silent link does
    world.reconnected()

    assert world.set_up() and world.ib is not old_ib, 'the reconnect waited for the placement'
    assert trader._order_lock.locked() and not placement.done()
    assert _sent(world) == []
    release.set()
    result = world.run(placement)

    assert result.is_success(), result.error
    status, order_ids = _journal(world, 'exit-held')
    assert status == 'SUBMITTED' and len(order_ids) == 1
    assert _sent(world) == [(1, order_ids[0])], 'one order, on the new connection'
    assert gateway.sessions[0].asked('placeOrder') == []
    assert old_ib.trades() == [] and [t.order.orderId for t in world.ib.trades()] == order_ids
    # and the intent stays spent
    assert not _exit(world, contract, action, quantity, 'exit-held').is_success()
    assert len(_sent(world)) == 1


@pytest.mark.parametrize('where, reply, journal', [
    ('before an order id is allocated', 'refused, nothing sent', ('REJECTED', 0)),
    # Until decision 17b this cell read ('UNKNOWN', ('UNKNOWN', 1)): the send met the closed socket
    # with its order reserved, and the reservation stayed.
    ('between the reservation and the send', 'refused, nothing sent', ('REJECTED', 0)),
])
def test_a_placement_that_goes_on_while_the_socket_is_still_down_sends_nothing(world, where, reply, journal):
    trader = world.trader
    parked, release = _park(world, where)
    placement = world.loop.create_task(
        trader.place_expressive_order(AAPL, 'SELL', 100, MARKET, client_intent_id='exit-held'))
    world.run(parked.wait())
    world.gateway.connects.extend(['refuse'] * 3)

    trader.reconnect()
    world.settle()
    assert world.reconnecting() and not world.ib.isConnected()
    release.set()
    result = world.run(placement)

    assert not result.is_success()
    if reply == 'refused, nothing sent':
        # No order id was allocated, or ib_async refused the send and the
        # reservation was given back: either way this answer can say so.
        assert result.not_submitted is True, 'nothing was sent, and the answer does not say so'
    assert ('UNKNOWN' in result.error) is (reply == 'UNKNOWN')
    status, order_ids = _journal(world, 'exit-held')
    assert (status, len(order_ids)) == journal
    assert _sent(world) == []
    world.reconnected()
    assert world.set_up() and _sent(world) == []


def test_an_order_reserved_before_the_reconnect_goes_out_under_its_old_id(world):
    """The id was allocated on the OLD connection's counter; the order is
    sent with it on the NEW connection - it is the id the journal holds for
    it. Two facts, neither of which depends on where a gateway starts a
    connection's ids: the order goes out on the second connection under the
    id reserved on the first, and the next order's id is past it.

    (Until BUG-192 was repaired this was pinned by name, as that day's
    behaviour: the new connection's counter was raised above the journal's
    highest id only when the next ORDER id was allocated, and until then a
    stream of the new connection could be given the held order's id. The
    counter is now raised when the connection is set up as well
    (``Trader.connected_event``; tests/test_request_numbers_on_a_new_connection.py).
    Both facts stand as they stood.)"""
    trader = world.trader
    parked, release = _park(world, 'between the reservation and the send')
    placement = world.loop.create_task(
        trader.place_expressive_order(AAPL, 'SELL', 100, MARKET, client_intent_id='exit-held'))
    world.run(parked.wait())
    _, (reserved_id,) = _journal(world, 'exit-held')        # reserved while the first connection was up
    assert len(world.gateway.sessions) == 1
    trader.reconnect()
    world.reconnected()
    release.set()
    assert world.run(placement).is_success()
    assert _sent(world) == [(1, reserved_id)], 'not sent on the new connection under the id it had reserved'
    # the next order's id is past it
    assert _exit(world, BHP, 'BUY', 40, 'cover').is_success()
    (connection, cover_id), = _sent(world, 'cover')
    assert connection == 1 and cover_id > reserved_id, 'an order id in use was handed out again'


# ------------------------------------------------ who an order is sent as, after a reconnect

@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_an_exit_after_a_reconnect_is_sent_as_the_client_and_for_the_account_it_is_journaled_under(
        world, contract, action, quantity):
    """The journal knows a reservation by (intent, client id, order id) and
    the broker knows the order by (client id, order id). They are the same
    order only while the connection it goes out on was made under the client
    id the journal writes down. A reconnect that comes back under another id
    is connected, subscribed and green - and every order after it is, at the
    broker, somebody else's: its reservation can never be matched with it.

    The order also names the account the journal names. The login manages a
    master account beside the trader's, listed first, and that account holds
    9,000 AAPL of its own; a sibling sub-account, listed last, is LONG 1,250
    BHP where the trader is short 40 (so the cover below is an exit only for
    the account it is sent for)."""
    world.drop()
    world.reconnected()

    result = _exit(world, contract, action, quantity, 'exit-after-the-reconnect')

    assert result.is_success(), result.error
    (connection, order_id), = _sent(world, 'exit-after-the-reconnect')
    session = world.gateway.sessions[connection]
    frame, = session.asked('placeOrder')
    row = world.trader.server_order_journal().get('exit-after-the-reconnect')
    assert connection == 1, 'not sent on the connection the reconnect made'
    assert row['orders'] == [{'orderId': order_id, 'clientId': session.client_id}], (
        f'journaled as {row["orders"]}; sent as order {order_id} of client {session.client_id}')
    assert session.client_id == CLIENT_ID
    assert (frame['account'], row['account']) == ('DU_FAKE', 'DU_FAKE')
    assert (frame['action'], float(frame['totalQuantity'])) == (action, float(quantity))
    # and the broker's answer for (client id, order id) is heard as this order's
    assert result.obj[0].orderStatus.status == 'Submitted'


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_an_exit_after_a_reconnect_that_was_told_the_client_id_is_in_use_is_still_an_order_of_the_journals_client(
        world, contract, action, quantity):
    """The same statement after the one reconnect that is ASKED to break it.
    The gateway still holds the connection that dropped and answers the next
    two attempts with IB 326, "Unable to connect as the client id is already
    in use. Retry with a unique client id." A trader that takes the advice
    is connected at once, and the exit below goes out - under an id the
    journal has never written down. The trader waits instead, and the exit
    it sends on the connection it is finally given is client 7's, as its
    reservation says."""
    world.gateway.connects.extend(['in_use', 'in_use'])
    world.drop()
    world.reconnected()
    assert [session.outcomes_of('startApi') for session in world.gateway.sessions] == [
        ['answered'], ['refused'], ['refused'], ['answered']]

    result = _exit(world, contract, action, quantity, 'exit-after-326')

    assert result.is_success(), result.error
    (connection, order_id), = _sent(world, 'exit-after-326')
    session = world.gateway.sessions[connection]
    row = world.trader.server_order_journal().get('exit-after-326')
    assert connection == 3, 'not sent on the connection the gateway finally accepted'
    assert row['orders'] == [{'orderId': order_id, 'clientId': session.client_id}], (
        f'journaled as {row["orders"]}; sent as order {order_id} of client {session.client_id}')
    assert session.client_id == CLIENT_ID
    assert [s.client_id for s in world.gateway.sessions] == [CLIENT_ID] * 4, 'an attempt was made as another client'
    assert result.obj[0].orderStatus.status == 'Submitted'


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_trader_with_an_order_working_is_told_that_its_client_id_is_in_use_and_comes_back_as_that_orders_client(
        world, contract, action, quantity):
    """The trader the rule exists for. In the two tests above nothing of the
    trader's is at the broker when its reconnect is told IB 326. Here an
    exit is WORKING there - sent, acknowledged, journaled as an order of
    client 7 - when the socket drops. The gateway, which still holds the
    connection that dropped, says 326 to three attempts, and the process
    does not run for ten minutes in the middle of them (the loop sees that,
    asks at once and starts its waits again).

    "We have an order working and cannot wait for the gateway to let go" is
    the invitation at its most urgent, and accepting it is the harm itself:
    the order that is working is client 7's, and so is its reservation. The
    trader makes all four attempts as client 7; the journal still knows the
    working order as (that order id, client 7); and the exit of the OTHER
    position, sent on the connection the trader is finally given, is client
    7's as well, under an order id that was not in use."""
    working = _exit(world, contract, action, quantity, 'working-when-the-link-died')
    assert working.is_success() and working.obj[0].orderStatus.status == 'Submitted'
    (_, working_id), = _sent(world, 'working-when-the-link-died')
    journal = world.trader.server_order_journal()
    assert journal.get('working-when-the-link-died')['orders'] == [{'orderId': working_id, 'clientId': CLIENT_ID}]

    gateway = world.gateway
    gateway.connects.extend(['in_use'] * 3)
    world.settle()
    world.drop()
    dropped = world.loop.time()
    world.until(lambda: len(gateway.attempts) == 1 + 2)
    world.settle()                                          # told 326 at 2 and 6 s; the 8 s wait is on
    world.loop.suspend(600.0)
    world.reconnected()

    sessions = gateway.sessions
    assert [session.outcomes_of('startApi') for session in sessions] == [
        ['answered'], ['refused'], ['refused'], ['refused'], ['answered']]
    assert [session.client_id for session in sessions] == [CLIENT_ID] * 5, 'an attempt was made as another client'
    assert [session.opened_at - dropped for session in sessions[1:]] == [2, 6, 606, 610], 'the sleep was not seen'
    assert journal.get('working-when-the-link-died')['orders'] == [{'orderId': working_id, 'clientId': CLIENT_ID}]

    other, other_action, other_quantity = [exit_.values for exit_ in EXITS if exit_.values[0] is not contract][0]
    result = _exit(world, other, other_action, other_quantity, 'exit-beside-the-working-one')
    assert result.is_success(), result.error
    (connection, order_id), = _sent(world, 'exit-beside-the-working-one')
    assert connection == 4, 'not sent on the connection the gateway finally accepted'
    assert journal.get('exit-beside-the-working-one')['orders'] == [
        {'orderId': order_id, 'clientId': sessions[connection].client_id}]
    assert sessions[connection].client_id == CLIENT_ID and order_id != working_id
    assert result.obj[0].orderStatus.status == 'Submitted'
