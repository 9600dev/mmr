"""The numbers the journal holds are out of reach of every request from the
moment a connection is set up (BUG-192).

ib_async numbers every request and every order from ONE counter
(``Client.getReqId``), and it looks an error up by that number alone
(``Wrapper.error``): a notice addressed to a stream is applied to the order
that shares its number. The journals key a physical order by client and order
number, so MMR raises that counter above every number its journal holds
(``Trader._floor_order_ids``) - but until this file it did so only when the
next ORDER was numbered. Every other request of a new connection - the
account's PnL stream, each position's, the tickers - took its number from the
gateway's own counter, which a recreated gateway restarts and which knows
nothing of a number reserved just before a reconnect.

Measured here, on the real stack and the real library (``reconnect_harness``:
real ``Trader``, ``IBAIORx`` and ib_async 3; only the socket is a fake), on
the tree before the repair: an exit numbered 11 is held between its
reservation and its send; the link is replaced; the first ticker stream of
the new connection is numbered 11; the exit goes out as order 11; and IB's
"competing session" notice 10197 for that STREAM leaves the ORDER 'Cancelled'
in this process, its cancel event fired, while it is working at the broker. A
notice the library takes for a warning (10167) leaves it with the library's
warning marker instead.

Now the floor is taken once per connection when the connection is set up,
before MMR's first stream (``Trader.connected_event`` ->
``_floor_order_ids_at_setup``), and stays where it was as the second line:
the set-up's floor is added to the one the first order of a connection takes
for itself, and never switches that one off (a number whose journal write
lands after the set-up's read is seen by the order's own read, as before). It
refuses nothing and holds nothing up: a journal that cannot be read, or not
within ``ORDER_ID_FLOOR_SETUP_WAIT_S``, leaves the gateway's counter in force
for that set-up. The set-up handler gained no ``await`` for it (the journal
is read in a thread and waited for, bounded): which of two calls owns a
set-up, and when the first set-up of a start begins, are what they were.

What MMR cannot floor, and this file does not claim: the requests ib_async
itself makes while it connects, before any handler of MMR's runs. They are
one-shot requests (by reading of the library: an error for one is given to
the request, not to an order).
"""
import asyncio
import logging
import sqlite3
import threading
import time

import pytest

from reconnect_harness import CLIENT_ID, LinkWorld, stock
from trader.trading.trading_runtime import Trader

#: The bound production gives a set-up's read of the journal. The worlds below are given a long
#: one instead (a read that takes a second on a loaded machine is not what these tests are about);
#: the one test of the bound itself puts this back.
# (None on a tree that has no such bound: the tests then fail on what they assert, not at import.)
PRODUCTION_WAIT_S = getattr(Trader, 'ORDER_ID_FLOOR_SETUP_WAIT_S', None)

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MSFT = stock(272093, 'MSFT')                                    # not held: a ticker a strategy asks for
NVDA = stock(4815747, 'NVDA')                                   # another
MARKET = {'order_type': 'MARKET'}
COMPETING_SESSION = (10197, 'No market data during competing live session')
DELAYED_DATA = (10167, 'Requested market data is not subscribed. Displaying delayed market data.')


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(Trader, 'ORDER_ID_FLOOR_SETUP_WAIT_S', 60.0, raising=False)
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


def _order_ids(world, intent=None):
    """(connection index, order id) of every order frame the gateway received."""
    return [(session.index, frame['orderId'])
            for session in world.gateway.sessions for frame in session.asked('placeOrder')
            if intent is None or frame['orderRef'].endswith(f'|mmr:{intent}')]


def _journal_numbers(world) -> list:
    """Every order number the journal holds for this trader's client id."""
    journal = world.trader.server_order_journal()
    with journal.journal.transaction() as conn:
        rows = conn.execute('SELECT order_id FROM server_order_reservations WHERE client_id=? ORDER BY order_id',
                            (CLIENT_ID,)).fetchall()
    return [int(row['order_id']) for row in rows]


def _streams(world) -> dict:
    """number -> kind, for every stream ib_async holds on the CURRENT
    connection (the account's PnL, each position's PnL, the tickers): the
    library's own registry, which is where it looks a notice's stream up."""
    return {sub.reqId: type(sub).__name__ for sub in world.ib.wrapper.subscriptions}


def _numbers_mmr_took(world) -> dict:
    """number -> what it was taken for, for every request MMR made on the
    current connection that carries a number: its streams, and the execution
    replay of its set-up. (ib_async's connect asks for executions once before
    any handler of MMR's runs; that first one is the library's.)"""
    taken = dict(_streams(world))
    for number in world.gateway.session.asked('executions')[1:]:
        taken[number] = 'executions (set-up replay)'
    return taken


def _hold_an_exit_between_its_reservation_and_its_send(world, intent='exit-held'):
    """An exit that has reserved its order number and not yet sent the order.
    Returns (placement task, release, the number)."""
    trader = world.trader
    parked, release = asyncio.Event(), asyncio.Event()
    real = trader.reserve_broker_order

    async def held(order, is_exit=False, contract=None):
        await real(order, is_exit=is_exit, contract=contract)
        parked.set()
        await release.wait()

    trader.reserve_broker_order = held
    placement = world.loop.create_task(
        trader.place_expressive_order(AAPL, 'SELL', 100, MARKET, client_intent_id=intent))
    world.run(parked.wait())
    trader.reserve_broker_order = real
    (number,) = [order['orderId'] for order in trader.server_order_journal().get(intent)['orders']]
    return placement, release, number


def _reconnect(world):
    world.trader.reconnect()
    world.reconnected()
    assert world.set_up() and len(world.gateway.sessions) >= 2


# ------------------------------------------------------------------ as found, against the real library

def test_the_first_stream_of_a_new_connection_does_not_take_the_number_of_an_order_reserved_before_it(world):
    """(a) of the finding. The gateway's counter knows nothing of a number
    the client took and has not used yet: the new connection is announced the
    same next number as the old one, and its set-up makes the same requests.
    Before the repair the stream below was numbered exactly as the held
    order (11 and 11)."""
    placement, release, reserved = _hold_an_exit_between_its_reservation_and_its_send(world)
    _reconnect(world)

    world.publish(MSFT)                                     # a strategy asks for a ticker
    world.settle()
    (stream,) = [number for number, kind in _streams(world).items() if kind == 'MktDataSub']

    assert stream != reserved, f'the ticker stream and the held order are both numbered {reserved}'
    assert stream > reserved
    assert reserved not in _numbers_mmr_took(world)
    # ... and the held order still goes out, on the new connection, under the number it reserved
    release.set()
    assert world.run(placement).is_success()
    assert _order_ids(world) == [(1, reserved)]


@pytest.mark.parametrize('notice, base_status', [
    pytest.param(COMPETING_SESSION, 'Cancelled', id='10197, not a warning to the library'),
    pytest.param(DELAYED_DATA, 'ValidationError', id="10167, a warning to the library"),
])
def test_a_notice_for_the_first_stream_is_not_applied_to_an_order(world, notice, base_status):
    """(b) of the finding. IB addresses the notice to the STREAM. Before the
    repair the order that shared the stream's number took it: 'Cancelled'
    (with its cancel event fired) for a notice that is not a warning, the
    library's warning marker for one that is - ``base_status`` - while the
    broker had said 'Submitted' and nothing else."""
    placement, release, reserved = _hold_an_exit_between_its_reservation_and_its_send(world)
    _reconnect(world)
    world.publish(MSFT)
    world.settle()
    (stream,) = [number for number, kind in _streams(world).items() if kind == 'MktDataSub']
    release.set()
    result = world.run(placement)
    assert result.is_success()
    (trade,) = result.obj
    assert (trade.order.orderId, trade.orderStatus.status) == (reserved, 'Submitted')
    cancelled = []
    trade.cancelledEvent += cancelled.append

    world.gateway.error(*notice, req_id=stream)             # what IB says about the stream
    world.settle()

    assert trade.orderStatus.status == 'Submitted', (
        f'a notice for stream {stream} left order {reserved} {trade.orderStatus.status!r} in this process '
        f'(before the repair: {base_status!r})')
    assert cancelled == []
    assert world.trader.order_tracker.latest_status(reserved, trade=trade) == 'Submitted'


@pytest.mark.parametrize('notice, status', [
    pytest.param(COMPETING_SESSION, 'Cancelled', id='10197'),
    pytest.param(DELAYED_DATA, 'ValidationError', id='10167'),
])
def test_control_the_library_applies_a_notice_to_the_live_order_that_has_its_number(world, notice, status):
    """A control, true before and after: this is the behaviour of ib_async
    the repair keeps streams away from. A notice whose number is a live
    order's is applied to that order, whatever the notice is about. If an
    upgrade of the library changes this, the test says so."""
    result = _exit(world, AAPL, 'SELL', 100, 'the-exit')
    (trade,) = result.obj
    assert trade.orderStatus.status == 'Submitted'

    world.gateway.error(*notice, req_id=trade.order.orderId)
    world.settle()

    assert trade.orderStatus.status == status


# ------------------------------------------------------------------------------------- the statement

def _a_journal_with_numbers(world) -> list:
    """Four exits through the real path, each acknowledged and working, and a
    ticker a strategy subscribed to (so the next set-up re-publishes it)."""
    world.publish(MSFT)
    world.settle()
    for index, (contract, action, quantity) in enumerate(
            [(AAPL, 'SELL', 10), (AAPL, 'SELL', 20), (BHP, 'BUY', 5), (AAPL, 'SELL', 30)]):
        assert _exit(world, contract, action, quantity, f'earlier-{index}').is_success()
    held = _journal_numbers(world)
    assert len(held) == 4 and held == [number for _, number in _order_ids(world)]
    return held


RESTARTS = [
    pytest.param('at 1', id='the counter restarted at 1 (a recreated gateway)'),
    pytest.param('so that the first number MMR takes is the lowest the journal holds',
                 id="the counter restarted where MMR's first stream meets the journal's lowest number"),
]


@pytest.mark.parametrize('restarted', RESTARTS)
def test_no_request_of_a_new_connection_carries_a_number_the_journal_holds_for_this_client(world, restarted):
    """For ALL the requests MMR makes on a connection - the account's PnL
    stream (the first of them, made before the rest of the set-up), the
    execution replay, each position's PnL stream, the re-published tickers,
    and a ticker asked for after the set-up - none carries a number the
    journal holds for this client id, wherever the gateway's counter stands
    when the connection is made."""
    first_of_mmr = min(_numbers_mmr_took(world))            # on the first connection, announced 1
    library_takes = first_of_mmr - world.gateway.next_order_id
    held = _a_journal_with_numbers(world)
    world.gateway.next_order_id = 1 if restarted == 'at 1' else min(held) - library_takes

    world.drop()
    world.reconnected()
    assert world.set_up()
    world.publish(NVDA)                                     # and a stream asked for after the set-up
    world.settle()

    taken = _numbers_mmr_took(world)
    kinds = sorted(set(taken.values()))
    assert kinds == ['MktDataSub', 'PnLSingleSub', 'PnLSub', 'executions (set-up replay)'], kinds
    assert sum(1 for kind in taken.values() if kind == 'MktDataSub') == 2
    shared = {number: kind for number, kind in taken.items() if number in held}
    assert shared == {}, f'numbers the journal holds for client {CLIENT_ID}, taken by: {shared}'
    assert min(taken) > max(held)
    # the next order is numbered past all of it, as it always was
    assert _exit(world, BHP, 'BUY', 5, 'after-the-reconnect').is_success()
    (_, number), = _order_ids(world, 'after-the-reconnect')
    assert number > max(held) and number not in taken


# ----------------------------------------------------------------------------- what must not change

def test_a_journal_that_cannot_be_read_leaves_the_gateways_counter_in_force_and_the_set_up_complete(
        world, caplog):
    """The floor never was a condition of anything. With the journal
    unreadable the connection is set up as it always was, on the gateway's
    own numbers; the function says so, as it did; and an exit placed while
    the journal still cannot be read for the floor goes out."""
    held = _a_journal_with_numbers(world)
    real = world.trader.server_order_journal
    reads = []

    def unreadable():
        reads.append(world.loop.time())
        raise sqlite3.OperationalError('unable to open database file')

    world.gateway.next_order_id = 1
    world.trader.server_order_journal = unreadable
    world.drop()
    with caplog.at_level(logging.WARNING):
        world.reconnected()
    assert reads, 'the set-up never asked the journal'
    world.trader.server_order_journal = real

    assert world.set_up() and len(world.gateway.sessions) == 2, 'the set-up did not complete on the connection'
    assert [record.getMessage() for record in caplog.records
            if 'could not floor order ids from the journal' in record.getMessage()]
    assert min(_numbers_mmr_took(world)) <= max(held)       # the gateway's counter, as before the repair
    # the order path reads the journal again, and its number is past everything the journal holds
    assert _exit(world, BHP, 'BUY', 5, 'after-the-reconnect').is_success()
    (connection, number), = _order_ids(world, 'after-the-reconnect')
    assert connection == 1 and number > max(held)


def test_a_floor_that_raises_does_not_fail_the_set_up(world, caplog):
    """The call in the set-up is inside a guard of its own: whatever the
    floor does, the set-up goes on. (A failed set-up closes the link and
    starts again; a floor that kept failing would keep the trader
    reconnecting for ever.)"""
    real = world.trader._floor_order_ids_at_setup
    calls = []

    def broken():
        calls.append(world.loop.time())
        raise RuntimeError('the floor itself failed')

    world.trader._floor_order_ids_at_setup = broken
    world.drop()
    with caplog.at_level(logging.WARNING):
        world.reconnected()
    world.trader._floor_order_ids_at_setup = real

    assert calls, 'the set-up never asked for the floor'
    assert world.set_up() and len(world.gateway.sessions) == 2
    assert [record.getMessage() for record in caplog.records
            if 'order ids were not floored at connection set-up' in record.getMessage()
            and 'the floor itself failed' in record.getMessage()]


def test_a_journal_read_that_does_not_come_back_holds_up_neither_the_set_up_nor_an_exit(
        world, caplog, monkeypatch):
    """The set-up waits for the journal's answer for
    ``ORDER_ID_FLOOR_SETUP_WAIT_S`` - once for a connection, though its
    set-up handler runs twice after a reconnect - and no longer. Here the
    connection's own read of the journal does not come back (for thirty real
    seconds, far past the bound). The set-up completes on the gateway's
    counter and says so, and an exit placed then is not behind that read: it
    takes its own floor, as every order does, and goes out at once under a
    number past everything the journal holds."""
    assert PRODUCTION_WAIT_S is not None and 0 < PRODUCTION_WAIT_S <= 1.0, 'a short deadline'
    monkeypatch.setattr(Trader, 'ORDER_ID_FLOOR_SETUP_WAIT_S', PRODUCTION_WAIT_S)
    held = _a_journal_with_numbers(world)
    real = world.trader.server_order_journal
    stuck, reads = threading.Event(), []

    def stuck_the_first_time():
        reads.append(threading.current_thread().name)
        if len(reads) == 1:
            stuck.wait(30.0)                                # the connection's read: it does not come back
        return real()

    world.gateway.next_order_id = 1
    world.trader.server_order_journal = stuck_the_first_time
    try:
        began = time.monotonic()
        world.drop()
        with caplog.at_level(logging.WARNING):
            world.reconnected(within=600.0)
        took = time.monotonic() - began

        assert world.set_up() and len(world.gateway.sessions) == 2
        assert reads == ['order-id-floor'], 'the set-up waited for the journal more than once, or not at all'
        assert PRODUCTION_WAIT_S <= took < 15.0, took
        assert [record.getMessage() for record in caplog.records
                if 'could not floor order ids from the journal (no answer in' in record.getMessage()]
        assert min(_numbers_mmr_took(world)) <= max(held)   # the gateway's counter, as before the repair
        # the exit: placed now, sent now, while the connection's read is still out
        before, began = world.loop.time(), time.monotonic()
        assert _exit(world, BHP, 'BUY', 5, 'after-the-reconnect').is_success()
        assert world.loop.time() == before and time.monotonic() - began < 15.0, 'the exit waited'
        assert not stuck.is_set(), "the connection's read came back: the test examined nothing"
        assert len(reads) > 1 and 'order-id-floor' not in reads[1:]     # the order path's own reads
        (connection, number), = _order_ids(world, 'after-the-reconnect')
        # the gateway's counter restarted at 1 and the set-up's floor was not taken: only the
        # floor the order path takes for itself puts this number past the journal's
        assert connection == 1 and number > max(held)
    finally:
        stuck.set()
        world.trader.server_order_journal = real


@pytest.mark.parametrize('restarted', ['at 1', 'not at all'])
def test_a_reservation_written_after_the_set_up_read_the_journal_is_below_the_next_orders_number(
        world, monkeypatch, restarted):
    """The set-up's floor is ADDED to the one an order takes for itself; it
    does not stand in for it. An exit takes its number on the old connection
    and the write of its reservation is still queued when the link is
    replaced (the hours of a slow journal). The new connection's set-up reads
    a journal that does not hold that number yet; the write lands; the held
    exit goes out on the new connection under its number. A later exit must
    be numbered past it - which only the read made when THAT order is
    numbered can see to, as it did before the set-up took a floor of its own.

    Measured with a set-up that marked the connection as floored for the
    order path too: the two exits below reached the broker on one connection
    under ONE number (to IB the second is a modification of the first)."""
    trader = world.trader
    assert _exit(world, BHP, 'BUY', 5, 'earlier').is_success()
    for _ in range(12):                                     # other requests of the old connection
        world.ib.client.getReqId()
    parked, release = asyncio.Event(), asyncio.Event()
    real_to_thread = asyncio.to_thread

    async def to_thread(func, *args, **kwargs):
        if getattr(func, '__name__', '') == 'reserve_order' and args and args[0] == 'exit-held':
            parked.set()
            await release.wait()                            # the write is queued, not made
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, 'to_thread', to_thread)
    placement = world.loop.create_task(
        trader.place_expressive_order(AAPL, 'SELL', 100, MARKET, client_intent_id='exit-held'))
    world.run(parked.wait())
    before_the_write = _journal_numbers(world)
    if restarted == 'at 1':
        world.gateway.next_order_id = 1
    _reconnect(world)                                       # the set-up reads the journal: the number is not in it

    release.set()                                           # the write lands, and the held exit goes out
    assert world.run(placement).is_success()
    (connection, held), = _order_ids(world, 'exit-held')
    assert connection == 1 and held > max(before_the_write)
    assert _journal_numbers(world) == before_the_write + [held]
    # the other requests of the new connection, until its counter stands at the held number
    while world.ib.client._reqIdSeq < held:
        world.ib.client.getReqId()

    assert _exit(world, BHP, 'BUY', 35, 'after-the-write').is_success()
    (_, number), = _order_ids(world, 'after-the-write')
    assert number != held, f'two exits went out on one connection under order number {held}'
    assert number > held
    on_the_new_connection = [number for connection, number in _order_ids(world) if connection == 1]
    assert len(set(on_the_new_connection)) == len(on_the_new_connection) == 2


def test_the_floor_is_taken_once_for_a_connection_and_again_for_the_next(world):
    """Once per connection for the order path, exactly as before the set-up
    took a floor: the FIRST order numbered on a connection reads the
    journal's highest number, and the orders after it find the floor taken.
    The set-up's read is one more, before that, and is not counted as the
    order path's: two reads for a connection, however many orders follow."""
    journal = world.trader.server_order_journal()
    real = journal.max_order_id
    reads = []

    def counted(client_id):
        reads.append(world.gateway.session.index)
        return real(client_id)

    journal.max_order_id = counted
    world.drop()
    world.reconnected()
    assert reads == [1]                                     # the set-up's
    assert _exit(world, AAPL, 'SELL', 10, 'one').is_success()
    assert reads == [1, 1]                                  # the first order's own, as it always was
    assert _exit(world, AAPL, 'SELL', 10, 'two').is_success()
    assert reads == [1, 1]
    world.drop()
    world.reconnected()
    assert reads == [1, 1, 2]
    assert _exit(world, AAPL, 'SELL', 10, 'three').is_success()
    assert reads == [1, 1, 2, 2]
    assert _exit(world, AAPL, 'SELL', 10, 'four').is_success()
    assert reads == [1, 1, 2, 2]
