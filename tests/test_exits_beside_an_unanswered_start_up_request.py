"""Exits on a connection whose start-up requests the gateway never answered:
what reaches the broker (BUG-436, fix unit C54).

The repair withdraws, inside ib_async's connect, the start-up request that
connect gave up on (``ib_compat.withdrawing_unanswered_startup_requests``). It
is on no path an order takes. This file is the differential of exits for it
all the same, because the instant it acts at is one in which orders can be
placed: the same five exits run on the tree before the repair and on the tree
with it, and what each sends is written down here.

The state. The socket dropped; the reconnect's new connection is up - the API
answers - and the gateway answers NONE of the three start-up requests the
repair is about (positions, open orders, completed orders). ib_async's connect
is waiting out its ten seconds for them, ``setup_subscriptions`` has not run.
Every exit below is placed THERE, two seconds into those ten, so that whatever
it waits on lasts across the instant at which ib_async gives the three up - the
instant the repair acts at.

What must be equal on both trees, and is: each exit's answer, every order
frame the gateway decoded, every cancel. Nothing is refused, delayed, shrunk,
resized or cancelled by the repair. The one difference is after the exits and
is the repair itself: the setup that follows the connect completes at its
first attempt (asserted here as "the positions were asked twice, not three
times").

Everything below ib_async is ``tests/reconnect_harness.py``: "sent" means a
PlaceOrderRequest frame its gateway decoded. Set ``MMR_C54_EXITS_OUT`` to a
path to have every scenario's record written there as JSON (that is how the two
trees were compared).
"""
import json
import os

import pytest

from reconnect_harness import LinkWorld, stock

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MARKET = {'order_type': 'MARKET'}
STARTUP_REQUESTS = ('positions', 'openOrders', 'completedOrders')
_RECORDS: dict = {}


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.gateway.acknowledge_orders = True
    world.start()
    yield world
    world.close()


def _record(name: str, record: dict) -> dict:
    """Keep a scenario's record (and write all of them where asked)."""
    _RECORDS[name] = record
    path = os.environ.get('MMR_C54_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


def _exit(world, contract, action, quantity, intent, **kwargs):
    return world.run(world.trader.place_expressive_order(contract, action, quantity, MARKET,
                                                         client_intent_id=intent, **kwargs))


def _sent(world) -> list:
    """Every order frame the gateway received: [connection, action, quantity, type, intent]."""
    return [[session.index, frame['action'], float(frame['totalQuantity']), frame['orderType'],
             frame['orderRef'].rpartition('|mmr:')[2]]
            for session in world.gateway.sessions for frame in session.asked('placeOrder')]


def _cancels(world) -> list:
    return [[session.index, order_id] for session in world.gateway.sessions
            for order_id in session.asked('cancelOrder')]


def _answer(result) -> list:
    """The class of a reply: success, and the first word of a refusal."""
    return [result.is_success(), (result.error or '').split(':')[0].split(' ')[0] if not result.is_success() else '']


def _onto_a_connection_whose_start_up_requests_go_unanswered(world) -> None:
    """Drop the socket and stop two seconds into the new connection's start-up
    sync: the API is up, none of the three requests has an answer, ib_async
    will give them up eight seconds from now."""
    world.settle()
    before = world.ib
    for name in STARTUP_REQUESTS:
        world.gateway.unanswered[name] = 1
    world.drop()
    world.until(lambda: len(world.gateway.sessions) == 2 and all(
        world.gateway.session.asked(name) for name in STARTUP_REQUESTS))
    world.advance(2)
    session = world.gateway.session
    assert world.ib is not before and world.ib.isConnected(), 'control: a new connection, API up'
    assert [session.outcomes_of(name) for name in STARTUP_REQUESTS] == [['silent']] * 3, (
        'control: asked once each, by the start-up sync, and not answered')
    assert 'pnl' not in session.names(), 'control: setup_subscriptions has not run on it'


def _the_setup_that_follows(world) -> dict:
    """Let the reconnect finish, and say how: the repair's own difference."""
    world.reconnected()
    assert world.set_up(), 'control: the reconnect finished its setup'
    session = world.gateway.session
    return {'connections': len(world.gateway.sessions), 'positions asked': len(session.asked('positions'))}


SET_UP_AT_ITS_FIRST_ATTEMPT = {'connections': 2, 'positions asked': 2}


def test_1_a_plain_close_is_sent_whole(world):
    _onto_a_connection_whose_start_up_requests_go_unanswered(world)
    long_closed = _exit(world, AAPL, 'SELL', 100, 'close-long')
    short_covered = _exit(world, BHP, 'BUY', 40, 'cover-short')
    record = _record('1 plain close', {'answers': [_answer(long_closed), _answer(short_covered)],
                                       'sent': _sent(world), 'cancels': _cancels(world)})
    assert record == {'answers': [[True, ''], [True, '']], 'cancels': [],
                      'sent': [[1, 'SELL', 100.0, 'MKT', 'close-long'], [1, 'BUY', 40.0, 'MKT', 'cover-short']]}
    assert _the_setup_that_follows(world) == SET_UP_AT_ITS_FIRST_ATTEMPT
    assert _sent(world) == record['sent'], 'nothing was sent again by the setup that followed'


def test_2_a_partial_close_is_sent_at_the_size_asked(world):
    _onto_a_connection_whose_start_up_requests_go_unanswered(world)
    trimmed = _exit(world, AAPL, 'SELL', 40, 'trim-long')
    record = _record('2 partial close', {'answers': [_answer(trimmed)], 'sent': _sent(world),
                                         'cancels': _cancels(world)})
    assert record == {'answers': [[True, '']], 'cancels': [], 'sent': [[1, 'SELL', 40.0, 'MKT', 'trim-long']]}
    assert _the_setup_that_follows(world) == SET_UP_AT_ITS_FIRST_ATTEMPT
    assert _sent(world) == record['sent'] and _cancels(world) == []


def test_3_an_exit_beside_a_working_stop(world):
    """The stop was placed and acknowledged on the old connection. The new
    connection has been told of no open order (its start-up request for them
    is one of the three unanswered), so the stop is an unconfirmed send and
    the close waits behind it - on both trees. The stop is not cancelled."""
    stop = world.run(world.trader.place_standalone_order(
        AAPL, 'SELL', 100, 'STP', aux_price=140.0, order_ref='orb', client_intent_id='protective-stop'))
    assert stop.is_success(), stop.error
    _onto_a_connection_whose_start_up_requests_go_unanswered(world)
    closed = _exit(world, AAPL, 'SELL', 100, 'close-beside-stop')
    record = _record('3 exit beside a working stop', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world)})
    assert record == {'answers': [[False, 'DEFERRED']], 'cancels': [],
                      'sent': [[0, 'SELL', 100.0, 'STP', 'protective-stop']]}
    assert 'protective-stop/' in closed.error
    assert _the_setup_that_follows(world) == SET_UP_AT_ITS_FIRST_ATTEMPT
    assert _sent(world) == record['sent'] and _cancels(world) == []


def test_4_the_reduction_half_of_a_position_crossing_order(world):
    """SELL 150 against 100 held: the reduction is an exit and is placed; the
    opening remainder is refused (this harness has no risk gate, and an open
    is refused without one) on both trees."""
    _onto_a_connection_whose_start_up_requests_go_unanswered(world)
    crossed = _exit(world, AAPL, 'SELL', 150, 'cross-long')
    record = _record('4 reduction half of a crossing order', {
        'answers': [_answer(crossed)], 'sent': _sent(world), 'cancels': _cancels(world)})
    assert [frame[:4] for frame in record['sent']] == [[1, 'SELL', 100.0, 'MKT']], 'the reduction, whole, once'
    assert record['cancels'] == []
    assert _the_setup_that_follows(world) == SET_UP_AT_ITS_FIRST_ATTEMPT
    assert _sent(world) == record['sent'] and _cancels(world) == []


def test_5_a_strategys_close(world):
    """As the executor sends it: a snapshot scoped to its intent, then the
    close under the strategy's name. The snapshot's own replay asks for the
    completed orders while the start-up request for them is still unanswered:
    what it says and what the close then does are the same on both trees."""
    _onto_a_connection_whose_start_up_requests_go_unanswered(world)
    snapshot = world.run(world.trader.execution_snapshot(intent_id='orb:close:1'))
    closed = _exit(world, AAPL, 'SELL', 100, 'orb:close:1', algo_name='orb')
    record = _record('5 strategy close', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world),
        'snapshot': [snapshot['complete'], snapshot['executions_complete'], snapshot['positions_complete']]})
    assert record['sent'] == [[1, 'SELL', 100.0, 'MKT', 'orb:close:1']] and record['answers'] == [[True, '']]
    assert record['cancels'] == []
    world.reconnected()
    assert world.set_up() and len(world.gateway.sessions) == 2
    assert _sent(world) == record['sent'] and _cancels(world) == []
