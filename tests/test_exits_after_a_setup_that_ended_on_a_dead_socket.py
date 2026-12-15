"""Exits after a reconnect whose setup ended on a dead socket: what reaches
the broker (BUG-435, fix unit C53).

The repair gives the reconnect loop an end condition: when its setup call
returns it looks at the socket and at the setup, and goes round again if the
trader is not connected and set up. It is on no path an order takes - nothing
an order reads is written by it (the in-progress marker is read by the
reconnect driver alone). This file is the differential of exits for it all the
same, because the state it acts in is one in which, before it, NO exit could be
placed until somebody restarted the service.

The state (not reachable on setup as it is: the test adds one wait after
setup's last IB request, as tests/test_reconnect_loop_retry.py does). The
socket dropped; the reconnect's new connection came up and its setup ran to
the end of its last IB request; the new socket dropped inside the wait after
it. Each exit is placed twice:

    ``at the instant``   one second later. The socket is down on both trees.
                         Before the repair the loop has returned and nothing
                         is reconnecting; with it the loop is in its backoff.
    ``afterwards``       ten minutes later, under a new intent.

What was measured (2026-12-15: this file run on the tree before the repair and
on the tree with it, ``MMR_C53_EXITS_OUT`` writing every record as JSON, the
two files compared) and is pinned below:

    * at the instant: identical on both trees, exit by exit - the same answer,
      nothing sent, nothing cancelled. The repair refuses, delays, shrinks and
      cancels nothing.
    * afterwards, before the repair: the same answers as at the instant, for
      good. The trader is disconnected, nothing reconnects, no exit and no
      stop can be placed.
    * afterwards, with the repair: the trader is on a third connection, set
      up, and every exit goes out as a set-up service sends it: whole, at the
      size asked, once. This is the one difference, and it is the brief's:
      "one more reconnect attempt in a state that today would be left
      disconnected".

Everything below ib_async is ``tests/reconnect_harness.py``: "sent" means a
PlaceOrderRequest frame its gateway decoded.
"""
import asyncio
import json
import os

import pytest

from reconnect_harness import LinkWorld, stock

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MARKET = {'order_type': 'MARKET'}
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
    path = os.environ.get('MMR_C53_EXITS_OUT')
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


def _onto_a_reconnect_whose_setup_ended_on_a_dead_socket(world) -> None:
    real_setup = world.trader.setup_subscriptions

    async def setup_then_one_more_step():
        await real_setup()
        await asyncio.sleep(0.05)               # any wait that is not an IB request

    world.trader.setup_subscriptions = setup_then_one_more_step
    world.settle()
    world.drop()
    world.until(lambda: len(world.gateway.sessions) == 2 and 'allOpenOrders' in world.gateway.session.names())
    world.settle()                              # open orders answered; setup is inside its last wait
    world.drop()                                # ... and the new socket drops there
    world.advance(1)
    assert len(world.gateway.sessions) == 2 and not world.ib.isConnected(), 'control: the socket is down'


def _both(world, name: str, place) -> dict:
    """Place the exit at the instant and again ten minutes later; say what each did."""
    _onto_a_reconnect_whose_setup_ended_on_a_dead_socket(world)
    record = {}
    for when in ('at the instant', 'afterwards'):
        before_sent, before_cancels = len(_sent(world)), len(_cancels(world))
        answers = place(when)
        record[when] = {'answers': [_answer(answer) for answer in answers], 'sent': _sent(world)[before_sent:],
                        'cancels': _cancels(world)[before_cancels:], 'connected': bool(world.ib.isConnected())}
        if when == 'at the instant':
            world.advance(600)
    record['connections'] = len(world.gateway.sessions)
    return _record(name, record)


DOWN = {'sent': [], 'cancels': [], 'connected': False}


def test_1_a_plain_close_is_sent_whole(world):
    record = _both(world, '1 plain close', lambda when: [
        _exit(world, AAPL, 'SELL', 100, f'close-long {when}'), _exit(world, BHP, 'BUY', 40, f'cover-short {when}')])
    assert record['at the instant'] == {**DOWN, 'answers': record['at the instant']['answers']}
    assert all(not ok for ok, _ in record['at the instant']['answers']), 'nothing can be placed on a closed socket'
    assert record['afterwards'] == {
        'answers': [[True, ''], [True, '']], 'cancels': [], 'connected': True,
        'sent': [[2, 'SELL', 100.0, 'MKT', 'close-long afterwards'], [2, 'BUY', 40.0, 'MKT', 'cover-short afterwards']]}
    assert record['connections'] == 3 and world.set_up()


def test_2_a_partial_close_is_sent_at_the_size_asked(world):
    record = _both(world, '2 partial close', lambda when: [_exit(world, AAPL, 'SELL', 40, f'trim-long {when}')])
    assert record['at the instant'] == {**DOWN, 'answers': record['at the instant']['answers']}
    assert not record['at the instant']['answers'][0][0]
    assert record['afterwards'] == {'answers': [[True, '']], 'cancels': [], 'connected': True,
                                    'sent': [[2, 'SELL', 40.0, 'MKT', 'trim-long afterwards']]}


def test_3_an_exit_beside_a_working_stop(world):
    """The stop was placed and acknowledged on the first connection, under a
    strategy's name, and is working at the broker throughout. The operator's
    close waits behind it at both instants and on both trees (DEFERRED: the
    shares are reserved by another owner's working reduction); the stop is
    never cancelled."""
    stop = world.run(world.trader.place_standalone_order(
        AAPL, 'SELL', 100, 'STP', aux_price=140.0, order_ref='orb', client_intent_id='protective-stop'))
    assert stop.is_success(), stop.error
    record = _both(world, '3 exit beside a working stop',
                   lambda when: [_exit(world, AAPL, 'SELL', 100, f'close-beside-stop {when}')])
    assert record['at the instant'] == {**DOWN, 'answers': [[False, 'DEFERRED']]}
    # Afterwards, on the third connection: still behind the stop, which is
    # another owner's ('orb') - as on a service that never lost its socket.
    assert record['afterwards'] == {'answers': [[False, 'DEFERRED']], 'sent': [], 'cancels': [], 'connected': True}
    assert _sent(world) == [[0, 'SELL', 100.0, 'STP', 'protective-stop']] and _cancels(world) == []


def test_4_the_reduction_half_of_a_position_crossing_order(world):
    """SELL 150 against 100 held: the reduction is an exit and is placed
    whole; the opening remainder is refused (this harness has no risk gate,
    and an open is refused without one)."""
    record = _both(world, '4 reduction half of a crossing order',
                   lambda when: [_exit(world, AAPL, 'SELL', 150, f'cross-long {when}')])
    assert record['at the instant']['sent'] == [] and record['at the instant']['cancels'] == []
    assert [frame[:4] for frame in record['afterwards']['sent']] == [[2, 'SELL', 100.0, 'MKT']], (
        'the reduction, whole, once')
    assert record['afterwards']['cancels'] == [] and record['afterwards']['answers'] == [[False, 'PARTIAL']]


def test_5_a_strategys_close(world):
    """As the executor sends it: a snapshot scoped to its intent, then the
    close under the strategy's name."""
    def place(when):
        world.run(world.trader.execution_snapshot(intent_id=f'orb:close:{when}'))
        return [_exit(world, AAPL, 'SELL', 100, f'orb:close:{when}', algo_name='orb')]

    record = _both(world, '5 strategy close', place)
    assert record['at the instant'] == {**DOWN, 'answers': record['at the instant']['answers']}
    assert not record['at the instant']['answers'][0][0]
    assert record['afterwards'] == {'answers': [[True, '']], 'cancels': [], 'connected': True,
                                    'sent': [[2, 'SELL', 100.0, 'MKT', 'orb:close:afterwards']]}
