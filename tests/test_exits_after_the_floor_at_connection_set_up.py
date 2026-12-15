"""Exits placed as the first order of a new connection: what reaches the
broker, before and after the order-id floor is taken at connection set-up
(BUG-192).

``Trader.connected_event`` now raises ib_async's number counter above the
journal's order numbers before it asks for the connection's first stream
(tests/test_request_numbers_on_a_new_connection.py). The change refuses
nothing and reports one thing (a WARNING when the journal could not be read
for it); this file is its differential of exits all the same, because every
order of the connection is numbered from the counter it moves.

Six exits - a plain close, a partial close, a close beside a working stop,
the reduction half of an order through zero, a strategy's close, a cover of
the short - each placed as the FIRST order after a reconnect to a gateway
whose counter restarted at 1 while the journal holds the number of an
earlier exit, in the three states the change has:

* the floor was taken at set-up;
* the journal could not be read at set-up (it raises), and can be read again
  when the exit is placed;
* the journal did not answer at set-up within the bound, and answers when
  the exit is placed.

The same scenarios were run on the tree before the change and on the tree
with it (``MMR_C17_EXITS_OUT=<path>`` writes every scenario's record as
JSON; the two files were compared). Every order frame - action, quantity,
type, account, reference - every cancel and every answer is IDENTICAL on the
two trees in all eighteen scenarios. THE ONE DIFFERENCE is the number, in
the first state only: the tree before the change numbered the exit one past
the journal's number, because it took the floor itself and nothing else had
been numbered since; the tree with it numbers the exit six past, because the
connection's own five numbered requests (the account's PnL stream, the
execution replay, three positions' PnL streams) came between (``NUMBERS``
below, as measured). In the other two states the set-up ran on the gateway's
counter on both trees and the numbers are the same too.

Nothing is refused, delayed, shrunk, resized or cancelled on the new tree
that was not on the old one.

The real stack of ``reconnect_harness`` (real Trader, executioner, journal,
tracker, IBAIORx and ib_async 3; the socket is the fake). It has no risk
gate, so the opening remainder of the order through zero is refused on both
trees while its reduction goes out - which is the half this file is about.
"""
import json
import os
import sqlite3
import threading

import pytest

from reconnect_harness import LinkWorld, stock
from trader.trading.trading_runtime import Trader

#: The bound production gives a set-up's read of the journal: in force in the one state that is
#: about it. The other two are given a long one (a slow read on a loaded machine is not their subject).
# (None on a tree that has no such bound: the tests then fail on what they assert, not at import.)
PRODUCTION_WAIT_S = getattr(Trader, 'ORDER_ID_FLOOR_SETUP_WAIT_S', None)

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
NVDA = stock(4815747, 'NVDA')                                   # long 30: the earlier exit sells 5 of them
MARKET = {'order_type': 'MARKET'}
INTENT = 'the-exit'

EXITS = {
    'a plain close': dict(contract=AAPL, action='SELL', quantity=100),
    'a partial close': dict(contract=AAPL, action='SELL', quantity=40),
    'a close beside a working stop': dict(contract=AAPL, action='SELL', quantity=100, beside_a_stop=True),
    'the reduction half of an order through zero': dict(contract=AAPL, action='SELL', quantity=130),
    "a strategy's close": dict(contract=AAPL, action='SELL', quantity=100, owner='orb_one'),
    'a cover of the short': dict(contract=BHP, action='BUY', quantity=40),
}
STATES = ['the floor was taken at set-up',
          'the journal could not be read at set-up',
          'the journal did not answer at set-up']

#: state -> how far past the journal's number the exit's own number is, on (the tree before the
#: change, the tree with it), as measured; one more on both where a stop was placed first.
NUMBERS = {
    'the floor was taken at set-up': (1, 6),
    'the journal could not be read at set-up': (1, 1),
    'the journal did not answer at set-up': (1, 1),
}
_RECORDS: dict = {}


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(Trader, 'ORDER_ID_FLOOR_SETUP_WAIT_S', 60.0, raising=False)
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.hold(NVDA, 30.0, 131.2)
    world.gateway.acknowledge_orders = True
    world.start()
    yield world
    world.close()


def _place(world, contract, action, quantity, intent=INTENT, owner='proposal', **_):
    return world.run(world.trader.place_expressive_order(
        contract, action, quantity, MARKET, algo_name=owner, client_intent_id=intent))


def _reconnect_in(world, state):
    """The gateway is recreated (its counter restarts at 1) and the trader
    reconnects, with the journal as ``state`` says while the set-up runs."""
    trader = world.trader
    real = trader.server_order_journal
    stuck = threading.Event()

    def raises():
        raise sqlite3.OperationalError('unable to open database file')

    def no_answer():
        if threading.current_thread().name == 'order-id-floor':
            stuck.wait(30.0)
        return real()

    world.gateway.next_order_id = 1
    if state == 'the journal could not be read at set-up':
        trader.server_order_journal = raises
    elif state == 'the journal did not answer at set-up':
        trader.server_order_journal = no_answer
        type(trader).ORDER_ID_FLOOR_SETUP_WAIT_S = PRODUCTION_WAIT_S        # the fixture puts its own back
    try:
        world.drop()
        world.reconnected()
    finally:
        trader.server_order_journal = real
    assert world.set_up() and len(world.gateway.sessions) == 2
    return stuck


def _wire(world):
    """Every order and cancel frame the new connection carried, in order."""
    session = world.gateway.sessions[1]
    frames = []
    for name, detail in session.requests:
        if name == 'placeOrder':
            frames.append(['placeOrder', detail['orderId'], detail['conId'], detail['action'],
                           str(detail['totalQuantity']), detail['orderType'], detail['account'],
                           detail['orderRef']])
        elif name == 'cancelOrder':
            frames.append(['cancelOrder', detail])
    return frames


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', EXITS)
def test_an_exit_that_is_the_first_order_of_a_new_connection(world, name, state):
    exit_ = EXITS[name]
    earlier = _place(world, NVDA, 'SELL', 5, intent='an-earlier-exit')
    assert earlier.is_success()
    (earlier_number,) = [frame['orderId'] for frame in world.gateway.sessions[0].asked('placeOrder')]

    stuck = _reconnect_in(world, state)
    try:
        stop_number = None
        if exit_.get('beside_a_stop'):
            stop = world.run(world.trader.place_standalone_order(
                AAPL, 'SELL', 100, 'STP', aux_price=138.25, client_intent_id='the-stop'))
            assert stop.is_success(), stop.error
            stop_number = stop.obj.order.orderId if not isinstance(stop.obj, list) else stop.obj[0].order.orderId
        before = world.loop.time()
        result = _place(world, **exit_)
        waited = world.loop.time() - before
    finally:
        stuck.set()

    frames = _wire(world)
    numbers = [frame[1] for frame in frames if frame[0] == 'placeOrder']
    record = dict(
        success=result.is_success(), error=result.error or '', not_submitted=bool(result.not_submitted),
        waited=round(waited, 6),
        frames=[[frame[0]] + frame[2:] if frame[0] == 'placeOrder'
                else ['cancelOrder', 'the stop' if frame[1] == stop_number else frame[1]] for frame in frames],
        numbers=numbers, past_the_journal=[number - earlier_number for number in numbers])
    _RECORDS[f'{name} | {state}'] = record

    # ---- what the exit sent: the same on both trees, written out
    sells = [frame for frame in record['frames'] if frame[0] == 'placeOrder' and frame[4] == 'MKT']
    quantity = min(exit_['quantity'], 100) if exit_['contract'] is AAPL else exit_['quantity']
    (sell,) = sells
    assert sell[:3] == ['placeOrder', exit_['contract'].conId, exit_['action']] and sell[4:6] == ['MKT', 'DU_FAKE']
    assert float(sell[3]) == quantity, 'the exit was not sent whole'
    assert sell[6].startswith(exit_.get('owner', 'proposal') + '|mmr:')
    if name != 'the reduction half of an order through zero':
        assert sell[6] == f"{exit_.get('owner', 'proposal')}|mmr:{INTENT}"
    # no wait, but the one a close makes for the broker's answer to the cancel of its own stop
    assert record['waited'] == (0.05 if exit_.get('beside_a_stop') else 0.0), 'the exit waited'
    if name == 'the reduction half of an order through zero':
        # the reduction went out whole; the opening remainder is refused here on both trees (no gate)
        assert not record['success'] and record['not_submitted'] is False, record
    else:
        assert record['success'] and record['error'] == '', record
    if exit_.get('beside_a_stop'):
        assert ['cancelOrder', 'the stop'] in record['frames'], 'the close did not replace its own stop'
        assert record['frames'].index(['cancelOrder', 'the stop']) < record['frames'].index(sell)
    else:
        assert all(frame[0] == 'placeOrder' for frame in record['frames']), 'something was cancelled'
    # ---- its number: unique, past the journal's, and the one difference between the trees
    assert len(set(numbers)) == len(numbers) and min(numbers) > earlier_number
    before_the_change, with_it = NUMBERS[state]
    assert record['past_the_journal'][-1] == with_it + (1 if exit_.get('beside_a_stop') else 0), (
        record['past_the_journal'], before_the_change)
    taken = {sub.reqId for sub in world.ib.wrapper.subscriptions}
    assert not taken & set(numbers), 'an order and a stream of the connection share a number'


def test_zz_write_the_records_out():
    """Not a check: writes what the scenarios above recorded, when asked."""
    path = os.environ.get('MMR_C17_EXITS_OUT')
    if path and _RECORDS:
        with open(path, 'w') as handle:
            json.dump(_RECORDS, handle, indent=1, sort_keys=True)
