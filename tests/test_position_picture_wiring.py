"""The broker's own messages reach the rule about the position picture: the production wiring.

``tests/test_order_waits_for_the_position_picture.py`` states the rule (the owner's answer A of
2026-12-16) on a stack that hands the broker's word to the Trader by hand. This file runs the
production objects - ``Trader`` by its constructor, ``IBAIORx``, ib_async's ``IB`` and its
start-up sync, ``Trader.setup_subscriptions`` - against a scripted gateway on an in-memory
socket (``tests/broker_truth_harness.py``), and states what that stack cannot:

  * a connected Trader has a connection in force, and its completed positions read is on record;
  * ``execDetails`` alone, and ``orderStatus`` alone, of one of THIS client's orders in the
    pinned account make the instrument's picture "behind" - and the broker's ``position``
    message for that account and instrument that carries the size the fill explains ends it;
  * a ``position`` message that repeats the old size, a message that reports no new shares,
    another account's position row, and an order of another client and account do not;
  * an order that waits is woken by the position message itself.

Each of those lines of ``setup_subscriptions`` could otherwise be deleted with every test of
the rule green.
"""
import asyncio
import dataclasses
from decimal import Decimal

import pytest

from broker_truth_harness import SESSION, broker_order, broker_stack, stock

ACCOUNT, MASTER = 'DU_PICTURE', 'U_PICTURE_MASTER'
AAA, BBB = stock('AAA', 111), stock('BBB', 222)


def script_book(gateway):
    """Long 100 AAA behind a working stop of this client; the master account holds AAA too and
    has an order of another client that carries the same numeric order id."""
    gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
    gateway.hold_position(ACCOUNT, BBB, 30, '20.25')
    gateway.hold_position(MASTER, AAA, 5000, 10)
    stop = broker_order(AAA, order_id=31, perm_id=3131, account=ACCOUNT, action='SELL', quantity=100,
                        order_type='STP', owner='orb', intent='i-stop', status='PreSubmitted', auxPrice=9.5)
    foreign = broker_order(AAA, order_id=31, perm_id=9131, account=MASTER, action='SELL', quantity=5000,
                           owner='desk', client_id=9, lmtPrice=12)
    gateway.orders += [stop, foreign]
    return stop, foreign


def trades(stack, order, shares, price, exec_id, said):
    """``shares`` of the order trade at the broker, and ONE message says so - the position
    report that reflects it is not sent."""
    execution = stack.gateway.execute(order, shares, price, exec_id=exec_id, at=SESSION.at, heard=False)
    wrapper, placed = stack.ib.wrapper, order.order
    if said == 'execDetails':
        wrapper.execDetails(-1, order.contract, dataclasses.replace(execution))
    else:
        wrapper.orderStatus(placed.orderId, order.status, order.filled, order.remaining, order.avg_price,
                            placed.permId, placed.parentId, Decimal(str(price)), placed.clientId, '', Decimal(0))


def position_reported(stack, account, contract):
    held = stack.gateway.positions.get((account, contract.conId))
    size, cost = (held[1], held[2]) if held else (Decimal(0), Decimal(10))
    stack.ib.wrapper.position(account, contract, size, cost)


@pytest.mark.asyncio
@pytest.mark.parametrize('said', ['execDetails', 'orderStatus'])
async def test_a_fill_of_this_clients_order_is_behind_until_the_position_message_for_it(tmp_path, said):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        stop, foreign = script_book(stack.gateway)
        await stack.connect()
        await stack.settled()
        trader = stack.trader
        assert trader._connection_in_force() is True
        assert trader.__dict__.get('_positions_read_noted') is True         # the set-up's positions read
        assert trader._picture_of(AAA.conId).told == 100.0                  # ... and what it listed
        assert trader._picture_of(333).told == 0.0                          # an instrument it did not list: flat
        assert trader._position_picture_behind(AAA) is False                # connected, nothing has traded

        trades(stack, stop, 60, '9.41', 'stop-1', said)
        assert trader._position_picture_behind(AAA) is True
        assert trader._position_picture_behind(BBB) is False                # another instrument
        assert trader._position_picture_behind(AAA.conId) is True           # asked by its conId

        position_reported(stack, MASTER, AAA)                               # another account's row
        assert trader._position_picture_behind(AAA) is True
        stack.ib.wrapper.position(ACCOUNT, AAA, Decimal(100), Decimal('10.5'))     # the OLD size, said again
        assert trader._position_picture_behind(AAA) is True
        position_reported(stack, ACCOUNT, AAA)                              # the size the fill explains: 40
        assert trader._position_picture_behind(AAA) is False

        stack.gateway.report(stop)                                          # the same 60 shares, said again
        assert trader._position_picture_behind(AAA) is False

        trades(stack, foreign, 1000, '12.0', 'foreign-1', said)             # another client, another account
        assert trader._position_picture_behind(AAA) is False


@pytest.mark.asyncio
async def test_an_order_that_waits_is_woken_by_the_position_message(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        stop, _foreign = script_book(stack.gateway)
        await stack.connect()
        await stack.settled()
        trader, loop = stack.trader, asyncio.get_running_loop()
        trades(stack, stop, 60, '9.41', 'stop-1', 'execDetails')

        began = loop.time()
        waiting = asyncio.ensure_future(trader._wait_for_the_position_picture(AAA))
        await asyncio.sleep(0)
        assert not waiting.done() and len(trader.__dict__['_position_picture_waiters']) == 1
        position_reported(stack, ACCOUNT, AAA)
        await asyncio.wait_for(waiting, timeout=1.0)

        # ended by the message, in the same turn of the loop - not by the poll (0.1 s) or the bound
        assert loop.time() - began < trader.POSITION_PICTURE_POLL_S
        assert trader.__dict__['_position_picture_waiters'] == []
        assert trader._position_picture_behind(AAA) is False


@pytest.mark.asyncio
async def test_inside_the_setup_an_exit_of_a_holding_the_connect_has_listed_is_in_no_state(tmp_path):
    """ib_async's own connect loads the account's positions before ``connectedEvent``; the
    Trader's flag for "positions read on this connection" is set later, inside the set-up
    (after the execution replay and the set-up's own positions request). Looked at in between,
    on the production objects: the Trader's position read lists the holding, the classifier
    calls its sale an exit - and the rule does not make that order wait. An instrument the
    connection has NOT listed is in the state: the account reads flat for it until the read."""
    not_held = stock('CCC', 333)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        trader, seen = stack.trader, {}
        replay = trader._replay_broker_executions

        async def replay_and_look():
            seen['rows'] = sorted((row.contract.symbol, float(row.position)) for row in trader.get_positions())
            seen['flag'] = getattr(trader, '_positions_synced_ib', None) is trader.client.ib
            seen['owed'] = trader._ib_setup_pending()
            seen['an exit'] = trader.order_reduces_exposure(AAA, 'SELL', 100)
            seen['listed'] = (trader._connection_lists_a_holding(AAA.conId),
                              trader._connection_lists_a_holding(not_held.conId))
            seen['behind'] = (trader._position_picture_behind(AAA), trader._position_picture_behind(not_held))
            return await replay()

        trader._replay_broker_executions = replay_and_look
        await stack.connect()
        await stack.settled()

        assert seen == {'rows': [('AAA', 100.0), ('BBB', 30.0)], 'flag': False, 'owed': True, 'an exit': True,
                        'listed': (True, False), 'behind': (False, True)}
        # ... and once the set-up has run, neither is: the read is on record
        assert (trader._position_picture_behind(AAA), trader._position_picture_behind(not_held)) == (False, False)
