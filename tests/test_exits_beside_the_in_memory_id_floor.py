"""Exits placed after an order id was reserved only in memory: what reaches the broker, before and after decision 73.

Owner decision 73 (2026-12-13): "id floor includes in-memory reservations".
``Trader._floor_order_ids`` - awaited by every order that needs an id - now
asks the process's in-memory journal for its highest id before it asks the
durable one (BUG-150). The change refuses nothing and reports nothing; this
file is its differential of exits all the same, because every exit passes
through the function: the same scenarios were run on the tree before the
change and on the tree with it, and what each sends is written down here.

Seven exits - a plain close, a partial close, a close beside a working stop,
the reduction half of an order through zero, a strategy's close, a cover, a
protective stop - each placed as the FIRST order of a new connection, after
an earlier exit (one option contract sold) whose durable reservation could
not be written and whose id is therefore held by the in-memory journal alone:

* the gateway's counter restarted ABOVE that id; the in-memory journal
  cannot be asked (its read raises); the allocator refuses a floor
  (``updateReqId`` raises): identical on both trees - the exit goes out,
  whole, once, under an id of its own, and nothing is cancelled that the same
  exit does not cancel on a healthy day;
* the gateway's counter restarted BELOW that id: THE ONE DIFFERENCE, and it
  is the number. The tree with the change gives the exit the id above the
  in-memory one. The tree before gave it the in-memory exit's id a second
  time (``BEFORE_THE_CHANGE`` below, as measured).

Nothing is refused, delayed, shrunk, resized or cancelled on the new tree
that was not on the old one.

The real coordinated Trader of the review harness (real SQLite journal, real
lifecycle tracker, executioner, reduction coordinator and gate). Its broker
hands out ids from a counter that can be floored, as ib_async's does
(``Client.getReqId`` / ``updateReqId``); the allocator itself, against the
real library and its wire frames, is tests/test_order_id_floor_property.py.
A new connection is a counter that starts again and a Trader whose floor was
taken on another connection. Set ``MMR_D18_EXITS_OUT`` to a path to have
every scenario's record written there as JSON (that is how the two trees
were compared).
"""
import json
import os
import sqlite3
from unittest.mock import MagicMock

import pytest

from order_lock_harness import CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader
from trader.messaging.trader_service_api import TraderServiceApi

# long 100, short 40, three calls (multiplier 100)
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}
INTENT = 'the-exit'

#: name -> how it is asked, and whether the position's own stop is working beside it
EXITS = {
    'a plain close': dict(path='direct path', contract=LONG, action='SELL', quantity=100),
    'a partial close': dict(path='direct path', contract=LONG, action='SELL', quantity=40),
    'a close beside a working stop': dict(path='direct path', contract=LONG, action='SELL', quantity=100,
                                          beside_a_stop=True),
    'the reduction half of an order through zero': dict(path='approve path', contract=LONG, action='SELL',
                                                        quantity=130),
    "a strategy's close": dict(path='approve path', contract=LONG, action='SELL', quantity=100, owner='orb_one'),
    'a cover of the short': dict(path='approve path', contract=SHORT, action='BUY', quantity=40),
    'a protective stop': dict(path='protective', contract=LONG, action='SELL', quantity=100),
}
_RECORDS: dict = {}


class _Counter:
    """The gateway's order-id counter as ib_async keeps it for a connection."""

    def __init__(self, announced):
        self.next = announced

    def getReqId(self):
        allocated, self.next = self.next, self.next + 1
        return allocated

    def updateReqId(self, at_least):
        self.next = max(self.next, at_least)


def _connect(trader, announced):
    """A (re)connect: the gateway announces its counter, and whatever floor
    the Trader took was taken on another connection."""
    trader.client.ib.client = _Counter(announced)
    trader._order_id_floor_ib = None


@pytest.fixture
def trader(tmp_path):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    _connect(trader, 1)
    yield trader
    close_trader(trader)


def _place(trader, path, contract, action, quantity, intent=INTENT, owner='global', **_):
    if path == 'approve path':
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, None, market_order=True, algo_name=owner, client_intent_id=intent)
    return TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0, order_ref=owner, client_intent_id=intent)


async def _before(trader, name, in_memory=True):
    """What stands before the exit is asked: the position's own stop, where
    the scenario has one, and an earlier exit - one call sold. With
    ``in_memory`` its durable reservation could not be written, so the
    in-memory journal alone holds its id. Returns that id."""
    await trader.unobserved_reduction_quantity(LONG, 'SELL')    # a running service has read its books once
    if EXITS[name].get('beside_a_stop'):
        stop = await _place(trader, 'protective', LONG, 'SELL', 100, intent='the-stop')
        assert stop.is_success(), stop.error
    journal = trader.server_order_journal()
    if in_memory:
        journal.reserve_order = MagicMock(side_effect=sqlite3.OperationalError('database or disk is full'))
    try:
        earlier = await _place(trader, 'direct path', CALLS, 'SELL', 1, intent='the-earlier-exit')
    finally:
        if in_memory:
            del journal.reserve_order
    assert earlier.is_success(), earlier.error
    earlier_id = trader.placed[-1].order.orderId
    held_in_memory = getattr(trader, '_emergency_order_journal', None)
    if in_memory:
        assert [row['order_id'] for row in held_in_memory.list_reservations(trader.ib_account)] == [earlier_id]
        assert journal.max_order_id(7) == earlier_id - 1, 'the durable journal never heard of it'
    else:
        assert held_in_memory is None and journal.max_order_id(7) == earlier_id
    return earlier_id


def _wire(trader) -> list:
    """Every order at the broker: [type, action, quantity, conId, its status now]."""
    return [[t.order.orderType, t.order.action, float(t.order.totalQuantity), t.contract.conId,
             t.orderStatus.status] for t in trader.placed]


def _received(trader) -> list:
    """Every order the broker RECEIVED, in order: [action, quantity, conId]. An order sent under an id
    that is already in use is here and not in ``_wire``: this broker, like ib_async for an id its
    session tracks, takes it for a modification of the order that has the id."""
    return [[action, quantity, conid] for action, quantity, conid, _ in trader.sent]


def _cancels(trader) -> list:
    ids = [t.order.orderId for t in trader.placed]
    return [ids.index(call.args[0].orderId) for call in trader.client.ib.cancelOrder.call_args_list]


def _answer(result) -> list:
    return [result.is_success(), str(result.error or '').split(':')[0].split(' ')[0], bool(result.not_submitted)]


def _state(trader, *answers) -> dict:
    return dict(wire=_wire(trader), received=_received(trader), cancels=_cancels(trader),
                ids=[t.order.orderId for t in trader.placed], answers=[_answer(answer) for answer in answers])


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D18_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


#: What each exit puts at the broker after the earlier exit (and, in one
#: scenario, beside the position's stop): the same in every state below, on
#: the tree before the change and on the tree with it - but for the one
#: state in which the tree before sent it under an id already in use.
_EARLIER = ['MKT', 'SELL', 1.0, 500, 'Submitted']
THE_EXIT = {
    'a plain close': [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'a partial close': [['MKT', 'SELL', 40.0, 100, 'Submitted']],
    'a close beside a working stop': [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'the reduction half of an order through zero': [['MKT', 'SELL', 100.0, 100, 'Submitted'],
                                                    ['MKT', 'SELL', 30.0, 100, 'Submitted']],
    "a strategy's close": [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'a cover of the short': [['MKT', 'BUY', 40.0, 200, 'Submitted']],
    'a protective stop': [['STP', 'SELL', 100.0, 100, 'Submitted']],
}


def _expected_wire(name):
    stop = [['STP', 'SELL', 100.0, 100, 'Cancelled']] if EXITS[name].get('beside_a_stop') else []
    return stop + [_EARLIER] + THE_EXIT[name]


def _assert_the_exit_went_out_whole_and_once(name, record, result):
    assert record['wire'] == _expected_wire(name), result.error
    assert record['received'] == [order[1:4] for order in record['wire']], 'an order was sent that is not at the broker'
    assert record['cancels'] == ([0] if EXITS[name].get('beside_a_stop') else [])
    assert record['answers'] == [[True, '', False]], result.error
    assert len(set(record['ids'])) == len(record['ids']), f'an order id was used twice: {record["ids"]}'


# --------------------------------------------------------------------------- identical on both trees

def _nothing_else(trader):
    pass


def _the_in_memory_journal_cannot_be_asked(trader):
    trader._emergency_order_journal.max_order_id = MagicMock(side_effect=RuntimeError('dictionary changed size'))


def _the_allocator_refuses_a_floor(trader):
    trader.client.ib.client.updateReqId = MagicMock(side_effect=RuntimeError('no allocator'))


SAME_ON_BOTH_TREES = {
    'the counter restarted above the in-memory id': _nothing_else,
    'the in-memory journal cannot be asked': _the_in_memory_journal_cannot_be_asked,
    'the allocator refuses a floor': _the_allocator_refuses_a_floor,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(SAME_ON_BOTH_TREES))
@pytest.mark.parametrize('name', list(EXITS))
async def test_an_exit_goes_out_whole_and_once_whatever_becomes_of_the_in_memory_floor(trader, name, state):
    await _before(trader, name)
    _connect(trader, 50)
    SAME_ON_BOTH_TREES[state](trader)

    result = await _place(trader, **EXITS[name])
    record = _record(f'{state} | {name}', _state(trader, result))

    _assert_the_exit_went_out_whole_and_once(name, record, result)
    assert record['ids'][-len(THE_EXIT[name]):] == list(range(50, 50 + len(THE_EXIT[name])))


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_with_every_id_in_the_durable_journal_an_exit_is_as_it_was(trader, name):
    """No in-memory journal at all: the durable floor, as before."""
    earlier_id = await _before(trader, name, in_memory=False)
    _connect(trader, 1)

    result = await _place(trader, **EXITS[name])
    record = _record(f'every id durable, the counter restarted at 1 | {name}', _state(trader, result))

    _assert_the_exit_went_out_whole_and_once(name, record, result)
    assert record['ids'][-len(THE_EXIT[name])] == earlier_id + 1


# --------------------------------------------------------------------------- the one difference

#: MEASURED ON THE TREE BEFORE THE CHANGE (ad42e172), for the record: the id
#: under which each exit's first order went to the broker when the gateway's
#: counter had restarted at 1, beside the id the in-memory journal held for
#: the earlier exit. They are the same number: the exit went out as a second
#: order under the earlier exit's id. (Everything else in the two trees'
#: records of this state is equal - what the broker received, what was
#: cancelled, the answer - but for what this broker made of an id it already
#: knew: a modification of the earlier order, where a fresh ib_async session
#: would have written a second order 1 to the wire.)
BEFORE_THE_CHANGE = {
    # the exit: (the id the in-memory journal held, the id the exit was sent under)
    'a plain close': (1, 1),
    'a partial close': (1, 1),
    'a close beside a working stop': (2, 2),
    'the reduction half of an order through zero': (1, 1),
    "a strategy's close": (1, 1),
    'a cover of the short': (1, 1),
    'a protective stop': (1, 1),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_an_exit_after_the_counter_restarted_below_an_in_memory_id_gets_an_id_of_its_own(trader, name):
    in_memory_id = await _before(trader, name)
    _connect(trader, 1)

    result = await _place(trader, **EXITS[name])
    record = _record(f'the counter restarted below the in-memory id | {name}', _state(trader, result))

    _assert_the_exit_went_out_whole_and_once(name, record, result)
    assert record['ids'][-len(THE_EXIT[name])] == in_memory_id + 1
    # ...and the tree before the change sent the same exit, under the in-memory id.
    assert BEFORE_THE_CHANGE[name] == (in_memory_id, in_memory_id)
