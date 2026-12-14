"""Exits while the order journal cannot be asked: what reaches the broker, before and after decision 62.

Owner decision 62: "Remember ids in memory: repeats answered already-claimed
during an outage; first requests and RETRYABLE / DEFERRED retries still go
out". The trader process now remembers the intent ids under which it reserved
a broker order, and answers a repeat of one UNKNOWN while the journal cannot
be asked (``Trader._run_order_intent``). This file is the differential of
exits for that change: the same scenarios were run on the tree before it and
on the tree with it, and what each sends is written down here.

Eight exits - a plain close, a partial close, a close beside a working stop,
the reduction half of an order through zero, a strategy's close, a cover, a
protective stop, an option exit - each in every state the change can touch:

* the FIRST request of an id, made during an outage (two ways the durable
  claim fails): identical on both trees - the exit goes out, whole, once
  ("first requests ... still go out");
* a RETRY of an id whose earlier attempt reserved nothing - DEFERRED, refused
  for good, or released because a closed socket refused the send - made
  during an outage: identical on both trees, the exit goes out ("RETRYABLE /
  DEFERRED retries still go out");
* the journal healthy, the exit and its repeat: identical on both trees;
* the REPEAT of an id whose order this process already reserved, made during
  an outage (three ways the journal cannot be asked): THE ONE DIFFERENCE. The
  tree before sent the exit a second time - a second order beside the first,
  or the first cancelled and replaced (``BEFORE_THE_CHANGE`` below is what it
  did, as measured). The tree with the change sends nothing, cancels nothing
  and answers UNKNOWN ("repeats answered already-claimed during an outage").
  That includes the sub-state in which the first order had ENDED UNFILLED at
  the broker: the repeat was what put the exit back, and is now refused until
  the journal answers; the same exit asked under a new id goes out on both
  trees (the last test).

Nothing is cancelled, shrunk, resized or delayed on the new tree that was not
on the old one; the new tree's wire is always a prefix of the old tree's.

The real coordinated Trader of the review harness (real SQLite journal, real
lifecycle tracker, executioner, reduction coordinator and gate); "sent" is
what its broker received. Set ``MMR_D13_EXITS_OUT`` to a path to have every
scenario's record written there as JSON (that is how the two trees were
compared).
"""
import contextlib
import json
import os
import sqlite3
from unittest.mock import MagicMock

import pytest

from order_lock_harness import CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader
from trader.common.ib_compat import OrderNotSent
from trader.messaging.trader_service_api import TraderServiceApi

# long 100, short 40, three calls (multiplier 100)
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}
CLAIM_FAILS = ['the journal cannot be reached', 'the claim cannot be written']
OUTAGES = CLAIM_FAILS + ['the row cannot be read']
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
    'an option exit': dict(path='direct path', contract=CALLS, action='SELL', quantity=2),
}
_RECORDS: dict = {}


@pytest.fixture
def trader(tmp_path):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    yield trader
    close_trader(trader)


async def _running(trader):
    """A running service has read the reservations of every earlier order once."""
    await trader.unobserved_reduction_quantity(LONG, 'SELL')


def _place(trader, path, contract, action, quantity, intent=INTENT, owner='global', **_):
    if path == 'approve path':
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, None, market_order=True, algo_name=owner, client_intent_id=intent)
    return TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0, order_ref=owner, client_intent_id=intent)


async def _ask(trader, name, intent=INTENT):
    return await _place(trader, intent=intent, **EXITS[name])


async def _before(trader, name):
    """What stands before the exit is asked: the position's own stop, where the scenario has one."""
    await _running(trader)
    if EXITS[name].get('beside_a_stop'):
        stop = await _place(trader, 'protective', LONG, 'SELL', 100, intent='the-stop')
        assert stop.is_success(), stop.error


@contextlib.contextmanager
def _outage(trader, how):
    journal = trader.server_order_journal()
    target, name = {'the journal cannot be reached': (trader, 'server_order_journal'),
                    'the claim cannot be written': (journal, 'claim'),
                    'the row cannot be read': (journal, 'get')}[how]
    setattr(target, name, MagicMock(side_effect=sqlite3.OperationalError('database is locked')))
    try:
        yield
    finally:
        delattr(target, name)


def _wire(trader) -> list:
    """Every order the broker received: [type, action, quantity, conId, its status now]."""
    return [[t.order.orderType, t.order.action, float(t.order.totalQuantity), t.contract.conId,
             t.orderStatus.status] for t in trader.placed]


def _cancels(trader) -> list:
    """The position (in arrival order) of every order the trader asked the broker to cancel."""
    ids = [t.order.orderId for t in trader.placed]
    return [ids.index(call.args[0].orderId) for call in trader.client.ib.cancelOrder.call_args_list]


def _answer(result) -> list:
    """The class of a reply: success, the first word of what it says, "nothing was sent"."""
    return [result.is_success(), str(result.error or '').split(':')[0].split(' ')[0], bool(result.not_submitted)]


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D13_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


def _state(trader, *answers) -> dict:
    return dict(wire=_wire(trader), cancels=_cancels(trader), answers=[_answer(answer) for answer in answers])


# --------------------------------------------------------------------------- identical on both trees

#: What one request of each exit puts at the broker: the same with the journal
#: healthy and - a first request - during an outage, on the tree before the
#: change and on the tree with it. (An order through zero in an outage: its
#: reduction only; the opening half needs a durable claim.)
ONE_REQUEST = {
    'a plain close': [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'a partial close': [['MKT', 'SELL', 40.0, 100, 'Submitted']],
    'a close beside a working stop': [['STP', 'SELL', 100.0, 100, 'Cancelled'],
                                      ['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'the reduction half of an order through zero': [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    "a strategy's close": [['MKT', 'SELL', 100.0, 100, 'Submitted']],
    'a cover of the short': [['MKT', 'BUY', 40.0, 200, 'Submitted']],
    'a protective stop': [['STP', 'SELL', 100.0, 100, 'Submitted']],
    'an option exit': [['MKT', 'SELL', 2.0, 500, 'Submitted']],
}
_OPENING_HALF = ['MKT', 'SELL', 30.0, 100, 'Submitted']


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', CLAIM_FAILS)
@pytest.mark.parametrize('name', list(EXITS))
async def test_a_first_exit_during_an_outage_goes_out_whole_and_once(trader, name, outage):
    await _before(trader, name)
    with _outage(trader, outage):
        result = await _ask(trader, name)
    record = _record(f'first request | {name} | {outage}', _state(trader, result))

    assert record['wire'] == ONE_REQUEST[name]
    assert record['cancels'] == ([0] if EXITS[name].get('beside_a_stop') else [])
    through_zero = name == 'the reduction half of an order through zero'
    # (the reduction is out and the opening half was refused: PARTIAL, on both trees)
    assert record['answers'] == [[False, 'PARTIAL', False] if through_zero else [True, '', False]], result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_with_the_journal_healthy_an_exit_and_its_repeat_are_as_they_were(trader, name):
    await _before(trader, name)
    first = await _ask(trader, name)
    again = await _ask(trader, name)
    record = _record(f'healthy | {name}', _state(trader, first, again))

    through_zero = name == 'the reduction half of an order through zero'
    assert record['wire'] == ONE_REQUEST[name] + ([_OPENING_HALF] if through_zero else [])
    assert record['answers'] == [[True, '', False], [False, 'UNKNOWN', False]]


RETRIES = ['deferred behind another owner\'s stop', 'refused for good', 'released: a closed socket refused the send']


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', CLAIM_FAILS)
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
@pytest.mark.parametrize('earlier', RETRIES)
async def test_a_retry_of_an_id_that_reserved_nothing_goes_out_during_an_outage(trader, earlier, path, outage):
    await _running(trader)
    close = dict(path=path, contract=LONG, action='SELL', quantity=100)
    if earlier == RETRIES[0]:
        their_stop = await _place(trader, 'protective', LONG, 'SELL', 100, intent='their-stop', owner='orb_other')
        assert their_stop.is_success(), their_stop.error
        first = await _place(trader, **close)
        trader.placed[0].orderStatus.status = 'Cancelled'           # the other owner's stop ends at the broker
        trader.order_tracker.on_trade(trader.placed[0])
    elif earlier == RETRIES[1]:
        allocate = trader.client.ib.client.getReqId
        trader.client.ib.client.getReqId = lambda: -1               # the gateway has no order id to give
        first = await _place(trader, **close)
        trader.client.ib.client.getReqId = allocate
    else:
        received = trader.client.subscribe_place_order.side_effect
        trader.client.subscribe_place_order.side_effect = OrderNotSent('Not connected')
        first = await _place(trader, **close)
        trader.client.subscribe_place_order.side_effect = received
    sent_before = len(trader.placed)
    assert not first.is_success()

    with _outage(trader, outage):
        again = await _place(trader, **close)
    record = _record(f'retry | {earlier} | {path} | {outage}', _state(trader, first, again))

    assert record['wire'][sent_before:] == [['MKT', 'SELL', 100.0, 100, 'Submitted']], again.error
    assert record['cancels'] == [] and record['answers'][1] == [True, '', False]


# --------------------------------------------------------------------------- the one difference

#: MEASURED ON THE TREE BEFORE THE CHANGE (0b795d05), for the record: what the
#: repeat of each exit added to the wire while the journal could not be asked,
#: and which earlier order it had cancelled (its position on the wire). The
#: same for all three outages. The tree with the change adds and cancels
#: nothing.
BEFORE_THE_CHANGE = {
    # the exit: (what the repeat added to the wire, which earlier orders it cancelled)
    'a plain close': ([['MKT', 'SELL', 100.0, 100, 'Submitted']], [0]),
    'a partial close': ([['MKT', 'SELL', 40.0, 100, 'Submitted']], []),        # 80 on offer for a request of 40
    'a close beside a working stop': ([['MKT', 'SELL', 100.0, 100, 'Submitted']], [1]),
    # ...and here it cancelled the opening half as well as the first reduction
    'the reduction half of an order through zero': ([['MKT', 'SELL', 100.0, 100, 'Submitted']], [0, 1]),
    "a strategy's close": ([['MKT', 'SELL', 100.0, 100, 'Submitted']], [0]),
    'a cover of the short': ([['MKT', 'BUY', 40.0, 200, 'Submitted']], [0]),
    'a protective stop': ([['STP', 'SELL', 100.0, 100, 'Submitted']], [0]),    # a working stop cancelled and re-placed
    'an option exit': ([['MKT', 'SELL', 2.0, 500, 'Submitted']], [0]),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('name', list(EXITS))
async def test_the_repeat_of_an_exit_that_is_out_sends_nothing_and_cancels_nothing_during_an_outage(
        trader, name, outage):
    await _before(trader, name)
    first = await _ask(trader, name)
    before = _state(trader, first)
    with _outage(trader, outage):
        again = await _ask(trader, name)
    after = _state(trader, first, again)
    _record(f'repeat | {name} | {outage}', dict(before=before, after=after))

    assert first.is_success(), first.error
    assert after['wire'] == before['wire'], f'the repeat reached the broker or touched what was working: {after}'
    assert after['cancels'] == before['cancels']
    assert after['answers'][1] == [False, 'UNKNOWN', False]
    # ...and what the tree before the change did there starts with exactly this wire.
    added, cancelled = BEFORE_THE_CHANGE[name]
    assert added and all(order[1] == EXITS[name]['action'] for order in added)
    assert all(position < len(before['wire']) for position in cancelled)


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('name', ['a plain close', 'a partial close', 'a protective stop'])
async def test_an_exit_whose_first_order_ended_unfilled_is_refused_under_its_id_and_goes_out_under_a_new_one(
        trader, name, outage):
    """The sub-state the review named: the first order ended unfilled at the
    broker after its receipt, and the journal is still down. On the tree
    before, the repeat was what put the exit back; now it is refused until
    the journal answers, and the exit is asked for under a new id - which
    goes out, on both trees. (Measured on the tree before: the repeat placed
    the exit again and was answered success; the request under the new id
    then cancelled that order and placed a third - or, for the partial close,
    left two working: 80 on offer.)"""
    await _before(trader, name)
    first = await _ask(trader, name)
    trader.placed[0].orderStatus.status = 'Cancelled'               # the broker ends it, nothing filled
    trader.order_tracker.on_trade(trader.placed[0])
    with _outage(trader, outage):
        again = await _ask(trader, name)
        anew = await _ask(trader, name, intent='the-exit-asked-anew')
    record = _record(f'ended unfilled | {name} | {outage}', _state(trader, first, again, anew))

    assert record['answers'][1] == [False, 'UNKNOWN', False]
    assert record['wire'] == [ONE_REQUEST[name][0][:4] + ['Cancelled'], ONE_REQUEST[name][0]]
    assert record['cancels'] == []
    if outage in CLAIM_FAILS:
        assert record['answers'][2] == [True, '', False], anew.error
