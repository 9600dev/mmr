"""Exits after the tracker learned, in a replay, of a stop that filled in two executions.

Owner decision 73 (BUG-147) changes how the order tracker JOURNALS such a fill:
each execution as its own ledger row at its own price, the first of them before
the journal holds the whole executed quantity. Nothing an order is decided
from may change with it: the executor and the reduction coordinator read the
tracker's ROW of that stop (status, executed quantity, whether it is known),
and the row is what it always was.

This file is the check of that, on the path an exit takes: the review
harness's trader (the real placement chokepoint, splitter, reduction
coordination and tracker; a broker that acknowledges and never fills), long
100 shares, whose tracker holds a finished stop of the same owner on the same
instrument in the two states the change touches:

* A - learned in a replay that listed both executions oldest first;
* B - a tracker restarted on the journal as the replay's FIRST write left it
  (the process stopped there). With the change that journal holds half the
  executed quantity and the restarted tracker journals the rest; before it,
  the first write held all of it.

Five exits in each state. Every assertion below held on the tree before the
change and holds on the tree with it: what reaches the broker, what is
cancelled and what is answered are equal. (Set ``MMR_D17_EXITS_OUT`` to a path
to have every scenario's record written there as JSON - that is how the two
trees were compared.)
"""
import asyncio
import json
import os
import threading
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.event_store import EventStore
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

STATES = ['A: learned in a replay', 'B: restarted on the journal as the first write left it']
MARKET = {'order_type': 'MARKET'}
_RECORDS: dict = {}


def _the_broker_s_answer(account):
    """The owner's old stop, listed as completed (by permanent id only) with
    its executed quantity, and its two executions, oldest first."""
    done = Trade(_stock(), Order(orderId=0, clientId=0, permId=1717, account=account, totalQuantity=D(100),
                                 action='SELL', orderType='STP', orderRef='owner|mmr:old-stop',
                                 filledQuantity=D(100)), OrderStatus(status='Filled'))

    def sale(number, cumulative, price, average):
        return Fill(_stock(), Execution(execId=f'old-stop-{number}', orderId=17, clientId=7, permId=1717,
                                        acctNumber=account, side='SLD', shares=D(50), cumQty=D(cumulative),
                                        price=D(price), avgPrice=D(average), orderRef='owner|mmr:old-stop'),
                    CommissionReport(), None)

    return SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=[done]),
                           reqExecutionsAsync=AsyncMock(return_value=[sale(1, 50, '9.40', '9.40'),
                                                                      sale(2, 100, '9.30', '9.35')]),
                           trades=lambda: [done])


def _stop_after_the_first_write(tracker) -> threading.Event:
    real, written, stopped = tracker._persist_observation, [], threading.Event()

    def write(*args):
        if written:
            stopped.set()
            raise OSError('the process has stopped')
        real(*args)
        written.append(args)

    tracker._persist_observation = write
    return stopped


@pytest.fixture(params=STATES)
def trader(request, tmp_path):
    trader = _coordinated_trader(tmp_path, held=100)
    store = EventStore(str(tmp_path / 'tracker.duckdb'))
    tracker = OrderLifecycleTracker(store)
    if request.param.startswith('A'):
        asyncio.run(replay_execution_history(_the_broker_s_answer(trader.ib_account), tracker))
        assert tracker.flush(10.0) and tracker.mark_replay_complete() is True
    else:
        stopped = _stop_after_the_first_write(tracker)
        asyncio.run(replay_execution_history(_the_broker_s_answer(trader.ib_account), tracker))
        assert stopped.wait(10.0)
        tracker.close(timeout=0.2)
        tracker = OrderLifecycleTracker(store)                  # the restart: the journal alone, no replay
        assert tracker.flush(10.0)
    assert tracker.health['healthy'] is True, tracker.health
    row, = tracker.snapshot()
    assert (row['status'], row['filled'], row['fillQuantityKnown'], row['remaining'], row['action']) == (
        'Filled', 100, True, 0, 'SELL'), 'the row an exit is decided beside: as it always read'
    trader.order_tracker.close(timeout=1)
    trader.order_tracker = tracker
    trader.state = request.param[0]
    yield trader
    tracker.close(timeout=1)


def _record(trader, name, *answers) -> dict:
    record = {
        'answers': [[result.is_success(), '' if result.is_success() else (result.error or '').split(':')[0]]
                    for result in answers],
        'sent': [[t.order.action, float(t.order.totalQuantity), t.order.orderType, t.orderStatus.status]
                 for t in trader.placed],
        'cancels': [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list],
    }
    _RECORDS[f'{name} ({trader.state})'] = record
    path = os.environ.get('MMR_D17_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True)
    return record


def _sell(trader, quantity, intent, **kwargs):
    return trader.place_expressive_order(_stock(), 'SELL', quantity, MARKET, algo_name='owner',
                                         client_intent_id=intent, **kwargs)


def test_1_a_plain_close_is_sent_whole(trader):
    record = _record(trader, '1 plain close', asyncio.run(_sell(trader, 100, 'close')))
    assert record == {'answers': [[True, '']], 'sent': [['SELL', 100.0, 'MKT', 'Submitted']], 'cancels': []}


def test_2_a_partial_close_is_sent_at_the_size_asked(trader):
    record = _record(trader, '2 partial close', asyncio.run(_sell(trader, 10, 'trim')))
    assert record == {'answers': [[True, '']], 'sent': [['SELL', 10.0, 'MKT', 'Submitted']], 'cancels': []}


def test_3_an_exit_beside_a_working_stop(trader):
    """The owner's NEW stop is working beside the finished one. The close
    replaces it, as it does with no finished stop in the tracker."""
    async def scenario():
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='owner',
                                                   client_intent_id='new-stop')
        return stop, await _sell(trader, 100, 'close-beside-stop')

    record = _record(trader, '3 exit beside a working stop', *asyncio.run(scenario()))
    assert record == {'answers': [[True, ''], [True, '']], 'cancels': [1],
                      'sent': [['SELL', 100.0, 'STP', 'Cancelled'], ['SELL', 100.0, 'MKT', 'Submitted']]}


def test_4_the_reduction_half_of_a_position_crossing_order(trader):
    """SELL 150 against 100 held: the reduction is placed whole; the opening
    remainder is refused (this harness has no risk gate, and an open is
    refused without one)."""
    crossed = asyncio.run(_sell(trader, 150, 'cross'))
    record = _record(trader, '4 reduction half of a crossing order', crossed)
    assert record['sent'] == [['SELL', 100.0, 'MKT', 'Submitted']] and record['cancels'] == []
    assert crossed.is_success() is False, 'the opening half was refused'


def test_5_a_strategy_s_close(trader):
    """As the executor sends it: a snapshot scoped to its intent, then the close."""
    async def scenario():
        snapshot = await trader.execution_snapshot(intent_id='owner:close:1')
        return snapshot, await _sell(trader, 100, 'owner:close:1')

    snapshot, closed = asyncio.run(scenario())
    record = _record(trader, '5 strategy close', closed)
    assert record == {'answers': [[True, '']], 'sent': [['SELL', 100.0, 'MKT', 'Submitted']], 'cancels': []}
    assert (snapshot['complete'], snapshot['positions_complete'], snapshot['orders_complete']) == (True, True, True)
