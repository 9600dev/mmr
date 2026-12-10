"""A journal failure AFTER the broker has the order (G98).

``Trader._run_order_intent`` reads the intent's journal row and writes its
final status once the placement call has returned. Those two calls can fail -
the SQLite sidecar is shared with strategy_service and waits five seconds for
its lock - and when they do, the order is already at the broker. The only
honest answer is UNKNOWN: a reply that reads as a refusal (REJECTED, RETRYABLE,
or the ``not_submitted`` flag) makes every caller send the order again.

The arm that decides this (``trading_runtime.py:2383-2392``) was executed by no
test: answering REJECTED, RETRYABLE or "never sent" there, and dropping the rule
"orders already reserved -> UNKNOWN" from the exception path, passed 1,808 tests.

Examples here; ``tests/invariants/test_placement_fault_table.py`` states the
same thing for every storage call the placement makes. The real coordinated
Trader of the review harness: real SQLite journal, real lifecycle tracker,
executioner and gate; the broker acknowledges and never fills.
"""
import sqlite3

import pytest

from order_lock_harness import CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader
from trader.messaging.trader_service_api import TraderServiceApi

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}

ORDERS = [
    pytest.param(LONG, 'SELL', 60, id='reduce the long'),
    pytest.param(SHORT, 'BUY', 40, id='cover the short'),
    pytest.param(CALLS, 'SELL', 2, id='sell 2 of 3 calls'),
    pytest.param(UNHELD, 'BUY', 40, id='open'),
    pytest.param(FOREIGN, 'BUY', 40, id='open in another currency'),
]
PATHS = ['approve path', 'direct path']
INTENT = 'post-send-journal-failure'


@pytest.fixture
def trader(tmp_path):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    yield trader
    close_trader(trader)


def _place(trader, path, contract, action, quantity, intent=INTENT):
    if path == 'approve path':
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=intent)
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, None, market_order=True, client_intent_id=intent)


def _at_broker(trader):
    return [(t.order.action, float(t.order.totalQuantity), t.contract.conId, t.orderStatus.status)
            for t in trader.placed]


#: (the journal calls that fail, how many times): a lock that is held once and
#: then free, and a journal that stays down.
FAILURES = [
    pytest.param(('finish',), 1, id='finish fails once'),
    pytest.param(('get',), 1, id='get fails once'),
    pytest.param(('finish',), None, id='finish keeps failing'),
    pytest.param(('get',), None, id='get keeps failing'),
    pytest.param(('get', 'finish'), None, id='the journal is down'),
]


def _journal_fails_once_the_broker_has_the_order(trader, calls, times=None):
    """``calls`` of the journal raise 'database is locked' from the moment the
    fake broker holds an order - not before - ``times`` times (None: until
    disarmed). Returns the state to disarm it."""
    journal = trader.server_order_journal()
    state = {'armed': False, 'raised': []}
    for name in calls:
        real = getattr(journal, name)

        def locked(*args, _real=real, _name=name, **kwargs):
            if state['armed'] and (times is None or len(state['raised']) < times):
                state['raised'].append(_name)
                raise sqlite3.OperationalError('database is locked')
            return _real(*args, **kwargs)

        setattr(journal, name, locked)
    received = trader.client.subscribe_place_order.side_effect

    async def then_the_journal_goes(contract, order):
        observable = await received(contract, order)
        state['armed'] = True
        return observable

    trader.client.subscribe_place_order.side_effect = then_the_journal_goes
    return state


# --------------------------------------------------------------------------- the journal fails after the send

@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', ORDERS)
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, times', FAILURES)
async def test_a_journal_failure_after_the_send_is_answered_unknown(
        trader, failing, times, path, contract, action, quantity):
    state = _journal_fails_once_the_broker_has_the_order(trader, failing, times)
    result = await _place(trader, path, contract, action, quantity)

    assert _at_broker(trader) == [(action, float(quantity), contract.conId, 'Submitted')]
    assert state['raised'], 'the journal call under test was never made: this proves nothing'
    assert not result.is_success()
    assert str(result.error).startswith('UNKNOWN:'), result.error
    assert INTENT in str(result.error), 'the caller is told which intent to reconcile'
    assert result.not_submitted is False


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', ORDERS)
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, times', FAILURES)
async def test_the_order_can_be_reconciled_and_cannot_be_sent_again(
        trader, failing, times, path, contract, action, quantity):
    state = _journal_fails_once_the_broker_has_the_order(trader, failing, times)
    await _place(trader, path, contract, action, quantity)
    state['armed'] = False                                  # the sidecar answers again

    # what the caller is told to do: reconcile the same intent
    row = trader.server_order_journal().get(INTENT)
    order_id = trader.placed[0].order.orderId
    assert [leg['orderId'] for leg in row['orders']] == [order_id]
    assert row['status'] not in ('REJECTED', 'RETRYABLE', 'CLAIMED'), row['status']
    snapshot = await trader.execution_snapshot(INTENT)
    assert snapshot['retry_safe'] is False
    assert [observed['orderId'] for observed in snapshot['orders']] == [order_id]

    # and what it must not be able to do: send it twice
    again = await _place(trader, path, contract, action, quantity)
    assert not again.is_success()
    assert str(again.error).startswith('UNKNOWN:'), again.error
    assert len(trader.placed) == 1, 'the same intent reached the broker twice'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_journal_that_is_down_after_the_send_marks_the_journal_degraded(trader, path):
    """So that the next OPEN is refused until the journal answers again."""
    _journal_fails_once_the_broker_has_the_order(trader, ('get', 'finish'))
    await _place(trader, path, LONG, 'SELL', 60)
    assert 'database is locked' in trader._journal_degraded


# --------------------------------------------------------------------------- the placement fails after the reservation

@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', ORDERS)
@pytest.mark.parametrize('path', PATHS)
async def test_a_receipt_lost_after_the_broker_took_the_order_is_answered_unknown(
        trader, path, contract, action, quantity):
    """The journal is healthy; it is the placement that fails, with an order
    already reserved. On the direct path that failure arrives as an exception,
    and the reserved order is what keeps the answer from being a refusal."""
    received = trader.client.subscribe_place_order.side_effect

    async def receipt_lost(contract, order):
        await received(contract, order)
        raise ConnectionError('socket closed before the receipt')

    trader.client.subscribe_place_order.side_effect = receipt_lost
    result = await _place(trader, path, contract, action, quantity)

    assert _at_broker(trader) == [(action, float(quantity), contract.conId, 'Submitted')]
    assert not result.is_success()
    assert str(result.error).startswith('UNKNOWN:'), result.error
    assert result.not_submitted is False
    row = trader.server_order_journal().get(INTENT)
    assert row['status'] == 'UNKNOWN' and len(row['orders']) == 1

    trader.client.subscribe_place_order.side_effect = received
    again = await _place(trader, path, contract, action, quantity)
    assert not again.is_success() and str(again.error).startswith('UNKNOWN:')
    assert len(trader.placed) == 1


# --------------------------------------------------------------------------- the control

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_refusal_that_reserved_nothing_is_not_answered_unknown(trader, path):
    """UNKNOWN above is the reserved order's doing, not a blanket answer: the
    same open refused by the gate, before any order id exists, is a refusal -
    and one the caller may act on."""
    trader.risk_gate.limits.max_open_orders = 0
    result = await _place(trader, path, UNHELD, 'BUY', 40)

    assert _at_broker(trader) == []
    assert not result.is_success()
    assert 'max open orders exceeded' in str(result.error)
    assert not str(result.error).startswith('UNKNOWN:')
    row = trader.server_order_journal().get(INTENT)
    assert row['status'] == 'REJECTED' and row['orders'] == []
