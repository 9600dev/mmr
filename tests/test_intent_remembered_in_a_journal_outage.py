"""An intent id under which this process reserved an order is not granted again during a journal outage.

Owner decision 62 (2026-12-13): "Remember ids in memory: repeats answered
already-claimed during an outage; first requests and RETRYABLE / DEFERRED
retries still go out". (BUG-114, BUG-115, BUG-156: one arm of
``Trader._run_order_intent``, three pins.)

While the order journal cannot be asked - it cannot be opened, its claim
cannot be written, or the row of an id it says is taken cannot be read - a
reduction is let through on a claim held in memory, because an exit does not
wait on storage. The memory had never seen an id that was claimed DURABLY, so
the repeat of an exit that was already at the broker was claimed afresh and
sent again: 10 sold for a request of 5, or a working stop cancelled and
replaced.

The rules, each stated here once:

  1. The process remembers every intent id under which it reserved a broker
     order (durably or in memory) and has not released that reservation. The
     memory lasts as long as the process - whatever becomes of the order.
  2. A request whose durable claim cannot be made or read, under a remembered
     id, is answered UNKNOWN with the id; nothing is claimed in memory, nothing
     is sent, and the reply never says "not sent".
  3. Every other request in an outage is treated as before: a first request
     and a repeat of an id that reserved nothing (DEFERRED, refused for good,
     released) is claimed in memory and its reduction sent; an opening is
     refused for want of a durable claim.
  4. With the journal healthy nothing changes: the journal answers.

And the limit, by name: after a restart the memory is gone, and a repeat made
while the journal is still down is granted once more.

The real coordinated Trader of the review harness: real SQLite journal, real
lifecycle tracker, executioner and gate; the broker acknowledges and never
fills unless a test says so. The spec's statement over generated histories is
``tests/invariants/test_order_journal_model.py`` (PART II and III) and, for
every storage call of a placement, ``tests/invariants/test_placement_fault_table.py``
(statement 6).
"""
import contextlib
import sqlite3
from unittest.mock import MagicMock

import pytest

from order_lock_harness import CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader
from trader.common.ib_compat import OrderNotSent
from trader.messaging.trader_service_api import TraderServiceApi

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}
INTENT = 'the-exit'
PATHS = ['approve path', 'direct path', 'protective']
#: The two ways the durable CLAIM fails, and the one in which it answers
#: "already claimed" and the row cannot then be read.
CLAIM_FAILS = ['the journal cannot be reached', 'the claim cannot be written']
OUTAGES = CLAIM_FAILS + ['the row cannot be read']
WHY = 'database is locked'


def _refusal(intent=INTENT, why=WHY):
    """The words of rule 2 (callers file a reply by ``UNKNOWN:`` and by the flag)."""
    return (f'UNKNOWN: intent {intent} already reserved a broker order in this process and the order '
            f'journal cannot be asked ({why}); reconcile reserved broker orders before retrying')


@pytest.fixture
def directory(tmp_path):
    return tmp_path


async def _has_read_its_books(trader):
    """A service that has been running has read the reservations of every
    earlier order once (a process that has only just started defers an exit
    it cannot count the competition of - the documented cold start)."""
    await trader.unobserved_reduction_quantity(LONG, 'SELL')
    return trader


@pytest.fixture
def trader(directory):
    trader = book_trader(BOOK, journal_dir=directory)
    yield trader
    close_trader(trader)


def _ask(trader, path, contract, action, quantity, intent=INTENT, owner='global'):
    if path == 'approve path':
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, None, market_order=True, algo_name=owner, client_intent_id=intent)
    return TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0, order_ref=owner, client_intent_id=intent)


@contextlib.contextmanager
def _outage(trader, how):
    """The order journal cannot be asked, for as long as the block lasts."""
    journal = trader.server_order_journal()
    target, name = {'the journal cannot be reached': (trader, 'server_order_journal'),
                    'the claim cannot be written': (journal, 'claim'),
                    'the row cannot be read': (journal, 'get')}[how]
    setattr(target, name, MagicMock(side_effect=sqlite3.OperationalError(WHY)))
    try:
        yield
    finally:
        delattr(target, name)


def _at_broker(trader):
    return [(t.order.orderType, t.order.action, float(t.order.totalQuantity), t.contract.conId,
             t.orderStatus.status) for t in trader.placed]


def _claimed_in_memory(trader, intent=INTENT):
    memory = getattr(trader, '_emergency_order_journal', None)
    return None if memory is None else memory.get(intent)


# --------------------------------------------------------------------------- rule 2

@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('path', PATHS)
async def test_a_repeat_of_an_id_that_reserved_an_order_is_answered_unknown_and_nothing_is_sent_or_claimed(
        trader, path, outage):
    assert (await _ask(trader, path, LONG, 'SELL', 40)).is_success()
    before = _at_broker(trader)
    assert len(before) == 1

    with _outage(trader, outage):
        again = await _ask(trader, path, LONG, 'SELL', 40)

    assert _at_broker(trader) == before, 'the same intent reached the broker twice, or its first order was touched'
    trader.client.ib.cancelOrder.assert_not_called()
    assert not again.is_success()
    assert again.error == _refusal()
    assert again.client_intent_id == INTENT, 'the caller is told which intent to reconcile'
    assert again.not_submitted is False, 'an order of this intent is out: "nothing was sent" is not true of it'
    assert _claimed_in_memory(trader) is None, 'the refused repeat was claimed in memory'
    assert WHY in trader._journal_degraded, 'the next OPEN must still be refused until the journal answers'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
@pytest.mark.parametrize('contract, action, quantity', [
    pytest.param(UNHELD, 'BUY', 40, id='an opening'),
    pytest.param(LONG, 'SELL', 130, id='an order through zero'),
])
async def test_an_order_that_opens_gets_the_same_answer_under_a_remembered_id(
        trader, path, contract, action, quantity):
    """Before, an opening repeat was refused "Cannot durably claim intent"
    and an order through zero had its reduction sent again. Neither is sent
    now, and the answer says what is true: an order of that intent is out."""
    await _ask(trader, path, contract, action, quantity)
    before = _at_broker(trader)
    assert before, 'control: the first request put an order at the broker'

    with _outage(trader, 'the journal cannot be reached'):
        again = await _ask(trader, path, contract, action, quantity)

    assert _at_broker(trader) == before
    assert again.error == _refusal() and again.not_submitted is False


# --------------------------------------------------------------------------- rule 1

@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('ended', ['Filled', 'Cancelled'])
async def test_the_id_is_remembered_whatever_became_of_its_order(trader, ended, outage):
    """The first order finished at the broker and its reservation was retired
    by that evidence: nothing of it is left in the process's view of what is
    reserved. The id is still spent. (Forgotten with the order, a partial exit
    that FILLED would be sold again: 10 sold for a request of 5.)"""
    assert (await _ask(trader, 'approve path', LONG, 'SELL', 5)).is_success()
    first, = trader.placed
    first.orderStatus.status = ended
    if ended == 'Filled':
        first.orderStatus.filled, first.orderStatus.remaining = first.order.totalQuantity, 0
        trader.book_positions[LONG] = 95
    trader.order_tracker.on_trade(first)
    assert await trader.unobserved_reduction_quantity(LONG, 'SELL') == 0
    assert await trader.list_order_reservations() == [], 'control: the finished order reserves nothing any more'
    assert trader._server_reservation_cache[1] == [], 'control: nor does the process cache name it'

    with _outage(trader, outage):
        again = await _ask(trader, 'approve path', LONG, 'SELL', 5)

    assert len(trader.placed) == 1, f'the exit was sent a second time: {_at_broker(trader)}'
    assert again.error == _refusal()


@pytest.mark.asyncio
async def test_an_id_whose_reservation_was_released_is_not_remembered(trader):
    """ib_async refused the hand-over on a closed socket: the one failure of a
    send after which the reservation is given back (decision 17b). No order of
    that intent is out, so the id is not one of rule 2's - asked again in an
    outage it is treated as it was before this rule existed."""
    received = trader.client.subscribe_place_order.side_effect
    trader.client.subscribe_place_order.side_effect = OrderNotSent('Not connected')
    first = await _ask(trader, 'approve path', LONG, 'SELL', 40)
    trader.client.subscribe_place_order.side_effect = received
    assert not first.is_success() and first.not_submitted is True and trader.placed == []
    assert INTENT not in trader._intents_with_reserved_orders

    with _outage(trader, 'the journal cannot be reached'):
        again = await _ask(trader, 'approve path', LONG, 'SELL', 40)

    assert again.error != _refusal()
    assert _at_broker(trader) == [('MKT', 'SELL', 40.0, LONG.conId, 'Submitted')], 'as before: evaluated again, sent'


@pytest.mark.asyncio
async def test_an_order_released_beside_one_that_is_out_leaves_the_id_remembered(trader):
    """One intent can reserve more than one order (the two halves of an order
    through zero). Giving one back forgets that order, not the intent."""
    assert (await _ask(trader, 'approve path', LONG, 'SELL', 40)).is_success()
    out, = trader._intents_with_reserved_orders[INTENT]
    trader._intents_with_reserved_orders[INTENT].add(out + 1)        # a second leg, reserved and then released
    from ib_async import Order
    from trader.trading import trading_runtime
    token = trading_runtime._CURRENT_INTENT.set(INTENT)
    journal_token = trading_runtime._CURRENT_JOURNAL.set(trader.server_order_journal())
    try:
        await trader.unreserve_broker_order(Order(orderId=out + 1))
    finally:
        trading_runtime._CURRENT_INTENT.reset(token)
        trading_runtime._CURRENT_JOURNAL.reset(journal_token)
    assert trader._intents_with_reserved_orders == {INTENT: {out}}

    with _outage(trader, 'the claim cannot be written'):
        again = await _ask(trader, 'approve path', LONG, 'SELL', 40)
    assert again.error == _refusal() and len(trader.placed) == 1


# --------------------------------------------------------------------------- rule 3: everything else, as before

EXITS = [
    pytest.param(LONG, 'SELL', 100, id='close the long'),
    pytest.param(LONG, 'SELL', 40, id='sell 40 of 100'),
    pytest.param(SHORT, 'BUY', 40, id='cover the short'),
    pytest.param(CALLS, 'SELL', 2, id='sell 2 of 3 calls'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', EXITS)
@pytest.mark.parametrize('outage', CLAIM_FAILS)
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
async def test_a_first_exit_during_an_outage_is_sent(trader, path, outage, contract, action, quantity):
    await _has_read_its_books(trader)
    with _outage(trader, outage):
        result = await _ask(trader, path, contract, action, quantity)
    assert result.is_success(), result.error
    assert _at_broker(trader) == [('MKT', action, float(quantity), contract.conId, 'Submitted')]


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', CLAIM_FAILS)
async def test_a_first_protective_stop_during_an_outage_is_sent(trader, outage):
    await _has_read_its_books(trader)
    with _outage(trader, outage):
        result = await _ask(trader, 'protective', LONG, 'SELL', 100)
    assert result.is_success(), result.error
    assert _at_broker(trader) == [('STP', 'SELL', 100.0, LONG.conId, 'Submitted')]


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
async def test_an_exit_that_was_deferred_is_sent_when_asked_again_during_an_outage(trader, path, outage):
    """DEFERRED reserved nothing: the id is free to be asked again, and an
    outage does not change that. (Remembered at CLAIM time instead of at the
    reservation, this retry - the exit - would be refused.)"""
    assert (await _ask(trader, 'protective', LONG, 'SELL', 100, intent='their-stop', owner='orb_other')).is_success()
    their_stop, = trader.placed
    first = await _ask(trader, path, LONG, 'SELL', 100)
    assert not first.is_success() and 'DEFERRED' in str(first.error) and len(trader.placed) == 1
    assert INTENT not in trader._intents_with_reserved_orders
    trader.client.ib.cancelOrder(their_stop.order)              # the other owner retires its stop
    assert their_stop.orderStatus.status == 'Cancelled'

    with _outage(trader, outage):
        again = await _ask(trader, path, LONG, 'SELL', 100)

    assert _at_broker(trader)[1:] == [('MKT', 'SELL', 100.0, LONG.conId, 'Submitted')], again.error
    assert again.error != _refusal()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
async def test_the_limit_an_id_refused_for_good_with_nothing_reserved_is_evaluated_again_in_an_outage_and_sent(
        trader, path):
    """Not covered by the answer, and unchanged: the journal holds the id
    REJECTED and would replay that refusal; while it cannot be asked the
    request is evaluated again and - a reduction - sent. Only ids that
    RESERVED an order are remembered."""
    allocate = trader.client.ib.client.getReqId
    trader.client.ib.client.getReqId = lambda: -1               # the gateway has no order id to give
    first = await _ask(trader, path, LONG, 'SELL', 40)
    trader.client.ib.client.getReqId = allocate
    assert not first.is_success() and trader.placed == []
    assert trader.server_order_journal().get(INTENT)['status'] == 'REJECTED'
    assert INTENT not in getattr(trader, '_intents_with_reserved_orders', {})

    with _outage(trader, 'the journal cannot be reached'):
        again = await _ask(trader, path, LONG, 'SELL', 40)

    assert again.is_success(), again.error
    assert _at_broker(trader) == [('MKT', 'SELL', 40.0, LONG.conId, 'Submitted')]


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', CLAIM_FAILS)
@pytest.mark.parametrize('path', ['approve path', 'direct path'])
async def test_a_first_opening_during_an_outage_is_refused_for_want_of_a_durable_claim(trader, path, outage):
    with _outage(trader, outage):
        result = await _ask(trader, path, UNHELD, 'BUY', 40)
    assert not result.is_success() and trader.placed == []
    assert f'Cannot durably claim intent {INTENT}' in str(result.error)


# --------------------------------------------------------------------------- rule 4

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_the_journal_healthy_the_journal_answers_a_repeat(trader, path):
    assert (await _ask(trader, path, LONG, 'SELL', 40)).is_success()
    again = await _ask(trader, path, LONG, 'SELL', 40)
    assert len(trader.placed) == 1 and not again.is_success()
    assert str(again.error).startswith(f'UNKNOWN: intent {INTENT} already claimed; reconcile reserved broker orders')
    assert 'in this process' not in str(again.error)
    assert not getattr(trader, '_journal_degraded', '')


@pytest.mark.asyncio
async def test_once_the_journal_answers_again_it_is_the_journal_that_refuses(trader):
    assert (await _ask(trader, 'direct path', LONG, 'SELL', 40)).is_success()
    with _outage(trader, 'the claim cannot be written'):
        assert (await _ask(trader, 'direct path', LONG, 'SELL', 40)).error == _refusal()
    after = await _ask(trader, 'direct path', LONG, 'SELL', 40)
    assert len(trader.placed) == 1 and not after.is_success()
    assert str(after.error).startswith(f'UNKNOWN: intent {INTENT} already claimed')


# --------------------------------------------------------------------------- the limit: a restart

@pytest.mark.asyncio
@pytest.mark.parametrize('outage', CLAIM_FAILS)
async def test_the_limit_after_a_restart_with_the_journal_still_down_the_repeat_is_granted_once(directory, outage):
    """The memory is the process's. The next process - which read its books
    before the journal went - does not know what the last one reserved while
    the journal cannot tell it, and grants the repeat: once, because it then
    remembers its own order. (A claim held only in memory has the same limit.)"""
    first = await _has_read_its_books(book_trader(BOOK, journal_dir=directory))
    try:
        assert (await _ask(first, 'approve path', LONG, 'SELL', 5)).is_success()
    finally:
        close_trader(first)
    # a new process on the same journal file
    second = await _has_read_its_books(book_trader(BOOK, journal_dir=directory))
    try:
        with _outage(second, outage):
            granted = await _ask(second, 'approve path', LONG, 'SELL', 5)
            refused = await _ask(second, 'approve path', LONG, 'SELL', 5)
        assert granted.is_success(), granted.error
        assert len(second.placed) == 1, 'the new process sent the repeat more than once'
        assert not refused.is_success() and str(refused.error).startswith('UNKNOWN:')
    finally:
        close_trader(second)
