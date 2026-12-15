"""The placement deadline, through the real Trader (G93, BUG-67).

``TraderServiceApi.place_order_simple`` ends with a bounded wait:

    await asyncio.wait_for(task.wait(), timeout=self._placement_deadline_s())     # 27 s

and answers ``UNKNOWN: order placement did not confirm within 27s; the order MAY
have been placed`` when it expires, so that a caller hears from the server before
its own 30 s RPC timeout. The existing test of that arm
(``tests/test_reservation_rpc_deadline.py``) replaces the Trader with a mock that
returns ``rx.never()`` - a value the real Trader cannot return. With the real one,
``await self.trader.place_order_simple(...)`` three lines earlier returns only when
the whole placement is over, and the observable it returns emits on subscribe: the
bounded wait starts when there is nothing left to wait for. Nothing bounds a
placement, on any path.

The stalls below are ones production can produce: a broker hand-off that does not
return, the documented waits each ending just inside its own bound, a close queued
behind another close's quote wait - and time lost to the SQLite sidecar held by
the other service. That last one is put on a single call here, the intent's claim,
for 20 s and 30 s. No single sidecar call can take that long (its busy wait is
five seconds, pinned in ``tests/test_placement_await_budget.py``): the figure
stands for the SUM a placement can lose over its sidecar calls - the claim, the
reservations read, the order-id reservation, the row read back, the final write -
each waiting out its own five seconds. They run on a virtual clock
(``tests/order_lock_harness.py``), so the REAL deadline (27 s) is the one tested and
a 60 s stall costs no time.

Plain tests: a placement that ends inside the deadline is answered with its own
result; an exit that queued past the deadline is at the broker in the end, whatever
its caller was told meanwhile. The direct path's deadline fires since fix unit D42
(BUG-67, the owner's decision 16a: the handler starts the placement as a task,
answers UNKNOWN at the deadline and never cancels it), so its four tests are plain
ones now and the description above is of the handler as it was. The approve path
and the protective path have no server deadline, and that is decided (the owner's
decision 75, fix unit D46; BUG-153, BUG-154): their tests are plain ones too, of the
answer those paths give - the placement's own result, when the placement ends.
Strict xfail: the owner's decision 20 for an opening order that is sent long after
it was asked for.

A reply is not the end of a placement. A deadline that fires answers the caller
and may leave the order on its way - that is what its "MAY have been placed"
says. So what reached the broker is read once every placement is over
(``placements_over``), not once the replies are in: a fix that answers in time and
still sends a stale open has not fixed the stale open, and one that answers in
time by dropping a queued exit has broken the exit.
"""
import asyncio
from types import SimpleNamespace

import pytest
import reactivex as rx
from ib_async import Order, OrderStatus, Trade

from order_lock_harness import (LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, named, placements_over,
                                run_on_virtual_clock, use_virtual_monotonic)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner as executioner_module
from trader.trading.executioner import TradeExecutioner

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
DEADLINE = TraderServiceApi._placement_deadline_s()


def test_the_deadline_under_test_is_the_sum_of_the_documented_waits():
    """8 s for a cancel, 8 s for the receipt, 5 s for the submission audit, 4 s
    for the all-clients open-order re-read an exit makes before it is deferred
    or cut down behind an order this client did not place (owner decision 12),
    and 2 s of slack: 27 s, still under the SDK's 30 s."""
    assert DEADLINE == TradeExecutioner.placement_deadline_s() == (
        TradeExecutioner.CANCEL_WAIT_TIMEOUT_S + TradeExecutioner.RECEIPT_TIMEOUT_S
        + TradeExecutioner.AUDIT_TIMEOUT_S + TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S + 2.0) == 27.0
    assert TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S == 4.0


# --------------------------------------------------------------------------- the stalls

def _broker_takes(trader, seconds, first_only=False):
    """The hand-off to the broker returns after ``seconds`` (every hand-off, or only the first)."""
    place = trader.client.subscribe_place_order.side_effect
    handed_over = []

    async def slow(contract, order):
        handed_over.append(order)
        if not first_only or len(handed_over) == 1:
            await asyncio.sleep(seconds)
        return await place(contract, order)

    trader.client.subscribe_place_order.side_effect = slow


def _sidecar_held(trader, loop, seconds):
    """Another connection holds the sidecar's write lock: the intent claim (a
    worker-thread call) takes ``seconds`` - the time a placement loses to the
    sidecar over all its calls, put on the first of them."""
    journal = trader.server_order_journal()
    claim = journal.claim

    def held(*args, **kwargs):
        loop.takes(seconds)
        return claim(*args, **kwargs)

    journal.claim = held


OWN_CLIENT, OTHER_CLIENT = 7, 9


def _every_wait_just_inside_its_bound(trader, loop, monkeypatch, inside=7.9, reread=3.9):
    """Two working stops of the operator's own on the long, each cancel
    confirmed ``inside`` seconds after it was asked for (the wait is 8 s PER
    order), and a broker receipt that arrives ``inside`` seconds after the
    hand-off (the receipt wait is 8 s).

    Beside them a working SELL 10 that ANOTHER API client placed for another
    owner, listed by every all-clients open-order answer. A close of the
    whole long does not fit behind it, so every client's open orders are
    read again before anything is cancelled (owner decision 12) - and IB
    answers that read ``reread`` seconds after it is asked (it is given 4 s).
    The order is still listed: the close goes out for the 90 it leaves."""
    use_virtual_monotonic(monkeypatch, loop, executioner_module)
    trader.trading_runtime_ib_client_id = OWN_CLIENT
    for trade in trader.placed:
        trade.order.clientId = OWN_CLIENT
    theirs = Trade(LONG, Order(orderId=41, clientId=OTHER_CLIENT, permId=9041, action='SELL', totalQuantity=10,
                               orderType='LMT', lmtPrice=20.0, account=trader.ib_account, orderRef='orb_theirs'),
                   OrderStatus(orderId=41, status='Submitted', filled=0, remaining=10))
    trader.client.ib.openTrades = lambda: [theirs]
    trader.client.ib.isConnected = lambda: True
    trader.client.ib.runtimeState = lambda: SimpleNamespace(
        counters=SimpleNamespace(requestsAbandoned=0, requestsWithdrawn=0))
    trader.rereads = []

    async def every_clients_open_orders():
        trader.rereads.append(loop.time())
        await asyncio.sleep(reread)
        return [theirs]

    trader.client.ib.reqAllOpenOrdersAsync = every_clients_open_orders

    def slow_cancel(order):
        def confirm():
            for trade in trader.placed:
                if trade.order.orderId == order.orderId:
                    trade.orderStatus.status = 'Cancelled'
                    trader.order_tracker.on_trade(trade)
        loop.call_later(inside, confirm)

    trader.client.ib.cancelOrder.side_effect = slow_cancel
    place = trader.client.subscribe_place_order.side_effect

    async def late_receipt(contract, order):
        await place(contract, order)
        trade = trader.placed[-1]

        def subscribe(observer, scheduler=None):
            timer = loop.call_later(inside, lambda: (observer.on_next(trade), observer.on_completed()))
            return rx.disposable.Disposable(timer.cancel)

        return rx.create(subscribe)

    trader.client.subscribe_place_order.side_effect = late_receipt


async def _two_own_stops(trader):
    for _ in range(2):
        stop = await trader.place_standalone_order(LONG, 'SELL', 50, 'STP', aux_price=8.0)
        assert stop.is_success(), stop.error


def _direct_close(trader, contract=LONG, action='SELL', quantity=100, intent=''):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, None, market_order=True, client_intent_id=intent)


def _answered_as_the_deadline_promises(result, elapsed):
    assert elapsed <= DEADLINE, f'answered after {elapsed:g} s; the deadline is {DEADLINE:g} s'
    assert not result.is_success()
    assert str(result.error).startswith(('UNKNOWN:', 'DEFERRED:')), result.error


# --------------------------------------------------------------------------- inside the deadline

@pytest.mark.parametrize('stall', ['the broker hand-off takes 20 s', 'the sidecar is held 20 s'])
def test_a_placement_that_ends_inside_the_deadline_is_answered_with_its_own_result(tmp_path, stall):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            if stall.startswith('the broker'):
                _broker_takes(trader, 20.0)
            else:
                _sidecar_held(trader, loop, 20.0)
            result = await named('close', _direct_close(trader, intent='inside-the-deadline'))
            assert result.is_success(), result.error
            assert loop.time() == 20.0
            assert trader.sent == [('SELL', 100.0, LONG.conId, 20.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_the_documented_waits_each_inside_its_bound_add_up_to_more_than_the_deadline(monkeypatch):
    """What `placement_deadline_s()` is derived from, measured below the RPC
    handler, on the Trader itself: 8 s for a cancel is 8 s PER own order. An
    all-clients re-read answered at 3.9 s, two stops confirming at 7.9 s each
    and a receipt at 7.9 s keep the order lock 27.6 s with every wait inside
    its own bound - so the deadline is not the upper bound of a placement its
    docstring says it is."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            await _two_own_stops(trader)
            _every_wait_just_inside_its_bound(trader, loop, monkeypatch)
            result = await named('close', trader.place_expressive_order(LONG, 'SELL', 100, {'order_type': 'MARKET'}))
            assert result.is_success(), result.error
            assert len(trader.rereads) == 1, 'one all-clients re-read, before anything was cancelled'
            assert trader.sent[-1][:3] == ('SELL', 90.0, LONG.conId), 'the close, around the 10 held elsewhere'
            held = trader.lock.held_for('close')
            # the cancel wait is polled every 0.05 s
            assert 3.9 + 3 * 7.9 - 1e-6 <= held <= 3.9 + 3 * 7.95 + 1e-6
            assert held > DEADLINE
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def _close_on_the_approve_path(trader, contract, action, quantity):
    return TraderServiceApi(trader).place_expressive_order(contract, action, quantity, {'order_type': 'MARKET'})


def _protect(trader, contract, action, quantity):
    """A stop 8.00 under the long (last 10.01), or 14.00 over the short (last 12.50)."""
    return TraderServiceApi(trader).place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.0 if action == 'SELL' else 14.0)


#: The three ways an exit is asked for: `mmr close`; an approved or an executor's close; `mmr protect`.
EXIT_PATHS = [
    pytest.param(_direct_close, id='direct path'),
    pytest.param(_close_on_the_approve_path, id='approve path'),
    pytest.param(_protect, id='protective path'),
]


@pytest.mark.parametrize('send', EXIT_PATHS)
@pytest.mark.parametrize('contract, action, quantity', [
    pytest.param(LONG, 'SELL', 100, id='the long'),
    pytest.param(SHORT, 'BUY', 40, id='the short'),
])
def test_an_exit_that_queued_for_a_minute_is_still_placed(contract, action, quantity, send):
    """The other half of the stale-open question below: whatever limit is put
    on the age of an OPENING request, an exit has none. A pin of what happens
    today, for the owner's decision 20 to keep or to revise.

    The statement is about the ORDER, not about the reply. Today the reply is
    the placement's own, at 60 s. With a deadline that fires (BUG-67 below for
    the direct path, decision 20 for the other two) the caller is answered
    UNKNOWN 27 s into this queue - and that answer is true only if the exit
    then goes out. So: the exit is at the broker in the end, and nothing told
    its caller that it was refused. A deadline that gives up ON the exit -
    cancels it while it queues - fails here.
    """
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, 60.0, first_only=True)
            ahead = named('ahead', trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'}))
            await asyncio.sleep(0.1)
            closed = await named('exit', send(trader, contract, action, quantity))
            await ahead
            await placements_over()
            exits = [order for order in trader.sent if order[2] == contract.conId]
            assert exits == [(action, float(quantity), contract.conId, 60.0)], (
                f'the exit that queued for the order lock is not at the broker; its caller was told: {closed.error}')
            assert trader.sent[-1] == exits[0]
            assert closed.is_success() or str(closed.error).startswith('UNKNOWN:'), (
                f'the exit was placed and its caller was told it was not: {closed.error}')
            assert trader.lock.waited_for('exit') == pytest.approx(59.9)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- BUG-67: the direct path

# Strict xfails until fix unit D42 (the owner's decision 16a of 2026-12-13): the 27 s placement
# deadline never fired - the handler awaited the whole placement before it started its bounded
# wait, so a stalled placement was answered when it ended, or by the client's own 30 s transport
# timeout. The handler now starts the placement as a task and answers at the deadline.


def test_a_placement_stalled_at_the_broker_is_answered_unknown_within_the_deadline():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, 60.0)
            result = await named('close', _direct_close(trader))
            _answered_as_the_deadline_promises(result, loop.time())
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_placement_waiting_for_a_held_sidecar_is_answered_unknown_within_the_deadline(tmp_path):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            _sidecar_held(trader, loop, 30.0)
            result = await named('close', _direct_close(trader, intent='behind-a-held-sidecar'))
            _answered_as_the_deadline_promises(result, loop.time())
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_placement_whose_waits_each_end_inside_their_bound_is_still_answered_within_the_deadline(monkeypatch):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            await _two_own_stops(trader)
            _every_wait_just_inside_its_bound(trader, loop, monkeypatch)
            started = loop.time()
            result = await named('close', _direct_close(trader))
            assert loop.time() - started <= DEADLINE, f'answered after {loop.time() - started:g} s'
            assert result.is_success() or str(result.error).startswith(('UNKNOWN:', 'DEFERRED:'))
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


async def _a_close_queued_behind_another(trader, loop):
    """Close the long; 0.1 s later cover the short. Returns the second close's
    reply and the seconds from its request to its answer."""
    first = named('first', _direct_close(trader))
    await asyncio.sleep(0.1)
    sent_at = loop.time()
    answered = {}

    async def second():
        result = await _direct_close(trader, SHORT, 'BUY', 40)
        answered['at'] = loop.time()
        return result

    results = await asyncio.gather(first, named('second', second()))
    return results[1], answered['at'] - sent_at


def test_a_close_queued_behind_another_closes_quote_wait_is_answered_within_the_deadline():
    async def main(loop):
        quotes = Quotes()
        quotes.silent(LONG)
        quotes.silent(SHORT)
        quotes.full(UNHELD)
        trader = book_trader(BOOK, quotes=quotes)
        try:
            reply, elapsed = await _a_close_queued_behind_another(trader, loop)
            assert elapsed <= DEADLINE, f'the queued close was answered after {elapsed:g} s'
            assert reply.is_success() or str(reply.error).startswith(('UNKNOWN:', 'DEFERRED:'))
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_close_queued_behind_a_close_stalled_at_the_broker_is_answered_within_the_deadline():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, 60.0, first_only=True)
            reply, elapsed = await _a_close_queued_behind_another(trader, loop)
            assert elapsed <= DEADLINE, f'the queued close was answered after {elapsed:g} s'
            assert reply.is_success() or str(reply.error).startswith(('UNKNOWN:', 'DEFERRED:'))
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- owner decision 20: a stale open

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 20 - no limit is stated for how old an OPENING request may be when it is finally '
    'sent. An open that queued a minute for the order lock is placed at market, after its caller gave up '
    'at 30 s and filed it UNKNOWN and long after the bar that justified it'))
@pytest.mark.parametrize('path', ['direct path', 'approve path'])
def test_an_opening_order_is_not_sent_once_its_caller_has_given_up_on_it(path):
    """The weakest limit there could be: the caller's own 30 s RPC timeout.

    Answering the caller in time is not the limit. A handler that answers
    UNKNOWN at its deadline and lets the placement go on has answered, and the
    opening order is then sent as late as before: what reached the broker is
    read once every placement is over, not once the replies are in.
    """
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, 60.0, first_only=True)
            ahead = named('ahead', trader.place_expressive_order(LONG, 'SELL', 100, {'order_type': 'MARKET'}))
            await asyncio.sleep(0.1)
            requested_at = loop.time()
            if path == 'direct path':
                opening = named('open', _direct_close(trader, UNHELD, 'BUY', 40))
            else:
                opening = named('open', TraderServiceApi(trader).place_expressive_order(
                    UNHELD, 'BUY', 40, {'order_type': 'MARKET'}))
            await asyncio.gather(ahead, opening)
            await placements_over()
            late = [when - requested_at for _a, _q, conid, when in trader.sent if conid == UNHELD.conId]
            assert all(age <= 30.0 for age in late), f'an opening order was sent {late[0]:g} s after it was asked for'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- owner decision 75: the other paths

# No server deadline, by decision (75, of 2026-12-13; fix unit D46 - BUG-153 and BUG-154 are closed as
# decided behaviour). TraderServiceApi.place_expressive_order (approve, the auto-executor's close),
# emergency_close_position and place_standalone_order (`protect`, the executor's disaster stop) await
# the placement and answer with its own result when it ends. The caller's 30 s RPC timeout is their
# bound, and each caller files that as unknown: approve leaves the proposal APPROVED, the executor
# files UNKNOWN, `protect` answers "UNKNOWN: protective intent ...". The tests below were strict
# xfails that asked for an answer inside the direct path's deadline; they state the decided answer.

#: The caller's own RPC timeout (the SDK's default): later than the direct path's deadline, and the
#: only bound these doors have.
CALLERS_RPC_TIMEOUT = 30.0
STALL = 60.0


async def _answered_with_its_own_result_when_the_placement_ends(loop, trader, request, placed):
    """``request`` was asked at 0 s, with every broker hand-off taking ``STALL``.

    Nothing answers it at the direct path's deadline, nor at its caller's own
    RPC timeout. When the hand-off returns it is answered with the placement's
    own result - success, the order - and ``placed`` is at the broker once."""
    action, quantity, contract = placed
    assert DEADLINE < CALLERS_RPC_TIMEOUT < STALL
    await asyncio.sleep(DEADLINE + 0.5)
    assert not request.done(), (
        f"answered {loop.time():g} s after it was asked: the direct path's {DEADLINE:g} s deadline "
        f'is not this door\'s (the owner\'s decision 75)')
    await asyncio.sleep(CALLERS_RPC_TIMEOUT - loop.time())
    assert not request.done(), "answered before its caller's own 30 s RPC timeout, the placement still stalled"
    assert trader.sent == [], 'nothing is at the broker while the hand-off has not returned'
    result = await request
    assert loop.time() == STALL, f'answered at {loop.time():g} s; the placement ended at {STALL:g} s'
    assert result.is_success(), result.error
    assert not result.error, f'a placement that succeeded was answered with: {result.error}'
    # The approve path answers with the list of the trades it placed, `protect` with the one trade.
    trades = result.obj if isinstance(result.obj, list) else [result.obj]
    assert [(trade.order.action, float(trade.order.totalQuantity), trade.contract.conId) for trade in trades] == [
        (action, float(quantity), contract.conId)], 'the reply is the placement\'s own: the one order it placed'
    assert trades[0] is trader.placed[-1], 'the order in the reply is the order at the broker'
    await placements_over()
    assert trader.sent == [(action, float(quantity), contract.conId, STALL)], 'the order, at the broker once'


@pytest.mark.parametrize('contract, action, quantity', [
    pytest.param(LONG, 'SELL', 100, id='close the long'),
    pytest.param(SHORT, 'BUY', 40, id='cover the short'),
])
def test_an_exit_on_the_approve_path_stalled_at_the_broker_is_answered_with_its_own_result_when_the_placement_ends(
        contract, action, quantity):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, STALL)
            request = named('close', TraderServiceApi(trader).place_expressive_order(
                contract, action, quantity, {'order_type': 'MARKET'}))
            await _answered_with_its_own_result_when_the_placement_ends(
                loop, trader, request, (action, quantity, contract))
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_protective_stop_stalled_at_the_broker_is_answered_with_its_own_result_when_the_placement_ends():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, STALL)
            request = named('protect', TraderServiceApi(trader).place_standalone_order(
                LONG, 'SELL', 100, 'STP', aux_price=8.0))
            await _answered_with_its_own_result_when_the_placement_ends(
                loop, trader, request, ('SELL', 100, LONG))
            stop = trader.placed[-1].order
            assert (stop.orderType, float(stop.auxPrice)) == ('STP', 8.0)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', [
    pytest.param(LONG, 'SELL', 100, id='close the long'),
    pytest.param(SHORT, 'BUY', 40, id='cover the short'),
])
def test_an_emergency_close_stalled_at_the_broker_is_answered_with_its_own_result_when_the_placement_ends(
        tmp_path, contract, action, quantity):
    """The third door the decision names. It does not go through the approve
    path's handler: it reads the position and asks the Trader itself, so a
    deadline put on this handler alone would pass the tests above."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            _broker_takes(trader, STALL)
            request = named('emergency close', TraderServiceApi(trader).emergency_close_position(
                contract.conId, float(quantity), 'orb_decision_75', 'emergency-with-no-server-deadline'))
            await _answered_with_its_own_result_when_the_placement_ends(
                loop, trader, request, (action, quantity, contract))
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
