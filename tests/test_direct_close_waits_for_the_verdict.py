"""`mmr close` / `mmr sell` beside the caller's own stop: IB's verdict is waited for, and a
rejection puts the stop back (unit D57).

The owner's decision 4 of 2026-12-13: "after an IB rejection on an operator command the
cancelled exits are put back no larger than the live position". On `protect` and the
operator's `approve` that is unit D36. The direct door answered at the broker's RECEIPT and
never saw a rejection, so a close that had cancelled the operator's stop and that IB then
rejected was answered "submitted", and the position was left with no stop (BUG-05, BUG-30).
The owner's answer of 2026-12-15 about this door: "Wait for IB's verdict. Only when the
command cancelled one of your exits, it waits for IB to accept or reject (usually 0.3 s, at
most 4 s) and the reply says which; on a rejection the stop is back. Cost: other orders,
exits included, queue behind it for that time."

The rules, each stated below:

  1. a direct order whose placement cancelled nothing is answered at the receipt: no wait;
  2. one that cancelled one of the caller's own exits waits, inside the same intent and
     the same hold of the order lock, for IB's verdict on it - at most 4 s;
  3. REJECTED: the cancelled exits are put back, no larger than the position read then
     (nothing for a position that is flat or on the other side), and the reply is the
     failure with the restore's sentences;
  4. any other verdict - taken, traded, nothing said when the wait ends - is the success
     it always was: nothing is put back and the cancelled exits are named;
  5. the handler's deadline is not lengthened: a placement still waiting for its verdict
     when it passes is answered UNKNOWN, runs on, and its outcome is said in the log.

And the differential of exits (section 6): ten exits in the states this unit touches, on
this tree and on the unit's base. They differ in the direct door's cells after a broker
rejection and nowhere else.

Real stack throughout: RPC entry, Trader, chokepoint, reduction coordination, intent
journal (tests/staged_broker.py); the clock tests run the same stack on a virtual clock
(tests/order_lock_harness.py).
"""
import asyncio
import datetime as dt
import logging
import os
import re

import pytest
import reactivex as rx
from ib_async import OrderStatus, Trade, TradeLogEntry

from order_lock_harness import (LONG, SHORT, UNHELD, book_trader, close_trader, named, placements_over,
                                run_on_virtual_clock, use_virtual_monotonic)
from staged_broker import TERMINAL, audit, names_order, other, staged_stack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import order_acceptance

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'          # the owner name `approve` stamps: the operator class
STRATEGY = 'orb_audit'         # a strategy is its own owner class

# The caller's working exits on 100 shares before the close.
BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 7.25})],
    'two-that-fit': [('STP', 60, {'aux_price': 7.25}), ('LMT', 40, {'limit_price': 14.5})],
    # each fits the position, the two together do not: placing the second cancels the first,
    # so the book the close finds is the second alone - what "do not fit" comes to at the broker
    'two-that-do-not-fit': [('STP', 100, {'aux_price': 7.25}), ('LMT', 100, {'limit_price': 14.5})],
}
# What the 100 shares have become by the time the restore reads the position (sold or
# bought elsewhere: the read is the only evidence).
POSITIONS = {'unchanged': 100, 'halved': 50, 'flat': 0, 'flipped': -30}
IS_THE_CLOSE = (lambda sent: sent.order_type == 'MKT')


def _close(stack, quantity=100, **more):
    return stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True, **more)


async def _place_book(stack, book, owner=OPERATOR):
    """Place the book; {broker order id: (type, quantity)} of what is WORKING once it is placed."""
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(
            audit(), 'SELL', quantity, order_type, order_ref=owner, **price)
        assert result.is_success(), result.error
    return {s.order_id: (s.order_type, s.quantity) for s in stack.broker.working(audit())}


def _working(stack):
    return sorted((s.order_type, s.action, s.quantity) for s in stack.broker.working(audit()))


def _rejected_with(broker, held=None, unreadable=0):
    """The broker rejects the close; by then the position is ``held`` (None: as it was), and
    the next ``unreadable`` position requests fail."""
    def verdict(trade):
        if held is not None:
            broker.hold(audit(), held)
        broker.reject()(trade)
        broker._dark_reads = unreadable
    broker.on_exchange(IS_THE_CLOSE, verdict)


def _re_placed_ids(error):
    found = re.search(r're-placed as \[([\d, ]+)\]', str(error))
    return [int(n) for n in found.group(1).split(', ')] if found else []


# ---------------------------------------------------------------------------
# 1 and 2. The wait: none when nothing was cancelled, at most 4 s when something was
# ---------------------------------------------------------------------------

CLOCK_BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}


def _never_answers(trader):
    """A broker that takes the order and never says another word about it."""
    async def place(contract, order):
        order.orderId = len(trader.placed) + 1
        trade = Trade(contract, order, OrderStatus(orderId=order.orderId, status='PendingSubmit'))
        trader.placed.append(trade)
        trader.order_tracker.on_trade(trade)
        return rx.of(trade)

    trader.client.subscribe_place_order.side_effect = place


def _direct(trader, contract, action, quantity, **more):
    return TraderServiceApi(trader).place_order_simple(contract, action, None, quantity, None,
                                                      market_order=True, **more)


@pytest.mark.parametrize('contract, action, quantity, sent', [
    pytest.param(LONG, 'SELL', 100, [('SELL', 100.0)], id='close'),
    pytest.param(LONG, 'SELL', 40, [('SELL', 40.0)], id='partial close'),
    pytest.param(SHORT, 'BUY', 40, [('BUY', 40.0)], id='cover'),
    pytest.param(LONG, 'SELL', 130, [('SELL', 100.0), ('SELL', 30.0)], id='sell through zero'),
    pytest.param(UNHELD, 'BUY', 20, [('BUY', 20.0)], id='open'),
])
@pytest.mark.parametrize('durable', [False, True], ids=['no journal', 'durable intent'])
def test_a_direct_order_that_cancelled_nothing_never_waits_for_a_verdict(tmp_path, monkeypatch, durable,
                                                                          contract, action, quantity, sent):
    """Rule 1. The broker never says a word about the order - the state in which a wait for
    its verdict would last the whole four seconds. Nothing of the caller's was cancelled for
    it, so it is answered at the receipt: no time passes at all, under the lock or anywhere."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        trader = book_trader(CLOCK_BOOK, journal_dir=tmp_path if durable else None)
        try:
            _never_answers(trader)
            result = await named('order', _direct(trader, contract, action, quantity))
            assert result.is_success(), result.error
            assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed] == sent
            assert trader.lock.held_for('order') == 0.0
            assert loop.time() == 0.0, 'a direct order that cancelled nothing waited for something'
            assert not getattr(result, 'warnings', None)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('quantity, sent', [
    pytest.param(100, [('SELL', 100.0)], id='close'),
    pytest.param(130, [('SELL', 100.0), ('SELL', 30.0)], id='sell through zero'),
])
def test_a_direct_order_that_cancelled_the_callers_stop_waits_four_seconds_and_no_longer(
        tmp_path, monkeypatch, quantity, sent):
    """Rule 2, at its maximum, and rule 4 at the end of it. The close cancelled the operator's
    stop and the broker never answers: the order lock is held for the acceptance wait - four
    seconds - and the close is then the success it always was, the stop named as replaced
    and nothing put back. An order through zero waits once, for its closing part."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        trader = book_trader(CLOCK_BOOK, journal_dir=tmp_path)
        try:
            stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
            assert stop.is_success(), stop.error
            _never_answers(trader)
            before = len(trader.placed)
            started = loop.time()
            result = await named('close', _direct(trader, LONG, 'SELL', quantity))
            assert trader.lock.held_for('close') == pytest.approx(4.0, abs=0.051)
            assert loop.time() - started == pytest.approx(4.0, abs=0.051)
            assert result.is_success(), result.error
            assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed[before:]] == sent, (
                'nothing is put back')
            assert names_order(result, stop.obj.order.orderId), 'the stop it replaced is named'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_rejection_that_comes_inside_the_wait_ends_it_there(tmp_path, monkeypatch):
    """Rule 2 and 3 on the clock: IB rejects the close 0.3 s after its receipt. The wait ends
    at the rejection, not at its four seconds, and the stop is back."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        trader = book_trader(CLOCK_BOOK, journal_dir=tmp_path)
        try:
            stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
            assert stop.is_success(), stop.error
            received = trader.client.subscribe_place_order.side_effect

            async def rejected_a_moment_later(contract, order):
                observable = await received(contract, order)
                if order.orderType == 'MKT':
                    trade = trader.placed[-1]
                    trade.orderStatus.status = 'PendingSubmit'

                    def reject():
                        trade.orderStatus.status = 'Inactive'
                        trade.log.append(TradeLogEntry(dt.datetime.now(dt.timezone.utc), 'Inactive',
                                                       'Order rejected - reason: not today', 201))
                        trader.order_tracker.on_trade(trade)
                    loop.call_later(0.3, reject)
                return observable

            trader.client.subscribe_place_order.side_effect = rejected_a_moment_later
            before = len(trader.sent)
            result = await named('close', _direct(trader, LONG, 'SELL', 100))
            assert trader.lock.held_for('close') == pytest.approx(0.3, abs=0.051)
            assert not result.is_success()
            assert 'IB REJECTED SELL 100 AUDIT' in result.error and 'not today' in result.error
            assert [(a, q) for a, q, _conid, _when in trader.sent[before:]] == [('SELL', 100.0), ('SELL', 100.0)]
            put_back = trader.placed[-1]
            assert put_back.order.orderType == 'STP' and float(put_back.order.auxPrice) == 8.0
            assert _re_placed_ids(result.error) == [put_back.order.orderId]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ---------------------------------------------------------------------------
# 3. Rejected: the exits go back, no larger than the position, inside the intent
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('verdict', ['accepted', 'rejected', 'silent'])
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('position', list(POSITIONS) + ['unreadable'])
async def test_what_works_after_a_direct_close_never_exceeds_the_position_as_read(tmp_path, position, book, verdict):
    """The table of the direct door: (the position at the restore) x (the caller's book) x
    (IB's verdict on the close). The operator's exits work on 100 shares and a direct close
    of all 100 cancels them.

      * nothing is put back unless the verdict is REJECTED: taken or unanswered, the close is
        a success that names every exit it cancelled, and nothing follows it to the broker;
      * rejected: what is working afterwards can never sell more than is held as read, and
        nothing is working on a position that is flat or on the other side;
      * an exit the reply calls re-placed IS working, and every cancelled exit is accounted
        for in the reply - re-placed, not restored, "no longer held", or (the position could
        not be read: this door puts nothing back then, as it never did) named as cancelled."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book)
        cancels_before, sent_before = len(broker.cancels), len(broker.sent)
        held = POSITIONS.get(position)

        def moved(trade=None):
            if held is not None:
                broker.hold(audit(), held)
            if position == 'unreadable':
                broker._dark_reads = len(before)

        if verdict == 'rejected':
            _rejected_with(broker, held=held, unreadable=len(before) if position == 'unreadable' else 0)
        elif verdict == 'silent':
            broker.on_exchange(IS_THE_CLOSE, lambda trade: moved())
        else:
            broker.on_exchange(IS_THE_CLOSE, lambda trade: (moved(), broker.acknowledge(trade)))

        result = await _close(stack)

        assert sorted(broker.cancels[cancels_before:cancels_before + len(before)]) == sorted(before)
        after = [(s.order_type, s.quantity) for s in broker.sent[sent_before:]]
        assert after[0] == ('MKT', 100.0), 'the close itself reaches the broker as it was asked for'
        if verdict != 'rejected':
            assert result.is_success(), result.error
            assert after == [('MKT', 100.0)], f'the close was {verdict} and {after[1:]} followed it'
            assert all(names_order(result, order_id) for order_id in before)
            assert _working(stack) == [('MKT', 'SELL', 100.0)]
            return
        assert not result.is_success() and 'IB REJECTED SELL 100 AUDIT' in result.error
        working = broker.working(audit())
        assert all(s.action == 'SELL' and s.order_type != 'MKT' for s in working)
        if position == 'unreadable':
            assert working == [] and after == [('MKT', 100.0)], 'nothing is put back on a position that cannot be read'
            assert 'were NOT re-placed' in result.error and 're-placed as' not in result.error
            assert all(names_order(result, order_id) for order_id in before)
        elif held <= 0:
            assert working == [], f'{_working(stack)} is working over a position of {held}'
            assert 'not re-placed: AUDIT is no longer held' in result.error
            assert all(names_order(result, order_id) for order_id in before)
            assert 'UNPROTECTED' not in result.error and 're-placed as' not in result.error
        else:
            assert broker.working_reduction(audit()) <= held, f'{_working(stack)} over {held} held'
            assert working, 'something is held and none of its exits went back'
            re_placed = _re_placed_ids(result.error)
            assert re_placed and sorted(re_placed) == sorted(s.order_id for s in working)
            assert 'no longer held' not in result.error
        if held is not None and held >= 100:
            # nothing changed: every exit is back on its own terms
            assert sorted((s.order_type, s.quantity) for s in working) == sorted(before.values())
            assert 'UNPROTECTED' not in result.error
        assert broker.working(other()) == [] and stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_stop_is_put_back_inside_the_intent_that_cancelled_it(tmp_path):
    """Rule 2 and 3: the put-back is made by the request that cancelled the stop, before it
    ends. The order that goes back carries that request's id in its reference, the request's
    journal row lists it beside the rejected close - so the row says an order of this intent
    is at the broker - and the reply is filed as that row is."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'one-exit')
        _rejected_with(broker)

        result = await _close(stack, client_intent_id='the-close')

        assert not result.is_success()
        close, put_back = broker.sent[-2:]
        assert (close.order_type, put_back.order_type, put_back.quantity) == ('MKT', 'STP', 100.0)
        assert put_back.aux_price == 7.25 and put_back.owner == OPERATOR
        assert close.intent == put_back.intent == 'the-close', (
            f'the stop went back under {put_back.intent!r}, not under the request that cancelled it')
        row = stack.journal('the-close')
        assert sorted(leg['orderId'] for leg in row['orders']) == sorted([close.order_id, put_back.order_id])
        assert row['status'] == 'UNKNOWN'
        assert result.error.startswith('UNKNOWN: intent the-close: IB REJECTED SELL 100 AUDIT '
                                       f'(order {close.order_id}): ')
        assert f'Previous protective order(s) re-placed as [{put_back.order_id}].' in result.error
        assert result.not_submitted is not True and result.client_intent_id == 'the-close'
        assert list(before) == [broker.cancels[0]] and broker.status(put_back.order_id) not in TERMINAL
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, back', [(100, 100.0), (99.5, 99.5), (40, 40.0), (0.5, 0.5), (250, 100.0)])
async def test_one_stop_goes_back_for_the_position_or_for_itself_whichever_is_less(tmp_path, held, back):
    """Rule 3, the size: "no larger than the live position" - and never larger than it was."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        await _place_book(stack, 'one-exit')
        _rejected_with(broker, held=held)
        result = await _close(stack)
        assert not result.is_success()
        assert _working(stack) == [('STP', 'SELL', back)]
        assert broker.sent[-1].aux_price == 7.25
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_rejected_close_that_cancelled_nothing_is_answered_at_its_receipt_as_before(tmp_path):
    """Rule 1 again, at the broker: no exit was working, so there is no verdict to wait for.
    IB rejects the close and the reply is the receipt's, as it was - nothing is sent after it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        _rejected_with(broker)
        result = await _close(stack)
        assert result.is_success(), result.error
        assert [(s.order_type, s.quantity) for s in broker.sent] == [('MKT', 100.0)]
        assert not getattr(result, 'warnings', None)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 4. Any other verdict is the success it was
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['taken', 'filled', 'part-filled-then-cancelled', 'silent', 'held-by-a-notice'])
@pytest.mark.parametrize('book', ['one-exit', 'two-that-fit'])
async def test_a_close_the_broker_did_not_reject_is_placed_and_nothing_is_put_back(tmp_path, book, how):
    """Rule 4. Taken, traded, traded and then ended, not answered inside the wait, or held
    under a notice about a live order: none of them is a rejection. The close is answered
    as it always was - a success whose warnings name every exit it cancelled - and no order
    follows it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book)
        sent_before = len(broker.sent)
        if how == 'filled':
            broker.on_exchange(IS_THE_CLOSE, broker.filled)
        elif how == 'part-filled-then-cancelled':
            broker.on_exchange(IS_THE_CLOSE, broker.part_fill_then_cancel(30))
        elif how == 'silent':
            broker.on_exchange(IS_THE_CLOSE, broker.silent)
        elif how == 'held-by-a-notice':
            def held(trade):
                trade.orderStatus.status = 'ValidationError'
                trade.log.append(TradeLogEntry(dt.datetime.now(dt.timezone.utc), 'ValidationError',
                                               'Order Message: SELL 100 AUDIT Warning: your order will not be '
                                               'placed at the exchange until 2026-12-16 09:30:00 US/Eastern', 399))
            broker.on_exchange(IS_THE_CLOSE, held)

        result = await _close(stack)

        assert result.is_success(), result.error
        assert [(s.order_type, s.quantity) for s in broker.sent[sent_before:]] == [('MKT', 100.0)]
        assert all(broker.status(order_id) in TERMINAL for order_id in before)
        assert all(names_order(result, order_id) for order_id in before)
        assert len(result.warnings) == len(before) and 'IB REJECTED' not in ' '.join(result.warnings)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('code, text', [
    (399, 'Order Message: SELL 100 AUDIT Warning: your order size is below the minimum and will be '
          'routed as an odd lot order'),
    (110, 'The price does not conform to the minimum price variation for this contract.'),
])
async def test_a_close_that_is_not_over_at_the_broker_is_never_cancelled_for_a_put_back(tmp_path, code, text):
    """A close whose only word from the broker is a warning that is no notice about a live
    order reads as REJECTED to the acceptance rule when it has never worked - and it is not
    over: the broker has not ended it and may still take it. A stop put back beside it would
    not fit, and the put-back's own coordination would cancel the close to make room: the
    exit itself, cancelled on a reading of a warning. So on this door only a close that is
    OVER at the broker puts anything back. This one is answered as it always was - placed,
    the stop named as replaced - and nothing is cancelled but the stop."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'one-exit')

        def warned(trade):
            trade.orderStatus.status = 'ValidationError'
            trade.log.append(TradeLogEntry(dt.datetime.now(dt.timezone.utc), 'ValidationError', text, code))
            stack.trader.order_tracker.on_trade(trade)
        broker.on_exchange(IS_THE_CLOSE, warned)

        result = await _close(stack)

        close = broker.sent[-1]
        assert (close.order_type, close.quantity) == ('MKT', 100.0), 'nothing followed the close to the broker'
        assert broker.status(close.order_id) == 'ValidationError', 'the close is still at the broker'
        assert broker.cancels == list(before), 'only the stop was cancelled'
        assert result.is_success(), result.error
        assert all(names_order(result, order_id) for order_id in before)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# An order through zero: its closing part only
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_closing_part_of_an_order_through_zero_puts_its_stop_back_when_it_is_rejected(tmp_path):
    """SELL 130 on 100 held beside the operator's stop: the closing part (100) cancels the
    stop and IB rejects it. The stop goes back; the opening part is not sent - as it is not
    sent after a closing part whose placement failed - and the reply says so."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'one-exit')
        broker.on_exchange(lambda sent: sent.order_type == 'MKT' and sent.quantity == 100.0, broker.reject())

        result = await _close(stack, quantity=130)

        assert not result.is_success()
        assert [(s.order_type, s.quantity) for s in broker.sent[len(before):]] == [('MKT', 100.0), ('STP', 100.0)]
        assert _working(stack) == [('STP', 'SELL', 100.0)]
        assert 'the closing part of an order through zero' in result.error
        assert 'Its opening part (30) was not sent.' in result.error
        assert _re_placed_ids(result.error) == [broker.sent[-1].order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_rejected_opening_part_never_puts_back_what_the_closing_part_replaced(tmp_path):
    """The same order; IB takes the closing part and rejects the OPENING part. The record of
    cancelled exits is the closing part's, and that part is at the broker: a stop put back
    beside it would take the two past the position. Nothing is put back, and the reply is the
    one it always was - the order placed, the stop named as replaced."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'one-exit')
        broker.on_exchange(lambda sent: sent.order_type == 'MKT' and sent.quantity == 30.0, broker.reject())

        result = await _close(stack, quantity=130)

        assert result.is_success(), result.error
        assert [(s.order_type, s.quantity) for s in broker.sent[len(before):]] == [('MKT', 100.0), ('MKT', 30.0)]
        assert _working(stack) == [('MKT', 'SELL', 100.0)]
        assert all(names_order(result, order_id) for order_id in before)
        assert result.execution_outcome['opening']['status'] == 'SUBMITTED'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 5. The handler's deadline is not lengthened
# ---------------------------------------------------------------------------

DEADLINE = TraderServiceApi._placement_deadline_s()


def test_a_verdict_wait_that_outlives_the_deadline_is_answered_unknown_and_its_outcome_is_logged(
        tmp_path, monkeypatch, caplog):
    """Rule 5. The close queues behind another order for all but two seconds of its deadline,
    cancels the operator's stop and waits for a verdict that IB gives three seconds later: a
    rejection, one second AFTER the deadline. The caller is answered UNKNOWN at the deadline -
    not a second later - the placement runs on, the stop is put back, and the one line that
    says what became of the order names the rejection and the order that went back."""
    async def another_order_holds_the_lock(trader, seconds):
        async with trader.serialized_orders():
            await asyncio.sleep(seconds)

    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        trader = book_trader(CLOCK_BOOK, journal_dir=tmp_path)
        try:
            stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
            assert stop.is_success(), stop.error
            received = trader.client.subscribe_place_order.side_effect

            async def rejected_three_seconds_later(contract, order):
                observable = await received(contract, order)
                if order.orderType == 'MKT':
                    trade = trader.placed[-1]
                    trade.orderStatus.status = 'PendingSubmit'

                    def reject():
                        trade.orderStatus.status = 'Inactive'
                        trade.log.append(TradeLogEntry(dt.datetime.now(dt.timezone.utc), 'Inactive',
                                                       'Order rejected - reason: not today', 201))
                        trader.order_tracker.on_trade(trade)
                    loop.call_later(3.0, reject)
                return observable

            trader.client.subscribe_place_order.side_effect = rejected_three_seconds_later
            ahead = named('ahead', another_order_holds_the_lock(trader, DEADLINE - 2.0))
            await asyncio.sleep(0)
            started = loop.time()
            with caplog.at_level(logging.WARNING):
                reply = await named('close', _direct(trader, LONG, 'SELL', 100, client_intent_id='the-close'))
                assert loop.time() - started == pytest.approx(DEADLINE), 'the deadline was lengthened'
                assert not reply.is_success() and str(reply.error).startswith('UNKNOWN:')
                assert 'MAY have been placed' in reply.error and reply.not_submitted is False
                assert trader.placed[-1].order.orderType == 'MKT', 'the stop is not back yet: the verdict has not come'
                await placements_over()
                await ahead
            assert loop.time() - started == pytest.approx(DEADLINE + 1.0, abs=0.051)
            put_back = trader.placed[-1]
            assert put_back.order.orderType == 'STP' and float(put_back.order.totalQuantity) == 100.0
            ended = [record.getMessage() for record in caplog.records
                     if 'answered UNKNOWN at its deadline' in record.getMessage()]
            assert len(ended) == 1, ended
            assert 'it was NOT placed as asked' in ended[0] and 'IB REJECTED SELL 100 AUDIT' in ended[0]
            assert f're-placed as [{put_back.order.orderId}]' in ended[0]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ---------------------------------------------------------------------------
# 6. The differential of exits: ten exits, in the states this unit touches
# ---------------------------------------------------------------------------
#
# WHAT IS COMPARED, for every cell: every order that reached the broker after the stop was
# placed (type, side, quantity, owner), whether the stop was cancelled, what is working when
# the call returns, and how the reply reads.
#
# THE RESULT. ``SEEN`` is what this tree does. The same cells were recorded on the unit's
# base (this file in a scratch worktree of the base, MMR_D57_DIFFERENTIAL=record) and the two
# agree in every cell but those of ``AT_BASE`` - all of them the direct door after a broker
# rejection of an order that had cancelled the caller's stop, each one of the brief's two
# stated differences:
#
#     V3  the cancelled stop is put back, no larger than the position, and the reply is the
#         failure that says so, where the base answered "submitted" at the receipt and the
#         position was left with no stop; with nothing held, or a position that cannot be
#         read, nothing is sent on either tree and the reply names the stop
#                         - "after an IB rejection on an operator command the cancelled
#                           exits are put back no larger than the live position"; "on a
#                           rejection the stop is back" and "the reply says which"
#     V3z the same for the closing part of an order through zero - and its opening part,
#         which the base sent after the rejected closing part, is not sent: the order has
#         failed at its closing part (no sentence of the answer names the opening part; it
#         is not an exit, and it is reported by the unit)
#
# V2 (timing: the order lock held for the verdict, at most 4 s) is not visible in what reaches
# the broker; it is section 1 above. In NO cell does the exit itself differ: the order that
# was asked for reaches the broker in the same form, at the same size, on both trees, and no
# exit that is working on the base is cancelled here. Every door but the direct one - the
# operator's approve, `protect`, the executor's approve, the emergency close - and every
# direct order that cancelled nothing or that IB did not reject are the same to the letter.


def _approve(quantity, owner=OPERATOR):
    return lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', quantity, MARKET, algo_name=owner, client_intent_id='the-exit')


# exit -> (the owner of the working stop - None: no stop is working -, the request)
EXITS = {
    'plain-close': (OPERATOR, lambda stack: _close(stack)),
    'partial-close': (OPERATOR, lambda stack: _close(stack, quantity=40)),
    'reduce-only-close': (OPERATOR, lambda stack: _close(stack, reduce_only=True)),
    'close-with-no-stop': (None, lambda stack: _close(stack)),
    'close-beside-a-strategys-stop': (STRATEGY, lambda stack: _close(stack)),
    'through-zero': (OPERATOR, lambda stack: _close(stack, quantity=130)),
    'approve-close': (OPERATOR, _approve(100)),
    'protect': (OPERATOR, lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=3.5, order_ref=OPERATOR)),
    'strategy-close': (STRATEGY, _approve(100, STRATEGY)),
    'emergency-close': (STRATEGY, lambda stack: stack.api.emergency_close_position(
        audit().conId, 100.0, STRATEGY, 'the-exit')),
}
OUTCOMES = ('accepted', 'filled', 'rejected', 'rejected-halved', 'rejected-flat', 'rejected-unreadable', 'silent')


def _script(broker, outcome):
    # the exit's own first order; for the order through zero, its closing part
    is_the_exit = (lambda sent: sent.order_type in ('MKT', 'TRAIL'))
    if outcome == 'accepted':
        return
    if outcome == 'filled':
        broker.on_exchange(is_the_exit, broker.filled)
        return
    if outcome == 'silent':
        broker.on_exchange(is_the_exit, broker.silent)
        return
    held = {'rejected': None, 'rejected-halved': 50, 'rejected-flat': 0, 'rejected-unreadable': None}[outcome]

    def verdict(trade):
        if held is not None:
            broker.hold(audit(), held)
        broker.reject()(trade)
        if outcome == 'rejected-unreadable':
            broker._dark_reads = 1
    broker.on_exchange(is_the_exit, verdict)


def _reads(result):
    """How the reply reads: the words a reader files it by and the sentences about exits."""
    text = ' '.join([str(result.error or '')] + [str(line) for line in (getattr(result, 'warnings', None) or [])])
    return tuple(word for word, phrase in (
        ('ok', None), ('unknown', 'UNKNOWN:'), ('deferred', 'DEFERRED:'), ('partial', 'PARTIAL:'),
        ('rejected-by-ib', 'rejected by IB'), ('ib-rejected', 'IB REJECTED'),
        ('named-not-re-placed', 'were NOT re-placed'), ('re-placed', 're-placed as ['),
        ('not-restored', 'COULD NOT BE RESTORED'), ('no-longer-held', 'is no longer held'),
        ('opening-not-sent', 'Its opening part'), ('replaced', 'cancelled working'),
    ) if (result.is_success() if phrase is None else phrase in text))


async def observe(tmp_path, name, outcome):
    owner, request = EXITS[name]
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        stop_id = None
        if owner is not None:
            placed = await stack.api.place_standalone_order(
                audit(), 'SELL', 100, 'STP', aux_price=7.25, order_ref=owner)
            assert placed.is_success(), placed.error
            stop_id = placed.obj.order.orderId
        first = len(broker.sent)
        _script(broker, outcome)

        result = await request(stack)

        assert broker.working(other()) == []
        return (
            tuple((s.order_type, s.action, s.quantity, s.owner) for s in broker.sent[first:]),
            'no-stop' if stop_id is None else
            'stop-cancelled' if broker.status(stop_id) in TERMINAL else 'stop-working',
            tuple(sorted((s.order_type, s.action, s.quantity) for s in broker.working(audit()))),
            _reads(result),
        )
    finally:
        stack.close()


def _cells():
    return [(name, outcome) for name in EXITS for outcome in OUTCOMES]


# What this tree does: (orders sent after the stop, the stop, what is working, the reply).
SEEN = {
    ('plain-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('plain-close', 'filled'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('plain-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('plain-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('plain-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('plain-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'named-not-re-placed')),
    ('plain-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('partial-close', 'accepted'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('partial-close', 'filled'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('partial-close', 'rejected'): (
        (('MKT', 'SELL', 40.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('partial-close', 'rejected-halved'): (
        (('MKT', 'SELL', 40.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('partial-close', 'rejected-flat'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('partial-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'named-not-re-placed')),
    ('partial-close', 'silent'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('reduce-only-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('reduce-only-close', 'filled'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('reduce-only-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('reduce-only-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('reduce-only-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('reduce-only-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'named-not-re-placed')),
    ('reduce-only-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('close-with-no-stop', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',)),
    ('close-with-no-stop', 'filled'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (),
        ('ok',)),
    ('close-with-no-stop', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (),
        ('ok',)),
    ('close-with-no-stop', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (),
        ('ok',)),
    ('close-with-no-stop', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (),
        ('ok',)),
    ('close-with-no-stop', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (),
        ('ok',)),
    ('close-with-no-stop', 'silent'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',)),
    ('close-beside-a-strategys-stop', 'accepted'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'filled'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'rejected'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'rejected-halved'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'rejected-flat'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'rejected-unreadable'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('close-beside-a-strategys-stop', 'silent'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('deferred',)),
    ('through-zero', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced')),
    ('through-zero', 'filled'): (
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0),),
        ('ok', 'replaced')),
    ('through-zero', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed', 'opening-not-sent')),
    ('through-zero', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed', 'opening-not-sent')),
    ('through-zero', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held', 'opening-not-sent')),
    ('through-zero', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'named-not-re-placed', 'opening-not-sent')),
    ('through-zero', 'silent'): (
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced')),
    ('approve-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('approve-close', 'filled'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('approve-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'no-longer-held')),
    ('approve-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('approve-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('protect', 'accepted'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('TRAIL', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('protect', 'filled'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('protect', 'rejected'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('protect', 'rejected-halved'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('protect', 'rejected-flat'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('protect', 'rejected-unreadable'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('protect', 'silent'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('TRAIL', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('strategy-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('strategy-close', 'filled'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('strategy-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('emergency-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('emergency-close', 'filled'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('ok', 'replaced')),
    ('emergency-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'rejected-unreadable'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
}

# The cells in which the unit's base tree differs, as recorded there: the base's observation
# and which of the stated differences it is.
AT_BASE = {
    ('plain-close', 'rejected'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('plain-close', 'rejected-halved'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('plain-close', 'rejected-flat'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('plain-close', 'rejected-unreadable'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('partial-close', 'rejected'): ((
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('partial-close', 'rejected-halved'): ((
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('partial-close', 'rejected-flat'): ((
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('partial-close', 'rejected-unreadable'): ((
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('reduce-only-close', 'rejected'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('reduce-only-close', 'rejected-halved'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('reduce-only-close', 'rejected-flat'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('reduce-only-close', 'rejected-unreadable'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced')), 'V3'),
    ('through-zero', 'rejected'): ((
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0),),
        ('ok', 'replaced')), 'V3z'),
    ('through-zero', 'rejected-halved'): ((
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0),),
        ('ok', 'replaced')), 'V3z'),
    ('through-zero', 'rejected-flat'): ((
        (('MKT', 'SELL', 100.0, 'global'), ('MKT', 'SELL', 30.0, 'global')),
        'stop-cancelled', (('MKT', 'SELL', 30.0),),
        ('ok', 'replaced')), 'V3z'),
    ('through-zero', 'rejected-unreadable'): ((
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('ok', 'partial', 'replaced')), 'V3z'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name, outcome', _cells(), ids=['-'.join(cell) for cell in _cells()])
async def test_what_reaches_the_broker_for_an_exit_in_the_states_the_unit_touches(tmp_path, name, outcome):
    seen = await observe(tmp_path, name, outcome)
    if os.environ.get('MMR_D57_DIFFERENTIAL') == 'record':
        print(f'\nRECORD ({name!r}, {outcome!r}): {seen!r},')
        return
    cell = (name, outcome)
    on_base = os.environ.get('MMR_D57_DIFFERENTIAL') == 'base'
    expected = AT_BASE[cell][0] if on_base and cell in AT_BASE else SEEN[cell]
    assert seen == expected


def test_the_two_trees_differ_only_on_the_direct_door_after_a_rejection_that_followed_a_cancel():
    """The differences, stated: sixteen cells - the four direct exits that cancelled the
    operator's stop (a plain close, a partial close, the reduce-only `close`, the closing
    part of an order through zero) under each of the four rejections. In each the EXIT that
    was asked for is the same order on both trees (the first order sent) and the stop was
    cancelled for it on both; the base answered "submitted" and left no stop on the
    position. What differs is only what follows the rejection, and how the reply reads."""
    direct_beside_the_stop = ('plain-close', 'partial-close', 'reduce-only-close', 'through-zero')
    rejections = ('rejected', 'rejected-halved', 'rejected-flat', 'rejected-unreadable')
    assert set(AT_BASE) == {(name, outcome) for name in direct_beside_the_stop for outcome in rejections}
    for cell, (base, difference) in AT_BASE.items():
        here = SEEN[cell]
        assert here != base
        assert here[0][:1] == base[0][:1] and here[1] == base[1] == 'stop-cancelled'    # the exit itself; the cancel
        assert 'ok' in base[3] and 'ok' not in here[3] and 'ib-rejected' in here[3]     # "the reply says which"
        # on the base no stop went back after the rejection
        assert all(kind == 'MKT' for kind, _side, _quantity, _owner in base[0])
        held = {'rejected': 100.0, 'rejected-halved': 50.0, 'rejected-flat': 0.0,
                'rejected-unreadable': None}[cell[1]]
        put_back = (('STP', 'SELL', held, OPERATOR),) if held else ()
        assert here[0][1:] == put_back
        assert here[2] == tuple((kind, side, quantity) for kind, side, quantity, _owner in put_back)
        assert ('re-placed' in here[3]) is bool(held)
        assert ('no-longer-held' in here[3]) is (held == 0.0)
        assert ('named-not-re-placed' in here[3]) is (held is None)     # unreadable: nothing put back, as before
        if cell[0] == 'through-zero':
            # the opening part, which the base sent after its rejected closing part (or refused,
            # on a position it could not read), is not sent here: the order failed at its closing part
            assert difference == 'V3z' and 'opening-not-sent' in here[3]
            assert all(quantity != 30.0 for _kind, _side, quantity, _owner in here[0])
        else:
            assert difference == 'V3' and base[0][1:] == () and base[2] == ()
    # everything else is the same on both trees: every door but the direct one, a direct close
    # with no stop of the caller's to cancel (none working, or a strategy's), and every exit the
    # broker took, filled or has not answered
    assert all(cell not in AT_BASE for cell in _cells()
               if cell[0] not in direct_beside_the_stop or cell[1] in ('accepted', 'filled', 'silent'))
