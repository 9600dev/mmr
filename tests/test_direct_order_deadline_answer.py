"""A direct order is answered UNKNOWN at its deadline while the placement runs on (D42, BUG-67).

The owner's decision 16a of 2026-12-13: "... a direct order answers UNKNOWN at
its deadline". ``TraderServiceApi.place_order_simple`` awaited the Trader's
whole placement - the wait for the account order lock and everything under it
- before its bounded wait began, so the bound could never expire. The handler
now starts the placement as a task, waits for it until the placement deadline
counted from the handler's own entry, and then answers ``UNKNOWN:`` - and the
placement is never cancelled: it runs on under the lock rules it has always
run under, and one log line says what became of it.

``tests/test_placement_deadline_real_trader.py`` holds the pins that flipped
(an answer no later than the deadline, whatever stalls) and the exit that
queued for a minute and is still placed. This file holds the rest of the
rule, one test per clause, through the real Trader on a virtual clock
(``tests/order_lock_harness.py``):

  1. the deadline is counted from the handler's ENTRY, not from the start of
     the placement;
  2. (a placement that ends in time is answered with its own reply: the pin
     file's ``test_a_placement_that_ends_inside_the_deadline_...``);
  3. the answer at the deadline is UNKNOWN, names the intent, says the order
     may still be placed and must not be sent again, and names commands that
     exist; the order is at the broker EXACTLY ONCE when the stall ends; the
     placement is held by the handler until it ends, not by whatever it
     happens to be waiting on; and it still asks for the order lock in the
     step its request is handled in (no order that came later gets ahead);
  4. one log line when the abandoned placement ends: WARNING when it was
     placed, ERROR when it was not, with the exits it cancelled;
  5. the intent the answer names is the caller's, or - with a durable journal
     - the one the Trader would have generated; a Trader without a journal is
     handed none.

``tests/test_direct_order_deadline_exits.py`` is the differential of exits.
"""
import asyncio
import gc
import logging
import re
import weakref

import pytest
import reactivex as rx

from order_lock_harness import (LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, full_quote, named,
                                placements_over, run_on_virtual_clock, use_virtual_monotonic)
from trader.messaging import clientserver
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading import executioner as executioner_module

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
DEADLINE = TraderServiceApi._placement_deadline_s()
ENDED = 'answered UNKNOWN at its deadline'


def _direct(trader, contract=LONG, action='SELL', quantity=100, *, amount=None, intent=''):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, amount, quantity, None, market_order=True, client_intent_id=intent)


def _broker_takes(trader, seconds, then_fails=False):
    """Every hand-off to the broker returns after ``seconds`` - or raises then."""
    place = trader.client.subscribe_place_order.side_effect

    async def slow(contract, order):
        await asyncio.sleep(seconds)
        if then_fails:
            raise ConnectionError('the socket to the gateway closed during the hand-off')
        return await place(contract, order)

    trader.client.subscribe_place_order.side_effect = slow


async def _another_order_holds_the_lock(trader, seconds):
    async with trader.serialized_orders():
        await asyncio.sleep(seconds)


async def _a_working_stop(trader):
    stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success(), stop.error


def _is_the_deadlines_answer(reply):
    assert not reply.is_success()
    error = str(reply.error)
    assert error.startswith('UNKNOWN:'), error
    assert 'MAY have been placed' in error and 'Do not resend' in error
    assert '`mmr orders`' in error and '`mmr reservations`' in error
    # nothing states that the order was not sent: it may be on its way
    assert reply.not_submitted is False


# --------------------------------------------------------------------------- 1. counted from the handler's entry

def test_the_deadline_is_counted_from_the_handlers_entry_not_from_the_start_of_the_placement():
    """With proposals required, an order sized from an amount waits for a quote IN THE HANDLER
    before there is a placement to wait for - here the 17 s a quote can take. Counted from the
    start of the placement the answer would come at 17 + 23 = 40 s, after the caller's own 30 s
    RPC timeout. The order - a reduction - is still at the broker when the stall ends."""
    async def main(loop):
        quotes = Quotes()
        for contract in BOOK:
            quotes.full(contract)
        quotes.answers(LONG, Quotes.LATE_FIRST_TICK_S, full_quote(LONG))
        trader = book_trader(BOOK, quotes=quotes)
        trader.require_proposal_approval = True
        try:
            _broker_takes(trader, 60.0)
            reply = await named('order', _direct(trader, LONG, 'SELL', None, amount=500.0))
            assert loop.time() == pytest.approx(DEADLINE), f'answered {loop.time():g} s after it was asked for'
            assert DEADLINE < 30.0
            _is_the_deadlines_answer(reply)
            assert trader.sent == []
            await placements_over()
            assert trader.sent == [('SELL', 50.0, LONG.conId, Quotes.LATE_FIRST_TICK_S + 60.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_handler_whose_own_wait_used_up_the_deadline_still_starts_the_placement():
    """The quote wait in the handler alone is longer than the deadline: the answer is UNKNOWN
    the moment the placement has been started, and the reduction is placed."""
    async def main(loop):
        quotes = Quotes()
        for contract in BOOK:
            quotes.full(contract)
        quotes.answers(LONG, DEADLINE + 4.0, full_quote(LONG))
        trader = book_trader(BOOK, quotes=quotes)
        trader.require_proposal_approval = True
        try:
            _broker_takes(trader, 10.0)
            reply = await named('order', _direct(trader, LONG, 'SELL', None, amount=500.0))
            assert loop.time() == pytest.approx(DEADLINE + 4.0)
            _is_the_deadlines_answer(reply)
            await placements_over()
            assert trader.sent == [('SELL', 50.0, LONG.conId, DEADLINE + 14.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 3. UNKNOWN, and at the broker exactly once

def _queued_for_the_lock(trader, loop, monkeypatch, tmp_path):
    return named('ahead', _another_order_holds_the_lock(trader, 60.0)), 60.0


def _stalled_at_the_broker(trader, loop, monkeypatch, tmp_path):
    _broker_takes(trader, 60.0)
    return None, 60.0


def _sidecar_held(trader, loop, monkeypatch, tmp_path):
    journal = trader.server_order_journal()
    claim = journal.claim

    def held(*args, **kwargs):
        loop.takes(30.0)
        return claim(*args, **kwargs)

    journal.claim = held
    return None, 30.0


STALLS = [
    pytest.param(_queued_for_the_lock, True, id='queued for the order lock 60 s'),
    pytest.param(_queued_for_the_lock, False, id='queued for the order lock 60 s, no journal'),
    pytest.param(_stalled_at_the_broker, True, id='the broker hand-off takes 60 s'),
    pytest.param(_stalled_at_the_broker, False, id='the broker hand-off takes 60 s, no journal'),
    pytest.param(_sidecar_held, True, id='the sidecar is held 30 s'),
]


@pytest.mark.parametrize('stall, journal', STALLS)
def test_whatever_stalls_the_answer_is_unknown_at_the_deadline_and_the_exit_is_at_the_broker_once(
        monkeypatch, tmp_path, stall, journal):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path if journal else None)
        try:
            ahead, sent_at = stall(trader, loop, monkeypatch, tmp_path)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            assert loop.time() == pytest.approx(DEADLINE)
            _is_the_deadlines_answer(reply)
            assert trader.sent == [], 'the order is at the broker before the stall ended'
            await placements_over()
            if ahead is not None:
                await ahead
            # never zero times (the placement was cancelled at the deadline), never twice
            assert trader.sent == [('SELL', 100.0, LONG.conId, sent_at)]
            if journal:
                intent = reply.client_intent_id
                assert intent and f'(intent {intent})' in str(reply.error)
                # ... and it is the intent under which the journal - what `mmr reservations`
                # reads - holds the order
                row = trader.server_order_journal().get(intent)
                assert row['status'] == 'SUBMITTED' and len(row['orders']) == 1, row
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_receipt_that_never_comes_in_time_is_still_one_order_at_the_broker(monkeypatch, tmp_path):
    """Three of the operator's own stops whose cancels are each confirmed after 7.9 s and a broker
    receipt 7.9 s after the hand-off: every wait ends inside its own bound and together they are
    31.6 s. The answer at the deadline (27 s) is UNKNOWN; the close went to the broker at 23.7 s,
    once.

    Integration, batch 15: the unit (D42) staged this with two stops - 23.7 s in all - against the
    23 s deadline of its base. Fix unit D37, on the trunk since, made the deadline 27 s (it adds
    the 4 s an exit's re-read of every client's open orders may take; owner decision 12), so two
    stops and a receipt end inside it and are answered with the placement's own reply. A third
    stop of the operator's own puts the sum of the waits beyond the deadline again; the close is
    therefore handed over one cancel later, at 23.7 s where it was 15.8 s. Every assertion is the
    one the unit wrote."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, executioner_module)
        trader = book_trader(BOOK)
        try:
            for shares in (50, 25, 25):
                stop = await trader.place_standalone_order(LONG, 'SELL', shares, 'STP', aux_price=8.0)
                assert stop.is_success(), stop.error

            def slow_cancel(order):
                def confirm():
                    for trade in trader.placed:
                        if trade.order.orderId == order.orderId:
                            trade.orderStatus.status = 'Cancelled'
                            trader.order_tracker.on_trade(trade)
                loop.call_later(7.9, confirm)

            trader.client.ib.cancelOrder.side_effect = slow_cancel
            place = trader.client.subscribe_place_order.side_effect

            async def late_receipt(contract, order):
                await place(contract, order)
                trade = trader.placed[-1]

                def subscribe(observer, scheduler=None):
                    timer = loop.call_later(7.9, lambda: (observer.on_next(trade), observer.on_completed()))
                    return rx.disposable.Disposable(timer.cancel)

                return rx.create(subscribe)

            trader.client.subscribe_place_order.side_effect = late_receipt
            started = loop.time()
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            assert loop.time() - started == pytest.approx(DEADLINE)
            _is_the_deadlines_answer(reply)
            await placements_over()
            closes = [order for order in trader.sent if order[:2] == ('SELL', 100.0)]
            assert len(closes) == 1 and closes[0][3] - started == pytest.approx(23.7, abs=0.11)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_the_answer_at_the_deadline_is_filed_unknown_by_the_sdk(tmp_path):
    """What the SDK makes of the reply (``MMR._direct_order_outcome``, the last step of
    ``_place_order``): a failure whose text begins UNKNOWN and that does not say nothing was
    sent - what `mmr buy` / `sell` / `close` print, and what a caller must not re-send on."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            _broker_takes(trader, 60.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100, intent='direct:abc'))
            filed = MMR._direct_order_outcome(reply, 'direct:abc')
            assert not filed.is_success() and str(filed.error).startswith('UNKNOWN:')
            assert filed.not_submitted is False
            assert filed.client_intent_id == 'direct:abc' and '(intent direct:abc)' in str(filed.error)
            await placements_over()
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_the_placement_answered_unknown_is_held_by_the_handler_until_it_ends():
    """asyncio keeps only weak references to its tasks. Here the placement waits on something
    nobody else holds - a quote read whose future only the read itself knows - and its caller
    has been answered. A garbage collection must not end it: the exit is placed when the quote
    comes."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            waiting = []

            async def a_quote_only_the_read_knows(contract, *args, **kwargs):
                gate = loop.create_future()
                waiting.append(weakref.ref(gate))
                await gate
                return full_quote(contract)

            trader.client.get_snapshot = a_quote_only_the_read_knows
            api = TraderServiceApi(trader)
            held_before = set(clientserver._HELD_UNTIL_DONE)
            # an amount: the one direct reduction that reads a quote, before the lock
            reply = await api.place_order_simple(LONG, 'SELL', 500.0, None, None, market_order=True)
            _is_the_deadlines_answer(reply)
            assert len(waiting) == 1
            assert len(clientserver._HELD_UNTIL_DONE - held_before) == 1
            del reply
            gc.collect()
            gate = waiting[0]()
            assert gate is not None, 'the placement was garbage-collected while it waited: the exit is never sent'
            gate.set_result(None)
            del gate
            for _ in range(200):
                if trader.sent:
                    break
                await asyncio.sleep(0.01)
            assert [order[:3] for order in trader.sent] == [('SELL', 50.0, LONG.conId)]
            assert clientserver._HELD_UNTIL_DONE - held_before == set(), 'a placement that has ended is let go of'
            # ... and it was never held on the handler object, which holds its service object and nothing else
            assert vars(api) == {'trader': trader}
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_direct_exit_asks_for_the_order_lock_in_the_step_its_request_is_handled_in():
    """A direct close is being handled; in the very next step of the event loop an opening comes
    in on the approve path. The close is ahead of it at the account order lock, as it was when
    the handler awaited the placement itself: the placement is started eagerly, up to its first
    real wait. Scheduled the ordinary way it would begin one turn of the loop later, the opening
    would take the lock first - and the exit that was asked for before it would wait out the
    opening's minute at the broker."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, 60.0)
            closing = named('exit', _direct(trader, LONG, 'SELL', 100))
            await asyncio.sleep(0)             # the close's request has been handled: one step
            opened = await trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})
            assert opened.is_success(), opened.error
            _is_the_deadlines_answer(await closing)
            await placements_over()
            assert trader.sent == [('SELL', 100.0, LONG.conId, 60.0), ('BUY', 40.0, UNHELD.conId, 120.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 4. the line when it ends

def _ended_lines(caplog):
    return [record for record in caplog.records if ENDED in record.getMessage()]


def test_a_placement_that_ends_in_time_says_no_such_line(caplog):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _broker_takes(trader, DEADLINE - 3.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            assert reply.is_success(), reply.error
            await placements_over()
        finally:
            close_trader(trader)

    with caplog.at_level(logging.WARNING):
        run_on_virtual_clock(main)
    assert _ended_lines(caplog) == []


def test_an_abandoned_placement_that_was_placed_is_one_warning_naming_the_intent_and_the_stop_it_cancelled(
        caplog, tmp_path):
    """D2: a close that cancelled the operator's own working stop and ended after its caller
    was answered. The reply has gone: the line is where the cancelled stop is named."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            await _a_working_stop(trader)
            _broker_takes(trader, 60.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            _is_the_deadlines_answer(reply)
            assert _ended_lines(caplog) == [], 'said before the placement ended'
            await placements_over()
            return reply.client_intent_id
        finally:
            close_trader(trader)

    with caplog.at_level(logging.WARNING):
        intent = run_on_virtual_clock(main)
    lines = _ended_lines(caplog)
    assert len(lines) == 1, [record.getMessage() for record in lines]
    line = lines[0]
    assert line.levelno == logging.WARNING
    text = line.getMessage()
    assert re.fullmatch(r'simple:[0-9a-f]{32}', intent) and f'intent {intent}' in text
    assert 'SELL 100 AUDIT' in text and 'PLACED as order' in text
    assert 'cancelled working STP SELL 100 AUDIT stop 8 (order 1)' in text


def test_an_abandoned_placement_that_failed_is_one_error_naming_the_intent_and_the_stop_it_cancelled(
        caplog, tmp_path):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            await _a_working_stop(trader)
            _broker_takes(trader, 60.0, then_fails=True)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100, intent='close-that-fails'))
            _is_the_deadlines_answer(reply)
            await placements_over()
            assert [order[:2] for order in trader.sent] == [('SELL', 100.0)]      # the stop, placed before
        finally:
            close_trader(trader)

    with caplog.at_level(logging.WARNING):
        run_on_virtual_clock(main)
    lines = _ended_lines(caplog)
    assert len(lines) == 1, [record.getMessage() for record in lines]
    line = lines[0]
    assert line.levelno == logging.ERROR
    text = line.getMessage()
    assert 'intent close-that-fails' in text and 'NOT placed' in text
    assert 'the socket to the gateway closed during the hand-off' in text
    assert 'Working exit order(s) [1] were CANCELLED' in text


# --------------------------------------------------------------------------- 5. the intent the answer names

def _handed_to_the_trader(trader):
    """Record the ``client_intent_id`` the handler hands to ``Trader.place_order_simple``."""
    handed = []
    place_order_simple = trader.place_order_simple

    async def recording(*args, **kwargs):
        handed.append(kwargs['client_intent_id'])
        return await place_order_simple(*args, **kwargs)

    trader.place_order_simple = recording
    return handed


def test_with_a_journal_the_handler_generates_the_id_the_trader_would_have(tmp_path):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        handed = _handed_to_the_trader(trader)
        try:
            _broker_takes(trader, 60.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            _is_the_deadlines_answer(reply)
            assert len(handed) == 1 and re.fullmatch(r'simple:[0-9a-f]{32}', handed[0])
            assert reply.client_intent_id == handed[0] and str(reply.error).endswith(f'(intent {handed[0]})')
            await placements_over()
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_trader_without_a_journal_is_handed_no_id_and_the_answer_names_none():
    """Without a durable journal the Trader runs a direct order under no intent at all. An id
    made up for it would be named in the answer and found nowhere."""
    async def main(loop):
        trader = book_trader(BOOK)
        assert not isinstance(getattr(trader, 'duckdb_path', None), str)
        handed = _handed_to_the_trader(trader)
        try:
            _broker_takes(trader, 60.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100))
            _is_the_deadlines_answer(reply)
            assert handed == ['']
            assert not reply.client_intent_id and '(intent' not in str(reply.error)
            await placements_over()
            assert trader.sent == [('SELL', 100.0, LONG.conId, 60.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_the_callers_own_id_is_the_one_handed_on_and_named(tmp_path):
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        handed = _handed_to_the_trader(trader)
        try:
            _broker_takes(trader, 60.0)
            reply = await named('exit', _direct(trader, LONG, 'SELL', 100, intent='direct:the-callers'))
            _is_the_deadlines_answer(reply)
            assert handed == ['direct:the-callers'] and reply.client_intent_id == 'direct:the-callers'
            assert str(reply.error).endswith('(intent direct:the-callers)')
            await placements_over()
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
