"""What a placement cancelled is that placement's to account for - once, and nobody else's.

Reduction coordination cancels the caller's own working exits when a new exit
would not fit beside them, and leaves a record of what it cancelled on the
executioner. BUG-05 was what happened to that record on the paths that did not
read it: an approve, an executor's close or an emergency close cancelled a stop
and answered as if it had cancelled nothing, the record stayed behind, and the
next request that happened to read it - any request, for any instrument - put
the old order back (a GTC stop, or a MARKET close, on a position that could be
flat) or was told that its own exits were gone.

After the repair the record has one lifetime, on every path:

  * it lasts for the whole placement: every pass through the chokepoint adds
    to it and none resets it, so the opening half of a position-crossing order
    no longer erases what the reduction half cancelled (BUG-55);
  * the placement that produced it reads it before it releases the order lock:
    the expressive path names what it cancelled (``Trader._report_displaced``),
    and the restore reads what its own re-placements cancelled
    (``Trader._restore_displaced``);
  * a record that is still there when the NEXT workflow takes the lock belongs
    to no request: it is logged once at ERROR and thrown away
    (``Trader._discard_unread_displaced``). It is never re-placed and never
    reported to the request that found it.

``tests/test_displaced_record_lifetime.py`` holds the register's own cases
(they were strict xfails until the repair) and the WP-06 state machine draws
sequences of requests. This file holds what the repair itself could get wrong:

  1. the discard - for every door a later request can come in by, and whatever
     the discard itself runs into: an exit is placed all the same;
  2. the report on the expressive path - what a failed close says, that it
     places NOTHING for the exits it cancelled - except the one case the
     owner decided (decision 4 of 2026-12-13, the former N1): the operator's
     approve that the BROKER REJECTED puts them back, no larger than the
     position (tests/test_exits_put_back_no_larger_than_the_position.py) -
     that the halves of a position-crossing order report once,
     that a report which fails never replaces the reply, and what the trader's
     log says either way;
  3. the sentence - it adds no word a reader files a reply by, checked on the
     classifiers themselves and through the real ``MMR.approve`` and
     ``AutoExecutor``;
  4. the restore - two exits, and three, that cannot all go back; an order it
     cancels that it had not placed; a read of its own that fails;
  5. the position-crossing order - two passes through the chokepoint, one
     placement, through both doors and whatever becomes of its opening half;
  6. two requests at once - a close that ARRIVES while another task owns the
     order lock is a placement of its own, not a half of the other's.

Real stack throughout (tests/staged_broker.py): RPC entry, Trader, chokepoint,
reduction coordination, the durable intent journal; two instruments are held.
"""
import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from review.test_review_strategy_contract import TS, make_work
from staged_broker import TERMINAL, audit, names_order, other, staged_stack
from test_executor_close_identity import (  # noqa: F401  (native is a fixture)
    HELD, NATIVE_OWNER, _native_holding_of_four, native)
from trader.common.reactivex import SuccessFail
from trader.objects import Action
from trader.trading.submission_outcome import (
    CLOSE, KINDS, OPEN, PROTECTIVE, classify_submission, deferral_text)
from trader.trading.trading_runtime import Trader, _is_transient_refusal

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'          # the owner name `approve` stamps: the operator class
STRATEGY = 'orb_audit'         # a strategy is its own owner class

# Every word a reader files a failed reply by (the plan's rule R9): the status markers the
# trader itself writes, the executor's refusal and ambiguity vocabularies
# (trader/trading/submission_outcome.py), and the gate words the SDK and the CLI look for.
CLASSIFIER_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                    'reject', 'refus', 'risk gate', 'margin', 'leverage')


def _sent(stack, start=0):
    return [(s.symbol, s.order_type, s.action, s.quantity) for s in stack.broker.sent[start:]]


def _exits(stack, contract=None):
    return sorted(((s.order_type, s.action, s.quantity, s.aux_price, s.limit_price)
                   for s in stack.broker.working(contract or audit())), key=str)


def _record(stack):
    """What is on the executioner's record now (read without clearing it)."""
    return [(contract.symbol, order.orderId) for contract, order, _remaining
            in stack.trader.executioner.__dict__.get('_displaced', [])]


def _lock_is_free(stack):
    lock = stack.trader._order_lock
    return stack.trader._order_lock_owner is None and (lock is None or not lock.locked())


def _never_accounted_for(caplog):
    return [record for record in caplog.records
            if record.levelno == logging.ERROR and 'never accounted for' in record.getMessage()]


async def _protect(stack, quantity=100, stop=8.25, owner='', contract=None):
    result = await stack.api.place_standalone_order(
        contract or audit(), 'SELL', quantity, 'STP', aux_price=stop, order_ref=owner)
    assert result.is_success(), result.error
    return result.obj.order.orderId


async def _a_close_whose_path_forgot_its_record(stack):
    """AUDIT: the operator's stop is working; an approve-style close cancels it and fills,
    and the path does not read the record - which is what the expressive path did until
    BUG-05 was repaired, and what any path that forgets would do. AUDIT is flat and the
    cancelled stop is on record. Returns the stop's broker id."""
    stop_id = await _protect(stack)

    async def forgot(result, symbol):
        return None

    stack.trader._report_displaced = forgot
    try:
        close = await stack.api.place_expressive_order(audit(), 'SELL', 100, MARKET, algo_name=OPERATOR)
    finally:
        del stack.trader._report_displaced
    assert close.is_success(), close.error
    stack.broker.fill(close.obj[0].order.orderId)
    assert stack.broker.held(audit()) == 0 and stack.broker.status(stop_id) == 'Cancelled'
    assert _record(stack) == [('AUDIT', stop_id)]
    return stop_id


# ---------------------------------------------------------------------------
# 1. A record nobody read is thrown away at the start of the next workflow
# ---------------------------------------------------------------------------

# door -> (the later request, for OTHER, of which 50 are held; what it sends; does it succeed)
LATER_REQUESTS = {
    'protect-refused-before-the-broker': (
        lambda stack: stack.api.place_standalone_order(other(), 'SELL', 50, 'STP'),      # no stop price
        [], False),
    'protect-rejected-by-the-broker': (
        lambda stack: stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5),
        [('OTHER', 'STP', 'SELL', 50.0)], False),
    'protect-accepted': (
        lambda stack: stack.api.place_standalone_order(other(), 'SELL', 50, 'TRAIL', trailing_percent=5.5),
        [('OTHER', 'TRAIL', 'SELL', 50.0)], True),
    'direct-refused': (
        lambda stack: stack.api.place_order_simple(
            other(), 'BUY', equity_amount=None, quantity=5, limit_price=None, market_order=True),
        [], False),                                          # no risk gate: an open is refused
    'direct-close': (
        lambda stack: stack.api.place_order_simple(
            other(), 'SELL', equity_amount=None, quantity=20, limit_price=None, market_order=True),
        [('OTHER', 'MKT', 'SELL', 20.0)], True),
    'approve-refused': (
        lambda stack: stack.api.place_expressive_order(other(), 'SELL', 0, MARKET, algo_name=OPERATOR),
        [], False),                                          # structurally malformed
    'approve-close': (
        lambda stack: stack.api.place_expressive_order(other(), 'SELL', 20, MARKET, algo_name=OPERATOR),
        [('OTHER', 'MKT', 'SELL', 20.0)], True),
    'emergency-close': (
        lambda stack: stack.api.emergency_close_position(other().conId, 20.0, STRATEGY, 'emergency:later'),
        [('OTHER', 'MKT', 'SELL', 20.0)], True),
    'resize-trim': (
        lambda stack: stack.api.resize_position(other(), 30),
        [('OTHER', 'MKT', 'SELL', 20.0)], True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(LATER_REQUESTS))
async def test_a_record_left_by_a_path_that_forgot_is_logged_once_and_never_re_placed(tmp_path, caplog, door):
    """Whatever comes next, through whichever door, and whether it succeeds or not: it sends
    its own order or nothing, AUDIT (flat) gets no order, its reply names nothing of AUDIT's,
    and the stale record is gone after ONE error line that names the cancelled stop."""
    request, expected, succeeds = LATER_REQUESTS[door]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _a_close_whose_path_forgot_its_record(stack)
        if door == 'protect-rejected-by-the-broker':
            broker.on_exchange(lambda sent: sent.symbol == 'OTHER', broker.reject())
        before = len(broker.sent)
        caplog.clear()
        caplog.set_level(logging.ERROR)

        result = await request(stack)

        assert result.is_success() is succeeds, result.error
        assert _sent(stack, before) == expected, (
            f'{door} sent {_sent(stack, before)} after an earlier placement left a record behind')
        assert broker.working(audit()) == [] and broker.cancels == [stop_id]
        assert not names_order(result, stop_id), (
            f'{door} was told about order {stop_id}, which an earlier placement cancelled: '
            f'{result.warnings!r} {result.error!r}')
        assert 're-placed' not in str(result.error) or door == 'protect-rejected-by-the-broker'
        assert _record(stack) == []
        (line,) = _never_accounted_for(caplog)
        assert f'(order {stop_id})' in line.getMessage() and 'STP SELL 100 AUDIT' in line.getMessage()

        # ... once: the next workflow has nothing to throw away
        caplog.clear()
        again = await stack.api.place_standalone_order(other(), 'SELL', 10, 'STP')       # no stop price
        assert not again.is_success() and _never_accounted_for(caplog) == []
        assert _sent(stack, before) == expected and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_workflow_that_is_no_placement_throws_the_stale_record_away_too(tmp_path, caplog):
    """The order lock is also taken by the operator's release acts and by an intent-scoped
    snapshot. They are the next workflow as much as an order is: the record does not wait
    behind them for a placement to find."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _a_close_whose_path_forgot_its_record(stack)
        caplog.clear()
        caplog.set_level(logging.ERROR)

        async with stack.trader.serialized_orders():
            assert _record(stack) == []

        (line,) = _never_accounted_for(caplog)
        assert f'(order {stop_id})' in line.getMessage()
        assert stack.broker.working(audit()) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_stale_record_that_names_no_order_is_still_counted_when_it_is_thrown_away(tmp_path, caplog):
    """Rows that cannot be read as (contract, order, remaining) have no order to name. The
    line is written all the same and says how many there were: something WAS cancelled and
    never accounted for, and an empty line would say nothing happened."""
    request, expected = EXITS['close']
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stack.trader.executioner.__dict__['_displaced'] = [object(), ('only', 'two')]
        caplog.set_level(logging.ERROR)

        result = await request(stack)

        assert result.is_success(), result.error
        assert _sent(stack) == [expected] and not result.warnings
        (line,) = _never_accounted_for(caplog)
        assert line.getMessage().endswith(': 2 unreadable record(s)')
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_halves_of_one_placement_do_not_throw_its_record_away(tmp_path, caplog):
    """The lock is re-entered by the task that holds it (the halves of a position-crossing
    order, the legs of a bracket). Re-entering is not a new workflow: nothing is discarded
    there, or a flip would lose what its reduction cancelled before it could say so."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _protect(stack)
        caplog.set_level(logging.ERROR)
        async with stack.trader.serialized_orders():
            stack.trader.executioner.__dict__['_displaced'] = [
                (audit(), stack.broker.trades[stop_id].order, 100.0)]
            async with stack.trader.serialized_orders():          # the same task, again
                assert _record(stack) == [('AUDIT', stop_id)]
            assert _record(stack) == [('AUDIT', stop_id)] and stack.trader._order_lock_owner is not None
            assert stack.trader.executioner.pop_displaced() != []
        assert _never_accounted_for(caplog) == [] and _lock_is_free(stack)
    finally:
        stack.close()


# door -> an exit of OTHER (50 held) and the order it puts at the broker
EXITS = {
    'protect': (lambda stack: stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5),
                ('OTHER', 'STP', 'SELL', 50.0)),
    'close': (lambda stack: stack.api.place_order_simple(
        other(), 'SELL', equity_amount=None, quantity=50, limit_price=None, market_order=True),
        ('OTHER', 'MKT', 'SELL', 50.0)),
    'approve': (lambda stack: stack.api.place_expressive_order(other(), 'SELL', 50, MARKET, algo_name=OPERATOR),
                ('OTHER', 'MKT', 'SELL', 50.0)),
    'emergency': (lambda stack: stack.api.emergency_close_position(other().conId, 50.0, STRATEGY, 'emergency:x'),
                  ('OTHER', 'MKT', 'SELL', 50.0)),
    'resize': (lambda stack: stack.api.resize_position(other(), 10),
               ('OTHER', 'MKT', 'SELL', 40.0)),
}
DISCARD_FAULTS = ('the-record-cannot-be-read', 'the-record-cannot-be-described', 'the-log-line-cannot-be-written')


@pytest.mark.asyncio
@pytest.mark.parametrize('fault', DISCARD_FAULTS)
@pytest.mark.parametrize('door', list(EXITS))
async def test_an_exit_is_placed_whatever_the_discard_runs_into(tmp_path, monkeypatch, door, fault):
    """The discard runs at the start of EVERY placement, exits included. Reading the record
    raises, describing it raises, the logger raises: the exit that was waiting behind it is
    placed as asked, the lock is released with no owner, and the next placement gets it."""
    request, expected = EXITS[door]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader, broker = stack.trader, stack.broker
    try:
        if fault == 'the-record-cannot-be-read':
            read, calls = trader.executioner.pop_displaced, []

            def unreadable_once():
                calls.append(1)
                if len(calls) == 1:
                    raise RuntimeError('the record cannot be read')
                return read()

            trader.executioner.pop_displaced = unreadable_once
        else:
            await _a_close_whose_path_forgot_its_record(stack)
            if fault == 'the-record-cannot-be-described':
                def cannot_describe(displaced):
                    raise RuntimeError('the record cannot be described')
                monkeypatch.setattr('trader.trading.executioner.describe_displaced', cannot_describe)
            else:
                import trader.trading.trading_runtime as runtime
                real_error = runtime.logging.error

                def cannot_log(message, *args, **kwargs):
                    if 'never accounted for' in str(message):
                        raise OSError('the log cannot be written')
                    return real_error(message, *args, **kwargs)

                monkeypatch.setattr(runtime.logging, 'error', cannot_log)
        before = len(broker.sent)

        result = await request(stack)

        assert result.is_success(), result.error
        assert _sent(stack, before) == [expected]
        assert _lock_is_free(stack)
        assert broker.working(audit()) == []            # nothing was sent for the other instrument
        # ... and the next placement is not locked out
        monkeypatch.undo()
        later = await stack.api.place_expressive_order(other(), 'SELL', 0, MARKET, algo_name=OPERATOR)
        assert not later.is_success() and 'structurally malformed' in later.error      # refused, not hung
        assert _lock_is_free(stack) and _sent(stack, before) == [expected]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_discard_that_raises_still_leaves_the_lock_without_an_owner(tmp_path):
    """Belt and braces for the function nobody is meant to replace: were the discard itself
    to raise, the placement behind it fails - but the lock is released AND its owner is
    reset, so the next placement is neither refused as "already inside" nor locked out. (A
    candidate of this repair ran the discard outside the try / finally: the owner stayed
    set and the task that had failed could later re-enter a lock it did not hold.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader = stack.trader
    try:
        def raises():
            raise RuntimeError('the discard raised')

        trader._discard_unread_displaced = raises
        with pytest.raises(RuntimeError, match='the discard raised'):
            async with trader.serialized_orders():
                pytest.fail('entered a lock whose start-up failed')
        assert _lock_is_free(stack)

        del trader._discard_unread_displaced
        result = await EXITS['close'][0](stack)
        assert result.is_success() and _sent(stack) == [EXITS['close'][1]] and _lock_is_free(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. The expressive path says what it cancelled - and places nothing for it
# ---------------------------------------------------------------------------

BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 8.25})],
    'two-exits': [('STP', 60, {'aux_price': 8.25}), ('LMT', 40, {'limit_price': 12.5})],
}
EXPRESSIVE_DOORS = {
    'approve': lambda stack, owner: stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name=owner, client_intent_id='the-close'),
    'emergency': lambda stack, owner: stack.api.emergency_close_position(audit().conId, 100.0, owner, 'the-close'),
}
# failure -> (journal status, was an order reserved, does the trader state nothing was sent)
FAILURES = {
    # the position cannot be read once the exits are cancelled: nothing was reserved or sent
    'unreadable': ('RETRYABLE', False, True),
    'lost': ('UNKNOWN', True, False),            # no receipt: it may be working
    'rejected': ('UNKNOWN', True, False),        # the broker refused it after the receipt
}


async def _place_book(stack, book, owner):
    placed = {}
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type,
                                                        order_ref=owner, **price)
        assert result.is_success(), result.error
        placed[result.obj.order.orderId] = (order_type, 'SELL', float(quantity),
                                            price.get('aux_price'), price.get('limit_price'))
    assert stack.broker.cancels == []
    return placed


def _puts_back(door, failure, owner):
    """Owner decision 4 of 2026-12-13: "after an IB rejection on an operator command the
    cancelled exits are put back no larger than the live position ... executor and emergency
    closes only report". The one cell of this section's matrix in which exits are put back."""
    return door == 'approve' and failure == 'rejected' and owner == OPERATOR


def _fail_the_close(broker, failure):
    is_the_close = (lambda sent: sent.order_type == 'MKT')
    if failure == 'unreadable':
        # After the cancels and before anything is reserved: the position cannot be read once
        # the exits are gone. (No order id to be had was the device here until it was asked
        # BEFORE the first cancel - owner decision 4 - where it cancels nothing:
        # tests/test_nothing_cancelled_before_a_known_refusal.py.)
        broker.position_unreadable_after_cancel()
    elif failure == 'lost':
        broker.lose_receipt(is_the_close)
    else:
        broker.on_exchange(is_the_close, broker.reject())


def _without_the_note(error):
    """The reply as it was before the sentence about cancelled exits was appended."""
    text = str(error)
    at = text.find(' Working exit order(s) ')
    return text if at < 0 else text[:at]


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', [OPERATOR, STRATEGY])
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('failure', list(FAILURES))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_a_failed_expressive_close_names_every_exit_it_cancelled_and_places_nothing_for_them(
        tmp_path, door, failure, book, owner):
    """The caller's exits are working on 100 shares; a close of all 100 cancels them and then
    fails - before anything was reserved (the position cannot be read after the cancels),
    lost on the way, or rejected by the broker. The reply is the failure it always was, plus ONE sentence that lists every
    cancelled order; the trader's own statements about the attempt (the intent id, whether
    anything was sent, the journal row) are what they were; and NO order is placed for the
    cancelled exits.

    One cell differs, by the owner's decision 4 of 2026-12-13 (it was "the owner's decision
    N1" here until then): the OPERATOR's approve that the BROKER REJECTED puts the exits back
    - the reply is the failure it was, plus the sentence that lists the re-placed orders. A
    strategy's close and the emergency close only report, as before."""
    status, reserved, states_not_sent = FAILURES[failure]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, owner)
        _fail_the_close(broker, failure)

        result = await EXPRESSIVE_DOORS[door](stack, owner)

        assert not result.is_success()
        cancelled = [order_id for order_id in broker.cancels if order_id in before]
        assert sorted(cancelled) == sorted(before)
        assert all(broker.status(order_id) == 'Cancelled' for order_id in before)
        put_back = _puts_back(door, failure, owner)
        if put_back:
            # the operator's approve, rejected by the broker: the sentence that lists the
            # orders the exits were re-placed as - they are not "NOT re-placed"
            back = broker.sent[len(before) + 1:]
            assert result.error.endswith(
                f' Previous protective order(s) re-placed as {[s.order_id for s in back]}.')
            assert 'Working exit order(s)' not in result.error and not result.warnings
        else:
            # the one sentence: every cancelled order, in the order they were cancelled
            note = f' Working exit order(s) {cancelled} were CANCELLED to make room for this placement'
            assert str(result.error).count(' Working exit order(s) ') == 1 and note in result.error
            assert result.error.endswith(' and were NOT re-placed: check `mmr orders` and re-protect AUDIT '
                                         'if it is still held.')
            assert all(names_order(result, order_id) for order_id in before) and not result.warnings
        # what the trader states about the attempt is what it stated before
        assert result.client_intent_id == 'the-close'
        assert result.not_submitted is states_not_sent
        row = stack.journal('the-close')
        assert (row['status'], bool(row['orders'])) == (status, reserved)
        assert row['error'] in result.error and 'Working exit' not in row['error']
        assert str(result.error).startswith('UNKNOWN: intent the-close: ') is (status == 'UNKNOWN')
        if put_back:
            # the exits are working again, each on its own terms, and nothing else was sent
            assert _sent(stack, len(before)) == [('AUDIT', 'MKT', 'SELL', 100.0)] + [
                ('AUDIT', kind, side, quantity) for kind, side, quantity, _stop, _limit in before.values()]
            assert _exits(stack) == sorted(before.values(), key=str) and broker.working(other()) == []
        else:
            # NOTHING is placed for the cancelled exits
            assert _sent(stack, len(before)) == ([('AUDIT', 'MKT', 'SELL', 100.0)] if failure == 'rejected' else [])
            assert _exits(stack) == [] and broker.working(other()) == []
        # ... and nothing is left on record
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', [OPERATOR, STRATEGY])
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_an_expressive_close_that_cancelled_nothing_says_nothing_about_exits(tmp_path, door, owner):
    """The controls. A close beside ANOTHER owner's stop cancels nothing (it is deferred); a
    close of a position with no working exit cancels nothing; a failed close of the same
    cancels nothing. None of their replies mentions a cancelled exit."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, owner='orb_someone_else')
        deferred = await EXPRESSIVE_DOORS[door](stack, owner)
        assert not deferred.is_success() and 'DEFERRED' in deferred.error
        assert 'Working exit' not in deferred.error and broker.cancels == [] and broker.status(theirs) == 'Submitted'

        broker.trader.client.ib.cancelOrder(broker.trades[theirs].order)
        broker.no_order_id()
        refused = await stack.api.place_expressive_order(
            audit(), 'SELL', 100, MARKET, algo_name=owner, client_intent_id='refused')
        assert not refused.is_success() and 'Working exit' not in refused.error and refused.not_submitted is True

        placed = await stack.api.place_expressive_order(
            audit(), 'SELL', 100, MARKET, algo_name=owner, client_intent_id='placed')
        assert placed.is_success() and not placed.warnings
        assert _sent(stack, 1) == [('AUDIT', 'MKT', 'SELL', 100.0)] and broker.cancels == [theirs]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_a_successful_strategy_close_names_the_strategys_own_stop(tmp_path, door):
    """The executor's close and the emergency close carry the strategy's name, so the stop
    they displace is the strategy's own disaster stop. One line per cancelled exit, each
    about ITS exit, in the reply's warnings - what `protect` and `close` always said."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', STRATEGY)
        result = await EXPRESSIVE_DOORS[door](stack, STRATEGY)
        assert result.is_success(), result.error
        assert len(result.warnings) == len(before)
        for order_id, (order_type, side, quantity, stop, limit) in before.items():
            price = f'stop {stop:g}' if stop else f'limit {limit:g}'
            (line,) = [line for line in result.warnings if f'(order {order_id})' in line]
            assert f'cancelled working {order_type} {side} {quantity:g} AUDIT {price}' in line
        assert _sent(stack, len(before)) == [('AUDIT', 'MKT', 'SELL', 100.0)]
        assert _record(stack) == []
    finally:
        stack.close()


def _logged(caplog, level, phrase):
    return [record.getMessage() for record in caplog.records
            if record.levelno == level and phrase in record.getMessage()]


@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_a_close_that_went_out_writes_one_warning_line_for_every_exit_it_cancelled(
        tmp_path, caplog, door, book):
    """The warnings of a reply reach an operator only as far as its caller passes them on -
    the SDK's `approve`, the AutoExecutor, the emergency close. The trader's own log is
    where the cancel can always be found: one line at WARNING for each exit the close
    cancelled, the same words as the reply's warning, with the order id - as `protect` and
    `close` have always written them."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, book, STRATEGY)
        caplog.set_level(logging.WARNING)
        caplog.clear()

        result = await EXPRESSIVE_DOORS[door](stack, STRATEGY)

        assert result.is_success(), result.error
        written = _logged(caplog, logging.WARNING, 'cancelled working')
        assert len(written) == len(before) == len(result.warnings)
        for order_id, (order_type, side, quantity, _stop, _limit) in before.items():
            (line,) = [line for line in written if f'(order {order_id})' in line]
            assert f'cancelled working {order_type} {side} {quantity:g} AUDIT' in line
            (warning,) = [warning for warning in result.warnings if f'(order {order_id})' in warning]
            assert warning in line
        assert _logged(caplog, logging.ERROR, 'Working exit order(s)') == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_crossing_order_whose_reduction_went_out_writes_the_warning_line_too(tmp_path, caplog):
    """SELL 130 against 100 held: the reduction of 100 cancelled the stop and is at the broker,
    the opening 30 was refused. The reply is a failure (PARTIAL) and something WAS placed, so
    the stop is a warning in the reply - and a WARNING line in the log, once, not one for
    each half."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _protect(stack)
        caplog.set_level(logging.WARNING)
        caplog.clear()

        result = await stack.api.place_expressive_order(audit(), 'SELL', 130, MARKET, algo_name=OPERATOR)

        assert not result.is_success() and result.error.startswith('PARTIAL: flip split')
        (line,) = _logged(caplog, logging.WARNING, 'cancelled working')
        (warning,) = result.warnings
        assert f'(order {stop_id})' in line and warning in line
        assert _logged(caplog, logging.ERROR, 'Working exit order(s)') == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', [OPERATOR, STRATEGY])
@pytest.mark.parametrize('failure', list(FAILURES))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_a_close_that_failed_writes_one_error_line_naming_every_exit_it_cancelled(
        tmp_path, caplog, door, failure, owner):
    """The other side: nothing was placed, or it is not known. The position may be held with
    its exits gone, so the line is an ERROR - one, with every cancelled order id and the
    instrument, the sentence the reply carries - and there is no "cancelled working" warning,
    which is what a close that went out writes.

    One cell differs (owner decision 4 of 2026-12-13): the OPERATOR's approve that the BROKER
    REJECTED puts both exits back. They are working, so no ERROR line calls them cancelled
    and not re-placed, or not restored. (The put-back that leaves an exit NOT working is the
    next test.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', owner)
        _fail_the_close(broker, failure)
        caplog.set_level(logging.WARNING)
        caplog.clear()

        result = await EXPRESSIVE_DOORS[door](stack, owner)

        assert not result.is_success()
        if _puts_back(door, failure, owner):
            assert _exits(stack) == sorted(before.values(), key=str) and 're-placed as' in result.error
            assert _logged(caplog, logging.ERROR, 'Working exit order(s)') == []
            assert _logged(caplog, logging.ERROR, 'COULD NOT BE RESTORED') == []
            assert _logged(caplog, logging.WARNING, 'cancelled working') == []
            return
        cancelled = [order_id for order_id in broker.cancels if order_id in before]
        (line,) = _logged(caplog, logging.ERROR, 'Working exit order(s)')
        assert line.startswith(f'AUDIT Working exit order(s) {cancelled} were CANCELLED')
        assert _logged(caplog, logging.WARNING, 'cancelled working') == []
        # the reply: what the trader said about the attempt, a full stop, and that sentence
        row = stack.journal('the-close')
        said = f"UNKNOWN: intent the-close: {row['error']}" if row['status'] == 'UNKNOWN' else row['error']
        assert result.error == f"{said}.{line.removeprefix('AUDIT')}"
    finally:
        stack.close()


# What the broker refuses of the put-back -> the exits of the 'two-exits' book left NOT working.
PUT_BACKS_THAT_FAIL = {'the-stop-is-refused': ('STP',), 'both-are-refused': ('STP', 'LMT')}
REPLACEMENTS = {
    # door -> (the request whose order replaces the two exits, what that order is at the broker)
    'approve': (EXPRESSIVE_DOORS['approve'], 'MKT'),
    'protect': (lambda stack, owner: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=4.5, order_ref=owner), 'TRAIL'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('refused', list(PUT_BACKS_THAT_FAIL))
@pytest.mark.parametrize('door', list(REPLACEMENTS))
async def test_a_put_back_that_leaves_an_exit_not_working_says_so_once_at_error(tmp_path, caplog, door, refused):
    """The broker rejects the operator's close AND the exit put back for it: 100 shares are
    held and the stop that covered them is gone. The reply says so ("COULD NOT BE RESTORED -
    AUDIT IS UNPROTECTED"), and so does the trader's log, at ERROR, naming exactly the exits
    that are not working - where, before exits were put back on this door, the same request
    wrote one ERROR line naming every exit it had cancelled. Once: `protect` writes its whole
    failure at ERROR, that sentence included, and gets no second line."""
    request, replacement = REPLACEMENTS[door]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', OPERATOR)
        broker.on_exchange(lambda sent: sent.order_type == replacement, broker.reject())
        for order_type in PUT_BACKS_THAT_FAIL[refused]:
            broker.on_exchange(lambda sent, order_type=order_type: sent.order_type == order_type, broker.reject())
        caplog.set_level(logging.WARNING)
        caplog.clear()

        result = await request(stack, OPERATOR)

        assert not result.is_success()
        not_working = [order_id for order_id, (order_type, *_terms) in before.items()
                       if order_type in PUT_BACKS_THAT_FAIL[refused]]
        assert [s.order_type for s in broker.working(audit())] == [
            order_type for order_type, *_terms in before.values() if order_type not in PUT_BACKS_THAT_FAIL[refused]]
        sentence = f' PREVIOUS PROTECTION {not_working} WAS CANCELLED AND COULD NOT BE RESTORED — AUDIT IS UNPROTECTED.'
        assert sentence in result.error
        (line,) = _logged(caplog, logging.ERROR, 'COULD NOT BE RESTORED')
        assert sentence in line
        if door == 'approve':
            assert line == f'AUDIT{sentence}'
        assert _logged(caplog, logging.ERROR, 'Working exit order(s)') == []
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_halves_of_a_position_crossing_order_report_once_in_the_reply_the_caller_gets(tmp_path):
    """SELL 130 against 100 held, with the operator's stop working and no risk gate: the
    reduction of 100 goes out (the stop is cancelled for it) and the opening 30 is refused.
    Each half is itself a call of the expressive path, made while the order lock is held.
    The stop is named ONCE, in the reply the caller receives - a half that reported for
    itself would have named it in a result the caller never sees."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        result = await stack.api.place_expressive_order(
            audit(), 'SELL', 130, MARKET, algo_name=OPERATOR, client_intent_id='crossing')

        assert not result.is_success() and result.error.startswith('PARTIAL: flip split')
        assert result.obj['reduction']['status'] == 'SUBMITTED' and result.obj['opening']['status'] == 'REJECTED'
        assert _sent(stack, 1) == [('AUDIT', 'MKT', 'SELL', 100.0)] and broker.cancels == [stop_id]
        (line,) = result.warnings
        assert f'cancelled working STP SELL 100 AUDIT stop 8.25 (order {stop_id})' in line
        assert 'Working exit' not in result.error            # something WAS placed: a warning, not a failure note
        assert stack.journal('crossing')['status'] == 'PARTIAL' and _record(stack) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['placed'] + list(FAILURES))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_the_expressive_path_reads_its_record_while_it_holds_the_order_lock(tmp_path, door, failure):
    """Every read of the record that an expressive placement causes happens while the
    placing task holds the order lock: the discard at the start, which finds nothing, and
    the report at the end, which finds what this placement cancelled. Read after the lock
    had been released, the record would be the next request's to find first. And nothing
    is re-placed, whatever became of the close - except by the operator's approve that the
    broker rejected (owner decision 4 of 2026-12-13): it reads the record where the rejection
    is seen, puts the two exits back and reads what the put-back itself cancelled (nothing),
    all of it under the same hold of the lock, and leaves the report nothing to find."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader = stack.trader
    put_back = _puts_back(door, failure, OPERATOR)
    try:
        await _place_book(stack, 'two-exits', OPERATOR)
        if failure != 'placed':
            _fail_the_close(stack.broker, failure)
        reads, read, restore, restored = [], trader.executioner.pop_displaced, trader._restore_displaced, []

        def watched():
            record = read()
            reads.append((trader._order_lock_owner is asyncio.current_task(), len(record)))
            return record

        async def watched_restore(displaced):
            if not put_back:
                raise AssertionError('the expressive path re-placed a cancelled exit')
            restored.append((trader._order_lock_owner is asyncio.current_task(), len(displaced)))
            return await restore(displaced)

        trader.executioner.pop_displaced = watched
        trader._restore_displaced = watched_restore

        result = await EXPRESSIVE_DOORS[door](stack, OPERATOR)

        assert result.is_success() is (failure == 'placed')
        if put_back:
            # the discard, the read where the rejection is seen, the put-back's own read, the report
            assert reads == [(True, 0), (True, 2), (True, 0), (True, 0)] and restored == [(True, 2)]
        else:
            assert reads == [(True, 0), (True, 2)] and restored == []
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


REPORT_FAULTS = ('the-record-cannot-be-read', 'the-lines-cannot-be-written', 'the-sentence-cannot-be-written')


@pytest.mark.asyncio
@pytest.mark.parametrize('fault', REPORT_FAULTS)
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_a_report_that_fails_never_replaces_the_reply(tmp_path, monkeypatch, caplog, door, fault):
    """The report is extra information on a reply. When it breaks the caller still gets the
    reply of the placement - the close that went out as a success with its order, the close
    that was refused as its own refusal - the lock is released, and the next request is
    served. A record the report could not read is thrown away when that next request takes
    the lock; it is not acted on."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader, broker = stack.trader, stack.broker
    try:
        stop_id = await _protect(stack, owner=OPERATOR)
        fails = fault == 'the-sentence-cannot-be-written'
        if fault == 'the-record-cannot-be-read':
            read, calls = trader.executioner.pop_displaced, []

            def unreadable_in_the_report():
                calls.append(1)
                if len(calls) == 2:                      # 1: the discard at the start; 2: the report
                    raise RuntimeError('the record cannot be read')
                return read()

            trader.executioner.pop_displaced = unreadable_in_the_report
        elif fault == 'the-lines-cannot-be-written':
            def cannot_describe(displaced):
                raise RuntimeError('the lines cannot be written')
            monkeypatch.setattr('trader.trading.executioner.describe_displaced', cannot_describe)
        else:
            async def cannot_write(*args, **kwargs):
                raise RuntimeError('the sentence cannot be written')
            trader._displaced_note = cannot_write
            # the close fails after its cancel, with nothing reserved or sent (no order id to be
            # had was the device; that refusal now precedes the cancel - owner decision 4)
            broker.position_unreadable_after_cancel()
        caplog.set_level(logging.ERROR)

        result = await EXPRESSIVE_DOORS[door](stack, OPERATOR)

        if fails:
            assert not result.is_success() and 'broker inventory unreadable after cancellation' in result.error
            assert result.not_submitted is True and stack.journal('the-close')['status'] == 'RETRYABLE'
            assert _sent(stack, 1) == []
        else:
            assert result.is_success(), result.error
            assert [(t.order.orderType, float(t.order.totalQuantity)) for t in result.obj] == [('MKT', 100.0)]
            assert _sent(stack, 1) == [('AUDIT', 'MKT', 'SELL', 100.0)]
        assert broker.cancels == [stop_id] and _lock_is_free(stack)
        assert [record for record in caplog.records if 'could not report the working exits' in record.getMessage()]

        # the next request is served, and acts on nothing the failed report left behind
        monkeypatch.undo()
        caplog.clear()
        sent = len(broker.sent)
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')        # no stop price
        assert not later.is_success() and 'structurally malformed' in later.error
        assert not names_order(later, stop_id) and _sent(stack, sent) == []
        assert len(_never_accounted_for(caplog)) == (1 if fault == 'the-record-cannot-be-read' else 0)
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. The sentence adds no word a reply is filed by
# ---------------------------------------------------------------------------

def _filed(error, not_submitted):
    """Every reading a caller makes of a failed reply's text, in one tuple."""
    text = str(error)
    return (
        _is_transient_refusal(text),                                  # the trader's journal: RETRYABLE or REJECTED
        'UNKNOWN:' in text,                                           # MMR.approve: leave the proposal APPROVED
        deferral_text(text) is not None,                              # the executor: a deferred close waits
        tuple(classify_submission(kind, True, False, text, not_submitted, False) for kind in KINDS),
        tuple(classify_submission(kind, True, True, text, False, False) for kind in KINDS),
        tuple(word in text if word.endswith(':') else word in text.lower() for word in CLASSIFIER_WORDS),
    )


class _Runtime:
    """Only what ``Trader._account_for_displaced`` reads when it does not restore."""
    _account_for_displaced = Trader._account_for_displaced
    _displaced_note = Trader._displaced_note


def _note(order_ids, symbol, **kwargs):
    from types import SimpleNamespace
    displaced = [(SimpleNamespace(symbol=symbol), SimpleNamespace(orderId=order_id), 1.0) for order_id in order_ids]
    return asyncio.run(_Runtime()._displaced_note(displaced, symbol, restore=False, **kwargs))


def test_the_sentence_carries_none_of_the_words_a_reply_is_filed_by():
    note = _note([1, 22, 333], 'AUDIT', outcome_known=True)
    assert note == (' Working exit order(s) [1, 22, 333] were CANCELLED to make room for this placement and '
                    'were NOT re-placed: check `mmr orders` and re-protect AUDIT if it is still held.')
    assert [word for word in CLASSIFIER_WORDS if word.lower() in note.lower()] == []
    # the sentence of a caller that does NOT know the outcome is the one it always was - and
    # says "unknown", which is why the expressive path does not use it
    assert _note([1], 'AUDIT') == (
        ' Working exit order(s) [1] were CANCELLED to make room for this placement and were NOT re-placed '
        'because its outcome is unknown: check `mmr orders` and re-protect AUDIT if it is still held.')
    assert _note([], 'AUDIT', outcome_known=True) == '' == _note([], 'AUDIT')


class _Reporter(_Runtime):
    """...and what ``Trader._report_displaced`` reads besides: an executioner with a record."""
    _report_displaced = Trader._report_displaced

    def __init__(self, record):
        self.executioner = SimpleNamespace(pop_displaced=lambda: record)


def _a_record(*order_ids):
    return [(SimpleNamespace(symbol='AUDIT'), SimpleNamespace(orderId=order_id, orderType='STP', action='SELL'), 100.0)
            for order_id in order_ids]


def _reported(record, result):
    """``result`` after the expressive path's report has been made on it, with ``record`` as
    what the executioner hands over."""
    asyncio.run(_Reporter(record)._report_displaced(result, 'AUDIT'))
    return result


@pytest.mark.parametrize('failure', ['no order id to be had', 'no order id to be had.', 'no order id to be had...'])
def test_the_sentence_follows_the_failure_after_one_full_stop(failure):
    """One sentence each. Whatever the failure ends in, the reply reads
    "<the failure>. Working exit order(s) ...": never run together, never two full stops."""
    result = _reported(_a_record(7, 8), SuccessFail.fail(error=failure))
    assert result.error == 'no order id to be had.' + _note([7, 8], 'AUDIT', outcome_known=True)
    assert not result.warnings


def test_the_report_adds_to_the_warnings_a_reply_already_carries():
    """The cancelled exits are one thing a placed reply can have to say; they are added to
    whatever it says already, not written over it."""
    result = SuccessFail.success(obj=[])
    result.warnings = ['an earlier notice']
    _reported(_a_record(7), result)
    assert result.warnings[0] == 'an earlier notice' and len(result.warnings) == 2
    assert names_order(result.warnings[1:], 7) and result.error is None


@pytest.mark.parametrize('answer', ['a-mock', 'nothing', 'a-text'])
@pytest.mark.parametrize('placed', [True, False])
def test_an_answer_that_is_not_a_list_is_not_a_record(placed, answer):
    """``pop_displaced`` answers with a list. Anything else - in practice the Mock a test
    double answers every call with, which is truthy and iterates as empty - is no record:
    the reply is left exactly as it was. Read as one, it put "Working exit order(s) []
    were CANCELLED" on every failure of a trader whose executioner is a double."""
    result = SuccessFail.success(obj=[]) if placed else SuccessFail.fail(error='no order id to be had')
    _reported({'a-mock': MagicMock(), 'nothing': None, 'a-text': 'order 7'}[answer], result)
    assert result.warnings == [] and result.error == (None if placed else 'no order id to be had')


# What a failed reply can say: the trader's own markers and prose, the words the classifiers
# look for (in the cases they are written in), digits and punctuation.
_FRAGMENTS = st.sampled_from([
    'UNKNOWN: ', 'DEFERRED: ', 'PARTIAL: ', 'REJECTED: ', 'RETRYABLE: ', 'intent the-close: ', 'unknown', 'Unknown',
    'timeout', 'timed out', 'Connection', 'connection', 'rejected', 'Refused', 'refusal', 'risk gate', 'Risk gate',
    'margin', 'leverage', 'order ID allocation requires a positive integer', 'Order rejected by IB',
    'broker submission did not return a receipt', 'all 100 held are reserved', ' (owner proposal)', '[7]', ' 12 ',
    '. ', ': ', '\n', '', 'place_order()', 'No valid quantity', 'is on the denylist'])
_BASE_TEXT = st.lists(_FRAGMENTS, max_size=8).map(''.join)
_ORDER_IDS = st.lists(st.integers(min_value=1, max_value=99_999), min_size=1, max_size=5)


@settings(max_examples=400, deadline=None)
@given(base=_BASE_TEXT, order_ids=_ORDER_IDS, not_submitted=st.booleans(),
       symbol=st.sampled_from(['AUDIT', 'OTHER', 'BRK B', 'WDS', '0700']))
def test_appending_the_sentence_changes_no_reading_of_any_reply(base, order_ids, not_submitted, symbol):
    """For ANY failed reply: the trader's journal status, ``MMR.approve``'s UNKNOWN test,
    the executor's deferral and its filing (as a reply and as an exception, for an open, a
    close and a stop) and the presence of every classifier word are the same with the
    sentence as without it. Appended the way the expressive path appends it."""
    note = _note(order_ids, symbol, outcome_known=True)
    with_note = f'{base.rstrip(".")}.{note}'
    assert _filed(with_note, not_submitted) == _filed(base, not_submitted)


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', list(FAILURES))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_the_replies_the_real_stack_gives_are_read_the_same_with_and_without_the_sentence(
        tmp_path, door, failure):
    """The same on the replies themselves, as the real stack words them after a refusal, a
    lost receipt and a broker rejection."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _place_book(stack, 'two-exits', STRATEGY)
        _fail_the_close(stack.broker, failure)
        result = await EXPRESSIVE_DOORS[door](stack, STRATEGY)
        before = _without_the_note(result.error)
        assert before != result.error and stack.journal('the-close')['error'] in before
        assert _filed(result.error, result.not_submitted) == _filed(before, result.not_submitted)
    finally:
        stack.close()


# -- through the real MMR.approve and the real AutoExecutor ------------------

def _silently(server):
    """The reply as it would be WITHOUT the sentence and the warnings: the record is read and
    nothing is said (what the expressive path did before the repair, minus the record it left)."""
    async def silent(result, symbol):
        server.executioner.pop_displaced()
    server._report_displaced = silent


async def _strategy_exit_for_everything_held(ctx):
    """A working exit under the strategy's own name for all 104 shares of the listing: the
    strategy's close of 4 does not fit beside it, so reduction coordination cancels it for
    the close. A take-profit, not a stop: a stop under its name the executor would adopt as
    its disaster stop and cancel itself before it closes (as it does in production, where
    the trader then has nothing left to cancel)."""
    result = await ctx.api.place_standalone_order(HELD, 'SELL', 104, 'LMT', limit_price=12.5,
                                                  order_ref=NATIVE_OWNER)
    assert result.is_success(), result.error
    return result.obj


def _native_close(ctx, failure, silent):
    """One strategy close of its 4 shares beside the strategy's own working exit, failing as
    told. Returns what was filed, the reply as the executor kept it, and the exit's id."""
    server = ctx.server
    _native_holding_of_four(ctx)
    stop = asyncio.run(_strategy_exit_for_everything_held(ctx))
    if silent:
        _silently(server)
    place = server.client.subscribe_place_order.side_effect
    if failure == 'refused':
        allocate = server.client.ib.client.getReqId
        server.client.ib.client.getReqId = lambda: -1
    elif failure == 'lost':
        async def no_receipt(contract, order):
            raise ConnectionError('socket dropped during the send')
        server.client.subscribe_place_order.side_effect = no_receipt
    elif failure == 'rejected':
        async def rejected(contract, order):
            observable = await place(contract, order)
            trade = server.placed[-1]
            trade.orderStatus.status = 'Inactive'
            server.order_tracker.on_trade(trade)
            return observable
        server.client.subscribe_place_order.side_effect = rejected

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))

    server.client.subscribe_place_order.side_effect = place
    if failure == 'refused':
        server.client.ib.client.getReqId = allocate
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    proposal = ctx.proposals.get(closing['payload']['proposal_id'])
    error = str(closing['payload'].get('error') or '')
    journal = server.server_order_journal().get(closing['intent_id'])
    filed = dict(
        intent=closing['status'],                                       # how the executor filed the close
        proposal=proposal.status,                                       # how MMR.approve left the proposal
        proposal_order_ids=len(proposal.order_ids or []),
        journal=(journal['status'], len(journal['orders'])),            # the trader's own record of the attempt
        sells=[(trade.order.orderType, float(trade.order.totalQuantity)) for trade in server.placed
               if trade.order.action == 'SELL' and trade is not stop],
        exit=stop.orderStatus.status,
    )
    return filed, error, stop.order.orderId


# failure -> what is filed, by whom. Written out: the two runs of each row are compared with
# this, not with each other, so a change that moved BOTH would still be seen.
FILED = {
    'placed': dict(intent='WORKING', proposal='EXECUTED', proposal_order_ids=1, journal=('SUBMITTED', 1),
                   sells=[('MKT', 4.0)], exit='Cancelled'),
    # No order id to be had: known before anything is cancelled for the close (owner decision 4),
    # so the strategy's exit is still working and there is nothing for the reply to name.
    'refused': dict(intent='REJECTED', proposal='FAILED', proposal_order_ids=0, journal=('REJECTED', 0),
                    sells=[], exit='Submitted'),
    'lost': dict(intent='UNKNOWN', proposal='APPROVED', proposal_order_ids=0, journal=('UNKNOWN', 1),
                 sells=[], exit='Cancelled'),
    # The executor reconciles the intent against the broker after an UNKNOWN reply: it finds
    # the order the broker ended, with nothing filled.
    'rejected': dict(intent='CANCELLED', proposal='APPROVED', proposal_order_ids=0, journal=('UNKNOWN', 1),
                     sells=[('MKT', 4.0)], exit='Cancelled'),
}


@pytest.mark.parametrize('report', ['as-it-is', 'switched-off'])
@pytest.mark.parametrize('failure', list(FILED))
def test_approve_and_the_executor_file_a_close_the_same_with_and_without_the_report(native, failure, report):
    """A strategy's close through the whole path - the real AutoExecutor, ``MMR.propose`` /
    ``approve``, the RPC handler, the durable-intent Trader - beside the strategy's own
    stop, which the close displaces. Run as it is, and with the report switched off.
    What the executor files (and so whether it retries and whether the key stays reserved),
    what ``approve`` leaves the proposal as, what the trader's journal says and what is at
    the broker are the same in both; the one difference is that the failed reply, as the
    executor keeps it, names the cancelled stop - where one was cancelled: a close refused
    for want of an order id cancels nothing and names nothing."""
    filed, error, stop_id = _native_close(native, failure, silent=report == 'switched-off')
    assert filed == FILED[failure], error
    cancelled_and_failed = failure in ('lost', 'rejected')
    assert names_order(error, stop_id) is (report == 'as-it-is' and cancelled_and_failed), error


# ---------------------------------------------------------------------------
# 4. The restore reads what it cancelled itself
# ---------------------------------------------------------------------------

_LEGS = {'LMT': {'limit_price': 12.5}, 'STP': {'aux_price': 8.25}, 'TRAIL': {'trailing_percent': 4.5}}


async def _alternatives_of_one_group(stack, order_types):
    """Exits for all 100 shares each, working as alternatives of ONE blocking OCA group
    ('pair', type 1: cancel the others with a block) - so they fit the position together.
    Each reaches the chokepoint as a member of the group; MMR builds no such group itself (a
    bracket's legs get theirs from the broker). Their broker ids, in the order placed."""
    chokepoint = stack.trader.executioner.subscribe_place_order_direct

    async def in_the_group(approved):
        approved.order.ocaGroup, approved.order.ocaType = 'pair', 1
        return await chokepoint(approved)

    stack.trader.executioner.subscribe_place_order_direct = in_the_group
    try:
        placed = []
        for order_type in order_types:
            result = await stack.api.place_standalone_order(audit(), 'SELL', 100, order_type, **_LEGS[order_type])
            assert result.is_success(), result.error
            placed.append(result.obj.order.orderId)
    finally:
        del stack.trader.executioner.subscribe_place_order_direct
    working = stack.broker.working(audit())
    assert stack.broker.cancels == [] and len(working) == len(order_types)          # they fit: one group
    assert {s.oca_group for s in working} == {'pair'}
    return placed


@pytest.mark.asyncio
@pytest.mark.parametrize('first', ['LMT', 'STP'], ids=['take-profit-first', 'stop-first'])
async def test_two_legs_of_one_blocking_oca_group_cannot_both_go_back_and_the_reply_says_which(
        tmp_path, caplog, first):
    """A take-profit and a stop for all 100 shares, alternatives of ONE blocking OCA group:
    at most one of them can trade, so together they fit the position. A trailing stop for
    100 replaces both and the broker rejects it. Put back, they are two independent orders
    (the group is gone) - 200 shares of exits on 100 - so the second re-placement cancels
    the first to make room for itself.

    The reply calls re-placed only what is working, names the leg that is gone by the id
    it had, and the record of that second cancel is read by the restore - not left for the
    next request. Nothing more is placed for the leg that was lost (N1)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    order = [first, 'STP' if first == 'LMT' else 'LMT']
    try:
        placed = dict(zip(order, await _alternatives_of_one_group(stack, order)))
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        caplog.set_level(logging.ERROR)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'REJECTED' in result.error
        (working,) = broker.working(audit())                      # the leg re-placed last
        assert working.order_type == order[1] and working.oca_group == '' and working.quantity == 100.0
        lost_id = placed[order[0]]
        assert f'Previous protective order(s) re-placed as [{working.order_id}].' in result.error
        assert f'PREVIOUS PROTECTION [{lost_id}] WAS CANCELLED AND COULD NOT BE RESTORED' in result.error
        # every id the reply calls re-placed is working; the one it re-placed and lost is not among them
        again = [s for s in broker.sent if s.order_type == order[0]][-1]
        assert broker.status(again.order_id) == 'Cancelled' and again.order_id != lost_id
        assert not names_order(result.error, again.order_id)
        assert [record for record in caplog.records
                if f'order {lost_id} was re-placed as {again.order_id} and then CANCELLED again' in record.getMessage()]
        # read by the restore: nothing is on record, and a later refused request finds nothing
        assert _record(stack) == []
        sent = len(broker.sent)
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')        # no stop price
        assert not later.is_success() and _sent(stack, sent) == [] and len(broker.working(audit())) == 1
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_two_exits_that_fit_are_both_put_back_and_none_is_called_lost(tmp_path):
    """The control: a stop for 60 and a take-profit for 40 fit in 100 shares, before and
    after. Both go back, the reply lists both, nothing is reported lost."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', '')
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
        assert not result.is_success() and 'COULD NOT BE RESTORED' not in result.error
        assert _exits(stack) == sorted(before.values(), key=str)
        assert all(names_order(result.error, s.order_id) for s in broker.working(audit()))
        assert _record(stack) == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_three_alternatives_put_back_one_after_the_other_leave_one_and_the_reply_counts_two_lost(tmp_path):
    """Three alternatives of one group - a stop, a take-profit and a trailing stop, 100
    shares each. Put back as independent orders, the second cancels the first and the third
    cancels the second: TWO of the restore's own re-placements are cancelled again, by two
    different passes through the chokepoint. Both are on the record when the restore reads
    it - a record reset on every pass would hold only the last, and the reply would call
    the first one re-placed."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id, target_id, trail_id = await _alternatives_of_one_group(stack, ['STP', 'LMT', 'TRAIL'])
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())     # the replacement

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'REJECTED' in result.error
        (working,) = broker.working(audit())
        assert (working.order_type, working.trailing_percent, working.quantity) == ('TRAIL', 4.5, 100.0)
        assert working.order_id not in (stop_id, target_id, trail_id)
        assert f'Previous protective order(s) re-placed as [{working.order_id}].' in result.error
        assert (f'PREVIOUS PROTECTION [{stop_id}, {target_id}] WAS CANCELLED AND COULD NOT BE RESTORED'
                in result.error)
        # sent after the three legs and the replacement: the three re-placements, of which the
        # two that were cancelled again are not called re-placed
        put_back = broker.sent[4:]
        assert [(s.order_type, broker.status(s.order_id)) for s in put_back] == [
            ('STP', 'Cancelled'), ('LMT', 'Cancelled'), ('TRAIL', 'Submitted')]
        assert not any(names_order(result.error, s.order_id) for s in put_back[:2])
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


def _refused_and_still_counted(broker):
    """A replacement that is REJECTED for `protect` and still live for everything else: its
    status is ``ValidationError`` with a hard validation message (321 "Missing order
    exchange", the shape of tests/test_protect_acceptance.py). The verdict `protect` waits for
    reads that as a rejection of an order that never worked (``order_acceptance.classify``);
    it is not one of the statuses that end an order, so until something cancels it the order
    still counts as a working reduction of its 100 shares for reduction coordination. (Which
    notices leave an order alive is the owner's decision N3; this is the code as it stands.)"""
    return broker.reject(status='ValidationError', code=321,
                         message="Error validating request.-'PlaceOrder(3)' : cause - Missing order exchange")


@pytest.mark.asyncio
async def test_a_restore_that_cancels_an_order_it_had_not_placed_says_so_and_leaves_nothing_behind(tmp_path, caplog):
    """The operator's stop for 100 is working; a trailing stop for 100 replaces it and is
    refused with a validation error. The stop is put back - and to make room for it,
    coordination cancels the one order of the caller's that is in its way: the refused
    trailing stop itself, which still counted as working. That cancel is the restore's own
    doing, though not of an order it had placed, so no id moves from "re-placed" to "lost";
    it is said, at WARNING, and it is read by the restore, not left on record.

    Left there, a later request refused before the chokepoint - for another instrument -
    put the REJECTED trailing stop back, and that re-placement cancelled the stop which had
    just been restored: four orders and three cancels for two requests, and the position
    behind an order the broker had already refused once. Here: three orders, two cancels,
    and the stop is what is working."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _refused_and_still_counted(broker))
        caplog.set_level(logging.WARNING)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        (trail,) = [s for s in broker.sent if s.order_type == 'TRAIL']
        (back,) = broker.working(audit())
        assert not result.is_success()
        assert f'IB REJECTED protective TRAIL SELL 100 AUDIT (order {trail.order_id})' in result.error
        assert 'Missing order exchange' in result.error
        assert f'Previous protective order(s) re-placed as [{back.order_id}].' in result.error
        assert 'COULD NOT BE RESTORED' not in result.error
        assert (back.order_type, back.quantity, back.aux_price) == ('STP', 100.0, 8.25)
        assert back.order_id not in (stop_id, trail.order_id)
        # the cancel the restore caused: of the refused replacement, and nothing else
        assert broker.cancels == [stop_id, trail.order_id] and broker.status(trail.order_id) == 'Cancelled'
        (line,) = _logged(caplog, logging.WARNING, 'which this restore had not placed')
        assert f'cancelled working order {trail.order_id} (TRAIL SELL)' in line
        assert _logged(caplog, logging.ERROR, 'CANCELLED again') == []          # nothing it re-placed was lost
        assert _record(stack) == [] and _lock_is_free(stack)

        # a later request, refused before the chokepoint: nothing is sent for the record of
        # that cancel, and the restored stop stays where it is
        caplog.clear()
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')        # no stop price
        assert not later.is_success() and 'structurally malformed' in later.error
        assert not names_order(later, trail.order_id) and 're-placed' not in later.error
        assert [(s.order_type, s.action, s.quantity) for s in broker.sent] == [
            ('STP', 'SELL', 100.0), ('TRAIL', 'SELL', 100.0), ('STP', 'SELL', 100.0)]
        assert broker.cancels == [stop_id, trail.order_id]
        assert [s.order_id for s in broker.working(audit())] == [back.order_id] and broker.working(other()) == []
        assert _never_accounted_for(caplog) == []
    finally:
        stack.close()


# the replacement the broker refuses -> does the restore's own re-placement cancel it
REFUSED_REPLACEMENTS = {
    'ended-by-the-broker': (lambda broker: broker.reject(), False),
    'refused-and-still-counted': (_refused_and_still_counted, True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('replacement', list(REFUSED_REPLACEMENTS))
async def test_a_restore_that_cannot_read_what_it_cancelled_still_says_what_it_put_back(
        tmp_path, caplog, replacement):
    """The restore's last step reads the record of what its own re-placements cancelled. It
    is extra information on a reply that is already known - the stop IS back - so when that
    read fails the reply still says so: "re-placed as [n]", with n working. An exception out
    of the restore would have replaced that reply with one that tells the operator the stop
    is gone.

    What could not be read is not acted on afterwards either. When the re-placement had
    cancelled the refused replacement, that cancel is still on record: the next workflow
    throws it away with one ERROR line and re-places nothing for it."""
    verdict, cancels_the_replacement = REFUSED_REPLACEMENTS[replacement]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader, broker = stack.trader, stack.broker
    try:
        stop_id = await _protect(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', verdict(broker))
        read, restore, restoring = trader.executioner.pop_displaced, trader._restore_displaced, []

        def unreadable_inside_the_restore():
            if restoring:
                raise RuntimeError('the record cannot be read')
            return read()

        async def watched_restore(displaced):
            restoring.append(len(displaced))
            try:
                return await restore(displaced)
            finally:
                restoring.clear()

        trader.executioner.pop_displaced = unreadable_inside_the_restore
        trader._restore_displaced = watched_restore
        caplog.set_level(logging.ERROR)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        (trail,) = [s for s in broker.sent if s.order_type == 'TRAIL']
        (back,) = broker.working(audit())
        assert not result.is_success()
        assert f'IB REJECTED protective TRAIL SELL 100 AUDIT (order {trail.order_id})' in result.error
        assert result.error.endswith(f' Previous protective order(s) re-placed as [{back.order_id}].')
        assert (back.order_type, back.quantity, back.aux_price) == ('STP', 100.0, 8.25)
        assert 'the record cannot be read' not in result.error and 'NOT re-placed' not in result.error
        assert _logged(caplog, logging.ERROR, 'could not read what restoring the displaced protective orders cancelled')
        assert broker.cancels == [stop_id] + ([trail.order_id] if cancels_the_replacement else [])
        assert _record(stack) == ([('AUDIT', trail.order_id)] if cancels_the_replacement else [])
        assert _lock_is_free(stack)

        # the next request is served; what the restore could not read is thrown away, not re-placed
        del trader.executioner.pop_displaced, trader._restore_displaced
        caplog.clear()
        sent = len(broker.sent)
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')        # no stop price
        assert not later.is_success() and 'structurally malformed' in later.error
        assert _sent(stack, sent) == [] and not names_order(later, trail.order_id)
        assert [s.order_id for s in broker.working(audit())] == [back.order_id]
        thrown_away = _never_accounted_for(caplog)
        assert len(thrown_away) == (1 if cancels_the_replacement else 0)
        assert all(f'(order {trail.order_id})' in line.getMessage() for line in thrown_away)
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 5. A position-crossing order is ONE placement, in two passes (BUG-55)
# ---------------------------------------------------------------------------

SMALL_BOOKS = {                                            # the caller's exits on 3 shares
    'one-exit': [('STP', 3, {'aux_price': 8.25})],
    'two-exits': [('STP', 2, {'aux_price': 8.25}), ('LMT', 1, {'limit_price': 12.5})],
}
CROSSING_DOORS = {
    'direct': lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=5, limit_price=None, market_order=True,
        client_intent_id='crossing'),
    'approve': lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', 5, MARKET, algo_name=OPERATOR, client_intent_id='crossing'),
}
# what becomes of the opening half (SELL 2), which is the SECOND pass through the chokepoint
OPENING_HALVES = ('placed', 'no-order-id', 'receipt-lost')


@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(SMALL_BOOKS))
@pytest.mark.parametrize('opening', OPENING_HALVES)
@pytest.mark.parametrize('door', list(CROSSING_DOORS))
async def test_a_position_crossing_order_names_what_its_reduction_cancelled_whatever_becomes_of_the_opening_half(
        tmp_path, door, opening, book):
    """SELL 5 against 3 held, the operator's exits working, the real risk gate letting the
    opening 2 through. The reduction of 3 cancels the exits and goes out; then the opening
    half passes through the chokepoint as well - and is placed, or gets no order id there,
    or loses its receipt. In every case the reply names EVERY exit the reduction cancelled.
    Until BUG-55 was repaired the second pass reset the record and the reply named none."""
    stack = staged_stack(tmp_path, held=3, other_held=50, gate=True)
    broker = stack.broker
    try:
        before = {}
        for order_type, quantity, price in SMALL_BOOKS[book]:
            placed = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type, **price)
            assert placed.is_success(), placed.error
            before[placed.obj.order.orderId] = (order_type, quantity)
        if opening == 'no-order-id':
            broker.no_order_id(nth=2)                       # the reduction gets its id, the opening half none
        elif opening == 'receipt-lost':
            broker.lose_receipt(lambda sent: sent.order_type == 'MKT' and sent.quantity == 2.0)

        result = await CROSSING_DOORS[door](stack)

        outcome = result.execution_outcome if result.is_success() else result.obj
        assert outcome['reduction']['status'] == 'SUBMITTED'
        assert outcome['opening']['status'] == {'placed': 'SUBMITTED', 'no-order-id': 'REJECTED',
                                                'receipt-lost': 'UNKNOWN'}[opening]
        assert _sent(stack, len(before)) == [('AUDIT', 'MKT', 'SELL', 3.0)] + (
            [('AUDIT', 'MKT', 'SELL', 2.0)] if opening == 'placed' else [])
        assert sorted(broker.cancels) == sorted(before)
        assert len(result.warnings) == len(before)
        for order_id, (order_type, quantity) in before.items():
            (line,) = [line for line in result.warnings if f'(order {order_id})' in line]
            assert f'cancelled working {order_type} SELL {quantity:g} AUDIT' in line
        assert 'Working exit' not in str(result.error)       # the reduction WAS placed: warnings, not a failure note
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(CROSSING_DOORS))
async def test_a_position_crossing_order_that_cancelled_nothing_names_nothing(tmp_path, door):
    """The control: no working exit, both halves placed, no warning."""
    stack = staged_stack(tmp_path, held=3, other_held=50, gate=True)
    try:
        result = await CROSSING_DOORS[door](stack)
        assert result.is_success(), result.error
        assert _sent(stack) == [('AUDIT', 'MKT', 'SELL', 3.0), ('AUDIT', 'MKT', 'SELL', 2.0)]
        assert not result.warnings and stack.broker.cancels == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 6. A request that waited for the order lock is a placement of its own
# ---------------------------------------------------------------------------

def _watch_the_start(trader):
    """What the order lock looked like at the instant an expressive placement was entered:
    one (the task that owned the lock, the task making the call) for every call from now on.
    Nothing suspends between this note and the placement's own look at the owner."""
    starts, place = [], trader.place_expressive_order

    async def watched(*args, **kwargs):
        starts.append((trader._order_lock_owner, asyncio.current_task()))
        return await place(*args, **kwargs)

    trader.place_expressive_order = watched
    return starts


async def _another_task_takes_the_order_lock(trader):
    """A workflow in a task of its own that has the order lock and keeps it until it is told
    to let go. Returns (the task, the event that lets go)."""
    taken, let_go = asyncio.Event(), asyncio.Event()

    async def workflow():
        async with trader.serialized_orders():
            taken.set()
            await let_go.wait()

    task = asyncio.create_task(workflow())
    await taken.wait()
    assert trader._order_lock_owner is task
    return task, let_go


async def _until(condition, task, what):
    """Give the event loop one turn at a time until ``condition()`` holds. Every turn is
    looked at, so the state is seen in the turn it comes about; a task that ends first, or
    five seconds of waiting, is a failure of the test's premise, not a hang."""
    deadline = asyncio.get_running_loop().time() + 5.0
    while not condition():
        assert not task.done() and asyncio.get_running_loop().time() < deadline, what
        await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['placed'] + list(FAILURES))
@pytest.mark.parametrize('door', list(EXPRESSIVE_DOORS))
async def test_an_expressive_close_that_waited_for_the_lock_accounts_for_what_it_cancelled(
        tmp_path, caplog, door, outcome):
    """The RPC server runs every request in a task of its own and the order lock is held
    across waits (the journal, the broker), so an approve, an executor's close or an
    emergency close routinely ARRIVES while another task owns the lock. It waits; when it
    gets the lock it is the outermost call of a placement of its own, and it accounts for
    what it cancelled like any other: every exit named - warnings when the close went out,
    the one sentence when it did not - nothing left on record, nothing for the next request
    to throw away.

    Only a call made by the task that ALREADY owns the lock is a half of a
    position-crossing order, which leaves the report to its outer call. Told apart by "the
    lock has an owner" alone, this close was taken for such a half: it answered as if it had
    cancelled nothing and left its record to whoever came next (BUG-05 again, with a busy
    server as the only condition)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader, broker = stack.trader, stack.broker
    put_back = _puts_back(door, outcome, OPERATOR)
    try:
        before = await _place_book(stack, 'two-exits', OPERATOR)
        if outcome != 'placed':
            _fail_the_close(broker, outcome)
        other_task, let_go = await _another_task_takes_the_order_lock(trader)
        starts = _watch_the_start(trader)
        caplog.set_level(logging.ERROR)

        request = asyncio.create_task(EXPRESSIVE_DOORS[door](stack, OPERATOR))
        await _until(lambda: starts, request, 'the close never reached the expressive path')

        # the hand-over: the close was made by one task while ANOTHER owned the order lock,
        # and it is waiting - it has touched nothing
        assert starts == [(other_task, request)] and other_task is not request
        assert trader._order_lock_owner is other_task and not request.done()
        assert broker.cancels == [] and len(broker.sent) == len(before)

        let_go.set()
        result = await request
        await other_task

        cancelled = [order_id for order_id in broker.cancels if order_id in before]
        assert sorted(cancelled) == sorted(before)
        if outcome == 'placed':
            assert result.is_success(), result.error
            assert len(result.warnings) == len(before)
            assert all(names_order(result.warnings, order_id) for order_id in before)
        elif put_back:
            # the operator's approve the broker rejected accounts for them by putting them
            # back (owner decision 4 of 2026-12-13): both are working again and the reply
            # lists the orders they were re-placed as
            assert not result.is_success() and not result.warnings
            assert _exits(stack) == sorted(before.values(), key=str)
            assert result.error.endswith(' Previous protective order(s) re-placed as '
                                         f'{sorted(s.order_id for s in broker.working(audit()))}.')
            assert result.not_submitted is FAILURES[outcome][2]
        else:
            assert not result.is_success() and not result.warnings
            assert str(result.error).count(' Working exit order(s) ') == 1
            assert f' Working exit order(s) {cancelled} were CANCELLED to make room for this placement' in result.error
            assert result.not_submitted is FAILURES[outcome][2]
        assert starts == [(other_task, request)]                  # one call: no half of anything
        assert _record(stack) == [] and _lock_is_free(stack)

        # the request after it has nothing to throw away, and sends nothing
        sent = len(broker.sent)
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')        # no stop price
        assert not later.is_success() and 'structurally malformed' in later.error
        assert _sent(stack, sent) == [] and not any(names_order(later, order_id) for order_id in before)
        assert _never_accounted_for(caplog) == []
    finally:
        stack.close()


# What owns the order lock when the cover arrives: another request, in the task the RPC server
# gave it -> (the request, the order it puts at the broker for AUDIT; None: it is no placement).
OTHER_REQUESTS = {
    'a-direct-close': (lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True),
        ('AUDIT', 'MKT', 'SELL', 100.0)),
    'a-protect': (lambda stack: stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5),
                  ('AUDIT', 'TRAIL', 'SELL', 100.0)),
    'an-approve': (lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 100, MARKET, algo_name=OPERATOR),
                   ('AUDIT', 'MKT', 'SELL', 100.0)),
    'an-emergency-close': (lambda stack: stack.api.emergency_close_position(
        audit().conId, 100.0, OPERATOR, 'emergency:audit'), ('AUDIT', 'MKT', 'SELL', 100.0)),
    'an-intent-scoped-snapshot': (lambda stack: stack.api.execution_snapshot('an-earlier-intent'), None),
}
COVERS = {
    'approve': lambda stack: stack.api.place_expressive_order(
        other(), 'BUY', 50, MARKET, algo_name=OPERATOR, client_intent_id='the-cover'),
    'emergency': lambda stack: stack.api.emergency_close_position(other().conId, 50.0, OPERATOR, 'the-cover'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(COVERS))
@pytest.mark.parametrize('held_by', list(OTHER_REQUESTS))
async def test_two_requests_at_once_each_account_for_the_exits_they_cancelled_themselves(
        tmp_path, caplog, held_by, door):
    """The same with real requests on both sides, as the server sees them: 100 AUDIT held
    with the operator's stop, 50 OTHER short with the operator's buy stop. One request is
    already under way - a direct close of AUDIT, a `protect` that replaces its stop, an
    approve, an emergency close, or an intent-scoped snapshot, which takes the order lock
    without placing anything - when a cover of OTHER arrives through the expressive path.

    Each reply names the exit ITS request cancelled and nothing of the other's; each stop is
    cancelled once; the record is empty when both are done and the request after them
    throws nothing away. (Found on the real stack with a direct close beside an approve: the
    cover answered with no warnings and left the buy stop on record.)"""
    the_other_request, its_order = OTHER_REQUESTS[held_by]
    stack = staged_stack(tmp_path, held=100, other_held=-50)
    trader, broker = stack.trader, stack.broker
    try:
        audit_stop = await _protect(stack)
        buy_stop = await stack.api.place_standalone_order(other(), 'BUY', 50, 'STP', aux_price=23.5)
        assert buy_stop.is_success(), buy_stop.error
        cover_stop = buy_stop.obj.order.orderId
        caplog.set_level(logging.ERROR)

        first = asyncio.create_task(the_other_request(stack))
        # it takes the order lock in its first turn and then waits, inside it, for its journal.
        # A DIRECT order's placement is a task of its own since D42 (its handler answers at the
        # placement deadline and the placement runs on): that task, which the request started in
        # its first turn, is the one that owns the lock - not the request's own.
        direct = held_by == 'a-direct-close'
        await _until(lambda: trader._order_lock_owner is not None if direct else trader._order_lock_owner is first,
                     first, 'the other request never took the order lock')
        holder = trader._order_lock_owner
        assert (holder is first) is not direct
        assert broker.cancels == [] and len(broker.sent) == 2
        starts = _watch_the_start(trader)
        second = asyncio.create_task(COVERS[door](stack))
        first_reply, cover = await asyncio.gather(first, second)

        # the hand-over: the cover was made while the other request's task owned the order lock
        assert starts == [(holder, second)]
        # the cover names the buy stop it cancelled, and nothing of AUDIT's
        assert cover.is_success(), cover.error
        (line,) = cover.warnings
        assert f'cancelled working STP BUY 50 OTHER stop 23.5 (order {cover_stop})' in line
        assert not names_order(cover, audit_stop)
        # the other request: its own stop, and nothing of OTHER's
        if its_order is None:
            assert first_reply['orders_complete'] is True and broker.status(audit_stop) == 'Submitted'
        else:
            assert first_reply.is_success(), first_reply.error
            (line,) = first_reply.warnings
            assert f'cancelled working STP SELL 100 AUDIT stop 8.25 (order {audit_stop})' in line
            assert not names_order(first_reply, cover_stop)
        # at the broker: what each asked for, in the order they held the lock; each stop cancelled once
        assert _sent(stack, 2) == ([its_order] if its_order else []) + [('OTHER', 'MKT', 'BUY', 50.0)]
        assert broker.cancels == ([audit_stop] if its_order else []) + [cover_stop]
        assert _record(stack) == [] and _lock_is_free(stack)

        # the request after them has nothing to throw away, and sends nothing
        sent = len(broker.sent)
        later = await stack.api.place_standalone_order(other(), 'BUY', 10, 'STP')         # no stop price
        assert not later.is_success() and 'structurally malformed' in later.error
        assert _sent(stack, sent) == [] and not names_order(later, cover_stop) and not names_order(later, audit_stop)
        assert _never_accounted_for(caplog) == []
    finally:
        stack.close()
