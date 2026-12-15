"""The direct path accounts for a failed close itself - under its lock, and truthfully.

`mmr close` / `sell` reach the broker through ``TraderServiceApi.place_order_simple`` ->
``Trader.place_order_simple``. A close cancels the operator's own working exits to make
room for itself (reduction coordination). BUG-30 was what the reply said when the close
then failed:

  * the exits were accounted for by the RPC wrapper, after ``Trader.place_order_simple``
    had returned and released the order lock;
  * the wrapper keyed on ``not_submitted``, which a failed direct order could never
    carry - its refusal leaves ``Trader._run_order_intent`` as an exception, and that arm
    never set the flag - so every failure, a clean refusal included, was told that the
    cancelled exits "were NOT re-placed because its outcome is unknown".

The part of it that has one answer is repaired here:

  1. ``Trader.place_order_simple`` reads the record of what its order cancelled before it
     releases the order lock, and hands the outcome to the wrapper: the list for a placed
     order (the reply's warnings), an empty list for a failed one, whose error already
     carries the sentence;
  2. a refusal that reserved no broker order says so (``not_submitted``), on the direct
     path as on the others - and never after a send that may have gone out;
  3. the sentence says the outcome is unknown only when it is.

What is NOT repaired, on purpose: nothing is put back. Whether a cleanly refused close
restores the exits it cancelled is the owner's decision N1; this path names them. The
wrapper's old branch that could re-place them is still there for a trader that hands
nothing over (one without a durable journal) and is shown below never to be entered
with a durable one.

Real stack: tests/staged_broker.py for the book, tests/in_memory_journal_world.py for
storage trouble.
"""
import asyncio
from unittest.mock import MagicMock

import pytest

from in_memory_journal_world import (
    HEALTHY, NO_CLAIM, NO_EXIT_RESERVATION, NO_RESERVATION, UNREACHABLE, desk, stock)
from review.test_review_order_contract import _stock, _trader
from staged_broker import audit, names_order, other, staged_stack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.submission_outcome import KINDS, classify_submission, deferral_text
from trader.trading.trading_runtime import _is_transient_refusal

SHORT = (' were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
         'and re-protect AUDIT if it is still held.')
UNKNOWN_OUTCOME = (' were CANCELLED to make room for this placement and were NOT re-placed because its outcome '
                   'is unknown: check `mmr orders` and re-protect AUDIT if it is still held.')

BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 8.25})],
    'two-exits': [('STP', 60, {'aux_price': 8.25}), ('LMT', 40, {'limit_price': 12.5})],
}


def _sent(stack, start=0):
    return [(s.symbol, s.order_type, s.action, s.quantity) for s in stack.broker.sent[start:]]


def _record(stack):
    return [(contract.symbol, order.orderId) for contract, order, _remaining
            in stack.trader.executioner.__dict__.get('_displaced', [])]


def _lock_is_free(stack):
    lock = stack.trader._order_lock
    return stack.trader._order_lock_owner is None and (lock is None or not lock.locked())


async def _place_book(stack, book):
    placed = []
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type, **price)
        assert result.is_success(), result.error
        placed.append(result.obj.order.orderId)
    assert stack.broker.cancels == []
    return placed


def _close(stack, quantity=100, intent='the-close'):
    return stack.api.place_order_simple(audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None,
                                        market_order=True, client_intent_id=intent)


def _position_gone_when_the_cancel_lands(stack):
    """The operator's exits are cancelled for the close - and by the time the position is
    read again it is flat (the rest was sold elsewhere in that moment). Coordination has
    touched the book and can no longer place: an UNKNOWN verdict that reserved nothing."""
    cancel = stack.trader.client.ib.cancelOrder.side_effect

    def cancel_and_go_flat(order):
        trade = cancel(order)
        stack.broker.hold(audit(), 0)
        return trade

    stack.trader.client.ib.cancelOrder.side_effect = cancel_and_go_flat


# failure -> (set it up, journal status, orders reserved, the trader states nothing was sent, the sentence)
FAILURES = {
    # (No order id to be had was the first row until it was asked BEFORE the first cancel -
    # owner decision 4: that refusal cancels nothing now and has no exit to name. Its place is
    # taken by another failure that follows the cancel and reserves nothing.)
    'position-unreadable-after-the-cancel': (
        lambda stack: stack.broker.position_unreadable_after_cancel(), 'RETRYABLE', 0, True, SHORT),
    'position-gone-after-the-cancel': (_position_gone_when_the_cancel_lands, 'RETRYABLE', 0, True, SHORT),
    'receipt-lost': (lambda stack: stack.broker.lose_receipt(lambda sent: sent.order_type == 'MKT'),
                     'UNKNOWN', 1, False, UNKNOWN_OUTCOME),
    'receipt-lost-order-arrived': (
        lambda stack: stack.broker.lose_receipt(lambda sent: sent.order_type == 'MKT', reaches_broker=True),
        'UNKNOWN', 1, False, UNKNOWN_OUTCOME),
}


# ---------------------------------------------------------------------------
# 1. What a failed direct close says, and that it places nothing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('failure', list(FAILURES))
async def test_a_failed_direct_close_states_what_it_knows_and_names_every_exit_it_cancelled(tmp_path, failure, book):
    """The operator's exits are working on 100 shares; `mmr close` cancels them and fails.

      failed before anything was reserved     the trader states it (not_submitted), and the
      (the position unreadable, or gone,      sentence does not call the outcome unknown
      at the re-count)
      no receipt for the send                 nothing is stated, and the sentence says the
                                              outcome is unknown - it is

    Either way ONE sentence lists every cancelled order, the reply carries the intent it
    was filed under, and nothing is placed for the cancelled exits (N1)."""
    arrange, status, reserved, states_not_sent, sentence = FAILURES[failure]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book)
        arrange(stack)

        result = await _close(stack)

        assert not result.is_success()
        assert broker.cancels == before and all(broker.status(order_id) == 'Cancelled' for order_id in before)
        assert str(result.error).count(' Working exit order(s) ') == 1
        assert result.error.endswith(f' Working exit order(s) {before}{sentence}')
        assert ('unknown' in result.error.split(' Working exit order(s) ')[1]) is (not states_not_sent)
        assert all(names_order(result, order_id) for order_id in before) and not result.warnings
        # the trader's statements
        assert result.not_submitted is states_not_sent
        assert result.client_intent_id == 'the-close'
        row = stack.journal('the-close')
        assert (row['status'], len(row['orders'])) == (status, reserved)
        assert result.error.startswith(f'{status}: intent the-close: ')
        # nothing is placed for the cancelled exits, whatever the trader stated
        arrived = [('AUDIT', 'MKT', 'SELL', 100.0)] if failure == 'receipt-lost-order-arrived' else []
        assert _sent(stack, len(before)) == arrived
        assert [s.order_type for s in broker.working(audit())] == [order_type for _s, order_type, _a, _q in arrived]
        assert broker.working(other()) == [] and _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', list(FAILURES))
async def test_a_failed_direct_close_is_read_the_same_with_and_without_its_sentence(tmp_path, failure):
    """The direct path's replies are not what the executor files (it goes through approve),
    but they are read by people and by the SDK's callers the same way. The sentence about
    cancelled exits changes no reading of the failure it is appended to: the trader's
    RETRYABLE-or-REJECTED rule, the UNKNOWN marker, a deferral, and the executor's own
    classification of the text for an open, a close and a stop."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _place_book(stack, 'two-exits')
        FAILURES[failure][0](stack)
        result = await _close(stack)
        without = result.error[:result.error.index(' Working exit order(s) ')]

        def readings(text):
            return (_is_transient_refusal(text), 'UNKNOWN:' in text, deferral_text(text) is not None,
                    tuple(classify_submission(kind, True, False, text, result.not_submitted, False)
                          for kind in KINDS))

        assert stack.journal('the-close')['error'] in without
        assert readings(result.error) == readings(without)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', list(FAILURES))
async def test_the_sentence_follows_the_failure_of_a_direct_close_after_one_full_stop(tmp_path, failure):
    """One sentence each: the reply is the failure as the trader filed it - its status, the
    intent, the error in the journal row - a full stop, and the sentence about the exits.
    Nothing else is added and the two are never run together."""
    _arrange, status, _reserved, _states_not_sent, sentence = FAILURES[failure]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, 'two-exits')
        FAILURES[failure][0](stack)
        result = await _close(stack)
        row = stack.journal('the-close')
        assert row['error'] and not row['error'].endswith('.')
        assert result.error == f"{status}: intent the-close: {row['error']}. Working exit order(s) {before}{sentence}"
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['placed', 'refused'])
async def test_an_answer_that_is_not_a_list_is_no_record_for_a_direct_order(tmp_path, outcome):
    """``pop_displaced`` answers with a list. Anything else - in practice the Mock a test
    double answers every call with, which is truthy and iterates as empty - is no record:
    a placed order carries no warnings and a refused one says nothing about exits. Read as
    one, it put "Working exit order(s) [] were CANCELLED" on the refusal."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stack.trader.executioner.pop_displaced = lambda: MagicMock()
        if outcome == 'refused':
            stack.broker.no_order_id()
        result = await _close(stack)
        assert result.is_success() is (outcome == 'placed')
        assert not result.warnings and 'Working exit' not in str(result.error)
        assert result.not_submitted is (outcome == 'refused')
        assert _sent(stack) == ([('AUDIT', 'MKT', 'SELL', 100.0)] if outcome == 'placed' else [])
        assert _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
async def test_a_direct_close_that_goes_out_names_what_it_cancelled_as_warnings(tmp_path, book):
    """The success side is what it was: one line per cancelled exit in the warnings. The
    list now reaches the wrapper from the trader, read under the lock."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, book)
        result = await _close(stack)
        assert result.is_success(), result.error
        assert len(result.warnings) == len(before) and all(names_order(result, order_id) for order_id in before)
        assert result.not_submitted is False and result.client_intent_id == 'the-close'
        assert _sent(stack, len(before)) == [('AUDIT', 'MKT', 'SELL', 100.0)] and _record(stack) == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_refused_direct_order_that_cancelled_nothing_says_nothing_about_exits(tmp_path):
    """The controls: an open refused by the missing gate, a close deferred behind another
    owner's stop, a malformed order. Each states that nothing was sent; none mentions an
    exit, and none touches the other owner's stop."""
    stack = staged_stack(tmp_path, held=100, other_held=0)
    broker = stack.broker
    try:
        theirs = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                        order_ref='orb_someone_else')
        assert theirs.is_success()
        requests = {
            'an-open': stack.api.place_order_simple(
                other(), 'BUY', equity_amount=None, quantity=5, limit_price=None, market_order=True,
                client_intent_id='an-open'),
            'a-deferred-close': _close(stack, intent='a-deferred-close'),
            'a-malformed-order': stack.api.place_order_simple(
                audit(), 'SELL', equity_amount=None, quantity=0, limit_price=None, market_order=True,
                client_intent_id='a-malformed-order'),
        }
        for intent, request in requests.items():
            result = await request
            assert not result.is_success(), intent
            assert 'Working exit' not in str(result.error) and not result.warnings, intent
            assert result.not_submitted is True and result.client_intent_id == intent
            assert stack.journal(intent)['orders'] == []
        assert 'DEFERRED:' in str(stack.journal('a-deferred-close')['error'])
        assert stack.journal('a-deferred-close')['status'] == 'RETRYABLE'
        assert broker.cancels == [] and len(broker.sent) == 1 and _record(stack) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. Where the record is read: under the lock, by the trader, once
# ---------------------------------------------------------------------------

def _watch_the_accounting(stack):
    """Record every read of the displaced record and every call of the two accounting
    functions, with whether the calling task held the order lock at that moment."""
    trader = stack.trader
    seen = dict(reads=[], accounts=[], restores=[])

    def holds_the_lock():
        return trader._order_lock_owner is asyncio.current_task()

    read = trader.executioner.pop_displaced

    def watched_read():
        record = read()
        seen['reads'].append((holds_the_lock(), len(record)))
        return record

    account = trader._account_for_displaced

    async def watched_account(displaced, symbol, **kwargs):
        seen['accounts'].append((holds_the_lock(), [order.orderId for _c, order, _r in displaced], kwargs))
        return await account(displaced, symbol, **kwargs)

    async def no_restore(displaced):
        seen['restores'].append([order.orderId for _c, order, _r in displaced])
        raise AssertionError('a direct order re-placed a cancelled exit')

    trader.executioner.pop_displaced = watched_read
    trader._account_for_displaced = watched_account
    trader._restore_displaced = no_restore
    return seen


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', list(FAILURES) + ['placed'])
async def test_a_direct_order_is_accounted_for_by_the_trader_while_it_holds_the_order_lock(tmp_path, failure):
    """Every read of the record that a direct order causes happens while the placing task
    holds the order lock: the discard at the start, the trader's own read at the end. The
    RPC wrapper does not read the executioner's record at all - it is handed the outcome -
    and the branch of it that could re-place a cancelled exit is never entered: the one
    accounting call is the trader's, with restore=False, and nothing is re-placed."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, 'two-exits')
        if failure != 'placed':
            FAILURES[failure][0](stack)
        seen = _watch_the_accounting(stack)

        result = await _close(stack)

        assert result.is_success() is (failure == 'placed')
        assert seen['reads'] == [(True, 0), (True, 2)]            # the discard found nothing; the trader its own
        assert seen['restores'] == []
        if failure == 'placed':
            assert seen['accounts'] == []
        else:
            known = FAILURES[failure][3]
            assert seen['accounts'] == [(True, before, dict(restore=False, **({'outcome_known': True} if known else {})))]
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_request_waiting_for_the_lock_finds_nothing_of_the_failed_close_before_it(tmp_path):
    """Two requests at once: a close of AUDIT that cancels the stop and is refused, and -
    queued behind it on the order lock - a refused `protect` of OTHER. The second takes the
    lock the moment the first lets go of it. It finds no record, re-places nothing, and its
    reply names no order; the first reply carries the cancelled stop."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit')
        broker.position_unreadable_after_cancel()        # the close fails after its cancel; nothing is sent
        close, later = await asyncio.gather(
            _close(stack),
            stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', client_intent_id='later'))   # no stop price

        assert not close.is_success() and names_order(close, stop_id) and close.not_submitted is True
        assert not later.is_success() and 'structurally malformed' in later.error
        assert not names_order(later, stop_id) and 're-placed' not in later.error
        assert _sent(stack, 1) == [] and broker.working(audit()) == [] and _record(stack) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. A trader without a durable journal: the wrapper's own reading, report only
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['placed', 'send-fails'])
async def test_without_a_durable_journal_the_wrapper_reads_the_record_and_only_reports(outcome):
    """The review harness's lightweight trader has no database: no intent is claimed, so
    the trader can state nothing about what was sent and hands nothing over. The wrapper
    reads the record itself, as it always did. A placed close names the stop in its
    warnings; a failed one is told the stop is gone and that the outcome is unknown - and
    nothing is re-placed (there is no statement that would allow it)."""
    trader = _trader(held=100, gate_enabled=False)
    try:
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        if outcome == 'send-fails':
            place = trader.client.subscribe_place_order.side_effect

            async def fails_for_the_close(contract, order):
                if order.orderType == 'MKT':
                    raise ValueError('broker refused the request')
                return await place(contract, order)

            trader.client.subscribe_place_order.side_effect = fails_for_the_close

        async def no_restore(displaced):
            raise AssertionError('the wrapper re-placed a cancelled exit')

        trader._restore_displaced = no_restore
        result = await TraderServiceApi(trader).place_order_simple(
            _stock(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)

        stop_id = stop.obj.order.orderId
        if outcome == 'placed':
            assert result.is_success(), result.error
            (line,) = result.warnings
            assert f'cancelled working STP SELL 100 AUDIT stop 8 (order {stop_id})' in line
        else:
            assert not result.is_success() and result.not_submitted is False
            assert result.error.endswith(f' Working exit order(s) [{stop_id}]{UNKNOWN_OUTCOME}')
            assert [t.order.orderType for t in trader.placed if t.orderStatus.status == 'Submitted'] == []
        assert trader.executioner.pop_displaced() == []
    finally:
        trader.order_tracker.close(timeout=1)


# ---------------------------------------------------------------------------
# 4. "Nothing was sent" is never said after a send that may have gone out
# ---------------------------------------------------------------------------

STORAGE = (HEALTHY, NO_EXIT_RESERVATION, NO_RESERVATION, NO_CLAIM, UNREACHABLE)
BROKER = ('answers', 'has-no-order-id', 'loses-the-receipt')
# (what is asked, held): a close of part, a close of all, a cover, an order that crosses, an open
ASKED = {
    'close-of-part': ('SELL', 40, 100),
    'close-of-all': ('SELL', 100, 100),
    'cover': ('BUY', 30, -30),
    'crossing': ('SELL', 130, 100),
    'open': ('BUY', 5, 0),
}


def _arrange_the_broker(d, how):
    """Returns the list every ATTEMPTED send of this request is appended to - attempted,
    whether or not it came back."""
    attempts = []
    place = d.server.client.subscribe_place_order.side_effect

    async def watched(contract, order):
        attempts.append((order.action, float(order.totalQuantity)))
        if how == 'loses-the-receipt':
            raise ConnectionError('socket dropped during the send')
        return await place(contract, order)

    d.server.client.subscribe_place_order.side_effect = watched
    if how == 'has-no-order-id':
        d.server.client.ib.client.getReqId = lambda: -1
    return attempts


def _reserved_anywhere(d, intent):
    rows = []
    for journal in (d.server.server_order_journal(), d.memory):
        row = journal.get(intent) if journal is not None else None
        rows.extend(row['orders'] if row else [])
    return rows


@pytest.mark.asyncio
@pytest.mark.parametrize('asked', list(ASKED))
@pytest.mark.parametrize('broker', BROKER)
@pytest.mark.parametrize('storage', STORAGE)
async def test_a_direct_reply_never_says_nothing_was_sent_after_a_send_was_attempted(storage, broker, asked):
    """5 states of the journal x 3 answers of the broker x 5 orders. The safety direction
    of the flag, for every cell: when the reply states that nothing was sent, no send was
    attempted for the request and no order is reserved for it in EITHER journal. (Told
    "nothing was sent", a caller is free to send the order again beside one that may be
    working.)

    The cell that needed the second clause of the rule: an exit whose durable reservation
    cannot be written is reserved in memory instead; when its send then loses the receipt,
    the durable journal - the one the failure branch reads - holds no order for the intent.
    Read alone, that is a clean refusal."""
    action, quantity, held = ASKED[asked]
    with desk({100: held}) as d:
        await d.books_are_read()
        attempts = _arrange_the_broker(d, broker)
        with d.storage(storage):
            result = await d.simple(action, quantity, 'the-request', owner='global')

        reserved = _reserved_anywhere(d, 'the-request')
        if getattr(result, 'not_submitted', False):
            assert not result.is_success()
            assert attempts == [] and reserved == [], (
                f'{storage} / broker {broker} / {asked}: the reply states nothing was sent, after '
                f'{attempts} was attempted with {reserved} reserved: {result.error!r}')
        if attempts:
            assert result.is_success() or result.not_submitted is False
        # and the direction BUG-30 was about: a refusal on a healthy journal that reserved
        # nothing says so
        if storage == HEALTHY and not result.is_success() and not attempts and not reserved:
            assert result.not_submitted is True, result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('asked', ['close-of-part', 'close-of-all', 'cover'])
async def test_an_exit_reserved_in_memory_whose_receipt_is_lost_is_not_called_unsent(asked):
    """The cell above, alone and with its figures: the attempt, the reservation in memory,
    the durable row that holds a claim and no order - and a reply that does not say "not
    sent". (Until owner decision 71 the durable claim was finished here as a refusal,
    RETRYABLE or REJECTED with no order, and the next process granted the id again; it is
    left CLAIMED now, as on the approve and standalone paths.)"""
    action, quantity, held = ASKED[asked]
    with desk({100: held}) as d:
        await d.books_are_read()
        attempts = _arrange_the_broker(d, 'loses-the-receipt')
        with d.storage(NO_EXIT_RESERVATION):
            result = await d.simple(action, quantity, 'the-exit', owner='global')

        assert attempts == [(action, float(quantity))]
        assert [(order_id, side, size) for order_id, side, size, _is_exit in d.in_memory()] == [
            (1, action, float(quantity))]
        durable = d.server.server_order_journal().get('the-exit')
        assert durable['orders'] == [] and durable['status'] == 'CLAIMED'
        assert not result.is_success() and result.not_submitted is False
        assert 'UNKNOWN:' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('storage', [NO_CLAIM, UNREACHABLE])
async def test_an_exit_claimed_in_memory_and_refused_before_any_reservation_says_so(storage):
    """The other side of the same clause: when the journal in force IS the in-memory one
    from the start (the durable claim could not be made) and the exit is refused before
    anything was reserved, the reply states that nothing was sent - it is the journal that
    was read, and it holds no order."""
    with desk({100: 100}) as d:
        await d.books_are_read()
        attempts = _arrange_the_broker(d, 'has-no-order-id')
        with d.storage(storage):
            result = await d.simple('SELL', 40, 'the-exit', owner='global')
        assert not result.is_success() and attempts == [] and d.in_memory() == []
        assert result.not_submitted is True
        assert d.memory.get('the-exit')['status'] == 'REJECTED'


# ---------------------------------------------------------------------------
# 5. The intent a failure was filed under, and the same arm on the other path
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_refused_direct_order_sent_without_an_intent_id_names_the_intent_it_was_filed_under(tmp_path):
    """The CLI and the SDK send an intent id with every direct order. A caller that sends
    none still gets one - the trader claims the request under an id of its own - and until
    BUG-30 was repaired only the reply of a PLACED order carried it: a refusal filed
    REJECTED in the journal answered with no id, so its row could not be found from the
    reply.

    The refusal is "no order id to be had", which is known before anything is cancelled for
    the close (owner decision 4): the operator's stop is still working and the reply names
    no order. (It used to cancel the stop first, and named it.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        (stop_id,) = await _place_book(stack, 'one-exit')
        stack.broker.no_order_id()

        result = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)

        assert not result.is_success() and result.not_submitted is True
        assert result.client_intent_id.startswith('simple:') and result.client_intent_id in result.error
        row = stack.journal(result.client_intent_id)
        assert (row['status'], row['orders']) == ('REJECTED', [])
        assert stack.broker.cancels == [] and stack.broker.status(stop_id) == 'Submitted'
        assert not names_order(result, stop_id) and 'Working exit' not in str(result.error)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_approve_that_raises_before_any_order_was_reserved_says_nothing_was_sent(tmp_path):
    """The branch that files a failed direct order is the one any placement ends in when it
    RAISES instead of returning its refusal. An approve whose look at the position raises
    has reserved nothing and sent nothing: it says so, and names its intent, as a returned
    refusal always did."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        def unreadable(*args, **kwargs):
            raise RuntimeError('the position cannot be read')

        stack.trader.split_for_order = unreadable
        result = await stack.api.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='raised')

        assert not result.is_success() and 'the position cannot be read' in result.error
        assert result.not_submitted is True and result.client_intent_id == 'raised'
        row = stack.journal('raised')
        assert (row['status'], row['orders']) == ('REJECTED', [])
        assert stack.broker.sent == [] and stack.broker.cancels == [] and _lock_is_free(stack)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_crossing_approve_that_raises_after_its_reduction_went_out_does_not_say_so(tmp_path):
    """...and the same branch after an order WAS reserved: SELL 130 against 100 held, the
    reduction of 100 is at the broker, and the gate raises while it judges the opening 30.
    The failure is UNKNOWN - an order of this intent is out - and never "nothing was
    sent"; the stop the reduction cancelled is named."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    try:
        (stop_id,) = await _place_book(stack, 'one-exit')

        def the_gate_raises(*args, **kwargs):
            raise RuntimeError('the event store cannot be read')

        stack.trader.risk_gate.evaluate = the_gate_raises
        result = await stack.api.place_expressive_order(
            audit(), 'SELL', 130, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='crossing')

        assert not result.is_success() and result.error.startswith('UNKNOWN: intent crossing: ')
        assert result.not_submitted is False and result.client_intent_id == 'crossing'
        row = stack.journal('crossing')
        assert row['status'] == 'UNKNOWN' and len(row['orders']) == 1
        assert _sent(stack, 1) == [('AUDIT', 'MKT', 'SELL', 100.0)] and stack.broker.cancels == [stop_id]
        assert names_order(result, stop_id) and _record(stack) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 6. The bookkeeping itself fails: the reply survives it (BUG-224)
# ---------------------------------------------------------------------------
#
# After a direct order has been placed two pieces of bookkeeping still run before the reply
# leaves: the trader reads its record of cancelled exits, and the wrapper turns the list
# into the reply's warnings. Neither was guarded: had either failed, the caller of a close
# that WAS placed got an exception - an error for an order that is at the broker, which
# they might send again. Nothing known makes them fail; these tests make them.

NOT_LISTED = ('working exit order(s) may have been cancelled to make room for this order and could not be '
              'listed: check `mmr orders`')


def _the_read_fails(stack):
    def unreadable():
        raise RuntimeError('the record cannot be read')

    stack.trader.executioner.pop_displaced = unreadable


def _describing_fails(stack, monkeypatch):
    import trader.trading.executioner as executioner

    def undescribable(displaced):
        raise RuntimeError('the record cannot be described')

    monkeypatch.setattr(executioner, 'describe_displaced', undescribable)


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', ['the trader cannot read the record', 'the wrapper cannot describe it'])
async def test_a_direct_close_that_went_out_is_answered_as_placed_when_its_bookkeeping_fails(
        tmp_path, monkeypatch, caplog, broken):
    """The close is at the broker. Its reply is the success it is - it names the order - with
    ONE warning that working exits may have been cancelled and could not be listed; the
    failure is logged at ERROR; the order lock is free and nothing else was sent."""
    import logging
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, 'one-exit')
        if broken == 'the trader cannot read the record':
            _the_read_fails(stack)
        else:
            _describing_fails(stack, monkeypatch)
        with caplog.at_level(logging.ERROR):
            result = await _close(stack)

        assert result.is_success(), result.error
        assert result.obj.order.orderType == 'MKT' and float(result.obj.order.totalQuantity) == 100.0
        assert result.warnings == [NOT_LISTED]
        assert result.not_submitted is False and result.client_intent_id == 'the-close'
        assert _sent(stack, len(before)) == [('AUDIT', 'MKT', 'SELL', 100.0)]
        assert len(stack.broker.cancels) == len(before), 'the stop was cancelled for the close, and nothing else'
        assert _lock_is_free(stack)
        errors = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR
                  and 'working exits' in record.getMessage()]
        assert len(errors) == 1 and 'RuntimeError: the record cannot be' in errors[0], errors
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_failed_direct_close_is_answered_with_its_failure_when_the_record_cannot_be_read(tmp_path, caplog):
    """The other reply the read could cost: a refusal. It goes out as the refusal it is -
    the journal's verdict, the trader's statement that nothing was sent, the intent - and
    not as an exception; the failed read is logged."""
    import logging
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = await _place_book(stack, 'one-exit')
        stack.broker.no_order_id()
        _the_read_fails(stack)
        with caplog.at_level(logging.ERROR):
            result = await _close(stack)

        assert not result.is_success() and result.not_submitted is True
        assert str(result.error).startswith('REJECTED: intent the-close: ')
        assert 'were CANCELLED' not in str(result.error), 'nothing is said about exits that could not be read'
        assert result.client_intent_id == 'the-close'
        assert _sent(stack, len(before)) == [] and _lock_is_free(stack)
        assert [record for record in caplog.records if 'could not read the working exits' in record.getMessage()]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_wrappers_fallback_sentence_names_the_orders_it_holds():
    """A trader without a durable journal hands nothing over, and the wrapper accounts for a
    FAILED order's cancelled exits itself. When that accounting raises, the failure keeps
    its own text and gains the fallback sentence - which held the list and printed no ids.
    It names them now, in the bracketed form of the other sentences."""
    trader = _trader(held=100, gate_enabled=False)
    try:
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        place = trader.client.subscribe_place_order.side_effect

        async def fails_for_the_close(contract, order):
            if order.orderType == 'MKT':
                raise ValueError('broker refused the request')
            return await place(contract, order)

        trader.client.subscribe_place_order.side_effect = fails_for_the_close

        async def no_accounting(displaced, symbol, *, restore, outcome_known=False):
            raise RuntimeError('ledger down')

        trader._account_for_displaced = no_accounting
        result = await TraderServiceApi(trader).place_order_simple(
            _stock(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)

        assert not result.is_success()
        assert 'broker refused the request' in result.error
        assert result.error.endswith(
            f' Working exit order(s) [{stop.obj.order.orderId}] were CANCELLED to make room for this placement '
            f'and could not be accounted for (RuntimeError: ledger down): check `mmr orders` and re-protect '
            f'AUDIT if it is still held.')
        assert [t.order.orderType for t in trader.placed if t.orderStatus.status == 'Submitted'] == []
    finally:
        trader.order_tracker.close(timeout=1)
