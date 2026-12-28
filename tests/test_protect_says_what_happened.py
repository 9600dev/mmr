"""`protect` says what happened (fix unit C29: BUG-220 .. BUG-224, the protective path).

Five report-only repairs of ``Trader._place_standalone_order`` and the two
functions that word what became of the working exits a placement cancelled
(``Trader._account_for_displaced``, ``Trader._displaced_note``). None of them
places, cancels, refuses or waits for anything: every test here that changes
a sentence also states what was sent to the broker, and it is what it was.

  1. BUG-220 - a failed put-back said "<symbol> IS UNPROTECTED" from the list
     of lost ids alone, while a stop - the one that did come back, or the
     replacement itself - was or might be working;
  2. BUG-221 - an order `protect` called "IB REJECTED" that has not ended
     went on counting as a working exit, and the reply did not say so;
  3. BUG-222 - "NOT re-placed because its outcome is unknown" in a reply
     that states nothing was sent;
  4. BUG-223 - a protective order that failed on an unexpected error
     answered with no words, and without the exits it had cancelled;
  5. BUG-224 (the protect half) - bookkeeping that fails after a replacement
     was accepted cost the reply; the fallback sentence named no order.

Section 1's first three tests run on the real order library
(tests/ib_boundary_harness.py); everything else on the staged broker
(tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, the durable intent journal.
"""
import asyncio
import logging

import pytest

from ib_boundary_harness import close_trader, trader_on_real_ib
from review.test_review_order_contract import _stock
from staged_broker import audit, names_order, staged_stack
from test_displaced_record_lifetime import _BRACKETS, _ELSEWHERE, _a_filled_bracket

# Every word a reader files a failed reply by (rule R9 of the fix plan).
CLASSIFIER_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                    'reject', 'refus', 'risk gate', 'margin', 'leverage')


def _files_by(text):
    return [word for word in CLASSIFIER_WORDS if word.lower() in str(text).lower()]


def _errors(caplog, phrase):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and phrase in record.getMessage()]


# ---------------------------------------------------------------------------
# 1. BUG-220: what is working after a failed put-back
# ---------------------------------------------------------------------------

@pytest.fixture
def real(tmp_path):
    made = []

    def build(**kwargs):
        trader, ib, gateway = trader_on_real_ib(tmp_path, **kwargs)
        trader.ACCEPTANCE_TIMEOUT_S = 2.0
        trader.executioner._cancel_wait_timeout = 0.4          # the wait for a cancel (8 s in production)
        made.append(trader)
        return trader, ib, gateway

    yield build
    for trader in made:
        close_trader(trader)


# A warning ib_async keeps the order LIVE under (status ``ValidationError``) and MMR still reads
# as a rejection of an order that never worked (owner decision 48 left 434 as it was).
_LIVE_AND_READ_AS_REJECTED = (434, 'The order size cannot be zero.')


def _a_gateway_that_takes_the_trail_with_a_warning(gateway, confirms_the_trails_cancel):
    """Stops are taken at once. The TRAIL draws the warning a moment after its receipt and
    stays live. A cancel is confirmed for every order except - unless asked - the TRAIL."""
    trails = []

    def on_place(request):
        if request.order.orderType == 'TRAIL':
            trails.append(request.orderId)
            asyncio.get_running_loop().call_later(
                0.05, lambda: gateway.error(request.orderId, *_LIVE_AND_READ_AS_REJECTED))
        else:
            gateway.accept(request.orderId, 'PreSubmitted')

    def on_cancel(order_id):
        if order_id not in trails or confirms_the_trails_cancel:
            gateway.status(order_id, 'Cancelled')

    gateway.on_place, gateway.on_cancel = on_place, on_cancel
    return trails


async def _stop_then_trail(trader):
    stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='proposal')
    assert stop.is_success(), stop.error
    result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)
    return stop.obj.order.orderId, result


@pytest.mark.asyncio
async def test_a_replacement_whose_cancel_was_never_confirmed_is_not_called_unprotected(real):
    """The operator's stop for 100 is replaced by a trailing stop. IB takes the trailing stop
    and sends a warning MMR reads as a rejection; putting the old stop back asks IB to cancel
    the live trailing stop, and the gateway never confirms that cancel. The old stop cannot go
    back beside an order that may still be working - and that order may be the position's stop.

    The reply said "AUDIT IS UNPROTECTED". It names the order whose cancel is outstanding and
    says that whether the position has a working stop is NOT CONFIRMED. The wire is what it
    was: the stop, the trailing stop, one cancel each - nothing more placed or cancelled."""
    trader, ib, gateway = real(held=100)
    (trails) = _a_gateway_that_takes_the_trail_with_a_warning(gateway, confirms_the_trails_cancel=False)

    stop_id, result = await _stop_then_trail(trader)

    (trail_id,) = trails
    assert not result.is_success()
    assert f'IB REJECTED protective TRAIL SELL 100 AUDIT (order {trail_id})' in result.error
    assert f'PREVIOUS PROTECTION [{stop_id}] WAS CANCELLED AND COULD NOT BE RESTORED.' in result.error
    assert (f'A cancel was requested for order {trail_id} (TRAIL SELL 100 AUDIT trail 5%) and its end has not been seen: '
            f'it may still be working or may already be gone, so whether AUDIT has a working stop is NOT '
            f'CONFIRMED - check `mmr orders`.') in result.error
    assert 'UNPROTECTED' not in result.error
    # the premise, and the wire: the trailing stop is still open in the session, cancel requested
    assert [(t.order.orderType, t.orderStatus.status) for t in ib.openTrades()] == [('TRAIL', 'PendingCancel')]
    assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
    assert gateway.cancel_requests() == [stop_id, trail_id]


@pytest.mark.asyncio
async def test_control_the_same_replacement_whose_cancel_is_confirmed_gets_the_old_stop_back(real):
    """Unchanged: with the cancel confirmed the old stop is re-placed, and nothing is lost."""
    trader, ib, gateway = real(held=100)
    trails = _a_gateway_that_takes_the_trail_with_a_warning(gateway, confirms_the_trails_cancel=True)

    stop_id, result = await _stop_then_trail(trader)

    sent = gateway.place_requests()
    assert not result.is_success() and [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
    assert f're-placed as [{sent[2].orderId}]' in result.error
    assert 'COULD NOT BE RESTORED' not in result.error and 'NOT CONFIRMED' not in result.error
    assert gateway.cancel_requests() == [stop_id, trails[0]]
    assert [(t.order.orderType, float(t.order.totalQuantity)) for t in ib.openTrades()] == [('STP', 100.0)]


@pytest.mark.asyncio
async def test_control_a_true_rejection_whose_put_back_fails_as_well_still_says_unprotected(real):
    """Unchanged: IB ends the trailing stop AND refuses the stop put back for it. No stop is
    working, the read finds none, and the reply says UNPROTECTED as it always did."""
    trader, ib, gateway = real(held=100)
    stops = []

    def on_place(request):
        if request.order.orderType == 'STP' and not stops:
            stops.append(request.orderId)
            gateway.accept(request.orderId, 'PreSubmitted')
        else:
            gateway.error(request.orderId, 201, 'Order rejected - reason: no trading permission')

    gateway.on_place = on_place
    gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled')

    stop_id, result = await _stop_then_trail(trader)

    assert not result.is_success()
    assert (f' PREVIOUS PROTECTION [{stop_id}] WAS CANCELLED AND COULD NOT BE RESTORED — AUDIT IS UNPROTECTED.'
            in result.error)
    assert ib.openTrades() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('side', list(_BRACKETS))
async def test_a_take_profit_that_cannot_go_back_beside_its_stop_names_the_stop_as_working(tmp_path, side):
    """A bracket for 100 has filled: its take-profit and its stop are 200 shares of exits on
    100 held. A trailing stop replaces both and the broker rejects it. The take-profit is put
    back, the stop's re-placement cancels it again to make room for itself: the stop IS
    working, the take-profit is not.

    The reply said "re-placed as [stop] ... [take-profit] COULD NOT BE RESTORED - AUDIT IS
    UNPROTECTED" - of a position whose stop had just come back. It names the stop as working."""
    entry_side, _spec, _target, stop_terms = _BRACKETS[side]
    closing = 'SELL' if entry_side == 'BUY' else 'BUY'
    stack = staged_stack(tmp_path, held=0, other_held=_ELSEWHERE[side], gate=True)
    broker = stack.broker
    try:
        target_id, stop_id = await _a_filled_bracket(stack, side)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        sent_before, cancels_before = len(broker.sent), len(broker.cancels)

        result = await stack.api.place_standalone_order(audit(), closing, 100, 'TRAIL', trailing_percent=5.5)

        (back,) = broker.working(audit())
        assert not result.is_success() and back.order_type == 'STP' and back.order_id != stop_id
        assert f'Previous protective order(s) re-placed as [{back.order_id}].' in result.error
        assert (f' PREVIOUS PROTECTION [{target_id}] WAS CANCELLED AND COULD NOT BE RESTORED. Working for AUDIT '
                f'now: order {back.order_id} (STP {closing} 100 AUDIT stop {stop_terms[3]:g}).') in result.error
        assert 'UNPROTECTED' not in result.error
        # what reached the broker is what it was: the trailing stop, the two legs put back, and
        # the cancels of the two legs and of the take-profit that did not fit beside the stop
        assert [s.order_type for s in broker.sent[sent_before:]] == ['TRAIL', 'LMT', 'STP']
        assert len(broker.cancels) - cancels_before == 3
    finally:
        stack.close()


def test_the_end_of_the_lost_sentence_brings_in_no_word_a_reply_is_filed_by():
    """Both new endings, on the wording function itself: the IB-rejected reply they are
    appended to is filed by the executor and the journal exactly as before."""
    from types import SimpleNamespace

    from trader.trading.trading_runtime import _after_a_failed_put_back

    def runtime(status):
        trade = SimpleNamespace(
            contract=SimpleNamespace(conId=100, symbol='AUDIT'),
            order=SimpleNamespace(orderId=31, action='SELL', orderType='TRAIL', totalQuantity=100.0,
                                  auxPrice=None, lmtPrice=None),
            orderStatus=SimpleNamespace(status=status))
        return SimpleNamespace(every_working_order=lambda contract: [trade])

    record = [(SimpleNamespace(conId=100, symbol='AUDIT'), SimpleNamespace(orderId=30, action='SELL'), 100.0)]
    endings = {status: _after_a_failed_put_back(runtime(status), record, 'AUDIT')
               for status in ('Submitted', 'PreSubmitted', 'PendingCancel', 'ValidationError', 'PendingSubmit')}
    assert endings['Submitted'] == endings['PreSubmitted'] == (
        '. Working for AUDIT now: order 31 (TRAIL SELL 100 AUDIT).')
    assert 'NOT CONFIRMED' in endings['PendingCancel'] and 'order 31 (TRAIL SELL 100 AUDIT)' in endings['PendingCancel']
    # an order that is neither reported working nor has a cancel outstanding is no evidence of a stop
    assert endings['ValidationError'] == endings['PendingSubmit'] == ' — AUDIT IS UNPROTECTED.'
    assert [_files_by(ending) for ending in endings.values()] == [[]] * 5
    # a take-profit is not a stop, another side's stop does not protect this one, and a book
    # that cannot be read withdraws nothing
    limit = runtime('Submitted')
    limit.every_working_order(None)[0].order.orderType = 'LMT'
    other_side = runtime('Submitted')
    other_side.every_working_order(None)[0].order.action = 'BUY'

    def unreadable(contract):
        raise RuntimeError('working orders unreadable')

    for no_evidence in (limit, other_side, SimpleNamespace(every_working_order=unreadable), SimpleNamespace()):
        assert _after_a_failed_put_back(no_evidence, record, 'AUDIT') == ' — AUDIT IS UNPROTECTED.'


# ---------------------------------------------------------------------------
# 2. BUG-221: an order called rejected that is still open in MMR's book
# ---------------------------------------------------------------------------

STRATEGY = 'orb_audit'


def _refused_and_still_counted(broker):
    """REJECTED for `protect` and live for everything else: status ``ValidationError`` behind a
    hard validation message (tests/test_displaced_record_one_placement.py has the same)."""
    return broker.reject(status='ValidationError', code=321,
                         message="Error validating request.-'PlaceOrder(3)' : cause - Missing order exchange")


def _still_open(order_id, status='ValidationError'):
    return (f' Order {order_id} has not ended as far as this service knows (status {status}): it still reserves '
            f'its shares here and may be working at IB - look at `mmr orders` before placing another exit for '
            f'AUDIT.')


@pytest.mark.asyncio
async def test_an_order_called_rejected_that_has_not_ended_is_said_to_be_still_open(tmp_path, caplog):
    """A strategy's trailing stop for 100 is answered 'IB REJECTED' while its status is the
    order library's marker: nothing cancels it and it goes on counting as a working exit.
    The operator's close of the same 100 shares is then DEFERRED behind it - an order whose
    owner was told IB had rejected it, in a reply that did not say it still stood.

    The reply and its ERROR line now say that the order has not ended, still reserves its
    shares and may be working at IB. They do not say to cancel it (it may be the only stop),
    no cancel is sent, and the close is deferred behind it exactly as before."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _refused_and_still_counted(broker))
        caplog.set_level(logging.ERROR)

        result = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5, order_ref=STRATEGY)

        (trail,) = broker.sent
        assert not result.is_success()
        assert f'IB REJECTED protective TRAIL SELL 100 AUDIT (order {trail.order_id})' in result.error
        assert result.error.endswith(_still_open(trail.order_id))
        assert 'cancel' not in result.error.lower()
        assert _files_by(_still_open(trail.order_id)) == []
        (line,) = _errors(caplog, 'IB REJECTED protective TRAIL')
        assert line.endswith(_still_open(trail.order_id))
        # report only: the order is where it was, and nothing was cancelled or sent for it
        assert broker.status(trail.order_id) == 'ValidationError' and broker.cancels == [] and len(broker.sent) == 1

        # ... and it still holds the shares: the operator's close waits behind it, as before
        close = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)
        assert not close.is_success() and 'DEFERRED' in str(close.error)
        assert f'owned elsewhere [{trail.order_id} (owner {STRATEGY})]' in str(close.error)
        assert len(broker.sent) == 1 and broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('ended_by', ['the-put-back', 'the-broker'])
async def test_an_order_the_put_back_ended_is_not_said_to_be_open(tmp_path, ended_by):
    """The scene of ``test_a_restore_that_cancels_an_order_it_had_not_placed_says_so_and_leaves_
    nothing_behind``: the operator's stop is put back, and its room-making cancels the refused
    trailing stop. The order called rejected HAS ended by the time the reply is written - the
    status is read after the put-back - so the sentence must not appear. Nor does it for a
    replacement the broker ended itself."""
    verdict = _refused_and_still_counted if ended_by == 'the-put-back' else (lambda broker: broker.reject())
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)
        assert stop.is_success(), stop.error
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', verdict(broker))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        (trail,) = [s for s in broker.sent if s.order_type == 'TRAIL']
        assert not result.is_success() and 'IB REJECTED protective TRAIL' in result.error
        assert broker.status(trail.order_id) == ('Cancelled' if ended_by == 'the-put-back' else 'Inactive')
        assert 'has not ended' not in result.error and 're-placed as [' in result.error
    finally:
        stack.close()


def test_the_still_open_sentence_names_a_cancel_that_is_outstanding_and_survives_a_trade_it_cannot_read():
    from types import SimpleNamespace

    from trader.trading.trading_runtime import _called_rejected_and_still_open

    def trade(status):
        return SimpleNamespace(order=SimpleNamespace(orderId=31), orderStatus=SimpleNamespace(status=status))

    assert _called_rejected_and_still_open(trade('ValidationError'), 'AUDIT') == _still_open(31)
    pending = _called_rejected_and_still_open(trade('PendingCancel'), 'AUDIT')
    assert pending == _still_open(31, 'PendingCancel; a cancel was requested for it and its end has not been seen')
    assert _files_by(pending) == []
    for ended in ('Cancelled', 'ApiCancelled', 'Inactive', 'Filled'):
        assert _called_rejected_and_still_open(trade(ended), 'AUDIT') == ''
    assert _called_rejected_and_still_open(object(), 'AUDIT') == ''


# ---------------------------------------------------------------------------
# 3. BUG-222: "its outcome is unknown" beside "nothing was sent"
# ---------------------------------------------------------------------------

TRUE_REASON = ('were NOT re-placed because the state of the other working exits could not be confirmed '
               '(nothing was sent for this request): check `mmr orders` and re-protect AUDIT if it is still held.')


async def _a_stop_beside_a_take_profit(stack):
    placed = {}
    for order_type, quantity, price in (('STP', 60, {'aux_price': 8.25}), ('LMT', 40, {'limit_price': 12.5})):
        result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type, **price)
        assert result.is_success(), result.error
        placed[result.obj.order.orderId] = order_type
    assert stack.broker.cancels == [] and len(stack.broker.working(audit())) == 2
    return placed


@pytest.mark.asyncio
async def test_a_protect_stopped_before_anything_was_sent_does_not_call_its_outcome_unknown(tmp_path):
    """The scene of ``test_an_exit_cancelled_before_a_later_cancel_went_unconfirmed_is_not_lost_
    silently``: the broker confirms the cancel of the first of the caller's two exits and not
    of the second, so the trailing stop is not sent. The reply carries the trader's statement
    that nothing was sent - and said the cancelled exit was "NOT re-placed because its outcome
    is unknown". The outcome of the request is known; what is not is the state of the other
    exit. The sentence says that. Nothing else changes: the exit is named and not put back."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    stack.trader.executioner._cancel_wait_timeout = 0.1        # the wait for a cancel (8 s in production)
    try:
        before = await _a_stop_beside_a_take_profit(stack)
        confirmed = []
        broker.pending_cancels(confirm=lambda trade: not confirmed and not confirmed.append(trade.order.orderId))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        (gone,) = confirmed
        (pending,) = set(before) - {gone}
        assert not result.is_success() and 'cancellation not confirmed' in result.error
        assert result.not_submitted is True and result.journal_status == 'RETRYABLE'
        assert f' Working exit order(s) [{gone}] were CANCELLED to make room for this placement and {TRUE_REASON}' \
            in result.error
        assert 'outcome is unknown' not in result.error
        assert _files_by(TRUE_REASON) == []
        # nothing is put back and nothing was sent: the two exits, two cancel requests
        assert len(broker.sent) == 2 and sorted(broker.cancels) == sorted(before)
        assert broker.status(gone) == 'Cancelled' and broker.status(pending) == 'PendingCancel'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_control_a_lost_receipt_still_says_its_outcome_is_unknown(tmp_path):
    """A caller that really does not know: the stop was cancelled, the trailing stop was handed
    to the socket and no receipt came back. An order WAS reserved for the request, so the
    default text stands, and nothing is put back beside an order that may be working."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)
        assert stop.is_success(), stop.error
        broker.lose_receipt(lambda sent: sent.order_type == 'TRAIL')

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and result.not_submitted is False
        assert (f'[{stop.obj.order.orderId}] were CANCELLED to make room for this placement and were NOT re-placed '
                f'because its outcome is unknown') in result.error
        assert broker.working(audit()) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 4. BUG-223: a protective order that fails on an unexpected error
# ---------------------------------------------------------------------------

async def _a_working_stop(stack):
    stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)
    assert stop.is_success(), stop.error
    return stop.obj.order.orderId


def _names_the_cancelled_stop(error, stop_id):
    return (f' Working exit order(s) [{stop_id}] were CANCELLED to make room for this placement and were NOT '
            f're-placed because its outcome is unknown: check `mmr orders` and re-protect AUDIT if it is still '
            f'held.') in str(error)


@pytest.mark.asyncio
async def test_an_error_while_waiting_for_the_verdict_still_names_the_stop_it_cancelled(tmp_path, monkeypatch):
    """A stop for 100 is working; a trailing stop is asked to replace it; the stop is cancelled,
    the trailing stop is sent and working - and the wait for IB's verdict raises. The handler
    read the executioner's record again, found it taken, and answered 'UNKNOWN: intent ...:
    None': no reason, and no word of the stop that was gone. It reports the list the placement
    had already read, and says why it failed. Nothing is placed for the old stop: the
    replacement may be working (it is)."""
    import trader.trading.order_acceptance as order_acceptance
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _a_working_stop(stack)

        async def the_wait_breaks(trade, timeout=4.0, **kwargs):
            raise RuntimeError('the verdict could not be awaited')

        monkeypatch.setattr(order_acceptance, 'await_acceptance', the_wait_breaks)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and result.journal_status == 'UNKNOWN' and result.not_submitted is False
        assert 'RuntimeError: the verdict could not be awaited.' in result.error
        assert _names_the_cancelled_stop(result.error, stop_id)
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('TRAIL', 100.0)]
        assert len(broker.sent) == 2 and broker.cancels == [stop_id]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_error_while_putting_the_old_stop_back_still_names_it(tmp_path):
    """The same book; the broker rejects the trailing stop and the put-back itself raises. The
    reply said 'UNKNOWN: intent ...: None'. It names the stop that was cancelled and is not
    working, and the error."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _a_working_stop(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        async def the_put_back_breaks(displaced):
            raise RuntimeError('the put-back could not be made')

        stack.trader._restore_displaced = the_put_back_breaks

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and result.journal_status == 'UNKNOWN'
        assert 'RuntimeError: the put-back could not be made.' in result.error
        assert _names_the_cancelled_stop(result.error, stop_id)
        assert broker.working(audit()) == [] and len(broker.sent) == 2 and broker.cancels == [stop_id]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_protective_order_that_raises_before_anything_was_sent_says_why(tmp_path):
    """A protective stop on a contract whose id is 'abc', nothing working. The command line
    printed "Failed to place protective order: None" and the journal row's reason was empty.
    The failure is worded '<error type>: <text>'; the exception stays in its field, the reply
    is still marked "nothing was sent", and the row is REJECTED as it was."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        contract = audit()
        contract.conId = 'abc'

        result = await stack.trader.place_standalone_order(
            contract, 'SELL', 100, 'STP', aux_price=8.25, client_intent_id='a-stop-on-abc')

        assert not result.is_success() and isinstance(result.exception, ValueError)
        assert str(result.error).startswith('ValueError: ') and "'abc'" in result.error
        assert 'CANCELLED' not in result.error and 're-placed' not in result.error
        assert result.not_submitted is True and result.journal_status == 'REJECTED'
        row = stack.journal('a-stop-on-abc')
        assert row['status'] == 'REJECTED' and row['error'] == result.error and not row['orders']
        assert stack.broker.sent == [] and stack.broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('marker', ['UNKNOWN:', 'DEFERRED:'])
async def test_the_words_of_an_unexpected_error_do_not_change_how_the_request_is_filed(tmp_path, marker):
    """The words are the exception's own text. One that holds a marker the filing rule reads
    must not turn a request that was filed REJECTED - the failure had no words - into one that
    may be asked again."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        def unreadable(contract, action, quantity):
            raise RuntimeError(f'{marker} the book is busy')

        stack.trader.order_reduces_exposure = unreadable

        result = await stack.trader.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=8.25, client_intent_id='a-marker-in-the-text')

        assert not result.is_success() and result.error == f'RuntimeError: {marker} the book is busy'
        assert result.journal_status == 'REJECTED' and result.not_submitted is True
        assert stack.journal('a-marker-in-the-text')['status'] == 'REJECTED'
        assert stack.broker.sent == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 5. BUG-224 (the protect half): the bookkeeping itself fails
# ---------------------------------------------------------------------------

NOT_LISTED = ('working exit order(s) may have been cancelled to make room for this order and could not be '
              'listed: check `mmr orders`')


def _the_read_fails(stack):
    def unreadable():
        raise RuntimeError('the record cannot be read')

    stack.trader.executioner.pop_displaced = unreadable


def _describing_fails(monkeypatch):
    import trader.trading.executioner as executioner

    def undescribable(displaced):
        raise RuntimeError('the record cannot be described')

    monkeypatch.setattr(executioner, 'describe_displaced', undescribable)


def _lock_is_free(stack):
    lock = stack.trader._order_lock
    return stack.trader._order_lock_owner is None and (lock is None or not lock.locked())


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', ['the record cannot be read', 'the record cannot be described'])
@pytest.mark.parametrize('answer', ['working', 'no-word-yet'])
async def test_an_accepted_protect_is_answered_as_placed_when_its_bookkeeping_fails(
        tmp_path, monkeypatch, caplog, broken, answer):
    """The trailing stop replaced the stop and the broker took it (or has said nothing yet,
    which is kept). Then the record of the exits it cancelled cannot be read, or cannot be
    described. That used to turn a placed, accepted stop into a failure - which the operator
    might answer by sending it again. The reply is the success it is: it names the order, with
    ONE warning that exits may have been cancelled and could not be listed; the failure is
    logged at ERROR; the order lock is free and nothing else was sent."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _a_working_stop(stack)
        if answer == 'no-word-yet':
            broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.silent)
        if broken == 'the record cannot be read':
            _the_read_fails(stack)
        else:
            _describing_fails(monkeypatch)
        with caplog.at_level(logging.ERROR):
            result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert result.is_success(), result.error
        assert result.obj.order.orderType == 'TRAIL' and float(result.obj.order.totalQuantity) == 100.0
        assert result.warnings == [NOT_LISTED] and result.journal_status == 'SUBMITTED'
        assert [(s.order_type, s.quantity) for s in broker.sent] == [('STP', 100.0), ('TRAIL', 100.0)]
        assert broker.cancels == [stop_id] and _lock_is_free(stack)
        (line,) = _errors(caplog, 'could not list the working exits')
        assert f'RuntimeError: {broken}' in line
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_control_a_rejected_protect_whose_record_cannot_be_read_is_still_a_failure(tmp_path):
    """Only an accepted order's reply is kept. A replacement the broker rejected, with a
    record that cannot be read, is answered by the handler as before: a failure (worded since
    BUG-223), and nothing is placed for exits nobody can list."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _a_working_stop(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        _the_read_fails(stack)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'RuntimeError: the record cannot be read' in result.error
        assert len(broker.sent) == 2 and broker.cancels == [stop_id] and broker.working(audit()) == []
    finally:
        stack.close()


def test_the_fallback_sentence_names_the_orders_it_holds():
    """When the accounting of a FAILED order's cancelled exits itself raises, the failure
    gains the fallback sentence - which held the list and printed no ids. It names them, in
    the bracketed form of the other sentences; an entry that cannot be read is '?'."""
    from types import SimpleNamespace

    from trader.trading.trading_runtime import Trader

    class Runtime:
        _displaced_note = Trader._displaced_note

        async def _account_for_displaced(self, displaced, symbol, *, restore, outcome_known=False):
            raise RuntimeError('ledger down')

    record = [(SimpleNamespace(symbol='AUDIT'), SimpleNamespace(orderId=41), 60.0),
              (SimpleNamespace(symbol='AUDIT'), SimpleNamespace(orderId=42), 40.0), None]
    for kwargs in ({}, {'outcome_known': True}):
        note = asyncio.run(Runtime()._displaced_note(record, 'AUDIT', restore=False, **kwargs))
        assert note == (" Working exit order(s) [41, 42, '?'] were CANCELLED to make room for this placement and "
                        "could not be accounted for (RuntimeError: ledger down): check `mmr orders` and re-protect "
                        "AUDIT if it is still held.")


# ---------------------------------------------------------------------------
# 6. The report-only part of decision 150 (BUG-242): the time in force that was applied
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('asked, placed', [('GTC', 'GTC'), ('', 'DAY'), ('DAY', 'DAY')])
async def test_a_placed_protective_order_states_the_time_in_force_it_was_placed_with(tmp_path, asked, placed):
    """A protective order that reaches the server with an empty time in force is given DAY by
    the last check before the send - a stop that is gone at the close - and the reply said
    nothing of it. What an empty value should become is the owner's (decision 150); the reply
    now states what it became, in a field of its own. The order sent is what it was."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25, tif=asked)

        assert result.is_success(), result.error
        (sent,) = stack.broker.sent
        assert sent.tif == placed and result.time_in_force == placed
        assert result.warnings == []
    finally:
        stack.close()
