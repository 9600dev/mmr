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
    assert (f'A cancel was requested for order {trail_id} (TRAIL SELL 100 AUDIT) and its end has not been seen: '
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
