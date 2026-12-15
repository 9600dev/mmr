"""BUG-207: a cancel that was requested and not confirmed in time is named
in the failure.

To make room for a new exit MMR asks IB to cancel the caller's own working
exit and waits (eight seconds) for the confirmation. If it does not come the
new exit is not sent and the failure reads 'UNKNOWN: competing reduction
cancellation not confirmed' - flagged "nothing was sent" where the path
states that - and it named no order: an order joined the record of cancelled
exits only once its cancel was confirmed. The cancel stays requested. When IB
completes it a moment later the position has neither the old stop nor the
new exit, and nothing said that a stop had been touched.

Now the order is kept on the placement's record as what it is
(``executioner.CancelNotConfirmed``) and the failure names it: its number,
kind, side and size; that it may still be working or may be gone; that the
order it was to make room for was not placed; and what to do. On `close` /
`sell` (the direct door) and on `protect`.

NOT on the approve door, which stays exactly as it was (its last test here
is a strict xfail, and the one above it pins what it says today):
``tests/test_socket_closes_during_placement.py`` requires that path's
failure to BE the bare refusal, and the brief of this repair does not name
that test for revision. The trader's log names the order on that path too.

Nothing is placed or cancelled differently: which cancels are written, the
wait, the refusal's own words ('UNKNOWN: ...', by which it is filed), the
journal status and the "nothing was sent" flag are asserted as they were.

The stack is the review harness' coordinated Trader (real placement paths,
chokepoint, coordinator, reservation journal and lifecycle tracker; the
broker is a fake that holds back the cancel's confirmation), as in
``tests/test_coordination_cancel_step.py``.
"""
import logging

import pytest

from review.test_review_order_contract import _stock
from test_coordination_cancel_step import (  # noqa: F401  (``make`` is a fixture)
    _book, _exit, _protect, _require, _sent_after, _working_exit, make)
from test_coordination_wire_identity import AAA, OTHER_CLIENT, OWN, desk  # noqa: F401  (``desk`` is a fixture)
from trader.trading.executioner import (
    CancelNotConfirmed, describe_displaced, outstanding_cancel_sentence, split_displaced)

REFUSAL = 'UNKNOWN: competing reduction cancellation not confirmed'
# The words a caller files a reply by (rule R9 of the fix plan).
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                'refus', 'risk gate', 'margin', 'leverage')


def _the_broker_holds_back_the_confirmation(trader, of=None):
    """A cancel request leaves the order PendingCancel and is never answered
    (for the orders in ``of``; any other is confirmed at once, as before)."""
    confirm = trader.client.ib.cancelOrder.side_effect
    asked = []

    def request(order):
        asked.append(order.orderId)
        if of is not None and order.orderId not in of:
            return confirm(order)
        for trade in trader.placed:
            if trade.order.orderId == order.orderId:
                trade.orderStatus.status = 'PendingCancel'
                trader.order_tracker.on_trade(trade)
        return None

    trader.client.ib.cancelOrder.side_effect = request
    trader.executioner._cancel_wait_timeout = 0.0
    return asked


async def _through(trader, door, quantity=100):
    if door == 'protect':
        return await trader.place_standalone_order(_stock(), 'SELL', quantity, 'TRAIL', trailing_percent=5,
                                                   client_intent_id='the-exit')
    return await _exit(trader, door, quantity)


def _names_the_stop(error, stop):
    order_id = stop.order.orderId
    return (f'A cancel WAS requested for working STP SELL 100 AUDIT stop 8 (order {order_id}) and its end has '
            f'not been seen: that order may still be working or may already be gone. The order it was to make '
            f'room for was not placed. Check `mmr orders`, then repeat the command, or `mmr protect` AUDIT if it '
            f'is left without its exit.') in error


# ---------------------------------------------------------------------------
# `close` / `sell` and `protect`: the failure names the order
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['direct', 'protect'])
async def test_the_failure_names_the_stop_whose_cancel_was_not_confirmed(make, door):
    trader = make(100)
    stop = await _protect(trader, 100)
    asked = _the_broker_holds_back_the_confirmation(trader)

    result = await _through(trader, door)

    assert not result.is_success()
    error = str(result.error)
    assert REFUSAL in error, error                       # the words it is filed by, as they were
    assert _names_the_stop(error, stop), error
    assert 'CANCELLED' not in error, error               # ... and nobody is told it was cancelled
    # nothing is placed or cancelled differently
    assert asked == [stop.order.orderId]
    assert _book(trader) == [('AUDIT', 'STP', 'SELL', 100.0, 'PendingCancel')]
    assert trader.executioner.pop_displaced() == []      # read by the placement that asked


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['direct', 'protect', 'approve'])
async def test_the_request_is_filed_exactly_as_it_was(make, door):
    """RETRYABLE in the journal with no broker order (it may be asked again),
    and "nothing was sent" stated on the same doors as before: no ORDER was."""
    trader = make(100)
    await _protect(trader, 100)
    _the_broker_holds_back_the_confirmation(trader)

    result = await _through(trader, door)

    row = trader.server_order_journal().get('the-exit')
    assert (row['status'], row['orders']) == ('RETRYABLE', []), row
    assert REFUSAL in str(result.error)
    assert getattr(result, 'not_submitted', False) is True


def test_the_sentence_brings_none_of_the_words_a_reply_is_filed_by():
    from trader.common.ib_compat import new_limit_order, new_stop_order
    mine = CancelNotConfirmed((AAA, new_stop_order('SELL', 100, 8.25, orderId=6, clientId=OWN), 100.0))
    theirs = CancelNotConfirmed((AAA, new_limit_order('SELL', 40, 12.5, orderId=55, clientId=OTHER_CLIENT), 40.0))

    sentence = outstanding_cancel_sentence([mine, theirs], 'AAA', OWN)

    assert [word for word in FILING_WORDS if word in sentence] == [], sentence
    assert 'order 6' in sentence and 'order number 55' in sentence
    assert outstanding_cancel_sentence([], 'AAA', OWN) == ''
    # the log line for such an entry does not call the order cancelled either
    (line,) = describe_displaced([mine])
    assert line.startswith('a cancel was requested for working STP SELL 100 AAA stop 8.25 (order 6)'), line
    assert [word for word in FILING_WORDS if word in line] == [], line


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['direct', 'protect'])
async def test_of_two_own_exits_the_first_is_named_as_cancelled_and_the_second_as_outstanding(make, door):
    """A stop for 60 and a take-profit for 40, both the operator's; the new
    exit needs room from both. The stop's cancel is confirmed, the
    take-profit's is not."""
    trader = make(100)
    stop = await _protect(trader, 60)
    limit = await _working_exit(trader, 'LMT', 40)
    asked = _the_broker_holds_back_the_confirmation(trader, of=[limit.order.orderId])

    result = await _through(trader, door)

    error = str(result.error)
    assert not result.is_success() and REFUSAL in error, error
    assert asked == [stop.order.orderId, limit.order.orderId]
    assert f'Working exit order(s) [{stop.order.orderId}] were CANCELLED' in error, error
    assert (f'A cancel WAS requested for working LMT SELL 40 AUDIT limit 12.5 (order {limit.order.orderId}) '
            f'and its end has not been seen') in error, error
    assert error.index('were CANCELLED') < error.index('A cancel WAS requested')
    assert _sent_after(trader, 2) == []
    assert [status for *_rest, status in _book(trader)] == ['Cancelled', 'PendingCancel']


@pytest.mark.asyncio
async def test_an_order_whose_cancel_is_outstanding_is_never_put_back(make):
    """It may still be working: a copy would be a second exit for the same
    shares. Whatever hands such an entry to the put-back, nothing is placed
    for it and it is neither "re-placed" nor "lost"."""
    trader = make(100)
    stop = await _protect(trader, 100)
    entry = CancelNotConfirmed((stop.contract, stop.order, 100.0))
    assert split_displaced([entry], 7) == ([], [], [entry])

    restored, lost = await trader._restore_displaced([entry])

    assert (restored, lost) == ([], [])
    assert _sent_after(trader, 1) == []
    text = await trader._account_for_displaced([entry], 'AUDIT', restore=True)
    assert _names_the_stop(text, stop) and 're-placed as' not in text and 'UNPROTECTED' not in text, text
    assert _sent_after(trader, 1) == []


@pytest.mark.asyncio
async def test_a_put_back_stop_whose_cancel_a_later_re_placement_did_not_see_end_stays_re_placed(make, caplog):
    """The put-back is handed two of the operator's exits that cannot both
    stand: a stop for 100 and a take-profit for 100 against 100 held. The
    stop is re-placed. Re-placing the take-profit asks for the cancel of that
    copy, the broker does not confirm it, and the take-profit is not sent.

    The copy is NOT known to be cancelled, so it stays "re-placed" - what
    the put-back reported before cancels that were not confirmed were kept
    on the record. Read as an exit the put-back cancelled again, it moved to
    "lost" and the reply said 'PREVIOUS PROTECTION ... COULD NOT BE RESTORED
    - UNPROTECTED' of an order that may still be working. The ERROR line is
    the trace of the cancel that is outstanding."""
    from trader.common.ib_compat import new_limit_order, new_stop_order
    trader = make(100)
    own, account = trader.trading_runtime_ib_client_id, trader.ib_account
    stop = new_stop_order('SELL', 100, 8.0, orderId=901, clientId=own, account=account, tif='GTC')
    limit = new_limit_order('SELL', 100, 12.5, orderId=902, clientId=own, account=account, tif='GTC')
    record = [(_stock(), stop, 100.0), (_stock(), limit, 100.0)]
    _require(isinstance(own, int) and split_displaced(record, own) == (record, [], []),
             f'premise: both entries are plain exits of this client ({own!r})')
    asked = _the_broker_holds_back_the_confirmation(trader)

    with caplog.at_level(logging.ERROR):
        restored, lost = await trader._restore_displaced(record)

    (copy,) = trader.placed
    _require(_book(trader) == [('AUDIT', 'STP', 'SELL', 100.0, 'PendingCancel')] and asked == [copy.order.orderId],
             f'premise: the stop was re-placed and its cancel then requested and held back: {_book(trader)} {asked}')
    assert (restored, lost) == ([copy.order.orderId], [902])
    # nothing further is written to the broker: no take-profit, no second cancel
    assert _sent_after(trader, 1) == [] and asked == [copy.order.orderId]
    assert trader.executioner.pop_displaced() == []      # read once, by the put-back
    errors = [logged.getMessage() for logged in caplog.records if logged.levelno >= logging.ERROR]
    assert (f'restoring displaced protective orders: a cancel was requested for working STP SELL 100 AUDIT stop 8 '
            f'(order {copy.order.orderId}) and its end has not been seen — that order may still be working or may '
            f'already be gone') in errors, errors
    assert not [line for line in errors if 'CANCELLED again' in line], errors


@pytest.mark.asyncio
async def test_control_a_cancel_that_is_confirmed_is_reported_as_before(make):
    trader = make(100)
    stop = await _protect(trader, 100)

    result = await _through(trader, 'protect')

    assert result.is_success(), result.error
    (line,) = result.warnings
    assert line.startswith(f'cancelled working STP SELL 100 AUDIT stop 8 (order {stop.order.orderId})'), line


@pytest.mark.asyncio
async def test_no_cancel_is_outstanding_for_another_clients_order_and_the_answer_names_it(desk):
    """Client 9's working SELL 100 #55 under the operator's name.

    Since fix unit D38 (owner decision 12, state F5: an order another API
    client placed is owned elsewhere under whatever name) no cancel is
    written for that number at all: `protect` is DEFERRED before any cancel,
    naming the order and who placed it, and nothing in the answer speaks of
    a cancel.

    Until then the cancel MMR wrote could not reach it and was never
    confirmed (BUG-11): `protect` failed UNKNOWN after the wait, and this
    test held that the failure did not say client 9's order "may be gone"
    on MMR's account."""
    d = desk()
    d.gateway.other_order(AAA, 'SELL', 100, order_id=55)
    await d.connect_time_read()
    _require(d.believed_working(AAA) == [(OTHER_CLIENT, 55)], f'premise: {d.believed_working(AAA)}')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, '', kind='TRAIL')

    error = str(result.error)
    assert not result.is_success() and REFUSAL not in error, error
    assert error.startswith('DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned '
                            f'elsewhere [55 (owner operator) placed by API client {OTHER_CLIENT}]'), error
    assert d.gateway.cancels == [] and d.gateway.placed_orders(before) == []
    assert 'A cancel WAS requested' not in error and 'A cancel request was sent' not in error, error


# ---------------------------------------------------------------------------
# The approve door: as it was, and the part that is handed back
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_today_the_approve_door_answers_with_the_bare_refusal_and_the_log_names_the_order(make, caplog):
    trader = make(100)
    stop = await _protect(trader, 100)
    _the_broker_holds_back_the_confirmation(trader)

    with caplog.at_level(logging.ERROR):
        result = await _through(trader, 'approve')

    assert not result.is_success() and str(result.error) == REFUSAL, result.error
    assert trader.executioner.pop_displaced() == []
    assert [record.getMessage() for record in caplog.records if 'a cancel was requested' in record.getMessage()] == [
        f'place_expressive_order: AUDIT: a cancel was requested for working STP SELL 100 AUDIT stop 8 '
        f'(order {stop.order.orderId}) and its end has not been seen — that order may still be working or may '
        f'already be gone']


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    "decision needed: BUG-207 on the approve path (handed back by fix unit C26). The failure of an approved "
    "close whose stop has a cancel outstanding still names no order: "
    "tests/test_socket_closes_during_placement.py::"
    "test_the_socket_closes_after_the_exits_own_stop_was_asked_to_cancel requires that reply to BE the bare "
    "refusal, and the unit's brief does not name it for revision. `close` / `sell` and `protect` name the order."))
@pytest.mark.asyncio
async def test_the_approve_door_names_the_stop_whose_cancel_was_not_confirmed(make):
    trader = make(100)
    stop = await _protect(trader, 100)
    _the_broker_holds_back_the_confirmation(trader)

    result = await _through(trader, 'approve')

    _require(not result.is_success() and REFUSAL in str(result.error), f'premise: {result.error}')
    assert _names_the_stop(str(result.error), stop), result.error
