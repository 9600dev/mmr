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

And what the caller does next. Sent again once the journal answers, the same
intent is not placed twice. Sent again while the journal is STILL failing - a
caller cannot know which - an open is not placed twice either, and an exit is
(NEW-WP24-A, strict xfails): a second reduction, never an oversell.

Examples here; ``tests/invariants/test_placement_fault_table.py`` states the
same thing for every storage call the placement makes. The real coordinated
Trader of the review harness: real SQLite journal, real lifecycle tracker,
executioner and gate; the broker acknowledges and never fills.
"""
import sqlite3

import pytest

from order_lock_harness import CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader, storage_trader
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


@pytest.fixture
def trader_with_the_real_event_store(tmp_path):
    """The same Trader with the store production puts behind its risk gate, an
    ``EventStore`` on a DuckDB file. The review harness keeps events in a list
    whose history read cannot compare the timestamps a cancelled order leaves
    there: an OPEN that follows a cancellation is refused on that fixture for
    a reason of the fixture's own, and a test that expects the refusal would
    pass for it."""
    trader = storage_trader(tmp_path, BOOK)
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
async def test_once_the_journal_answers_again_the_order_can_be_reconciled_and_cannot_be_sent_again(
        trader, failing, times, path, contract, action, quantity):
    """The resend here FOLLOWS the outage. The one a caller makes while the
    journal is still failing is further down: it is not the same answer."""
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


# --------------------------------------------------------------------------- sent again while the journal still fails
#
# A caller that is told UNKNOWN does not know when the journal answers again,
# and some callers send the same intent again at once. "Cannot be sent again"
# above is asked after the outage; here the journal is as the first send left
# it. An OPEN is not placed twice. A REDUCTION is, whenever the journal can no
# longer be read (NEW-WP24-A): the row that says "already sent" cannot be
# read, a reduction is let through on an in-memory claim, and nothing in
# memory knows that this intent was claimed durably and sent.

NEW_WP24_A = (
    'NEW-WP24-A (found in the review of WP-24; in neither gap register; it belongs with G19): the same EXIT '
    'intent sent again while the journal is still down is placed a second time and answered success - the '
    'resend\'s durable claim or read raises, the order reduces exposure, and the in-memory emergency journal '
    'has never seen the intent (trading_runtime.py:2326-2351; the arm that answered the first send is '
    '2383-2392). SELL 40 of 100 long leaves two working orders, 80 shares on offer where 40 were asked for '
    'once; SELL 60 of 100 has its first order cancelled and a second placed. Never more than the position')

#: The failures above that never clear.
STILL_FAILING = [failure for failure in FAILURES if failure.values[1] is None]
OPENS = [order for order in ORDERS if order.values[0] in (UNHELD, FOREIGN)]
#: contract, action, quantity, the size of the position it reduces
EXITS = [
    pytest.param(LONG, 'SELL', 40, 100, id='sell 40 of 100 long'),
    pytest.param(LONG, 'SELL', 60, 100, id='sell 60 of 100 long'),
    pytest.param(SHORT, 'BUY', 15, 40, id='cover 15 of 40 short'),
    pytest.param(SHORT, 'BUY', 40, 40, id='cover the short'),
    pytest.param(CALLS, 'SELL', 2, 3, id='sell 2 of 3 calls'),
]


class _Setup(Exception):
    """The scenario did not come about. Not an AssertionError on purpose: a strict
    xfail below expects its ASSERTION to fail, and must not hide a broken set-up."""


async def _sent_and_answered_unknown(trader, failing, path, contract, action, quantity):
    """The first send: at the broker, answered UNKNOWN, the journal left failing."""
    _journal_fails_once_the_broker_has_the_order(trader, failing)
    first = await _place(trader, path, contract, action, quantity)
    if len(trader.placed) != 1 or not str(first.error).startswith('UNKNOWN:'):
        raise _Setup(f'the first send: {_at_broker(trader)}, answered {first.error!r}')


def _exit_resends():
    """Every exit under every lasting failure; the ones NEW-WP24-A makes false are strict xfails."""
    cases = []
    for failure in STILL_FAILING:
        calls = failure.values[0]
        # With the row unreadable the resend is placed again. With only the
        # final write failing, the claim and the read still answer.
        marks = [pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP24_A)] if 'get' in calls else []
        cases += [pytest.param(calls, *order.values[:3], id=f'{failure.id}-{order.id}', marks=marks)
                  for order in EXITS]
    return cases


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', OPENS)
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, times', STILL_FAILING)
async def test_an_open_sent_again_while_the_journal_is_still_failing_is_not_placed_twice(
        trader, failing, times, path, contract, action, quantity):
    await _sent_and_answered_unknown(trader, failing, path, contract, action, quantity)
    again = await _place(trader, path, contract, action, quantity)          # the journal is STILL failing
    assert len(trader.placed) == 1, f'the same opening intent reached the broker twice: {_at_broker(trader)}'
    assert not again.is_success()
    assert again.not_submitted is False, 'the intent\'s order is at the broker: "nothing was sent" is not true of it'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, contract, action, quantity', _exit_resends())
async def test_an_exit_sent_again_while_the_journal_is_still_failing_is_not_placed_twice(
        trader, failing, path, contract, action, quantity):
    await _sent_and_answered_unknown(trader, failing, path, contract, action, quantity)
    again = await _place(trader, path, contract, action, quantity)          # the journal is STILL failing
    assert len(trader.placed) == 1, (
        f'the same intent reached the broker twice: {_at_broker(trader)}; '
        f'the resend was answered success={again.is_success()} {str(again.error or "")!r}')
    assert not again.is_success()
    assert again.not_submitted is False


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity, held', EXITS)
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, times', STILL_FAILING)
async def test_what_a_resend_while_the_journal_is_still_failing_leaves_working_never_exceeds_the_position(
        trader, failing, times, path, contract, action, quantity, held):
    """What NEW-WP24-A is and is not: a second reduction, never an oversell.
    Holds today and has to hold for whatever fixes it."""
    await _sent_and_answered_unknown(trader, failing, path, contract, action, quantity)
    await _place(trader, path, contract, action, quantity)                  # the journal is STILL failing
    working = [(side, size) for side, size, _conid, status in _at_broker(trader) if status == 'Submitted']
    assert all(side == action for side, _size in working)
    assert sum(size for _side, size in working) <= held, f'{working} working against a position of {held}'


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity, held', [
    pytest.param(LONG, 'SELL', 130, 100, id='sell 130 against 100 long'),
    pytest.param(SHORT, 'BUY', 55, 40, id='buy 55 against 40 short'),
])
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('failing, times', STILL_FAILING)
async def test_an_order_through_zero_sent_again_while_the_journal_is_still_failing_adds_no_opening_order(
        trader_with_the_real_event_store, failing, times, path, contract, action, quantity, held):
    """Both halves are at the broker and the journal cannot say so. Whatever
    the resend sends, it is not a second opening half: what it adds is within
    the position, and what is left working is no more than was asked for."""
    trader = trader_with_the_real_event_store
    _journal_fails_once_the_broker_has_the_order(trader, failing)
    first = await _place(trader, path, contract, action, quantity)
    before = _at_broker(trader)
    if (before != [(action, float(held), contract.conId, 'Submitted'),
                   (action, float(quantity - held), contract.conId, 'Submitted')]
            or not str(first.error).startswith('UNKNOWN:')):
        raise _Setup(f'the first send: {before}, answered {first.error!r}')

    await _place(trader, path, contract, action, quantity)                  # the journal is STILL failing
    after = _at_broker(trader)
    added = after[len(before):]
    assert sum(size for _side, size, _conid, _status in added) <= held, (
        f'the resend sent {added} against a position of {held}: an opening order while the journal is down')
    working = [size for _side, size, _conid, status in after if status == 'Submitted']
    assert sum(working) <= quantity, f'{after}: more is working than the {quantity} that were asked for'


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
