"""What an exit does around the step where it cancels its owner's working exits.

``TradeExecutioner._coordinate_reduction`` makes room for a new exit by
cancelling the caller's own working reductions, waiting for each cancel to be
terminal, and re-counting what the position still allows. Between its first
look at the book and the send there are four suspension points (the
reservation journal read, twice; the cancel wait; the send), and the broker
keeps talking through all of them. Every refusal on that stretch decides
whether an exit is sent against shares that are no longer there -- and before
this file none of them was executed by any test (executioner.py lines 283,
348, 354 and the branch 338 -> 331, in a suite of 9,740).

All of it runs on the review harness' ``_coordinated_trader``: the real
``Trader`` placement paths, exit classification and flip split, the real
chokepoint and coordinator, the real reservation journal (a SQLite sidecar in
``tmp_path``) and lifecycle tracker. Only the broker is a fake, and here it
is made to do what a broker does at the awkward moment: stop answering the
position request, fill the stop instead of cancelling it, report the fill
before the position, confirm a cancel late.

The book is never the unit case: a second instrument is held (in the refusal
tests with its own working stop, which nothing may touch), positions are long
and short, exits come in through the approve and the direct door, and another
owner's reduction works beside the caller's.

At the bottom is the table of single broker events at each point where the
coordinator is suspended. Three of its cells end with an exit sent in full
against a position that is gone; they are strict xfails naming BUG-04.
"""
import asyncio
import threading
from decimal import Decimal

import pytest
from ib_async import Position, Stock

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.messaging.trader_service_api import TraderServiceApi

OTHER = Stock('OTHER', 'SMART', 'USD', conId=200)
OTHER_HELD = 70
DOORS = ('approve', 'direct')


@pytest.fixture
def make(tmp_path):
    """Build coordinated traders; close their tracker threads and journals."""
    traders = []

    def build(held=100):
        home = tmp_path / f'trader{len(traders)}'
        home.mkdir()
        trader = _coordinated_trader(home, held=held)
        trader.executioner._cancel_wait_timeout = 30.0   # only ever waited out by a test that says so
        trader.ACCEPTANCE_TIMEOUT_S = 0.2
        # A second instrument is held too. Whatever happens to AUDIT, nothing
        # may be read from, or done to, OTHER.
        trader.get_positions = lambda: [Position(trader.ib_account, _stock(), trader.inventory, 10),
                                        Position(trader.ib_account, OTHER, OTHER_HELD, 5)]
        traders.append(trader)
        return trader

    yield build
    for trader in traders:
        trader.order_tracker.close(timeout=1)
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _side(held):
    """The side that reduces the position, and a stop trigger on its far side."""
    return ('SELL', 8.0) if held > 0 else ('BUY', 12.0)


async def _protect(trader, quantity, owner='', contract=None):
    """A working stop of ``owner`` (blank = the operator), through the real path."""
    contract = contract or _stock()
    held = OTHER_HELD if contract is OTHER else trader.inventory
    action, trigger = _side(held)
    result = await trader.place_standalone_order(contract, action, quantity, 'STP', aux_price=trigger,
                                                 order_ref=owner)
    assert result.is_success(), result.error
    return trader.placed[-1]


async def _exit(trader, door, quantity, owner='global', intent='the-exit'):
    """The same reduction through the two doors an exit comes in by."""
    action, _ = _side(trader.inventory)
    if door == 'approve':
        return await trader.place_expressive_order(
            _stock(), action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)
    assert door == 'direct'
    return await TraderServiceApi(trader).place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        algo_name=owner, client_intent_id=intent)


def _book(trader):
    return [(t.contract.symbol, t.order.orderType, t.order.action, float(t.order.totalQuantity),
             t.orderStatus.status) for t in trader.placed]


def _sent_after(trader, n):
    return [(t.order.orderType, t.order.action, float(t.order.totalQuantity)) for t in trader.placed[n:]]


def _fill(trader, trade, quantity, *, position_feed_moves=True, position_after=None):
    """What IB's callbacks do to the session when ``quantity`` of a working
    reduction fills: the order status first; the position feed moves too, or
    lags (IB reports an execution before the position it changes)."""
    total = Decimal(str(trade.order.totalQuantity))
    filled = (trade.orderStatus.filled or Decimal(0)) + Decimal(str(quantity))
    trade.orderStatus.filled, trade.orderStatus.remaining = filled, total - filled
    trade.orderStatus.avgFillPrice = 9.0
    if filled == total:
        trade.orderStatus.status = 'Filled'
    trader.order_tracker.on_trade(trade)
    if position_after is not None:
        trader.inventory = position_after
    elif position_feed_moves:
        trader.inventory += -quantity if trade.order.action == 'SELL' else quantity


def _unreadable():
    raise ConnectionError('positions unreadable')


def _during_the_reservation_read(trader, callback):
    """Run ``callback`` on the event loop while coordination is suspended in
    its (off-loop) read of the reservation journal -- once.

    The read happens in an ``asyncio.to_thread`` worker; while it is in flight
    the loop is free and IB's order-status and position callbacks run there.
    """
    loop = asyncio.get_running_loop()
    journal = trader.server_order_journal()
    read = journal.reservations
    armed = [True]

    def reservations(account):
        rows = read(account)
        if armed[0]:
            armed[0] = False
            done = threading.Event()
            loop.call_soon_threadsafe(lambda: (callback(), done.set()))
            assert done.wait(10), 'the event loop never ran the broker callback'
        return rows

    journal.reservations = reservations
    return armed


# ---------------------------------------------------------------------------
# Before the cancel: the position cannot be read
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', ['raises', 'nan', 'infinite'])
async def test_position_unreadable_before_the_cancel_refuses_and_touches_nothing(make, door, held, how):
    """Something competes, so the exit must be sized against the position --
    and the position has just become unreadable. Nothing has been sent or
    cancelled yet: it must stay that way (UNKNOWN, never a blind send)."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    account = trader.ib_account
    broken = {'raises': _unreadable,
              'nan': lambda: [Position(account, _stock(), float('nan'), 10)],
              'infinite': lambda: [Position(account, _stock(), float('inf') * (1 if held > 0 else -1), 10)]}[how]
    count = trader.unobserved_reduction_quantity

    async def then_the_position_goes_dark(contract, action):
        value = await count(contract, action)
        trader.get_positions = broken
        return value

    trader.unobserved_reduction_quantity = then_the_position_goes_dark

    result = await _exit(trader, door, abs(held))

    assert not result.is_success()
    assert 'UNKNOWN: cannot coordinate reductions without broker inventory' in result.error, result.error
    trader.client.ib.cancelOrder.assert_not_called()
    assert (stop.orderStatus.status, bystander.orderStatus.status) == ('Submitted', 'Submitted')
    assert _sent_after(trader, 2) == [], 'an exit was sent against a position nobody could read'


# ---------------------------------------------------------------------------
# After the cancel: the position cannot be read, is gone, or has reversed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_position_unreadable_after_the_cancel_sends_nothing(make, door, held):
    """The caller's stop has been cancelled to make room; the position then
    cannot be read. The exit must not go out at its requested size."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    confirm = trader.client.ib.cancelOrder.side_effect

    def cancel_then_dark(order):
        confirm(order)
        trader.get_positions = _unreadable

    trader.client.ib.cancelOrder.side_effect = cancel_then_dark

    result = await _exit(trader, door, abs(held))

    assert not result.is_success()
    assert 'UNKNOWN: broker inventory unreadable after cancellation' in result.error, result.error
    assert stop.orderStatus.status == 'Cancelled' and bystander.orderStatus.status == 'Submitted'
    assert _sent_after(trader, 2) == [], 'an exit was sent against a position nobody could read'


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held,after,what', [
    (100, 0, 'flat'), (100, -50, 'reversed'), (100, -0.5, 'reversed by a fraction'),
    (-60, 0, 'flat'), (-60, 25, 'reversed'),
])
async def test_position_gone_or_reversed_after_the_cancel_sends_nothing(make, door, held, after, what):
    """The stop filled in answer to its cancel (and, for the reversed cases,
    more went with it). What is left is not a position this exit reduces: a
    SELL against a short, or a BUY against a long, would OPEN."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(
        trader, stop, abs(held), position_after=after)

    result = await _exit(trader, door, abs(held))

    assert not result.is_success()
    assert 'UNKNOWN: reduction already filled or reserved' in result.error, result.error
    assert _sent_after(trader, 2) == [], f'{what}: an order was sent that the position does not allow'
    assert bystander.orderStatus.status == 'Submitted'


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
async def test_a_partial_fill_during_the_cancel_shrinks_the_exit_to_what_is_left(make, held):
    """The stop fills 40% and the rest is cancelled; another owner's stop
    still holds a tenth. The exit is what remains after both."""
    trader = make(held)
    size = abs(held)
    foreign = await _protect(trader, size // 10, owner='orb_other')
    stop = await _protect(trader, size * 9 // 10)
    confirm = trader.client.ib.cancelOrder.side_effect

    def fill_then_cancel(order):
        _fill(trader, stop, size * 2 // 5)
        confirm(order)

    trader.client.ib.cancelOrder.side_effect = fill_then_cancel

    result = await _exit(trader, 'approve', size)

    assert result.is_success(), result.error
    assert _sent_after(trader, 2) == [('MKT', _side(held)[0], size // 2)], _book(trader)
    assert foreign.orderStatus.status == 'Submitted'
    assert trader.client.ib.cancelOrder.call_count == 1


# ---------------------------------------------------------------------------
# What the pass says it displaced
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
async def test_a_stop_that_filled_instead_of_cancelling_is_not_reported_as_cancelled(make, held):
    """`protect` puts back, or at least names, the stop its replacement
    displaced. A stop that FILLED was not displaced: naming it would send the
    operator to re-protect shares that were just sold."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(trader, stop, abs(held))

    action, _ = _side(held)
    result = await trader.place_standalone_order(_stock(), action, abs(held), 'TRAIL', trailing_percent=5)

    assert not result.is_success()
    assert 'CANCELLED' not in result.error and 're-placed' not in result.error, result.error
    assert len(trader.placed) == 1, f'a stop was re-placed for shares already sold: {_book(trader)}'
    assert trader.executioner.pop_displaced() == []


@pytest.mark.asyncio
async def test_a_stop_that_filled_is_not_reported_by_a_failed_direct_close_either(make):
    trader = make(100)
    stop = await _protect(trader, 100)
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(trader, stop, 100)

    result = await _exit(trader, 'direct', 100)

    assert not result.is_success()
    assert 'CANCELLED' not in result.error, result.error
    assert len(trader.placed) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
async def test_a_stop_cancelled_after_a_partial_fill_is_reported_with_what_remained(make, held):
    """The complement: a stop that did cancel IS reported, at the quantity it
    still had -- 60% of it, not the size it was placed with."""
    trader = make(held)
    size = abs(held)
    stop = await _protect(trader, size)
    confirm = trader.client.ib.cancelOrder.side_effect

    def fill_then_cancel(order):
        _fill(trader, stop, size * 2 // 5)
        confirm(order)

    trader.client.ib.cancelOrder.side_effect = fill_then_cancel

    result = await _exit(trader, 'approve', size)

    assert result.is_success(), result.error
    (contract, order, remaining), = trader.executioner.pop_displaced()
    assert (contract.conId, order.orderId, float(remaining)) == (100, stop.order.orderId, size * 3 // 5)


# ---------------------------------------------------------------------------
# The cancel wait
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
async def test_the_exit_is_not_sent_until_the_cancel_is_confirmed(make, held):
    """A cancel is a request until the broker answers. Here the answer comes
    a few polls later; the exit must wait for it, not merely for the request."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    timeline = []
    loop = asyncio.get_running_loop()
    place = trader.client.subscribe_place_order.side_effect

    def confirmed():
        stop.orderStatus.status = 'Cancelled'
        trader.order_tracker.on_trade(stop)
        timeline.append('cancel confirmed')

    def request_cancel(order):
        timeline.append('cancel requested')
        stop.orderStatus.status = 'PendingCancel'
        trader.order_tracker.on_trade(stop)
        loop.call_later(0.12, confirmed)

    async def send(contract, order):
        timeline.append(f'sent while the stop was {stop.orderStatus.status}')
        return await place(contract, order)

    trader.client.ib.cancelOrder.side_effect = request_cancel
    trader.client.subscribe_place_order.side_effect = send

    result = await _exit(trader, 'approve', abs(held))

    assert result.is_success(), result.error
    assert timeline == ['cancel requested', 'cancel confirmed', 'sent while the stop was Cancelled']


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['approve', 'protect'])
async def test_a_cancel_that_is_never_confirmed_sends_nothing_and_does_not_claim_a_cancel(make, door):
    """The stop is still working at the broker (PendingCancel). Nothing may be
    sent beside it, and nobody may be told it was cancelled."""
    trader = make(100)
    stop = await _protect(trader, 100)
    trader.executioner._cancel_wait_timeout = 0.0

    def pending(order):
        stop.orderStatus.status = 'PendingCancel'
        trader.order_tracker.on_trade(stop)

    trader.client.ib.cancelOrder.side_effect = pending

    if door == 'approve':
        result = await _exit(trader, 'approve', 100)
    else:
        result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)

    assert not result.is_success()
    assert 'UNKNOWN: competing reduction cancellation not confirmed' in result.error, result.error
    assert 'CANCELLED' not in result.error, result.error
    assert _book(trader) == [('AUDIT', 'STP', 'SELL', 100.0, 'PendingCancel')]
    assert trader.executioner.pop_displaced() == []


# ---------------------------------------------------------------------------
# When the position is read: after the last look at the reservation journal
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_a_fill_reported_while_the_reservations_are_read_is_seen_by_the_capacity_check(make, door, held):
    """Another owner's stop covers the whole position. While coordination is
    reading the reservation journal, 40% of that stop fills: the position is
    now 60% and the stop still claims all of it. An exit of 40% fitted beside
    the stop a moment ago and does not fit any more -- it must be refused
    (DEFERRED: every remaining share is the other owner's), not placed on
    the strength of a position read before the fill."""
    trader = make(held)
    size = abs(held)
    foreign = await _protect(trader, size, owner='orb_other')
    _during_the_reservation_read(trader, lambda: _fill(trader, foreign, size * 2 // 5))

    result = await _exit(trader, door, size * 2 // 5)

    assert not result.is_success()
    assert 'DEFERRED' in result.error, result.error
    assert _sent_after(trader, 1) == [], (
        f'{size * 2 // 5} sent beside a stop of {size * 3 // 5} on a position of {size * 3 // 5}')
    trader.client.ib.cancelOrder.assert_not_called()
    assert foreign.orderStatus.status == 'Submitted'


# ---------------------------------------------------------------------------
# One broker event, at every point where the exit is suspended (and BUG-04)
# ---------------------------------------------------------------------------

def _after_the_cancel_is_confirmed(trader, callback):
    """Run ``callback`` once, when coordination has counted the reservations
    for the SECOND time -- after its cancel is terminal, before it reads the
    position it will size the exit against."""
    count = trader.unobserved_reduction_quantity
    calls = [0]

    async def counting(contract, action):
        value = await count(contract, action)
        calls[0] += 1
        if calls[0] == 2:
            callback()
        return value

    trader.unobserved_reduction_quantity = counting


# What the broker does, and how many fifths of the position are truly left.
_EVENTS = {
    'the stop fills': (lambda trader, stop, size: _fill(trader, stop, size), 0),
    'the stop fills and the position feed lags': (
        lambda trader, stop, size: _fill(trader, stop, size, position_feed_moves=False), 0),
    'the stop fills 40%': (lambda trader, stop, size: _fill(trader, stop, size * 2 // 5), 3),
    '40% is sold elsewhere': (
        lambda trader, stop, size: setattr(trader, 'inventory', trader.inventory * 3 // 5), 3),
}
_BUG_04 = pytest.mark.xfail(strict=True, reason=(
    'BUG-04: an exit is sent in full against a position its own stop has just closed -- the '
    'position is not read again when nothing competes after the reservation read, and a fill '
    'already reported on the order being cancelled is not subtracted while ib.positions() lags'))
_CELLS = [
    # S06-B1: the stop fills while coordination awaits the reservation journal.
    pytest.param('during the first reservation read', 'the stop fills', marks=_BUG_04,
                 id='reservation-read--stop-fills'),
    pytest.param('during the first reservation read', 'the stop fills and the position feed lags', marks=_BUG_04,
                 id='reservation-read--stop-fills-position-lags'),
    pytest.param('during the first reservation read', 'the stop fills 40%', id='reservation-read--stop-fills-40pc'),
    pytest.param('during the first reservation read', '40% is sold elsewhere', id='reservation-read--sold-elsewhere'),
    pytest.param('while the cancel is pending', 'the stop fills', id='cancel-pending--stop-fills'),
    # S06-B2: the stop answers its cancel with Filled before the position feed moves.
    pytest.param('while the cancel is pending', 'the stop fills and the position feed lags', marks=_BUG_04,
                 id='cancel-pending--stop-fills-position-lags'),
    pytest.param('while the cancel is pending', 'the stop fills 40%', id='cancel-pending--stop-fills-40pc'),
    pytest.param('while the cancel is pending', '40% is sold elsewhere', id='cancel-pending--sold-elsewhere'),
    pytest.param('after the cancel is confirmed', '40% is sold elsewhere', id='cancel-confirmed--sold-elsewhere'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('when,what', _CELLS)
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_no_broker_event_around_the_cancel_gets_an_exit_sent_for_shares_that_are_gone(
        make, door, held, when, what):
    """The table. The owner's stop covers the whole position, the owner
    closes the whole position, and ONE thing happens at the broker at one of
    the three points where coordination is suspended before it sizes the
    exit. (A cancelled stop cannot fill, so the last row has one column.)

    Whatever happens, what the exit sends plus what the stop can still
    execute never exceeds the position the account really holds -- and the
    exit still closes exactly what is left.

    Three cells are BUG-04; S06-B1 and S06-B2 are the reproduced ones.
    Reached BEFORE the close is requested, the broker state of the first is
    refused (the control below)."""
    trader = make(held)
    size = abs(held)
    stop = await _protect(trader, size, owner='proposal')
    happen, fifths_left = _EVENTS[what]
    left = size * fifths_left // 5

    def event():
        happen(trader, stop, size)

    if when == 'during the first reservation read':
        _during_the_reservation_read(trader, event)
    elif when == 'while the cancel is pending':
        confirm = trader.client.ib.cancelOrder.side_effect

        def cancel(order):
            event()
            if stop.orderStatus.status != 'Filled':
                confirm(order)

        trader.client.ib.cancelOrder.side_effect = cancel
    else:
        _after_the_cancel_is_confirmed(trader, event)

    await _exit(trader, door, size)

    sent = sum(quantity for _type, _side, quantity in _sent_after(trader, 1))
    working = 0.0 if stop.orderStatus.status in ('Filled', 'Cancelled') else float(stop.orderStatus.remaining)
    assert sent + working <= left, (
        f'{what} {when}: {left} left of {size}, yet {_sent_after(trader, 1)} was sent'
        + (f' beside a stop still working for {working:g}' if working else ''))
    assert all(side == _side(held)[0] for _type, side, _quantity in _sent_after(trader, 1))
    assert sent == left, f'{what} {when}: {left} left of {size}, the exit sent {sent:g}'


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_control_a_stop_that_filled_before_the_close_is_requested_leaves_nothing_to_send(make, door, held):
    """The broker state of the first BUG-04 cell, reached BEFORE the close is
    requested: the stop has filled and the position is flat. The close is
    then an opening order; with no risk gate it is refused."""
    trader = make(held)
    stop = await _protect(trader, abs(held), owner='proposal')
    _fill(trader, stop, abs(held))

    result = await _exit(trader, door, abs(held))

    assert not result.is_success()
    assert _sent_after(trader, 1) == []


