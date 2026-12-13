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
coordinator is suspended. Three combinations end with an exit sent in full
against a position that is gone (BUG-04). That is decided -- an exit is placed
as requested, the owner's decision 3 of 2026-12-13 -- so they are not cells
of the table: they are a test of their own, of what IS sent.

The owner's working exit is not always a stop: the displacement is run for a
take-profit limit, a trailing stop and a market order that has not filled.
Nor is the new exit always a market order: through ``protect`` it is a stop,
a trailing stop or a take-profit limit, and each of them is run beside each
kind of working exit, the owner's and another owner's.

The reservations are counted twice, before the cancel and after it. What an
earlier send of unknown outcome holds is what it holds at the second count:
the broker may have reported its fate in between.

The position is read twice as well, after each count, and each read is
reached two ways: the first with an order working or with only an
unconfirmed claim on the shares, the second after a cancel or with nothing
to cancel (the exit is still cut to what another owner leaves free). At each
of the four a position that cannot be believed refuses the exit and sends
nothing -- whether the request fails or answers with something that is not
a number of shares. An infinite position is the one that matters: believed,
it has room for any exit, and after a cancel the owner's stop is already gone.

That is held for every way this file sends an exit, not for a market order
alone: at each of the four it is also run for a LIMIT exit through the
approve and the direct door, and for a stop, a trailing stop and a
take-profit limit through ``protect`` -- the door at which the coordinator is
told that the order is protective.

The refusal that follows on the same pass -- the position read after the
cancel can be believed and is gone, has reversed, or has nothing left for
the exit -- is run for each of those exits as well, for the operator and for
a strategy: a protective order that got past it against a reversed position
would open. Gone one read EARLIER, before the cancel, the position sends
nothing either; what the caller is then told blames an owner who does not
exist (NEW-WP-02-1, a strict xfail of its own).

And both hold whoever sends the exit and whatever competes for the shares:
named cases and generated books run a strategy's exits beside the
operator's, every combination of the sender's own working exits, other
owners' and an unconfirmed claim at either read, exits for part of the
position, and a position that reads infinite on the other side of flat.

A test here scripts the broker, so each one checks that the broker did what
was scripted. Those checks raise ``HarnessError``, never ``AssertionError``:
a test whose event did not take place fails as a script that did not run,
not as a statement about the coordinator.
"""
import asyncio
import tempfile
import threading
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import NamedTuple

import pytest
import reactivex.operators as ops
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import OrderStatus, Position, Stock, Trade

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.ib_compat import new_market_order
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.approved_order import ExitReason, mint_approved_order

OTHER = Stock('OTHER', 'SMART', 'USD', conId=200)
OTHER_HELD = 70
DOORS = ('approve', 'direct')


class HarnessError(Exception):
    """The scripted broker did not do what the test scripted."""


def _require(condition, message):
    if not condition:
        raise HarnessError(message)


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
    _require(result.is_success(), f'the stop was not placed: {result.error}')
    return trader.placed[-1]


async def _working_exit(trader, kind, quantity, owner=''):
    """A working exit of ``owner`` that is not a stop, through the real path
    for its kind: a take-profit limit or a trailing stop through ``protect``,
    a close at market through ``approve`` (this broker fills nothing, so the
    order stays working)."""
    action, _ = _side(trader.inventory)
    if kind == 'MKT':
        result = await trader.place_expressive_order(
            _stock(), action, quantity, {'order_type': 'MARKET'}, algo_name=owner,
            client_intent_id=f'working-exit-{len(trader.placed)}')
    elif kind == 'LMT':
        result = await trader.place_standalone_order(
            _stock(), action, quantity, 'LMT', limit_price=12.5 if action == 'SELL' else 7.5, order_ref=owner)
    else:
        result = await trader.place_standalone_order(
            _stock(), action, quantity, 'TRAIL', trailing_percent=5, order_ref=owner)
    _require(result.is_success(), f'the {kind} order was not placed: {result.error}')
    trade = trader.placed[-1]
    _require((trade.order.orderType, float(trade.order.totalQuantity), trade.orderStatus.status)
             == (kind, quantity, 'Submitted'), f'expected a working {kind} {quantity}: {_book(trader)}')
    return trade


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


# How a position cannot be believed: the request fails, or it answers with
# something that is not a number of shares.
UNBELIEVABLE = ('raises', 'nan', 'infinite')


def _position_that_cannot_be_believed(trader, held, how):
    """What the position request answers from now on. 'infinite' is on the
    position's own side -- the answer that, taken for a number, still looks
    like a long (or a short) with room for any exit. The second instrument
    is reported as before, and readable."""
    if how == 'raises':
        return _unreadable
    account = trader.ib_account
    reading = float('nan') if how == 'nan' else float('inf') * (1 if held > 0 else -1)
    return lambda: [Position(account, _stock(), reading, 10), Position(account, OTHER, OTHER_HELD, 5)]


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


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_beside_an_unconfirmed_send_alone_refuses_and_sends_nothing(make, door, held, how):
    """No order is working on the instrument at all. Two fifths of the
    position are claimed by an earlier send whose outcome is unknown, so the
    exit must still be sized against the position -- and the position has
    just become unreadable. A claim holds shares exactly as a working order
    does: beside it, a position that cannot be believed is no more a licence
    to send than beside a stop. (Taken for a number, an infinite position has
    room for the close AND the claim: 140% of what is held.)"""
    trader = make(held)
    size = abs(held)
    await _lost_send(trader, size * 2 // 5)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    broken = _position_that_cannot_be_believed(trader, held, how)
    count = trader.unobserved_reduction_quantity

    async def then_the_position_goes_dark(contract, action):
        value = await count(contract, action)
        trader.get_positions = broken
        return value

    trader.unobserved_reduction_quantity = then_the_position_goes_dark

    result = await _exit(trader, door, size)

    assert _sent_after(trader, 1) == [], 'an exit was sent against a position nobody could read'
    assert not result.is_success()
    assert 'UNKNOWN: cannot coordinate reductions without broker inventory' in result.error, result.error
    trader.client.ib.cancelOrder.assert_not_called()
    assert bystander.orderStatus.status == 'Submitted'


# ---------------------------------------------------------------------------
# After the cancel: the position cannot be read, is gone, or has reversed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_after_the_cancel_sends_nothing(make, door, held, how):
    """The caller's stop has been cancelled to make room; the position then
    cannot be read. The exit must not go out at its requested size.

    The owner's stop is already gone here, so what gets past this refusal is
    an exit with nothing beside it. "Cannot be read" is the request failing,
    and it is equally an answer that is not a number of shares: an infinite
    position, believed, has room for any exit, and the exit goes out in full
    against whatever is really there."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    confirm = trader.client.ib.cancelOrder.side_effect
    broken = _position_that_cannot_be_believed(trader, held, how)

    def cancel_then_dark(order):
        confirm(order)
        trader.get_positions = broken

    trader.client.ib.cancelOrder.side_effect = cancel_then_dark

    result = await _exit(trader, door, abs(held))

    assert _sent_after(trader, 2) == [], 'an exit was sent against a position nobody could read'
    assert not result.is_success()
    assert 'UNKNOWN: broker inventory unreadable after cancellation' in result.error, result.error
    assert stop.orderStatus.status == 'Cancelled' and bystander.orderStatus.status == 'Submitted'


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_at_the_second_count_sends_nothing_when_nothing_had_to_be_cancelled(
        make, door, held, how):
    """The position is read a second time whether or not anything was
    cancelled: it is what the exit is finally sized against.

    Another owner's stop holds two fifths and the operator closes everything.
    Nothing of the operator's is working, so no cancel is sent; the close is
    to be cut to the three fifths that stop leaves free. Between the first
    look at the position and the second (while the reservations are counted
    again) the position becomes unreadable. Sized against an infinite
    position the close would go out whole beside the other owner's stop: 140%
    of what is held. Nothing may be sent, and nothing was touched."""
    trader = make(held)
    size = abs(held)
    theirs = await _protect(trader, size * 2 // 5, owner='orb_other')
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    broken = _position_that_cannot_be_believed(trader, held, how)
    count = trader.unobserved_reduction_quantity
    counted = []

    async def then_the_position_goes_dark(contract, action):
        value = await count(contract, action)
        counted.append(value)
        if len(counted) == 2:
            trader.get_positions = broken
        return value

    trader.unobserved_reduction_quantity = then_the_position_goes_dark

    result = await _exit(trader, door, size)

    _require(len(counted) >= 2, f'the reservations were counted {len(counted)} time(s): the position never went dark')
    assert _sent_after(trader, 2) == [], 'an exit was sent against a position nobody could read'
    assert not result.is_success()
    assert 'UNKNOWN: broker inventory unreadable' in result.error, result.error
    trader.client.ib.cancelOrder.assert_not_called()
    assert (theirs.orderStatus.status, bystander.orderStatus.status) == ('Submitted', 'Submitted')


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


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_nothing_is_left_for_the_exit_when_its_stop_filled_and_another_owner_holds_the_rest(make, door, held):
    """Half the position is under another owner's stop, half under the
    operator's. The operator closes everything and its stop FILLS in answer
    to the cancel: half the position is left, and the other owner's stop
    holds all of it. There is nothing for this close to sell.

    It is refused UNKNOWN (a fill happened that the caller must reconcile),
    with nothing sent -- in particular no order for a quantity of zero -- and
    the other owner's stop untouched. And the refusal does not use the intent
    up: once that owner has retired its stop, the SAME close goes through,
    for the half that is left and no more."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    foreign = await _protect(trader, size // 2, owner='orb_other')
    stop = await _protect(trader, size // 2)
    confirm = trader.client.ib.cancelOrder.side_effect
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(trader, stop, size // 2)

    result = await _exit(trader, door, size)

    _require(stop.orderStatus.status == 'Filled' and abs(trader.inventory) == size // 2,
             f'the stop did not fill in answer to its cancel: {_book(trader)}')
    assert not result.is_success()
    assert 'UNKNOWN: reduction already filled or reserved' in result.error, result.error
    assert _sent_after(trader, 2) == [], f'sent with nothing left to sell: {_book(trader)}'
    assert foreign.orderStatus.status == 'Submitted' and trader.client.ib.cancelOrder.call_count == 1

    trader.client.ib.cancelOrder.side_effect = confirm
    foreign.orderStatus.status = 'Cancelled'            # its owner retires it
    trader.order_tracker.on_trade(foreign)
    await _exit(trader, door, size)

    assert _sent_after(trader, 2) == [('MKT', action, size // 2)], (
        f'the same close, retried with nothing in its way, sent {_sent_after(trader, 2)}')


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how,fraction_left', [('is cancelled by its owner', 1.0), ('fills', 0.5)])
async def test_another_owners_stop_that_ends_while_the_cancel_is_pending_holds_nothing_any_more(
        make, door, held, how, fraction_left):
    """Half the position is under another owner's stop, half under the
    operator's; the operator closes everything. While the operator's own
    cancel is pending the OTHER stop ends. What it held is free again (or,
    if it filled, gone with the position): the close is sized against the
    orders that are working when its cancel is confirmed, not against the
    ones it saw before -- everything that is left, and nothing beyond it."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    foreign = await _protect(trader, size // 2, owner='orb_other')
    stop = await _protect(trader, size // 2)
    confirm = trader.client.ib.cancelOrder.side_effect

    def cancel(order):
        if how == 'fills':
            _fill(trader, foreign, size // 2)
        else:
            foreign.orderStatus.status = 'Cancelled'
            trader.order_tracker.on_trade(foreign)
        confirm(order)

    trader.client.ib.cancelOrder.side_effect = cancel

    result = await _exit(trader, door, size)

    left = size * fraction_left
    _require((foreign.orderStatus.status, stop.orderStatus.status, abs(trader.inventory))
             == ('Filled' if how == 'fills' else 'Cancelled', 'Cancelled', left),
             f'the other stop did not end as scripted: {_book(trader)}, position {trader.inventory}')
    assert result.is_success(), result.error
    assert _sent_after(trader, 2) == [('MKT', action, left)], (
        f'{left:g} left and nothing else working, yet the close sent {_sent_after(trader, 2)}')
    assert trader.client.ib.cancelOrder.call_count == 1


# ---------------------------------------------------------------------------
# Whatever kind of order the working exit is
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('kind', ['LMT', 'TRAIL', 'MKT'])
async def test_the_owners_working_exit_makes_room_whatever_kind_of_order_it_is(make, door, held, kind):
    """The operator's take-profit limit, trailing stop or unfilled market
    order holds the whole position, and the operator closes it. The close
    can only go out by displacing that order -- exactly as it displaces a
    stop. Coordination that knew how to displace stops only would leave the
    close refused and the position waiting on an order that may never
    trade."""
    trader = make(held)
    resting = await _working_exit(trader, kind, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)

    result = await _exit(trader, door, abs(held))

    assert result.is_success(), result.error
    assert resting.orderStatus.status == 'Cancelled', f'the working {kind} order was left in place: {_book(trader)}'
    assert _sent_after(trader, 2) == [('MKT', _side(held)[0], abs(held))], _book(trader)
    assert bystander.orderStatus.status == 'Submitted'
    assert trader.client.ib.cancelOrder.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('kind', ['LMT', 'TRAIL', 'MKT'])
async def test_another_owners_working_exit_holds_its_shares_whatever_kind_of_order_it_is(make, door, held, kind):
    """A strategy's take-profit limit, trailing stop or unfilled market order
    holds two fifths of the position. An operator close of everything leaves
    it alone and sells the other three fifths."""
    trader = make(held)
    size = abs(held)
    theirs = await _working_exit(trader, kind, size * 2 // 5, owner='orb_other')

    result = await _exit(trader, door, size)

    assert result.is_success(), result.error
    assert _sent_after(trader, 1) == [('MKT', _side(held)[0], size * 3 // 5)], _book(trader)
    assert theirs.orderStatus.status == 'Submitted'
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('kind', ['LMT', 'TRAIL', 'MKT'])
async def test_a_working_exit_that_is_not_a_stop_and_fills_instead_of_cancelling_leaves_nothing_to_send(
        make, held, kind):
    """The complement of the stop case above, for the orders that fill at any
    moment: the operator's take-profit (or its market order) fills in answer
    to the cancel. The position is gone and the close with it."""
    trader = make(held)
    resting = await _working_exit(trader, kind, abs(held))
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(trader, resting, abs(held))

    result = await _exit(trader, 'approve', abs(held))

    _require(resting.orderStatus.status == 'Filled' and trader.inventory == 0,
             f'the {kind} order did not fill in answer to its cancel: {_book(trader)}')
    assert not result.is_success()
    assert 'UNKNOWN: reduction already filled or reserved' in result.error, result.error
    assert _sent_after(trader, 1) == [], f'an order was sent for shares already sold: {_book(trader)}'


# ---------------------------------------------------------------------------
# Whatever kind of order the new exit is: `protect` places a stop, a trailing
# stop or a take-profit limit
# ---------------------------------------------------------------------------
# Every exit above is a market order (approve, direct) or a trailing stop.
# `mmr protect` places any of three kinds through place_standalone_order, and
# each of them is a second executable reduction of the same shares until the
# order it replaces is gone -- a take-profit limit as much as a stop.

PROTECTIVE_KINDS = ('STP', 'TRAIL', 'LMT')


async def _protect_as(trader, kind, quantity, owner=''):
    """What `mmr protect` sends for ``owner``: a stop (--stop), a trailing
    stop (--trailing-stop-pct) or a take-profit limit (--take-profit), priced
    on the side of a market near 10 where an order of that kind rests."""
    action, _ = _side(trader.inventory)
    selling = action == 'SELL'
    price = {'STP': {'aux_price': 8.5 if selling else 11.5}, 'TRAIL': {'trailing_percent': 5},
             'LMT': {'limit_price': 12.5 if selling else 7.5}}[kind]
    return await trader.place_standalone_order(_stock(), action, quantity, kind, order_ref=owner, **price)


async def _resting(trader, kind, quantity, owner=''):
    """A working exit of ``owner`` of any of the four kinds."""
    if kind == 'STP':
        return await _protect(trader, quantity, owner=owner)
    return await _working_exit(trader, kind, quantity, owner=owner)


def _executable(trader):
    """What can still execute on AUDIT: every order there that has not ended."""
    return sum(float(t.order.totalQuantity) - float(t.orderStatus.filled or 0) for t in trader.placed
               if t.contract.conId == _stock().conId
               and t.orderStatus.status not in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive'))


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('resting', ['STP', 'TRAIL', 'LMT', 'MKT'])
@pytest.mark.parametrize('kind', PROTECTIVE_KINDS)
async def test_a_protective_order_of_any_kind_replaces_the_owners_working_exit_for_the_same_shares(
        make, held, resting, kind):
    """The operator's working exit holds the whole position and the operator
    protects the whole position again -- with a stop, a trailing stop or a
    take-profit limit. The new order replaces the old one: the old one is
    cancelled first, ONE order of the kind asked for goes out, and what can
    execute never exceeds the position. Left beside each other the two could
    both execute: twice the position, the second half of it an opening
    nobody asked for."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    old = await _resting(trader, resting, size)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)

    result = await _protect_as(trader, kind, size)

    assert _executable(trader) <= size, (
        f'{_executable(trader):g} can execute against {size} held: {_book(trader)}')
    assert result.is_success(), result.error
    assert old.orderStatus.status == 'Cancelled', f'the working {resting} order was left in place: {_book(trader)}'
    assert _sent_after(trader, 2) == [(kind, action, size)], _book(trader)
    assert bystander.orderStatus.status == 'Submitted'
    assert trader.client.ib.cancelOrder.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('resting', ['STP', 'TRAIL', 'LMT', 'MKT'])
@pytest.mark.parametrize('kind', PROTECTIVE_KINDS)
async def test_a_protective_order_of_any_kind_waits_behind_another_owners_working_exit(make, held, resting, kind):
    """A strategy's working exit holds the whole position. The operator's
    stop, trailing stop or take-profit for the same shares is refused
    DEFERRED: nothing is sent and the strategy's order is not cancelled."""
    trader = make(held)
    size = abs(held)
    theirs = await _resting(trader, resting, size, owner='orb_other')

    result = await _protect_as(trader, kind, size)

    assert not result.is_success() and 'DEFERRED' in result.error, result.error
    assert _sent_after(trader, 1) == [], f'{kind} sent beside another owner\'s {resting}: {_book(trader)}'
    assert theirs.orderStatus.status == 'Submitted'
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('kind', PROTECTIVE_KINDS)
async def test_a_protective_order_of_any_kind_is_cut_to_what_another_owner_leaves_free(make, held, kind):
    """A strategy's stop holds two fifths of the position; the operator's own
    stop holds the rest. A new protective order for everything displaces the
    operator's stop and is cut to the three fifths the strategy's stop does
    not hold -- whichever kind it is."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    theirs = await _protect(trader, size * 2 // 5, owner='orb_other')
    mine = await _protect(trader, size * 3 // 5)

    result = await _protect_as(trader, kind, size)

    assert _executable(trader) <= size, (
        f'{_executable(trader):g} can execute against {size} held: {_book(trader)}')
    assert result.is_success(), result.error
    assert _sent_after(trader, 2) == [(kind, action, size * 3 // 5)], _book(trader)
    assert (theirs.orderStatus.status, mine.orderStatus.status) == ('Submitted', 'Cancelled')
    assert trader.client.ib.cancelOrder.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('kind', PROTECTIVE_KINDS)
async def test_a_protective_order_of_any_kind_that_fits_beside_the_working_exits_cancels_nothing(make, held, kind):
    """The complement: the operator's stop holds two fifths, a strategy's
    another fifth. A protective order for the remaining two fifths fits
    beside both, goes out whole, and nothing is cancelled for it."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    theirs = await _protect(trader, size // 5, owner='orb_other')
    mine = await _protect(trader, size * 2 // 5)

    result = await _protect_as(trader, kind, size * 2 // 5)

    assert result.is_success(), result.error
    assert _sent_after(trader, 2) == [(kind, action, size * 2 // 5)], _book(trader)
    assert (theirs.orderStatus.status, mine.orderStatus.status) == ('Submitted', 'Submitted')
    assert _executable(trader) == size
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# A position that cannot be believed, whichever door the exit comes in by and
# whatever kind of order it is
# ---------------------------------------------------------------------------
# The four tests under "Before the cancel" and "After the cancel" send the
# exit as a MARKET order through the approve and the direct door. The refusal
# they pin is the coordinator's, and the coordinator is handed more than
# that. Through `protect` the order is a stop, a trailing stop or a
# take-profit limit, and it comes with the word that it is protective;
# through approve and direct an exit may be a LIMIT order.
#
# A refusal that held for a market order only, or for every exit but a
# protective one, would be wrong exactly where it costs most. The operator's
# stop for the whole position has been cancelled to make room for a
# `protect`; the position then reads infinite; and the protective order goes
# out in full with the stop gone. With nothing to cancel it goes out whole
# beside another owner's stop for two fifths: 140% of the position.
#
# So: the same four moments, with the same scripting of the position, for
# every other way this file sends an exit. What is asserted first is the
# harm -- nothing was sent -- then that nothing was touched which should not
# have been, then the refusal.

# Every way this file sends an exit: the door it comes in by, and the kind
# of order that door places there.
WAYS_IN = (('approve', 'MKT'), ('direct', 'MKT'),           # the four tests at the top of the file
           ('approve', 'LMT'), ('direct', 'LMT'),
           ('protect', 'STP'), ('protect', 'TRAIL'), ('protect', 'LMT'))
NOT_A_MARKET_ORDER = WAYS_IN[2:]
OPERATOR, STRATEGY = 'the-operator', 'orb_googl'
SENT_BLIND = 'an exit was sent against a position nobody could read'
CANCELLED_BLIND = 'a working exit was cancelled on the strength of a position nobody could read'


async def _send(trader, door, kind, quantity, sender=OPERATOR):
    """One exit of ``quantity`` shares for ``sender``, through ``door``, as
    an order of ``kind``. The operator's order is signed as the tests above
    sign it ('global' on an approved or a direct order, nothing on a
    protective one); a strategy's carries the strategy's name at every door."""
    if door == 'protect':
        return await _protect_as(trader, kind, quantity, owner='' if sender == OPERATOR else sender)
    owner = 'global' if sender == OPERATOR else sender
    if kind == 'MKT':
        return await _exit(trader, door, quantity, owner=owner)
    _require(kind == 'LMT', f'the {door} door places a market or a limit order, not {kind}')
    action, _ = _side(trader.inventory)
    limit = 12.5 if action == 'SELL' else 7.5       # where an exit of that side rests, the market near 10
    if door == 'approve':
        return await trader.place_expressive_order(
            _stock(), action, quantity, {'order_type': 'LIMIT', 'limit_price': limit}, algo_name=owner,
            client_intent_id='the-exit')
    _require(door == 'direct', f'no such door: {door}')
    return await TraderServiceApi(trader).place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=False,
        algo_name=owner, client_intent_id='the-exit')


def _said(result):
    """What the caller of a failed placement is told. Some failures carry no
    message, only the exception: a refusal that is not there must fail the
    assertion that asks for it, not the test's own reading of the answer."""
    return str(result.error or result.exception)


def _other_words(result):
    return f'the exit was refused in other words: {_said(result)}'


def _dark_from_the_count(trader, broken, nth=1):
    """From the moment the reservations have been counted for the ``nth``
    time, the position request answers ``broken``. Returns the counts as
    they are made: a test requires ``nth`` of them, or the position never
    went dark."""
    count = trader.unobserved_reduction_quantity
    counted = []

    async def then_the_position_goes_dark(contract, action):
        value = await count(contract, action)
        counted.append(value)
        if len(counted) == nth:
            trader.get_positions = broken
        return value

    trader.unobserved_reduction_quantity = then_the_position_goes_dark
    return counted


def _dark_from_the_cancel(trader, broken):
    """From the moment the broker has confirmed a cancel, the position
    request answers ``broken``."""
    confirm = trader.client.ib.cancelOrder.side_effect

    def cancel_then_dark(order):
        confirm(order)
        trader.get_positions = broken

    trader.client.ib.cancelOrder.side_effect = cancel_then_dark


@pytest.mark.asyncio
@pytest.mark.parametrize('sender', [OPERATOR, STRATEGY])
@pytest.mark.parametrize('door,kind', WAYS_IN)
@pytest.mark.parametrize('held', [100, -60])
async def test_control_with_the_position_readable_every_way_in_sends_one_order_of_its_own_kind(
        make, held, door, kind, sender):
    """The complement of everything below, and what lets it say something.
    The sender's stop holds the whole position and the position can be read:
    through each door the stop gives way and ONE order goes out for the whole
    position -- of the kind that way in places, a LIMIT exit through approve
    or direct included. So where nothing is sent below, it is the position
    that stops it, and nothing about the door, the order or the sender."""
    trader = make(held)
    stop = await _protect(trader, abs(held), owner='' if sender == OPERATOR else sender)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)

    result = await _send(trader, door, kind, abs(held), sender)

    assert result.is_success(), result.error
    assert _sent_after(trader, 2) == [(kind, _side(held)[0], abs(held))], _book(trader)
    assert (stop.orderStatus.status, bystander.orderStatus.status) == ('Cancelled', 'Submitted')
    assert trader.client.ib.cancelOrder.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind', NOT_A_MARKET_ORDER)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_before_the_cancel_refuses_an_exit_of_any_kind_through_any_door(
        make, how, held, door, kind):
    """The first read, with an order working. The operator's stop holds the
    whole position; the new exit -- a limit order, or through `protect` a
    stop, a trailing stop or a take-profit -- must be sized against the
    position, and the position has just become unbelievable. Nothing has
    been sent or cancelled yet, and it stays that way.

    Believed, an infinite position has room for the new order BESIDE the
    stop: twice the position. Believed, one that is no number at all gets
    the stop cancelled for an order that is then not sent."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    counted = _dark_from_the_count(trader, _position_that_cannot_be_believed(trader, held, how))

    result = await _send(trader, door, kind, abs(held))

    _require(len(counted) >= 1, 'the reservations were never counted: the position never went dark')
    assert _sent_after(trader, 2) == [], SENT_BLIND
    assert trader.client.ib.cancelOrder.call_count == 0, CANCELLED_BLIND
    assert (stop.orderStatus.status, bystander.orderStatus.status) == ('Submitted', 'Submitted')
    assert not result.is_success()
    assert 'UNKNOWN: cannot coordinate reductions without broker inventory' in _said(result), _other_words(result)


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind', NOT_A_MARKET_ORDER)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_beside_an_unconfirmed_send_alone_refuses_an_exit_of_any_kind_through_any_door(
        make, how, held, door, kind):
    """The first read, with no order working at all: two fifths of the
    position are claimed by an earlier send of unknown outcome, and the
    position becomes unbelievable. Taken for a number, an infinite position
    has room for the whole new order AND the claim: 140% of what is held."""
    trader = make(held)
    size = abs(held)
    await _lost_send(trader, size * 2 // 5)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    counted = _dark_from_the_count(trader, _position_that_cannot_be_believed(trader, held, how))

    result = await _send(trader, door, kind, size)

    _require(len(counted) >= 1, 'the reservations were never counted: the position never went dark')
    assert _sent_after(trader, 1) == [], SENT_BLIND
    assert trader.client.ib.cancelOrder.call_count == 0, CANCELLED_BLIND
    assert bystander.orderStatus.status == 'Submitted'
    assert not result.is_success()
    assert 'UNKNOWN: cannot coordinate reductions without broker inventory' in _said(result), _other_words(result)


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind', NOT_A_MARKET_ORDER)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_after_the_cancel_sends_nothing_of_any_kind_through_any_door(
        make, how, held, door, kind):
    """The second read, after the cancel. The operator's stop has been
    cancelled to make room for the new exit; the position then cannot be
    believed. The stop is already gone, so whatever gets past this refusal
    is an order with nothing beside it, at the size asked, against a
    position nobody read -- a protective order as much as a close."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    _dark_from_the_cancel(trader, _position_that_cannot_be_believed(trader, held, how))

    result = await _send(trader, door, kind, abs(held))

    assert _sent_after(trader, 2) == [], SENT_BLIND
    assert stop.orderStatus.status == 'Cancelled' and bystander.orderStatus.status == 'Submitted'
    assert not result.is_success()
    assert 'UNKNOWN: broker inventory unreadable after cancellation' in _said(result), _other_words(result)


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind', NOT_A_MARKET_ORDER)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('how', UNBELIEVABLE)
async def test_position_unreadable_at_the_second_count_sends_nothing_of_any_kind_through_any_door(
        make, how, held, door, kind):
    """The second read, with nothing to cancel. Another owner's stop holds
    two fifths; the operator's new exit asks for everything and is to be cut
    to the three fifths that are free. While the reservations are counted
    again the position becomes unbelievable. Sized against an infinite
    position the new order would go out whole beside the other owner's stop:
    140% of what is held."""
    trader = make(held)
    size = abs(held)
    theirs = await _protect(trader, size * 2 // 5, owner='orb_other')
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    counted = _dark_from_the_count(trader, _position_that_cannot_be_believed(trader, held, how), nth=2)

    result = await _send(trader, door, kind, size)

    _require(len(counted) >= 2, f'the reservations were counted {len(counted)} time(s): the position never went dark')
    assert _sent_after(trader, 2) == [], SENT_BLIND
    assert trader.client.ib.cancelOrder.call_count == 0, CANCELLED_BLIND
    assert (theirs.orderStatus.status, bystander.orderStatus.status) == ('Submitted', 'Submitted')
    assert not result.is_success()
    assert 'UNKNOWN: broker inventory unreadable after cancellation' in _said(result), _other_words(result)


# ---------------------------------------------------------------------------
# ... and the refusal that follows: a position that is gone, has reversed,
# or has nothing left for the exit
# ---------------------------------------------------------------------------
# When the position read after the cancel CAN be believed, the pass has one
# refusal more: the position is not one this exit reduces (it is flat, or on
# the other side), or nothing of it is left for the exit. The tests under
# "After the cancel" pin that one as they pinned the other -- for a market
# order through approve and direct -- and the same exemptions fit it. With
# "... except a protective order" there, the operator's stop fills in answer
# to its cancel, more goes with it, and the order `protect` then places goes
# out against a position on the other side: an order that OPENS, through the
# door that exists for orders that cannot. With nothing left for it the order
# is stopped further on (nothing is reserved for no shares), but the caller
# is not told what it has to be told: UNKNOWN -- a fill has just happened
# that it must reconcile.
#
# So both, for every exit this file sends that those tests do not: each way
# in for a strategy, and for the operator each way that is not a market order.

EVERY_OTHER_EXIT = [(door, kind, sender) for sender in (OPERATOR, STRATEGY) for door, kind in WAYS_IN
                    if (kind, sender) != ('MKT', OPERATOR)]


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind,sender', EVERY_OTHER_EXIT)
@pytest.mark.parametrize('held,after,what', [
    (100, 0, 'flat'), (100, -50, 'reversed'), (100, -0.5, 'reversed by a fraction'),
    (-60, 0, 'flat'), (-60, 25, 'reversed'),
])
async def test_position_gone_or_reversed_after_the_cancel_sends_nothing_of_any_kind_for_any_sender(
        make, held, after, what, door, kind, sender):
    """The sender's stop filled in answer to its cancel (and, for the
    reversed cases, more went with it). What is left is not a position the
    new order reduces: a SELL against a short, or a BUY against a long, would
    OPEN -- a stop, a trailing stop or a take-profit as much as a close."""
    trader = make(held)
    stop = await _protect(trader, abs(held), owner='' if sender == OPERATOR else sender)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(
        trader, stop, abs(held), position_after=after)

    result = await _send(trader, door, kind, abs(held), sender)

    _require(stop.orderStatus.status == 'Filled' and trader.inventory == after,
             f'the stop did not fill in answer to its cancel: {_book(trader)}, position {trader.inventory}')
    assert _sent_after(trader, 2) == [], f'{what}: an order was sent that the position does not allow'
    assert not result.is_success()
    assert 'UNKNOWN: reduction already filled or reserved' in _said(result), _other_words(result)
    assert bystander.orderStatus.status == 'Submitted'


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind,sender', EVERY_OTHER_EXIT)
@pytest.mark.parametrize('held', [100, -60])
async def test_nothing_is_left_for_an_exit_of_any_kind_when_its_stop_filled_and_another_owner_holds_the_rest(
        make, held, door, kind, sender):
    """Half the position is under another owner's stop, half under the
    sender's. The sender asks for everything and its stop FILLS in answer to
    the cancel: half the position is left and the other owner's stop holds
    all of it. Nothing is sent, the other owner's stop is not touched, and
    the refusal is UNKNOWN -- a fill happened that the caller must reconcile
    -- whatever kind of order was asked for and whoever asked."""
    trader = make(held)
    size = abs(held)
    foreign = await _protect(trader, size // 2, owner='orb_other')
    stop = await _protect(trader, size // 2, owner='' if sender == OPERATOR else sender)
    trader.client.ib.cancelOrder.side_effect = lambda order: _fill(trader, stop, size // 2)

    result = await _send(trader, door, kind, size, sender)

    _require(stop.orderStatus.status == 'Filled' and abs(trader.inventory) == size // 2,
             f'the stop did not fill in answer to its cancel: {_book(trader)}')
    assert _sent_after(trader, 2) == [], f'sent with nothing left for it: {_book(trader)}'
    assert not result.is_success()
    assert 'UNKNOWN: reduction already filled or reserved' in _said(result), _other_words(result)
    assert foreign.orderStatus.status == 'Submitted' and trader.client.ib.cancelOrder.call_count == 1


# ---------------------------------------------------------------------------
# ... whatever competes for the shares, whoever sends the exit, and however
# much of the position it asks for
# ---------------------------------------------------------------------------
# Each test above meets the position with ONE book (the sender's stop for
# everything; a claim alone; another owner's stop beside it) and ONE size
# (the whole position), and where the position cannot be believed with ONE
# sender, the operator. The refusals are about none of those. A strategy's
# exits come in by the same doors -- the auto-executor closes through approve
# and protects through `protect`, with nobody watching. And a read is reached
# in more states than those: the first with an order working AND a claim
# standing; the second with nothing but a claim on the shares, or after a
# cancel BESIDE another owner's order or a claim -- and a position that has
# reversed is met there with nothing cancelled at all. A refusal that looked
# at who sends the exit, or at what else is in the book, before it looked at
# the position would pass everything above.
#
# So the rule is stated for a book and an exit, in fifths of the position:
#
#   * what competes -- the sender's own working exits, other owners', an
#     earlier send of unknown outcome -- in each of the SEVEN combinations of
#     those three, each working exit a stop, a trailing stop, a take-profit
#     limit or an unfilled market order;
#   * the exit through any way in, for the operator or for a strategy, long
#     or short, at any size that reaches the read in question;
#   * from the first read on or from the second, a position that cannot be
#     believed, in one of FOUR ways: the three above, and an infinity on the
#     OTHER side of flat -- which the fit test of the first read (it compares
#     with the absolute value) would take for room without end;
#   * or, from the second read on, a position that can be read and that the
#     exit cannot be sized against: flat, on the other side, or with nothing
#     left beyond what other owners and the claim hold.
#
# Named cases come first, one for each wrong coordinator that was found to
# pass everything above this section. Then, for each read and each of the
# seven combinations, generated ones.

RESTING_KINDS = ('STP', 'TRAIL', 'LMT', 'MKT')
ON_THE_OTHER_SIDE = 'infinite on the other side'
UNBELIEVABLE_EITHER_SIDE = UNBELIEVABLE + (ON_THE_OTHER_SIDE,)
FLAT, REVERSED, NOTHING_LEFT = 'flat', 'reversed', 'nothing left'
GONE = (FLAT, REVERSED, NOTHING_LEFT)
WHO_COMPETES = (('own',), ('others',), ('claim',), ('own', 'others'), ('own', 'claim'), ('others', 'claim'),
                ('own', 'others', 'claim'))


class Case(NamedTuple):
    """One exit and the book it meets; sizes in fifths of the position."""
    held: int           # the position: signed, a multiple of five shares
    read: str           # 'first' or 'second': the read from which the position is what ``how`` says
    own: tuple          # the sender's own working exits: ((kind, fifths), ...)
    theirs: tuple       # other owners' working exits: ((kind, fifths), ...)
    claim: int          # fifths claimed by an earlier send of unknown outcome
    door: str
    kind: str
    sender: str
    asked: int          # fifths the exit asks for
    how: str            # one of UNBELIEVABLE_EITHER_SIDE, or (second read only) of GONE


def _what_the_position_request_answers(trader, case):
    """From the read in question on. A position that cannot be believed is
    ``_position_that_cannot_be_believed`` with one answer more, an infinity
    on the other side of flat. One that is gone reads flat; one that has
    reversed reads its whole size on the other side (so that, sized against
    it, something would be free beside whatever else is in the book); and
    with nothing left it reads exactly what other owners' orders and the
    claim hold between them."""
    account, side, fifth = trader.ib_account, (1 if case.held > 0 else -1), abs(case.held) // 5
    if case.how in UNBELIEVABLE:
        return _position_that_cannot_be_believed(trader, case.held, case.how)
    reading = {ON_THE_OTHER_SIDE: float('inf') * -side, FLAT: 0, REVERSED: -case.held,
               NOTHING_LEFT: side * fifth * (sum(fifths for _kind, fifths in case.theirs) + case.claim)}[case.how]
    return lambda: [Position(account, _stock(), reading, 10), Position(account, OTHER, OTHER_HELD, 5)]


async def _play(home, case):
    """Build the book of ``case`` through the real paths (the trader is the
    one ``make`` builds), send its exit with the position changing at its
    read, and report what happened."""
    competing = sum(fifths for _kind, fifths in case.own + case.theirs) + case.claim
    not_the_senders = competing - sum(fifths for _kind, fifths in case.own)
    _require(1 <= competing <= 5 and 1 <= case.asked <= 5 and abs(case.held) % 5 == 0, f'not a book: {case}')
    if case.read == 'second':
        # Something is free for the sender (or the exit is deferred before
        # the second read) and the exit does not fit beside what competes
        # (or it goes out after the first).
        _require(not_the_senders <= 4 and competing + case.asked > 5, f'never reaches the second read: {case}')
    _require(case.how in UNBELIEVABLE_EITHER_SIDE or (case.how in GONE and case.read == 'second'),
             f'{case.how} at the {case.read} read is not a case of this rule: {case}')
    _require(case.how != NOTHING_LEFT or not_the_senders,
             f'with nobody else in the book, nothing left is flat: {case}')
    trader = _coordinated_trader(home, held=case.held)
    trader.executioner._cancel_wait_timeout = 30.0
    trader.ACCEPTANCE_TIMEOUT_S = 0.2
    trader.get_positions = lambda: [Position(trader.ib_account, _stock(), trader.inventory, 10),
                                    Position(trader.ib_account, OTHER, OTHER_HELD, 5)]
    try:
        fifth = abs(case.held) // 5
        mine = '' if case.sender == OPERATOR else case.sender
        # Whoever is not the sender: two strategies beside the operator; the
        # operator, then another strategy, beside a strategy.
        others = ('orb_other', 'orb_third') if case.sender == OPERATOR else ('', 'orb_other')
        if case.claim:
            await _lost_send(trader, case.claim * fifth)
        theirs = [await _resting(trader, kind, fifths * fifth, owner=others[n])
                  for n, (kind, fifths) in enumerate(case.theirs)]
        own = [await _resting(trader, kind, fifths * fifth, owner=mine) for kind, fifths in case.own]
        bystander = await _protect(trader, OTHER_HELD, contract=OTHER)
        _require(all(trade.orderStatus.status == 'Submitted' for trade in own + theirs + [bystander]),
                 f'the book was not built as drawn: {_book(trader)}')
        before = len(trader.placed)
        nth = 1 if case.read == 'first' else 2
        counted = _dark_from_the_count(trader, _what_the_position_request_answers(trader, case), nth)

        result = await _send(trader, case.door, case.kind, case.asked * fifth, case.sender)

        _require(len(counted) >= nth, f'the reservations were counted {len(counted)} time(s), not {nth}: '
                                      f'the position never changed at the {case.read} read')
        return SimpleNamespace(
            result=result, sent=_sent_after(trader, before), cancels=trader.client.ib.cancelOrder.call_count,
            own=[trade.orderStatus.status for trade in own],
            others=[trade.orderStatus.status for trade in theirs + [bystander]], book=_book(trader))
    finally:
        trader.order_tracker.close(timeout=1)
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _nothing_is_sent_and_the_exit_is_refused(case):
    """The rule, for one case. The harm first: nothing was sent -- not the
    exit, and no cancelled order put back blind. Then what may have been
    touched: nothing at the first read; at the second every working exit of
    the sender (they were cancelled to make room) and no order of anybody
    else. Then the refusal, which is UNKNOWN in every case and says which
    of the three it is."""
    with tempfile.TemporaryDirectory() as home:
        seen = asyncio.run(_play(Path(home), case))
    what = f'{case}: {seen.book}'
    harm = 'an order was sent that the position does not allow' if case.how in GONE else SENT_BLIND
    assert seen.sent == [], f'{harm} -- {what}'
    assert all(status == 'Submitted' for status in seen.others), f'an order of somebody else was touched -- {what}'
    if case.read == 'first':
        assert seen.cancels == 0 and all(status == 'Submitted' for status in seen.own), f'{CANCELLED_BLIND} -- {what}'
    else:
        assert seen.cancels == len(case.own) and all(status == 'Cancelled' for status in seen.own), what
    assert not seen.result.is_success(), what
    refusal = ('UNKNOWN: reduction already filled or reserved' if case.how in GONE
               else 'UNKNOWN: cannot coordinate reductions without broker inventory' if case.read == 'first'
               else 'UNKNOWN: broker inventory unreadable after cancellation')
    assert refusal in _said(seen.result), f'{_other_words(seen.result)} -- {what}'


# One case for each wrong coordinator that passes everything above this
# section. Each is a refusal keyed on something that is not the position;
# with it in place the case named here ends with an order sent (or, where
# the comment says so, with the wrong refusal).
_NAMED = [
    # "only the operator's exit is refused", at the second read: the
    # auto-executor's close goes out in full with its own stop cancelled.
    pytest.param(Case(held=100, read='second', own=(('STP', 5),), theirs=(), claim=0,
                      door='approve', kind='MKT', sender=STRATEGY, asked=5, how='infinite'),
                 id='a-strategy-closes-at-market-and-its-stop-is-already-cancelled'),
    # The same at the first read: the close goes out beside the stop, twice
    # the position.
    pytest.param(Case(held=-60, read='first', own=(('STP', 5),), theirs=(), claim=0,
                      door='approve', kind='MKT', sender=STRATEGY, asked=5, how='infinite'),
                 id='a-strategy-closes-at-market-beside-its-own-stop'),
    # "... except a strategy's protective order": the stop the auto-executor
    # re-places, at either read.
    pytest.param(Case(held=-60, read='second', own=(('STP', 5),), theirs=(), claim=0,
                      door='protect', kind='STP', sender=STRATEGY, asked=5, how='infinite'),
                 id='a-strategy-replaces-its-stop'),
    pytest.param(Case(held=155, read='first', own=(('LMT', 3),), theirs=(), claim=0,
                      door='protect', kind='TRAIL', sender=STRATEGY, asked=5, how='infinite'),
                 id='a-strategy-adds-a-trailing-stop-beside-its-take-profit'),
    # "... except a strategy's limit order".
    pytest.param(Case(held=35, read='second', own=(('TRAIL', 4),), theirs=(('STP', 1),), claim=0,
                      door='approve', kind='LMT', sender=STRATEGY, asked=3, how='infinite'),
                 id='a-strategy-closes-with-a-limit-order-beside-the-operators-stop'),
    # "the second read is checked only when an order was working", and "not
    # while a claim stands": nothing is working at all, a claim holds two
    # fifths, and the close goes out whole beside it -- 140%.
    pytest.param(Case(held=-60, read='second', own=(), theirs=(), claim=2,
                      door='direct', kind='MKT', sender=OPERATOR, asked=5, how='infinite'),
                 id='only-a-claim-at-the-second-read'),
    # "... not when the sender's and another owner's orders were both
    # working": the sender's stop is cancelled beside the other owner's
    # take-profit and the new order goes out whole beside that.
    pytest.param(Case(held=100, read='second', own=(('STP', 3),), theirs=(('LMT', 2),), claim=0,
                      door='protect', kind='TRAIL', sender=OPERATOR, asked=5, how='infinite'),
                 id='a-stop-cancelled-beside-another-owners-take-profit'),
    # "the first read is not checked when an order is working AND a claim
    # stands".
    pytest.param(Case(held=100, read='first', own=(('STP', 3),), theirs=(), claim=2,
                      door='approve', kind='LMT', sender=OPERATOR, asked=5, how='infinite'),
                 id='an-order-working-and-a-claim-at-the-first-read'),
    # "an infinity is refused on the side the exit reduces": the position
    # reads infinite on the OTHER side, the fit test takes its absolute value,
    # and a fifth goes out beside orders that hold four.
    pytest.param(Case(held=100, read='first', own=(('STP', 2), ('LMT', 1)), theirs=(('STP', 1),), claim=0,
                      door='direct', kind='LMT', sender=OPERATOR, asked=1, how=ON_THE_OTHER_SIDE),
                 id='an-infinity-on-the-other-side-at-the-first-read'),
    # The same at the second read sends nothing either way -- the exit is then
    # on the wrong side of what the position reads -- but it is the position
    # that could not be read, not a reduction "already filled or reserved".
    pytest.param(Case(held=-35, read='second', own=(('LMT', 5),), theirs=(), claim=0,
                      door='approve', kind='MKT', sender=OPERATOR, asked=4, how=ON_THE_OTHER_SIDE),
                 id='an-infinity-on-the-other-side-at-the-second-read'),
    # "an exit smaller than what was cancelled for it is exempt", and "... not
    # when two orders were cancelled": two orders of the sender's, four fifths
    # between them, give way beside a claim to an exit for two fifths.
    pytest.param(Case(held=-155, read='second', own=(('MKT', 2), ('TRAIL', 2)), theirs=(), claim=1,
                      door='protect', kind='LMT', sender=STRATEGY, asked=2, how='infinite'),
                 id='part-of-the-position-after-two-orders-were-cancelled-beside-a-claim'),
    # The refusal that follows, keyed on the book. "a position on the other
    # side stops the exit only when something was cancelled for it": nothing
    # of the sender's is working, another owner's stop holds two fifths, the
    # position reverses between the reads, and the close goes out on the
    # wrong side.
    pytest.param(Case(held=100, read='second', own=(), theirs=(('STP', 2),), claim=0,
                      door='approve', kind='MKT', sender=OPERATOR, asked=5, how=REVERSED),
                 id='reversed-with-nothing-cancelled-beside-another-owners-stop'),
    # "... not while a claim stands", "... only when no other owner's order
    # is working", and "... only an exit as large as the position".
    pytest.param(Case(held=-60, read='second', own=(('STP', 2),), theirs=(('TRAIL', 1),), claim=1,
                      door='protect', kind='STP', sender=STRATEGY, asked=3, how=REVERSED),
                 id='reversed-after-a-cancel-beside-a-claim-and-the-operators-trailing-stop'),
    # "neither stops the exit while a claim stands": a position that is
    # simply gone, with only a claim in the book.
    pytest.param(Case(held=35, read='second', own=(), theirs=(), claim=3,
                      door='direct', kind='LMT', sender=STRATEGY, asked=4, how=FLAT),
                 id='flat-with-only-a-claim-in-the-book'),
    # "nothing left stops the exit only when something was cancelled for it"
    # (or only while no claim stands): the position has shrunk to what another
    # owner's stop and a claim hold between them. Nothing is sent either way;
    # with the exemption the refusal is not UNKNOWN.
    pytest.param(Case(held=155, read='second', own=(), theirs=(('STP', 1),), claim=2,
                      door='approve', kind='LMT', sender=OPERATOR, asked=5, how=NOTHING_LEFT),
                 id='nothing-left-beyond-another-owners-stop-and-a-claim-with-nothing-cancelled'),
]


@pytest.mark.parametrize('case', _NAMED)
def test_a_position_the_exit_cannot_be_sized_against_sends_nothing_whoever_sends_it_and_whatever_competes(case):
    """The named cases: a strategy's exits through approve and through
    `protect`, each state a read is reached in that the moments above do not
    include, an infinity on the other side of flat, an exit for part of the
    position, and a position that has reversed, is gone or has nothing left
    in a book other than the sender's one stop."""
    _nothing_is_sent_and_the_exit_is_refused(case)


@st.composite
def _exits_and_the_books_they_meet(draw, read, present):
    """An exit and a book in which ``present`` compete for the shares, such
    that the ``read`` in question is reached. Something always competes: that
    is what makes the coordinator read the position at all. For the SECOND
    read other owners and the claim leave something free (or the exit is
    deferred before it), and the exit does not fit beside what competes (or
    it goes out after the first)."""
    held = 5 * draw(st.sampled_from([20, 12, 7, 31])) * draw(st.sampled_from([1, -1]))
    spare = (5 if read == 'first' or 'own' in present else 4) - len(present)
    fifths = {}
    for who in present:
        fifths[who] = 1 + draw(st.integers(min_value=0, max_value=spare))
        spare -= fifths[who] - 1
    asked = draw(st.integers(min_value=1 if read == 'first' else 6 - sum(fifths.values()), max_value=5))

    def orders(size):
        """``size`` fifths as one working exit or as two, each of any kind."""
        if not size:
            return ()
        first = draw(st.integers(min_value=1, max_value=size))
        return tuple((draw(st.sampled_from(RESTING_KINDS)), part) for part in (first, size - first) if part)

    door, kind = draw(st.sampled_from(WAYS_IN))
    # The infinity on the position's own side comes up most: believed, it is
    # the answer that gets an order sent. At the second read the positions
    # that can be read and cannot be sized against come up as well.
    hows = ('infinite',) * 3 + tuple(way for way in UNBELIEVABLE_EITHER_SIDE if way != 'infinite')
    if read == 'second':
        hows += (REVERSED, REVERSED, FLAT)
        if set(present) & {'others', 'claim'}:
            hows += (NOTHING_LEFT, NOTHING_LEFT)
    return Case(held=held, read=read, own=orders(fifths.get('own', 0)), theirs=orders(fifths.get('others', 0)),
                claim=fifths.get('claim', 0), door=door, kind=kind,
                sender=draw(st.sampled_from([OPERATOR, STRATEGY])), asked=asked, how=draw(st.sampled_from(hows)))


@pytest.mark.parametrize('read', ['first', 'second'])
@pytest.mark.parametrize('present', WHO_COMPETES, ids='+'.join)
@settings(max_examples=12, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(data=st.data())
def test_whatever_competes_and_whoever_sends_the_exit_a_position_it_cannot_be_sized_against_sends_nothing(
        read, present, data):
    """For ALL such books and exits, at each read and for each combination of
    what competes: nothing is sent, nothing is touched that the read in
    question does not entitle the sender to touch, and the exit is refused
    UNKNOWN."""
    case = data.draw(_exits_and_the_books_they_meet(read, present))
    _nothing_is_sent_and_the_exit_is_refused(case)
    event(f'through {case.door}')
    event('sent by a strategy' if case.sender != OPERATOR else 'sent by the operator')
    event(f'the position: {case.how}')
    if case.asked < 5:
        event('the exit asks for part of the position')


# ---------------------------------------------------------------------------
# A position that is gone BEFORE the cancel, and what the caller is told
# ---------------------------------------------------------------------------
# The tests above meet a position that is gone at the second read. Here it
# is gone one read earlier: between the door's look at the position and the
# coordinator's first, with the sender's stop still working (the shares were
# sold elsewhere). Nothing is sent and the exit is refused, through every way
# in. But the refusal names a cause that is not there: "all 0 held are
# reserved by working reductions owned elsewhere []; that owner must retire
# them (or cancel them explicitly) before this close". No other owner has an
# order on the instrument and nothing is claimed. That is NEW-WP-02-1,
# pinned on the wording alone; the first test keeps what is right about the
# answer out of the expected failure.

async def _gone_before_the_first_read(make, held, door, kind):
    """The operator's stop holds the whole position; while the reservations
    are counted for the first time the position goes flat. The trader, and
    what the exit was answered."""
    trader = make(held)
    await _protect(trader, abs(held))
    account = trader.ib_account
    counted = _dark_from_the_count(
        trader, lambda: [Position(account, _stock(), 0, 10), Position(account, OTHER, OTHER_HELD, 5)])
    result = await _send(trader, door, kind, abs(held))
    _require(len(counted) >= 1, 'the reservations were never counted: the position never went flat')
    return trader, result


@pytest.mark.asyncio
@pytest.mark.parametrize('door,kind', WAYS_IN)
@pytest.mark.parametrize('held', [100, -60])
async def test_a_position_gone_before_the_cancel_sends_nothing_of_any_kind_through_any_door(make, held, door, kind):
    """Flat at the first read, the sender's stop still working: the exit is
    refused and nothing is sent, whatever kind of order it is."""
    trader, result = await _gone_before_the_first_read(make, held, door, kind)

    assert _sent_after(trader, 1) == [], 'an order was sent for a position that is gone'
    assert not result.is_success()


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP-02-1: a position that reads flat at the first read, with only the sender\'s own stop working, is '
    'refused as "reserved by working reductions owned elsewhere []" -- a cause that is not there'))
@pytest.mark.parametrize('door,kind', [('approve', 'MKT'), ('direct', 'MKT'), ('protect', 'STP')])
@pytest.mark.parametrize('held', [100, -60])
async def test_the_refusal_of_an_exit_whose_position_is_gone_does_not_blame_another_owner(make, held, door, kind):
    """What the caller should be told is that the position is gone -- as it
    is told one read later ("reduction already filled or reserved; reconcile
    intent"). Whatever the words, they should not send it to wait for an
    owner who does not exist while its own stop is still working on a flat
    position."""
    trader, result = await _gone_before_the_first_read(make, held, door, kind)

    _require(not result.is_success() and _sent_after(trader, 1) == [],
             f'not the refusal this is about: {_said(result)}, sent {_sent_after(trader, 1)}')
    assert 'owned elsewhere' not in _said(result), _said(result)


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
    # Read from the reply: the approve door reports what it cancelled itself and leaves
    # nothing on record (before BUG-05 was repaired this test had to read the record the
    # approve door left behind).
    (line,) = result.warnings
    action, trigger = _side(held)
    assert (f'cancelled working STP {action} {size * 3 // 5:g} AUDIT stop {trigger:g} '
            f'(order {stop.order.orderId})') in line
    assert trader.executioner.pop_displaced() == []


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
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('answer', ['Cancelled', 'ApiCancelled', 'Inactive'])
async def test_the_cancel_is_confirmed_by_whichever_status_says_the_order_has_ended(make, door, held, answer):
    """IB ends a cancelled order as Cancelled, as ApiCancelled (the cancel
    reached it before the exchange had the order) or as Inactive. Each of
    them means the stop can no longer execute: the wait is over and the exit
    goes out for the whole position. An answer the wait did not recognise
    would leave the exit unsent with its stop already gone."""
    trader = make(held)
    stop = await _protect(trader, abs(held))
    trader.executioner._cancel_wait_timeout = 0.5

    def ends(order):
        stop.orderStatus.status = answer
        trader.order_tracker.on_trade(stop)

    trader.client.ib.cancelOrder.side_effect = ends

    result = await _exit(trader, door, abs(held))

    assert result.is_success(), result.error
    assert _sent_after(trader, 1) == [('MKT', _side(held)[0], abs(held))], _book(trader)
    assert trader.client.ib.cancelOrder.call_count == 1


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
    reading the reservation journal, 40% of that stop fills: 60% of the
    position is left and what remains of the stop claims all of it. Against
    the position as it was BEFORE the fill, an exit of 40% would fit beside
    the 60% the stop still has; against the position as it is, nothing is
    free. It must be refused (DEFERRED: every remaining share is the other
    owner's), not placed on the strength of a position read before the
    fill."""
    trader = make(held)
    size = abs(held)
    foreign = await _protect(trader, size, owner='orb_other')
    armed = _during_the_reservation_read(trader, lambda: _fill(trader, foreign, size * 2 // 5))

    result = await _exit(trader, door, size * 2 // 5)

    _require(not armed[0] and float(foreign.orderStatus.filled) == size * 2 // 5
             and abs(trader.inventory) == size * 3 // 5,
             f'the stop did not fill 40% during the reservation read: {_book(trader)}')
    assert not result.is_success()
    assert 'DEFERRED' in result.error, result.error
    assert _sent_after(trader, 1) == [], (
        f'{size * 2 // 5} sent beside a stop of {size * 3 // 5} on a position of {size * 3 // 5}')
    trader.client.ib.cancelOrder.assert_not_called()
    assert foreign.orderStatus.status == 'Submitted'


# ---------------------------------------------------------------------------
# An earlier send whose outcome was unknown, and becomes known while the
# cancel is pending
# ---------------------------------------------------------------------------

async def _lost_send(trader, quantity, owner='orb_lost'):
    """An earlier protective order whose receipt never came back: the
    reservation journal holds its claim on the shares, the session holds no
    Trade for it. Returns the order as it would have reached the broker."""
    action, trigger = _side(trader.inventory)
    send = trader.client.subscribe_place_order.side_effect
    handed_over = []

    async def no_receipt(contract, order):
        handed_over.append(order)
        raise ConnectionError('send outcome unavailable')

    trader.client.subscribe_place_order.side_effect = no_receipt
    result = await trader.place_standalone_order(_stock(), action, quantity, 'STP', aux_price=trigger,
                                                 order_ref=owner, client_intent_id='lost-send')
    trader.client.subscribe_place_order.side_effect = send
    _require(not result.is_success() and len(handed_over) == 1, f'the send was not lost: {result.error}')
    claimed = await trader.unobserved_reduction_quantity(_stock(), action)
    _require(claimed == quantity, f'the journal holds a claim of {claimed}, not {quantity}')
    return handed_over[0]


def _the_broker_reports(trader, order, fate):
    """The lost order turns up in the broker's own words: it filled (and the
    position with it), it was never accepted, or it is working after all."""
    total = Decimal(str(order.totalQuantity))
    order.clientId = trader.trading_runtime_ib_client_id
    if fate == 'filled':
        status = OrderStatus(orderId=order.orderId, clientId=order.clientId, status='Filled', filled=total,
                             remaining=Decimal(0), avgFillPrice=9.0)
        trader.inventory += -float(total) if order.action == 'SELL' else float(total)
    elif fate == 'working after all':
        status = OrderStatus(orderId=order.orderId, clientId=order.clientId, status='PreSubmitted',
                             filled=Decimal(0), remaining=total)
    else:
        status = OrderStatus(orderId=order.orderId, clientId=order.clientId, status=fate, filled=Decimal(0),
                             remaining=Decimal(0))
    trade = Trade(_stock(), order, status)
    if fate == 'working after all':
        trader.placed.append(trade)         # the session reports it among its open trades from now on
    trader.order_tracker.on_trade(trade)
    return trade


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('fate,fifths_closed', [
    ('filled', 3),                  # two fifths were sold by it: the three that are left
    ('Cancelled', 5),               # it never traded and never will: everything
    ('Inactive', 5),
    ('working after all', 3),       # it holds its two fifths as any other owner's stop does
])
async def test_an_earlier_send_whose_fate_becomes_known_while_the_cancel_is_pending_is_counted_for_what_it_holds_then(
        make, door, held, fate, fifths_closed):
    """Two fifths of the position are claimed by an earlier send whose
    outcome is unknown; the operator's stop holds the other three, and the
    operator closes everything. While the stop's cancel is pending the broker
    reports what became of the earlier order.

    The close is sized against what that order holds THEN, not against the
    claim it stood for before: once the order has ended the claim holds
    nothing (the close would otherwise be cut by two fifths for an order that
    no longer exists, with the stop already cancelled), and when it turns out
    to be working it holds its shares once, not twice."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    lost = await _lost_send(trader, size * 2 // 5)
    stop = await _protect(trader, size * 3 // 5)
    confirm = trader.client.ib.cancelOrder.side_effect
    seen = []

    def cancel(order):
        seen.append(_the_broker_reports(trader, lost, fate))
        confirm(order)

    trader.client.ib.cancelOrder.side_effect = cancel

    result = await _exit(trader, door, size)

    _require(len(seen) == 1 and stop.orderStatus.status == 'Cancelled',
             f'the broker did not report the earlier order during the cancel: {_book(trader)}')
    sent = [entry for entry in _sent_after(trader, 1) if entry[0] == 'MKT']
    assert result.is_success(), result.error
    assert sent == [('MKT', action, size * fifths_closed // 5)], (
        f'the earlier order {fate}: {size * fifths_closed // 5} could be closed, the close sent {sent}')
    assert _executable(trader) <= abs(trader.inventory), (
        f'{_executable(trader):g} can execute against {abs(trader.inventory):g} held: {_book(trader)}')


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('was,now', [(-60, 100), (100, -60)])
async def test_an_earlier_send_on_the_other_side_holds_none_of_the_shares_an_exit_wants(make, door, was, now):
    """An earlier cover (or sale) of unknown outcome was sent while the
    position was on the other side of flat; the position has since reversed.
    That claim is on the OTHER side now: executed, it could only add to what
    is held. It holds none of the shares an exit of the new position wants,
    so the exit goes out whole and is not cut for it."""
    trader = make(was)
    await _lost_send(trader, abs(was) * 2 // 5)
    trader.inventory = now

    result = await _exit(trader, door, abs(now))

    assert result.is_success(), result.error
    assert _sent_after(trader, 0) == [('MKT', _side(now)[0], abs(now))], _book(trader)
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_what_is_reserved_on_another_instrument_holds_none_of_this_instruments_shares(make, door, held):
    """OTHER is held too and has its own working stop, placed through the
    real path and so with its own reservation in the journal. Nothing is
    working on AUDIT. A close of AUDIT goes out whole: what is reserved for
    another instrument is not counted against this one, and that stop is not
    touched."""
    trader = make(held)
    bystander = await _protect(trader, OTHER_HELD, contract=OTHER)

    result = await _exit(trader, door, abs(held))

    assert result.is_success(), result.error
    assert _sent_after(trader, 1) == [('MKT', _side(held)[0], abs(held))], _book(trader)
    assert bystander.orderStatus.status == 'Submitted'
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# One broker event, at every point where the exit is suspended -- and the
# three combinations in which the exit keeps the size it was asked for
# (BUG-04: decided, placed as requested)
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


# What the broker does: the event; how many fifths of the position are truly
# left; how many fifths of the stop it fills; whether the position feed has
# caught up with it.
_EVENTS = {
    'the stop fills': (lambda trader, stop, size: _fill(trader, stop, size), 0, 5, True),
    'the stop fills and the position feed lags': (
        lambda trader, stop, size: _fill(trader, stop, size, position_feed_moves=False), 0, 5, False),
    'the stop fills 40%': (lambda trader, stop, size: _fill(trader, stop, size * 2 // 5), 3, 2, True),
    '40% is sold elsewhere': (
        lambda trader, stop, size: setattr(trader, 'inventory', trader.inventory * 3 // 5), 3, 0, True),
}


_CELLS = [
    pytest.param('during the first reservation read', 'the stop fills 40%', id='reservation-read--stop-fills-40pc'),
    pytest.param('during the first reservation read', '40% is sold elsewhere', id='reservation-read--sold-elsewhere'),
    pytest.param('while the cancel is pending', 'the stop fills', id='cancel-pending--stop-fills'),
    pytest.param('while the cancel is pending', 'the stop fills 40%', id='cancel-pending--stop-fills-40pc'),
    pytest.param('while the cancel is pending', '40% is sold elsewhere', id='cancel-pending--sold-elsewhere'),
    pytest.param('after the cancel is confirmed', '40% is sold elsewhere', id='cancel-confirmed--sold-elsewhere'),
]

# The three combinations the table leaves out. In each of them the stop fills
# WHOLE at a moment the exit does not see, and the exit is placed as requested.
_PLACED_AS_REQUESTED = [
    # S06-B1: the stop fills while coordination awaits the reservation journal.
    # When coordination then looks, nothing is working on the exit's side and
    # no earlier send is unconfirmed: nothing competes for the shares, and the
    # position is not read again.
    pytest.param('during the first reservation read', 'the stop fills', id='reservation-read--stop-fills'),
    # The same moment with the position feed behind the fill: a position read
    # again here would still be the one from before it.
    pytest.param('during the first reservation read', 'the stop fills and the position feed lags',
                 id='reservation-read--stop-fills-position-lags'),
    # S06-B2: the stop answers its cancel with Filled before the position feed
    # moves. The recount sizes the exit from the position as it reads then; the
    # fill the stop has just reported is not subtracted from it.
    pytest.param('while the cancel is pending', 'the stop fills and the position feed lags',
                 id='cancel-pending--stop-fills-position-lags'),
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

    Three combinations are not cells of this table, because that rule does
    not hold in them and the owner has decided that it need not: the stop
    fills whole while the reservations are read (the position feed caught up
    or lagging), or in answer to its cancel while the position feed lags.
    The exit then keeps the size it was asked for; that is the next test."""
    trader = make(held)
    size = abs(held)
    stop = await _protect(trader, size, owner='proposal')
    happen, fifths_left, fifths_filled, feed_caught_up = _EVENTS[what]
    left = size * fifths_left // 5
    happened = []

    def event():
        happened.append(what)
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

    # The broker did what this cell scripts: the event, once; that much of
    # the stop filled; the position feed where the cell says it is.
    _require(happened == [what], f'{what} {when}: the event took place {len(happened)} time(s)')
    _require(float(stop.orderStatus.filled) == size * fifths_filled // 5,
             f'{what} {when}: the stop has filled {stop.orderStatus.filled}')
    _require(trader.inventory == ((left if held > 0 else -left) if feed_caught_up else held),
             f'{what} {when}: the position feed reads {trader.inventory}')

    sent = sum(quantity for _type, _side, quantity in _sent_after(trader, 1))
    working = 0.0 if stop.orderStatus.status in ('Filled', 'Cancelled') else float(stop.orderStatus.remaining)
    assert sent + working <= left, (
        f'{what} {when}: {left} left of {size}, yet {_sent_after(trader, 1)} was sent'
        + (f' beside a stop still working for {working:g}' if working else ''))
    assert all(side == _side(held)[0] for _type, side, _quantity in _sent_after(trader, 1))
    assert sent == left, f'{what} {when}: {left} left of {size}, the exit sent {sent:g}'


@pytest.mark.asyncio
@pytest.mark.parametrize('when,what', _PLACED_AS_REQUESTED)
@pytest.mark.parametrize('door', DOORS)
@pytest.mark.parametrize('held', [100, -60])
async def test_as_decided_an_exit_keeps_the_size_it_was_asked_for_when_its_own_stop_fills_around_the_cancel(
        make, door, held, when, what):
    """Decided, not a defect waiting for a repair. The owner's stop covers
    the whole position and the owner closes the whole position. The exit is
    classified against that position, under the order lock; then the stop
    FILLS, whole, at a moment the exit does not see:

      * while coordination reads the reservation journal. When it then looks
        at the book the stop is no longer working, so no order and no
        unconfirmed send competes for the shares -- and an exit that nothing
        competes with is not sized a second time. The position is not read
        again, whether the position feed has caught up with the fill or not;
      * in answer to its own cancel, while the position feed still shows the
        shares. The recount sizes the exit from the position as it reads
        then, and the fill the stop has just reported is not subtracted
        from it.

    Either way ONE order goes out, on the exit's side, for the full quantity
    that was asked for. The owner's decision 3 of 2026-12-13, on "an exit
    sent after its position has shrunk" (BUG-04): "PLACE AS REQUESTED (not
    the recommendation): keep today's behaviour and spec property 1 of
    reduction coordination; correct the execution contract's text instead;
    BUG-04 stays pinned as accepted behaviour".

    What follows from it, said plainly: the position is gone, so every share
    of this order opens a position on the other side, and it does so as an
    exit -- it has not faced the opening gates. (This harness has no risk
    gate, so an order that had to face one is refused: the control below
    reaches the broker state of the first combination BEFORE the close is
    requested, and nothing is sent.)

    A change that makes this fail has started to size an exit on a new
    reading of the position: reading it where nothing competes, or
    correcting it by a fill reported on the order being cancelled. That is
    the recommendation the owner declined. It is the owner's to take up
    again, not something to adjust here."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    stop = await _protect(trader, size, owner='proposal')
    happen, fifths_left, fifths_filled, feed_caught_up = _EVENTS[what]
    _require((fifths_left, fifths_filled) == (0, 5), f'{what}: not an event in which the stop fills whole')
    happened, watching, read_again = [], [], []
    positions, place = trader.get_positions, trader.client.subscribe_place_order.side_effect

    def event():
        happened.append(what)
        happen(trader, stop, size)
        watching.append(True)               # from the stop's fill ...

    def get_positions():
        if watching:
            read_again.append(True)
        return positions()

    async def send(contract, order):
        watching.clear()                    # ... until the exit is handed to the broker
        return await place(contract, order)

    trader.get_positions = get_positions
    trader.client.subscribe_place_order.side_effect = send
    if when == 'during the first reservation read':
        _during_the_reservation_read(trader, event)
    else:
        _require(when == 'while the cancel is pending', f'{when}: not a point this test scripts')
        # The stop answers its cancel with Filled: nothing is left to confirm.
        trader.client.ib.cancelOrder.side_effect = lambda order: event()

    result = await _exit(trader, door, size)

    # The broker did what this combination scripts: the event, once; the stop
    # filled whole; the position feed where the combination says it is.
    _require(happened == [what], f'{what} {when}: the event took place {len(happened)} time(s)')
    _require(stop.orderStatus.status == 'Filled' and float(stop.orderStatus.filled) == size,
             f'{what} {when}: the stop has filled {stop.orderStatus.filled} ({stop.orderStatus.status})')
    _require(trader.inventory == (0 if feed_caught_up else held),
             f'{what} {when}: the position feed reads {trader.inventory}')

    assert result.is_success(), f'{what} {when}: the exit was not placed: {result.error}'
    assert _sent_after(trader, 1) == [('MKT', action, size)], (
        f'{what} {when}: {action} {size} was asked for and the exit sent {_sent_after(trader, 1)}')
    if when == 'during the first reservation read':
        assert not read_again, (
            f'{what} {when}: the position was read again ({len(read_again)} time(s)) between the fill and the '
            'send, although nothing competes with this exit for the shares')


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


# ---------------------------------------------------------------------------
# An exit that is itself one leg of a one-cancels-all group
# ---------------------------------------------------------------------------
# No placement path builds such an exit today: the resize hand-off that did
# (a trim created in a group with the stop it replaces) went when IB refused
# it (error 10327). The rule is still in the coordinator, executed by no
# test. These hand the order to the chokepoint, as that hand-off did.

async def _send_at_the_chokepoint(trader, action, quantity, group, oca_type):
    """An operator's market exit that is a leg of ``group``; the Trade."""
    order = new_market_order(action, quantity, account=trader.ib_account, tif='DAY',
                             ocaGroup=group, ocaType=oca_type)
    observable = await trader.executioner.subscribe_place_order_direct(
        mint_approved_order(_stock(), order, is_exit=True, exit_reason=ExitReason.POSITION_CLASSIFIED))
    return await observable.pipe(ops.take(1))


def _in_group(trade, group, oca_type):
    """The broker reports this working order as a leg of ``group``."""
    trade.order.ocaGroup, trade.order.ocaType = group, oca_type
    return trade


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('oca_type', [1, 2])
@pytest.mark.parametrize('stop_fifths,exit_fifths', [(5, 5), (3, 5), (5, 2)])
async def test_an_exit_in_one_blocking_group_with_the_working_stop_goes_out_beside_it(
        make, held, oca_type, stop_fifths, exit_fifths):
    """The operator's stop and the new exit are legs of ONE group of a type
    that blocks overfill (1 or 2): IB lets the group execute its largest leg
    at most, so the two hold the position once, not twice. The exit goes out
    at the size asked and the stop is not cancelled for it."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    stop = _in_group(await _protect(trader, size * stop_fifths // 5), 'hand-off', oca_type)

    trade = await _send_at_the_chokepoint(trader, action, size * exit_fifths // 5, 'hand-off', oca_type)

    assert _sent_after(trader, 1) == [('MKT', action, size * exit_fifths // 5)], _book(trader)
    assert trade is trader.placed[-1] and stop.orderStatus.status == 'Submitted'
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('stop_group,exit_group,why', [
    (('hand-off', 3), ('hand-off', 3), 'a group of type 3 does not block overfill'),
    (('hand-off', 1), ('hand-off', 3), 'the exit joins the group without overfill protection'),
    (('hand-off', 2), ('hand-off', 1), 'the two legs name different group types'),
    (('hand-off', 1), ('another', 1), 'the two orders are in different groups'),
    (('', 0), ('hand-off', 1), 'the stop is in no group'),
])
async def test_an_exit_that_no_group_protects_from_the_working_stop_displaces_it(
        make, held, stop_group, exit_group, why):
    """Anything short of one blocking group around both orders gives no
    protection: stop and exit could both execute, twice the position. The
    operator's stop is cancelled first, as for any other exit."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    stop = _in_group(await _protect(trader, size), *stop_group)

    await _send_at_the_chokepoint(trader, action, size, *exit_group)

    assert stop.orderStatus.status == 'Cancelled', f'{why}, yet the stop was left working: {_book(trader)}'
    assert _sent_after(trader, 1) == [('MKT', action, size)], _book(trader)
    assert trader.client.ib.cancelOrder.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -60])
@pytest.mark.parametrize('oca_type', [1, 2])
async def test_an_exit_joining_a_group_that_already_holds_more_than_the_position_does_not_go_out_beside_it(
        make, held, oca_type):
    """The stop was placed for the whole position and two fifths have since
    been sold elsewhere: the group already holds more than is there. A
    smaller exit joining that group adds nothing to what the group can
    execute -- which is still its larger leg, the stop, and still too much.
    So the stop gives way and the exit goes out alone. Counting the group as
    gone because an exit has joined it would leave the oversized stop
    working beside the exit."""
    trader = make(held)
    size, (action, _) = abs(held), _side(held)
    stop = _in_group(await _protect(trader, size), 'hand-off', oca_type)
    trader.inventory = held * 3 // 5

    await _send_at_the_chokepoint(trader, action, size // 5, 'hand-off', oca_type)

    assert _executable(trader) <= abs(trader.inventory), (
        f'{_executable(trader):g} can execute against {abs(trader.inventory)} held: {_book(trader)}')
    assert stop.orderStatus.status == 'Cancelled', _book(trader)
    assert _sent_after(trader, 1) == [('MKT', action, size // 5)], _book(trader)


