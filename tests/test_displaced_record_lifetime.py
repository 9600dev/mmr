"""Working exits cancelled to make room for a new one: reported, restored, and only once.

Reducing orders may never exceed the position, so placing a new exit (a close,
a new stop, a take-profit) CANCELS the caller's own working exits that would
over-reduce beside it. That is the safe choice and it has three obligations:

  1. the caller is TOLD what was cancelled (a `protect` after a `close` cancels
     the pending close; a `close` cancels the stop);
  2. when the new order then fails and provably was not sent, or the broker
     rejected it, the cancelled protection is PUT BACK - for what was left of
     it, never for more than the position can bear;
  3. the record of what was cancelled belongs to the ONE placement that
     cancelled it. Applied to a later, unrelated request it re-places an old
     stop on a position that may be gone.

The record lives on the executioner between the chokepoint and whichever
caller reads it. What that shape got wrong is section 3 of the register
(BUG-05, BUG-30, BUG-55). BUG-05 is repaired as far as it has one answer:
every path now reads the record before it releases the order lock - `approve`
and the emergency close name what they cancelled, a restore reads what it
cancelled itself - and a record nobody read is thrown away, loudly, when the
next request takes the lock (tests/test_displaced_record_one_placement.py).
BUG-55 went with the reset of the record on every pass through the chokepoint:
the record now lasts for the whole placement, both halves of a flip included.
BUG-30 is repaired as far as it has one answer too: the direct path accounts
for what it cancelled under its own hold of the order lock, its refusal carries
the trader's statement that nothing was sent, and its sentence no longer calls
the outcome of such an order unknown (tests/test_direct_close_accounting.py).
Whether a cancelled exit is PUT BACK on the doors where it was only named was
the owner's decision N1, answered 2026-12-13 (decision 4): after a broker
rejection the operator's `approve` puts its exits back, as `protect` does,
each no larger than the position held at that moment; the executor's close and
the emergency close only name what they cancelled (the matrix below; the sizes
are tests/test_exits_put_back_no_larger_than_the_position.py). The direct door
(`mmr close`, `mmr sell`) answered at the receipt and saw no rejection; since
the owner's answer of 2026-12-15 it waits for IB's verdict when it cancelled
one of the caller's exits, and puts them back after a rejection as well (the
'close' cells of the matrix; tests/test_direct_close_waits_for_the_verdict.py). What the shape
gets right was pinned for one path and one shape; the rest - the remaining
quantity of a part-filled stop, the warnings of a successful `protect`, the
reset of the record, the exit claim under which a stop is restored - could be
changed with the suite green (register gap G08; S01 mutants M10, M10b, M55,
M19, M20, S05 M18 / M40, S06 D75 / D76).

Coordination cancels EVERY working exit of the caller, not one, and the record
is a list. The first version of this file had ONE exit to cancel in every
test, and its review showed what that is worth: a restore that put back only
the first exit, a reply that named only the first and a record that kept only
the last each passed all of it. The reply and the failure matrix are
therefore stated over two books - one working exit, and a stop beside a
take-profit - and what exactly is put back for two has a section of its own.

The matrix and the strict xfails state OUTCOMES (what protects the position
when the call returns, which orders the reply names), not the steps one
particular fix would take, so that a different fix makes them pass - and
expire - too.

Real stack throughout (tests/staged_broker.py): RPC entry, Trader, chokepoint,
reduction coordination, intent journal; a second instrument is always held, a
second account always has positions that must not count.
"""
import re

import pytest

from staged_broker import TERMINAL, audit, names_order, other, staged_stack

OPERATOR = ''                 # `mmr protect` sends no owner name: the operator class
STRATEGY = 'orb_audit'        # a strategy is its own owner class


def _reducing(stack, contract=None):
    """(type, side, quantity, stop price) of every order at the exchange for the instrument."""
    return [(s.order_type, s.action, s.quantity, s.aux_price) for s in stack.broker.working(contract or audit())]


def _exits(stack, contract=None):
    """(type, side, quantity, stop price, limit price) of every order at the exchange for the
    instrument, in a fixed order: what protects the position, whoever placed it and whenever."""
    return sorted(((s.order_type, s.action, s.quantity, s.aux_price, s.limit_price)
                   for s in stack.broker.working(contract or audit())), key=str)


async def _protect(stack, quantity=100, stop=8.25, owner=OPERATOR, contract=None):
    result = await stack.api.place_standalone_order(
        contract or audit(), 'SELL', quantity, 'STP', aux_price=stop, order_ref=owner)
    assert result.is_success(), result.error
    return result.obj.order.orderId


# The caller's working exits before the placement under test. In the second book the two
# differ in type, size and price, so that one of them missing, or put back with the other's
# terms, cannot pass for both.
BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 8.25})],
    'two-exits': [('STP', 60, {'aux_price': 8.25}), ('LMT', 40, {'limit_price': 12.5})],
}


async def _place_book(stack, book, owner=OPERATOR):
    """Place the book; {broker order id: (type, side, quantity, stop price, limit price)}."""
    placed = {}
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(
            audit(), 'SELL', quantity, order_type, order_ref=owner, **price)
        assert result.is_success(), result.error
        placed[result.obj.order.orderId] = (
            order_type, 'SELL', float(quantity), price.get('aux_price'), price.get('limit_price'))
    # the exits fit in the position together: placing them cancelled nothing
    assert stack.broker.cancels == [] and _exits(stack) == sorted(placed.values(), key=str)
    return placed


async def _replace(stack, path):
    """A new exit for all 100 shares, through one of the four doors an exit comes in by."""
    if path == 'protect':
        return await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
    if path == 'close':
        return await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)
    if path == 'approve':
        return await stack.api.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='approve')
    return await stack.api.emergency_close_position(audit().conId, 100.0, 'proposal', 'emergency')


# ---------------------------------------------------------------------------
# 2. What is put back
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_part_filled_stop_is_restored_for_what_was_left_of_it(tmp_path):
    """A stop for 100 has filled 40: 60 shares are held and 60 remain on the stop. Its
    replacement is rejected by the broker. What goes back is a stop for the 60 that
    remained - the original 100 would be 40 more than the position."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        broker.fill(stop_id, 40)
        assert broker.held(audit()) == 60
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'REJECTED' in result.error and 're-placed' in result.error
        assert _reducing(stack) == [('STP', 'SELL', 60.0, 8.25)]
        assert broker.working_reduction(audit()) <= broker.held(audit())
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('filled, left', [(99, 1.0), (99.5, 0.5)], ids=['one-share-left', 'half-a-share-left'])
async def test_a_stop_with_a_share_or_less_left_is_restored_for_exactly_that(tmp_path, filled, left):
    """The same at the small end: 99 of the stop's 100 have filled and ONE share is held. Put
    back for its original 100 - nothing else is working, so nothing would clamp it - the stop
    would sell 99 shares that are not there when it triggers. (With 40 filled and 60 left, a
    restore that took "what was left" only when more than one share was left passed.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        broker.fill(stop_id, filled)
        assert broker.held(audit()) == left
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', left, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert _reducing(stack) == [('STP', 'SELL', left, 8.25)]
        assert broker.working_reduction(audit()) <= broker.held(audit())
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['Inactive', 'Cancelled', 'ApiCancelled'])
async def test_a_restored_stop_is_a_new_order_with_the_old_terms(tmp_path, status):
    """The rejection is TERMINAL, as ib_async 3 reports a 321 (the pre-existing test of this
    path uses ib_async 2's still-active ValidationError). The restored order is a clean
    clone: a new broker id, no parent, no OCA group, the old stop price, time in force and
    owner - and it belongs to the intent that restored it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack, owner=STRATEGY)
        old = broker.record(stop_id)
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', broker.reject(status=status))

        result = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'LMT', limit_price=12.5, order_ref=STRATEGY, client_intent_id='swap')

        assert not result.is_success() and f'{status}' in result.error
        (restored,) = broker.working(audit())
        assert restored.order_id not in (stop_id, broker.sent[1].order_id)
        assert (restored.order_type, restored.action, restored.quantity, restored.aux_price, restored.tif) == (
            'STP', 'SELL', 100.0, 8.25, old.tif)
        assert (restored.parent_id, restored.oca_group, restored.transmit) == (0, '', True)
        assert (restored.owner, restored.account, restored.con_id) == (STRATEGY, old.account, old.con_id)
        assert restored.intent == 'swap' and old.intent != 'swap'
        assert f're-placed as [{restored.order_id}]' in result.error and 'UNPROTECTED' not in result.error
        # the dead replacement is not something to "restore" later: nothing is left on record
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_restored_stop_never_takes_the_working_exits_past_the_position(tmp_path):
    """Another owner's stop (a strategy's, 40 shares) works beside the operator's (60). The
    operator replaces theirs with a take-profit for 60; 30 shares are sold elsewhere while it
    is on its way and the broker then refuses it, so the stop is put back. 70 shares are left
    and 40 of them are spoken for: the stop goes back for 30, not for the 60 it had.

    (Until 2026-12-15 the 30 shares were the take-profit's own: it filled 30 and was then
    cancelled, and that read as a rejection. A fill is acceptance - the owner's answer of that
    day - so such an order is not rejected and nothing is put back for it: the next test.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, quantity=40, stop=7.5, owner=STRATEGY)
        mine = await _protect(stack, quantity=60, stop=8.25)

        def sold_elsewhere_then_refused(trade):
            broker.hold(audit(), 70)
            broker.reject()(trade)
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', sold_elsewhere_then_refused)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'LMT', limit_price=12.5)

        assert not result.is_success() and 're-placed' in result.error
        assert broker.held(audit()) == 70
        assert broker.status(theirs) == 'Submitted' and broker.status(mine) == 'Cancelled'
        assert _reducing(stack) == [('STP', 'SELL', 40.0, 7.5), ('STP', 'SELL', 30.0, 8.25)]
        assert broker.working_reduction(audit()) <= broker.held(audit())
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_replacement_that_traded_and_then_ended_is_not_rejected_and_nothing_is_put_back(tmp_path):
    """The same book, and the take-profit for 60 fills 30 and is then cancelled. An order that
    has traded is never called rejected (the owner's answer of 2026-12-15, "A fill is
    acceptance"): the reply is a failure that says the order is not working and names the stop
    it had displaced, and that stop is NOT put back - it was sized for the position before the
    take-profit traded. (It used to read as a rejection, and the stop went back for 30.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, quantity=40, stop=7.5, owner=STRATEGY)
        mine = await _protect(stack, quantity=60, stop=8.25)
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', broker.part_fill_then_cancel(30))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'LMT', limit_price=12.5)

        assert not result.is_success()
        assert 'is NOT working: 30 of it traded and it then ended (Cancelled' in result.error
        assert 'REJECTED' not in result.error and 're-placed as' not in result.error
        assert f'Working exit order(s) [{mine}] were CANCELLED to make room for this placement and were NOT ' \
               're-placed' in result.error
        assert broker.held(audit()) == 70
        assert broker.status(theirs) == 'Submitted' and broker.status(mine) == 'Cancelled'
        assert _reducing(stack) == [('STP', 'SELL', 40.0, 7.5)]              # nothing was put back
        assert broker.working_reduction(audit()) <= broker.held(audit())
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_restored_bracket_leg_leaves_its_parent_and_its_oca_group_behind(tmp_path):
    """The stop cancelled to make room was the leg of a bracket: the order ib_async holds
    for it names the entry as its parent (long since filled) and the bracket's OCA group.
    Put back, it is an order of its own. The test above cannot see this - its stop never
    had a parent - and a clone that kept both fields passed every test (S05 D11)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        leg = broker.trades[stop_id].order
        leg.parentId, leg.ocaGroup = 4711, 'bracket-4711'
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'LMT', limit_price=12.5)

        assert not result.is_success() and 're-placed' in result.error
        (restored,) = broker.working(audit())
        assert (restored.order_type, restored.quantity, restored.aux_price) == ('STP', 100.0, 8.25)
        assert (restored.parent_id, restored.oca_group) == (0, '')
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# What is put back TRADES: the legs of a real bracket
# ---------------------------------------------------------------------------
#
# Every exit displaced in the tests above was itself sent with transmit=True, so a restore
# that left the flag alone passed all of them (and the whole suite: review of 2026-12-10,
# seed 'restored_exit_keeps_its_old_transmit_flag'). One working exit is NOT sent that way:
# the take-profit of a bracket is staged, and the stop - sent last - transmits the group.
# The Order object the session holds for it says transmit=False for as long as the session
# lasts. So these tests place a real bracket through the path `approve` takes, and let the
# exchange fill its entry.

# side of the position -> (the entry's side, the bracket, its take-profit and its stop as
# _exits() shows them: type, side, quantity, stop price, limit price)
_BRACKETS = {
    'long': ('BUY', {'order_type': 'MARKET', 'exit_type': 'BRACKET',
                     'take_profit_price': 12.5, 'stop_loss_price': 8.25},
             ('LMT', 'SELL', 100.0, None, 12.5), ('STP', 'SELL', 100.0, 8.25, None)),
    'short': ('SELL', {'order_type': 'MARKET', 'exit_type': 'BRACKET',
                       'take_profit_price': 7.5, 'stop_loss_price': 11.75},
              ('LMT', 'BUY', 100.0, None, 7.5), ('STP', 'BUY', 100.0, 11.75, None)),
}
# What the OTHER instrument holds meanwhile: a position the bracket's entry would close.
# Read for the wrong instrument, the entry is taken for an exit and goes out with no legs.
_ELSEWHERE = {'long': -50, 'short': 50}


async def _a_filled_bracket(stack, side):
    """An approved bracket for 100 whose entry has filled: the broker ids of its take-profit
    and of its stop. Both legs are at the exchange and belong to the operator ('proposal')."""
    entry_side, spec, _target, _stop = _BRACKETS[side]
    placed = await stack.api.place_expressive_order(
        audit(), entry_side, 100, dict(spec), algo_name='proposal', client_intent_id='bracket')
    assert placed.is_success(), placed.error
    entry, target, stop = stack.broker.sent[-3:]
    stack.broker.fill(entry.order_id)
    assert [s.order_id for s in stack.broker.working(audit())] == [target.order_id, stop.order_id]
    # The premise: the session's order for the take-profit still says "staged". Without this
    # the tests below would hold for any restore.
    held_by_the_session = stack.broker.trades[target.order_id].order
    assert held_by_the_session.transmit is False and held_by_the_session.parentId == entry.order_id
    return target.order_id, stop.order_id


@pytest.mark.asyncio
@pytest.mark.parametrize('side', list(_BRACKETS))
async def test_a_take_profit_that_was_staged_when_first_sent_is_put_back_at_the_exchange(tmp_path, side):
    """The stop of a filled bracket has been cancelled (in TWS, say), which leaves the
    take-profit as the position's one working exit. A trailing stop replaces it, the broker
    rejects the trailing stop, and the take-profit goes back - as an order that TRADES.

    Put back with the flag it was first sent with, it is held at the gateway: nothing will
    ever transmit it, it cannot fill, and the reply says 're-placed as [id]'."""
    entry_side, _spec, target, _stop = _BRACKETS[side]
    closing = 'SELL' if entry_side == 'BUY' else 'BUY'
    stack = staged_stack(tmp_path, held=0, other_held=_ELSEWHERE[side], gate=True)
    broker = stack.broker
    try:
        target_id, stop_id = await _a_filled_bracket(stack, side)
        stack.trader.client.ib.cancelOrder(broker.trades[stop_id].order)
        assert _exits(stack) == [target]
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), closing, 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert broker.status(target_id) == 'Cancelled'
        assert broker.staged() == [], (
            f'put back and held at the gateway, where it can never trade: '
            f'{[(s.order_type, s.action, s.quantity, s.limit_price) for s in broker.staged()]}')
        assert _exits(stack) == [target]
        (restored,) = broker.working(audit())
        assert restored.order_id != target_id and names_order(result.error, restored.order_id)
        assert (restored.parent_id, restored.transmit, restored.owner) == (0, True, 'proposal')
        # ... and it is a COPY that was sent: the cancelled order's own record still says what it
        # was (its id, its parent, the flag it was first sent with), for whoever reads it next
        cancelled = broker.trades[target_id].order
        assert (cancelled.orderId, cancelled.transmit, bool(cancelled.parentId)) == (target_id, False, True)
        assert broker.working(other()) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side', list(_BRACKETS))
async def test_both_legs_of_a_filled_bracket_are_put_back_at_the_exchange(tmp_path, side):
    """100 shares were held before a bracket for 100 more filled. 200 are held, and the
    bracket's take-profit and stop - 100 each - fit in the position together. A trailing
    stop for all 200 cancels both and is rejected. Both legs are working again, each an
    order of its own (no parent, transmitting) on its own terms, and the reply lists both.

    The one of the two that was staged when it was first sent is the one a restore that
    copied the old flag would leave at the gateway - with a reply that reads the same."""
    entry_side, _spec, target, stop = _BRACKETS[side]
    closing = 'SELL' if entry_side == 'BUY' else 'BUY'
    stack = staged_stack(tmp_path, held=100 if side == 'long' else -100, other_held=_ELSEWHERE[side], gate=True)
    broker = stack.broker
    try:
        target_id, stop_id = await _a_filled_bracket(stack, side)
        assert abs(broker.held(audit())) == 200 and broker.cancels == []
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        events_before = len(broker.timeline)

        result = await stack.api.place_standalone_order(audit(), closing, 200, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert sorted(broker.cancels) == sorted([target_id, stop_id])
        assert _exits(stack) == sorted([target, stop], key=str)
        restored = broker.working(audit())
        assert not {s.order_id for s in restored} & {target_id, stop_id}
        assert {(s.parent_id, s.transmit, s.owner) for s in restored} == {(0, True, 'proposal')}
        assert all(names_order(result.error, s.order_id) for s in restored)
        assert 'COULD NOT BE RESTORED' not in result.error
        assert broker.working_reduction(audit()) == abs(broker.held(audit())) == 200
        # at no instant of the replacement and the restore was an order held back at the gateway
        held_back = [(event, order_id, sorted(staged)) for event, order_id, _at_exchange, staged
                     in broker.timeline[events_before:] if staged]
        assert held_back == [] and broker.staged() == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# An answer that has not come yet is not a rejection
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_replacement_the_broker_has_not_answered_is_placed_and_nothing_is_put_back(tmp_path):
    """No verdict inside the acceptance window: the new stop may well be working. The reply
    is a success that names the stop it replaced. Read as a rejection it would put the old
    stop back beside a replacement that is live (S07 d61)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.silent)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert result.is_success(), result.error
        assert broker.status(result.obj.order.orderId) == 'PendingSubmit'
        (line,) = result.warnings
        assert f'(order {stop_id})' in line and broker.status(stop_id) == 'Cancelled'
        assert [s.order_type for s in broker.sent] == ['STP', 'TRAIL']
        assert broker.cancels == [stop_id]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_restored_stop_the_broker_has_not_answered_counts_as_put_back(tmp_path):
    """The replacement is rejected and the old stop is sent again; its verdict does not
    arrive inside the window. It is reported as re-placed, by its new id. Reported as lost,
    the operator is told the position is unprotected and places another stop beside one
    that is working (S07 d62)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', broker.reject())
        broker.on_exchange(lambda sent: sent.order_type == 'STP', broker.silent)      # the stop, sent again

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'LMT', limit_price=12.5)

        assert not result.is_success() and 'REJECTED' in result.error
        (restored,) = broker.working(audit())
        assert restored.order_id != stop_id and broker.status(restored.order_id) == 'PendingSubmit'
        assert f're-placed as [{restored.order_id}]' in result.error and 'UNPROTECTED' not in result.error
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exception_after_the_send_reports_the_cancelled_stop_and_restores_nothing(tmp_path):
    """The real chokepoint runs - the stop is cancelled, the replacement is at the exchange -
    and then an exception escapes the placement. The replacement's fate is not known to the
    code that catches it, so the old stop must NOT be re-placed (it would cancel a
    replacement that is in fact working); the reply names what was cancelled instead."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        chokepoint = stack.trader.executioner.subscribe_place_order_direct

        async def then_an_exception_escapes(approved):
            observable = await chokepoint(approved)
            if approved.order.orderType == 'TRAIL':
                raise RuntimeError('lost connection while reading the receipt')
            return observable

        stack.trader.executioner.subscribe_place_order_direct = then_an_exception_escapes

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'lost connection while reading the receipt' in result.error
        assert f'[{stop_id}] were CANCELLED' in result.error and 'NOT re-placed' in result.error
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('TRAIL', 100.0)]
        assert len(broker.sent) == 2
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exception_after_the_send_is_a_failure_when_nothing_was_displaced_too(tmp_path):
    """The same escape with no working exit in the way: there is nothing to account for, and
    the reply is still a failure that carries the exception - never a success for an order
    whose fate the code that caught it does not know, and with no claim about exits."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        chokepoint = stack.trader.executioner.subscribe_place_order_direct

        async def then_an_exception_escapes(approved):
            await chokepoint(approved)
            raise RuntimeError('lost connection while reading the receipt')

        stack.trader.executioner.subscribe_place_order_direct = then_an_exception_escapes

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success()
        assert isinstance(result.exception, RuntimeError) and 'lost connection' in str(result.exception)
        assert 'CANCELLED' not in str(result.error) and 're-placed' not in str(result.error)
        assert len(broker.sent) == 1 and broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_resize_beside_an_unconfirmed_close_sends_nothing(tmp_path):
    """A close of all 100 was sent and no receipt came back: it may be working. A trim of the
    same position must wait for it - sent beside it, the two could sell 150 of 100. The trim
    is exit-class by the position (the claim reduction coordination applies to); claimed as
    a protective child it would skip coordination and go out."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
        close = await stack.api.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='lost-close')
        assert not close.is_success() and 'UNKNOWN' in close.error

        trim = await stack.api.resize_position(audit(), 50, client_intent_id='trim')

        assert not trim.is_success() and 'DEFERRED' in trim.error and 'lost-close' in trim.error
        # the first word as well: nothing was sent for the trim, and it says so (BUG-187)
        assert trim.error.startswith('DEFERRED: trim not sent: DEFERRED: SELL 50 not placed: ')
        assert trim.error.endswith('; nothing was sent') and 'requires reconciliation' not in trim.error
        assert trim.not_submitted is True
        assert broker.sent == [] and broker.cancels == []
        assert stack.journal('trim')['orders'] == [] and stack.journal('trim')['status'] == 'RETRYABLE'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 1. What the reply says
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('path', ['protect', 'close'])
async def test_a_successful_placement_names_every_exit_it_replaced(tmp_path, path, book):
    """One line per cancelled exit, and each line is about ITS exit: type, what was left of
    it, price and broker order id. With a stop and a take-profit working, a reply that named
    one of the two (or the same one twice) told the operator half of what happened."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book)
        result = await _replace(stack, path)
        assert result.is_success(), result.error
        assert len(result.warnings) == len(before)
        for order_id, (order_type, side, quantity, stop, limit) in before.items():
            price = f'stop {stop:g}' if stop else f'limit {limit:g}'
            (line,) = [line for line in result.warnings if f'(order {order_id})' in line]
            assert f'cancelled working {order_type} {side} {quantity:g} AUDIT {price}' in line
            assert broker.status(order_id) == 'Cancelled'
        assert sorted(broker.cancels) == sorted(before)
        # the replacement is alone at the exchange, for the whole position
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [
            ('TRAIL' if path == 'protect' else 'MKT', 100.0)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_reply_says_what_was_left_of_each_exit_not_what_it_was_placed_for(tmp_path):
    """The stop for 60 has filled 15. Replaced, it is reported as the 45 that were cancelled -
    the protection that actually went away - beside the untouched take-profit for 40."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id, target_id = await _place_book(stack, 'two-exits')
        broker.fill(stop_id, 15)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 85, 'TRAIL', trailing_percent=5.5)

        assert result.is_success(), result.error
        assert len(result.warnings) == 2
        (stop_line,) = [line for line in result.warnings if f'(order {stop_id})' in line]
        (target_line,) = [line for line in result.warnings if f'(order {target_id})' in line]
        assert 'cancelled working STP SELL 45 AUDIT stop 8.25' in stop_line
        assert 'cancelled working LMT SELL 40 AUDIT limit 12.5' in target_line
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_placement_that_replaced_nothing_says_nothing(tmp_path):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _protect(stack, quantity=40)
        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'LMT', limit_price=12.5)
        assert result.is_success(), result.error
        assert not result.warnings and stack.broker.cancels == []      # 40 + 60 fits in 100
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. The record belongs to ONE placement
# ---------------------------------------------------------------------------

async def _an_expressive_close_displaces_the_stop_and_fills(stack):
    """AUDIT: stop working, an approve-style close cancels it and fills. The instrument is
    flat. (Until BUG-05 was repaired the record of the cancelled stop was still on the
    executioner at this point; the close now reads it and names the stop in its reply.)"""
    await _protect(stack)
    close = await stack.api.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal')
    assert close.is_success(), close.error
    stack.broker.fill(close.obj[0].order.orderId)
    assert stack.broker.held(audit()) == 0
    return len(stack.broker.sent)


@pytest.mark.asyncio
async def test_a_stale_record_is_not_restored_by_a_later_rejected_placement(tmp_path):
    """Whatever an earlier placement left behind, a placement that gets as far as the
    chokepoint starts with a clean record: a stop for OTHER that the broker rejects restores
    nothing for AUDIT, which is flat."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _an_expressive_close_displaces_the_stop_and_fills(stack)
        broker.on_exchange(lambda sent: sent.symbol == 'OTHER', broker.reject())

        result = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5)

        assert not result.is_success() and 'REJECTED' in result.error
        assert 're-placed' not in result.error and 'CANCELLED' not in result.error
        assert [s.symbol for s in broker.sent[before:]] == ['OTHER']
        assert broker.working(audit()) == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_stale_record_is_not_reported_by_a_later_successful_placement(tmp_path):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _an_expressive_close_displaces_the_stop_and_fills(stack)
        result = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5)
        assert result.is_success(), result.error
        assert not result.warnings, 'a stop for OTHER "replaced" an order of AUDIT'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_record_that_was_reported_is_not_applied_again(tmp_path):
    """A `protect` replaces the stop and says so. That is the end of that record: a later
    request for another instrument that is refused before it reaches the broker must not
    find it again and put the old stop back beside the trailing stop that replaced it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        await _protect(stack)
        swap = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
        assert swap.is_success() and len(swap.warnings) == 1
        before = len(broker.sent)

        refused = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')      # no stop price

        assert not refused.is_success() and 'structurally malformed' in refused.error
        assert 're-placed' not in refused.error and 'CANCELLED' not in refused.error
        assert broker.sent[before:] == []
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('TRAIL', 100.0)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Protection is never lost silently: path x failure
# ---------------------------------------------------------------------------

_PATHS = ('protect', 'close', 'approve', 'emergency')
_FAILURES = ('refused', 'lost', 'rejected')
# The doors on which a broker rejection puts the cancelled exits back (owner decision 4 of
# 2026-12-13: "after an IB rejection on an operator command the cancelled exits are put back
# no larger than the live position ... executor and emergency closes only report").
# The direct door (`mmr close`, `mmr sell`) is among them since the owner's answer of 2026-12-15
# ("Wait for IB's verdict ... on a rejection the stop is back"): a direct order that cancelled
# one of the caller's exits waits for IB's verdict on it, where it used to answer at the receipt.
_PUT_BACK_AFTER_A_REJECTION = ('protect', 'close', 'approve')


def _lost_silently_cells():
    for path in _PATHS:
        for failure in _FAILURES:
            for book in BOOKS:
                # 'lost' asks only that what is gone is NAMED, and it is (BUG-05, fixed);
                # 'refused' holds on every door since nothing is cancelled before a refusal
                # that can be known in advance (owner decision 4, first sentence);
                # 'rejected' asks for it back on `protect`, the direct door and the operator's
                # approve, and for every cancelled exit to be named, with nothing sent, on the
                # emergency close
                yield pytest.param(path, failure, book, id=f'{path}-{failure}-{book}')


@pytest.mark.asyncio
@pytest.mark.parametrize('path, failure, book', list(_lost_silently_cells()))
async def test_a_failed_replacement_never_loses_protection_silently(tmp_path, path, failure, book):
    """The operator's exits are working on 100 shares - one stop, or a stop and a take-profit -
    and a new exit for all 100 fails.

      refused   nothing can have been sent  -> the position ends with the protection it
      rejected  the broker refused it          started with: every exit working, on its terms
      lost      no receipt: outcome unknown -> nothing more is sent (an exit put back would
                                               cancel a replacement that IS working), and
                                               every exit that is gone is named in the reply

    One door differs, by the owner's decision 4 of 2026-12-13 ("executor and emergency closes
    only report"): the emergency close the broker REJECTED sends nothing after the rejection
    and names every exit it cancelled, as a lost one does. (These two cells asked for the
    exits back, as strict xfails, until that answer.)

    Stated as the OUTCOME, so that it holds for any way of getting there: whether an exit
    was cancelled and put back or never cancelled at all is not this test's business (how it
    is done today, order by order, is pinned in the section on two exits below).
    """
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, owner='proposal')
        replacement = (lambda sent: sent.order_type in ('TRAIL', 'MKT'))
        if failure == 'refused':
            broker.no_order_id()
        elif failure == 'lost':
            broker.lose_receipt(replacement)
        else:
            broker.on_exchange(replacement, broker.reject())

        result = await _replace(stack, path)

        assert not result.is_success()
        report_only = failure == 'rejected' and path not in _PUT_BACK_AFTER_A_REJECTION
        if failure == 'lost' or report_only:
            # nothing but the replacement itself, which reached the exchange only when it was
            # rejected there
            after = [(s.order_type, s.quantity) for s in broker.sent[len(before):]]
            assert after == ([('MKT', 100.0)] if report_only else []), (
                f'{path}: the replacement was {failure} and {after} was sent')
            if report_only:
                # the close did cancel them: what is named below is what is gone
                assert all(broker.status(order_id) in TERMINAL for order_id in before) and _exits(stack) == []
            unaccounted = [terms for order_id, terms in before.items()
                           if broker.status(order_id) in TERMINAL and not names_order(result, order_id)]
            assert unaccounted == [], (
                f'{path}: {unaccounted} is gone and the reply does not name it: {result.error!r}')
        else:
            assert _exits(stack) == sorted(before.values(), key=str), (
                f'{path}: the replacement was not sent or was refused, and the 100 shares are left '
                f'with {_exits(stack)} of {sorted(before.values(), key=str)}; the reply says: {result.error!r}')
        assert broker.working(other()) == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_failing_to_account_for_the_cancelled_exits_never_replaces_the_failure_itself(tmp_path):
    """The close fails, and then the code that accounts for the exits it cancelled fails as
    well. The caller still gets the failure of the close - not an exception from the RPC and
    not a success - and is told that working exits were cancelled.

    The close fails AFTER its cancels, having sent nothing: the position cannot be read once
    the exits are gone. (It used to be refused for want of an order id; that refusal now
    comes before any cancel - owner decision 4 - and has nothing to account for.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits')

        async def the_accounting_fails(*args, **kwargs):
            raise RuntimeError('journal unavailable')

        stack.trader._account_for_displaced = the_accounting_fails
        broker.position_unreadable_after_cancel()

        result = await _replace(stack, 'close')

        assert not result.is_success()
        assert sorted(broker.cancels) == sorted(before)
        assert 'broker inventory unreadable after cancellation' in str(result.error), (
            'the reason the close failed is gone from the reply')
        assert 'CANCELLED' in str(result.error) and 'journal unavailable' in str(result.error)
        assert broker.sent[2:] == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Two exits cancelled by one placement: what exactly is put back, and what is said
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_replacement_refused_for_want_of_an_order_id_cancels_neither_of_two_exits(tmp_path):
    """A strategy's stop for 60 and its take-profit for 40; its trailing stop for all 100 gets
    no order id. That is known before anything is cancelled for it (owner decision 4: "no
    exit cancelled before every refusal knowable in advance has passed"): no cancel request
    is written, both exits are the orders they were - same ids, same terms - and the reply
    names no order. (Until then the trailing stop cancelled both, was refused, and both were
    put back as new orders: the 'refused' half of the test below.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', owner=STRATEGY)
        broker.no_order_id()

        result = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5, order_ref=STRATEGY, client_intent_id='swap')

        assert not result.is_success() and 'order ID allocation' in str(result.error)
        assert result.not_submitted is True
        assert broker.cancels == []
        assert [broker.status(order_id) for order_id in before] == ['Submitted', 'Submitted']
        assert {s.order_id: (s.order_type, s.action, s.quantity, s.aux_price, s.limit_price)
                for s in broker.working(audit())} == before
        assert len(broker.sent) == len(before)
        assert 're-placed' not in result.error and 'CANCELLED' not in result.error
        assert not any(names_order(result.error, order_id) for order_id in before)
        assert stack.trader.executioner.pop_displaced() == []
        assert broker.working(other()) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['rejected'])
async def test_two_cancelled_exits_are_both_put_back_and_the_reply_lists_both(tmp_path, failure):
    """A strategy's stop for 60 and its take-profit for 40; its trailing stop for all 100
    cancels both and is then rejected by the broker. Both exits are working again, each a NEW
    order on its own terms under the intent that put it back, and the reply lists both new
    ids. Put back only the first and the other is neither working nor reported lost, while
    the reply still reads 're-placed'. (A trailing stop refused for want of an order id used
    to be the second case here; it no longer cancels anything - the test above.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', owner=STRATEGY)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5, order_ref=STRATEGY, client_intent_id='swap')

        assert not result.is_success()
        assert [broker.status(order_id) for order_id in before] == ['Cancelled', 'Cancelled']
        assert sorted(broker.cancels) == sorted(before)
        restored = broker.working(audit())
        assert _exits(stack) == sorted([('STP', 'SELL', 60.0, 8.25, None), ('LMT', 'SELL', 40.0, None, 12.5)], key=str)
        assert not {s.order_id for s in restored} & set(before)
        assert {(s.owner, s.intent, s.parent_id, s.transmit, s.tif) for s in restored} == {
            (STRATEGY, 'swap', 0, True, 'GTC')}
        assert 're-placed' in result.error and all(names_order(result.error, s.order_id) for s in restored)
        assert 'COULD NOT BE RESTORED' not in result.error and not any(names_order(result.error, old) for old in before)
        assert stack.trader.executioner.pop_displaced() == []
        assert broker.working(other()) == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_each_of_two_exits_is_put_back_for_what_was_left_of_it(tmp_path):
    """The stop for 60 has filled 15: 85 shares are held, 45 remain on the stop and the
    take-profit for 40 has not traded. Their replacement is rejected. What goes back is a
    stop for 45 and a take-profit for 40 - each exit's own remainder, 85 between them."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id, _target_id = await _place_book(stack, 'two-exits')
        broker.fill(stop_id, 15)
        assert broker.held(audit()) == 85
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 85, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert _exits(stack) == sorted([('STP', 'SELL', 45.0, 8.25, None), ('LMT', 'SELL', 40.0, None, 12.5)], key=str)
        assert broker.working_reduction(audit()) == broker.held(audit()) == 85
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('arrived', [False, True], ids=['never-arrived', 'arrived'])
@pytest.mark.parametrize('path', ['protect', 'close'])
async def test_an_unknown_outcome_names_both_cancelled_exits_and_puts_neither_back(tmp_path, path, arrived):
    """No receipt for the replacement: it may be working. Both halves of what the caller cannot
    see are run. Either way the reply names BOTH orders that were cancelled, and neither is
    sent again - beside a replacement that did arrive they would be 200 shares of exits on a
    position of 100."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits')
        broker.lose_receipt(lambda sent: sent.order_type in ('TRAIL', 'MKT'), reaches_broker=arrived)

        result = await _replace(stack, path)

        reply = str(result.error)
        assert not result.is_success() and 'UNKNOWN' in reply
        assert 'were CANCELLED' in reply and 'NOT re-placed' in reply
        assert all(names_order(reply, order_id) for order_id in before), reply
        at_the_exchange = [(s.order_type, s.quantity) for s in broker.working(audit())]
        assert at_the_exchange == ([('TRAIL' if path == 'protect' else 'MKT', 100.0)] if arrived else [])
        assert len(broker.sent) == len(before) + arrived
    finally:
        stack.close()


def _cannot_be_put_back_cells():
    for book, exits in BOOKS.items():
        for order_type, _quantity, _price in exits:
            for how in ('its-send-fails', 'the-broker-rejects-it'):
                yield pytest.param(book, order_type, how, id=f'{book}-{order_type}-{how}')


@pytest.mark.asyncio
@pytest.mark.parametrize('book, lost, how', list(_cannot_be_put_back_cells()))
async def test_an_exit_that_could_not_be_put_back_is_named_as_gone(tmp_path, book, lost, how):
    """The replacement is rejected and the exits go back one after the other; one of them
    cannot be put back - its send fails, or the broker rejects it as it rejected the
    replacement. Any other exit is still put back, whichever of the two comes first, and the
    reply says both things: which order a restored exit is now, and which order was cancelled
    and is gone. With one exit and no way back, nothing protects the position and the reply
    does not say 're-placed'."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book)
        (lost_id,) = [order_id for order_id, terms in before.items() if terms[0] == lost]
        kept = {order_id: terms for order_id, terms in before.items() if order_id != lost_id}
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())
        sent_again = (lambda sent: sent.order_type == lost)           # the next order of that type
        if how == 'its-send-fails':
            broker.lose_receipt(sent_again)
        else:
            broker.on_exchange(sent_again, broker.reject(status='Cancelled'))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success()
        assert _exits(stack) == sorted(kept.values(), key=str)
        assert 'COULD NOT BE RESTORED' in result.error and names_order(result.error, lost_id)
        restored_ids = [s.order_id for s in broker.working(audit())]
        assert all(names_order(result.error, order_id) for order_id in restored_ids)
        assert ('re-placed' in result.error) == bool(kept)
        assert not any(names_order(result.error, order_id) for order_id in kept)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exit_the_broker_reported_no_remaining_quantity_for_is_put_back_whole(tmp_path):
    """ib_async leaves ``remaining`` unset until the broker reports a status, and can mark an
    order Cancelled (on the cancel's own error message) without one. An exit cancelled in
    that state is on record with nothing "left of it": it goes back for its whole size - not
    dropped, and not sent for zero shares."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        cancel = stack.trader.client.ib.cancelOrder.side_effect

        def confirmed_without_a_remaining_quantity(order):
            trade = cancel(order)
            broker.trades[order.orderId].orderStatus.remaining = None
            return trade

        stack.trader.client.ib.cancelOrder.side_effect = confirmed_without_a_remaining_quantity
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert broker.status(stop_id) == 'Cancelled'
        assert _exits(stack) == [('STP', 'SELL', 100.0, 8.25, None)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['accepted', 'rejected'])
async def test_an_exit_that_filled_while_it_was_being_cancelled_is_not_on_the_record(tmp_path, outcome):
    """A stop for 60 and a take-profit for 40. As their replacement is placed the take-profit
    FILLS in the instant before its cancel arrives, and 60 shares are left. It was not
    cancelled - it traded - so it is not reported as cancelled, and above all it is not put
    back: that would offer 40 shares for sale a second time."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id, target_id = await _place_book(stack, 'two-exits')
        broker.fills_before_its_cancel(target_id)
        if outcome == 'rejected':
            broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert broker.status(target_id) == 'Filled' and broker.held(audit()) == 60
        assert not names_order(result, target_id)
        if outcome == 'accepted':
            assert result.is_success(), result.error
            assert len(result.warnings) == 1 and names_order(result, stop_id)
            assert [s.order_type for s in broker.working(audit())] == ['TRAIL']
        else:
            assert not result.is_success() and 're-placed' in result.error
            assert _exits(stack) == [('STP', 'SELL', 60.0, 8.25, None)]
        assert broker.working_reduction(audit()) <= broker.held(audit())
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('ended_as', ['ApiCancelled', 'Inactive'])
@pytest.mark.parametrize('outcome', ['accepted', 'rejected'])
async def test_an_exit_whose_cancel_is_confirmed_in_another_word_is_on_the_record_too(tmp_path, outcome, ended_as):
    """The broker confirms a cancel as ``Cancelled`` - or as ``ApiCancelled`` (an order it had
    not acknowledged yet), or ``Inactive``. The exit is gone all the same: both are named by
    a replacement that succeeds and put back after one that is rejected."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits')
        broker.confirms_cancels_as(ended_as)
        if outcome == 'rejected':
            broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await _replace(stack, 'protect')

        assert [broker.status(order_id) for order_id in before] == [ended_as, ended_as]
        if outcome == 'accepted':
            assert result.is_success(), result.error
            assert len(result.warnings) == 2 and all(names_order(result, order_id) for order_id in before)
        else:
            assert not result.is_success() and 're-placed' in result.error
            assert _exits(stack) == sorted(before.values(), key=str)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_another_owners_stop_stays_while_two_of_the_callers_exits_are_replaced_and_put_back(tmp_path):
    """Three working exits on 120 shares: a strategy's stop for 20 and the operator's stop
    for 60 and take-profit for 40. The operator's trailing stop for the 100 that are theirs
    to protect cancels the operator's two and never touches the strategy's; rejected, it
    puts the operator's two back. The record holds what THIS caller owned, all of it."""
    stack = staged_stack(tmp_path, held=120, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, quantity=20, stop=7.5, owner=STRATEGY)
        mine = {}
        for order_type, quantity, price in BOOKS['two-exits']:
            placed = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type, **price)
            assert placed.is_success(), placed.error
            mine[placed.obj.order.orderId] = order_type
        assert broker.cancels == []
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 're-placed' in result.error
        assert sorted(broker.cancels) == sorted(mine) and broker.status(theirs) == 'Submitted'
        assert _exits(stack) == sorted([('STP', 'SELL', 20.0, 7.5, None), ('STP', 'SELL', 60.0, 8.25, None),
                                        ('LMT', 'SELL', 40.0, None, 12.5)], key=str)
        assert not names_order(result.error, theirs)
        assert broker.working_reduction(audit()) == broker.held(audit()) == 120
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exit_cancelled_before_a_later_cancel_went_unconfirmed_is_not_lost_silently(tmp_path):
    """Coordination cancels the caller's exits one after the other and waits for each. The
    broker confirms the first cancel and not the second, so the replacement is not sent - it
    could sell beside an exit that is still working. But one exit IS gone by then: when the
    call returns it is working again or the reply names it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    stack.trader.executioner._cancel_wait_timeout = 0.1        # the wait for a cancel (8 s in production)
    try:
        before = await _place_book(stack, 'two-exits')
        confirmed = []
        broker.pending_cancels(confirm=lambda trade: not confirmed and not confirmed.append(trade.order.orderId))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and 'cancellation not confirmed' in result.error
        (gone,) = confirmed
        (pending,) = set(before) - {gone}
        assert broker.status(gone) == 'Cancelled' and broker.status(pending) == 'PendingCancel'
        assert all(s.order_type != 'TRAIL' for s in broker.sent), 'the replacement was sent beside a pending cancel'
        assert before[gone] in _exits(stack) or names_order(result, gone), (
            f'{before[gone]} was cancelled, nothing replaced it, and the reply does not name it: {result.error!r}')
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_putting_two_exits_back_on_a_smaller_position_reports_only_what_is_working(tmp_path):
    """Stop 60 and take-profit 40 on 100 shares. While their replacement, a trailing stop for
    100, is on its way 30 shares are sold elsewhere, and the broker then refuses it: 70 shares
    are held, and both exits go back - but 60 + 40 no longer fit in 70.

    (Until 2026-12-15 the 30 shares were the trailing stop's own: it sold 30 and was then
    cancelled, and that read as a rejection. A fill is acceptance - the owner's answer of that
    day - so such an order is not rejected and nothing is put back for it: the next test.)

    The stop is re-placed for 60, and then the take-profit's re-placement cancels it to
    make room for itself (coordination cancels the caller's own working exits). Until
    BUG-05 was repaired the reply said 're-placed as [4, 5]' with order 4 Cancelled, and the
    cancelled stop sat on the record for a later request to re-place. Found 2026-12-10
    while stating the restore for two exits. The restore now reads what it cancelled
    itself: the reply calls the take-profit re-placed and the stop not restored. (70 shares
    are still left with a take-profit for 40 and no stop: what a restore does about that
    is decision N1.)

    Stated so that it holds however this is fixed - the second exit made to fit beside the
    first, or the loss reported: the working exits fit the position, and the reply does not
    call an order re-placed that is not working."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        await _place_book(stack, 'two-exits')

        def sold_elsewhere_then_refused(trade):
            broker.hold(audit(), 70)
            broker.reject()(trade)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', sold_elsewhere_then_refused)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and broker.held(audit()) == 70
        assert 'IB REJECTED' in result.error                       # the restore is what this is about
        assert broker.working_reduction(audit()) <= 70
        said = re.search(r're-placed as \[([\d, ]+)\]', result.error)
        re_placed = [int(order_id) for order_id in said.group(1).split(', ')] if said else []
        not_working = [(broker.record(order_id).order_type, order_id) for order_id in re_placed
                       if broker.status(order_id) in TERMINAL]
        assert not_working == [], (
            f'reported as re-placed and not working: {not_working}; 70 shares are left with '
            f'{_exits(stack)} and the reply says: {result.error!r}')
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_replacement_of_two_exits_that_traded_and_then_ended_puts_neither_back(tmp_path):
    """The same book, and the trailing stop for 100 sells 30 and is then cancelled. An order
    that has traded is never called rejected (the owner's answer of 2026-12-15, "A fill is
    acceptance: ... nothing of it is cancelled and the replaced stop is not put back"): the
    reply is a failure that says the order is not working and names BOTH exits it had
    displaced, and neither is put back - they were sized for the position before the trailing
    stop traded. Nothing is sent after the trailing stop and nothing more is cancelled. (It
    read as a rejection: the stop went back for 60 and the take-profit's re-placement then
    cancelled it.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        placed = await _place_book(stack, 'two-exits')
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.part_fill_then_cancel(30))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and broker.held(audit()) == 70
        assert 'is NOT working: 30 of it traded and it then ended (Cancelled' in result.error
        assert 'REJECTED' not in result.error and 're-placed as' not in result.error
        assert f'Working exit order(s) {sorted(placed)} were CANCELLED to make room for this placement and ' \
               'were NOT re-placed' in result.error
        assert broker.cancels == sorted(placed)                    # the two it displaced, and no other
        assert [sent.order_type for sent in broker.sent] == ['STP', 'LMT', 'TRAIL']   # nothing follows it
        assert _exits(stack) == []                                 # nothing was put back
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side', list(_BRACKETS))
async def test_the_legs_of_a_filled_bracket_reported_as_put_back_are_working(tmp_path, side):
    """The everyday shape, and no partial fill is needed for it: a bracket for 100 on a flat
    instrument has filled, and its take-profit and stop are the whole protection of the 100
    shares. Coordination adds the two up - 200 shares of exits on 100 held - so the legs do
    not "fit" beside each other by its own arithmetic. A trailing stop replaces them and the
    broker rejects it.

    The take-profit is put back, then the stop's re-placement cancels it to make room for
    itself. Until BUG-05 was repaired the reply said 're-placed as [5, 6]' with order 5
    Cancelled, and the cancelled take-profit sat on the record for a later request to find.
    Found 2026-12-10 while pinning what a restored take-profit is sent as:
    test_both_legs_of_a_filled_bracket_are_put_back_at_the_exchange needs a second lot of
    100 shares in the position for the two legs to fit. The restore now reads what it
    cancelled itself and reports the take-profit as not restored. (The position still has
    its stop and no take-profit: counting the two legs as alternatives is decision N1.)

    Stated so that it holds however this is fixed - the two legs of one bracket counted as
    alternatives, or the loss reported: nothing is left held at the gateway, and the reply
    does not call an order re-placed that is not working."""
    entry_side, _spec, _target, _stop = _BRACKETS[side]
    closing = 'SELL' if entry_side == 'BUY' else 'BUY'
    stack = staged_stack(tmp_path, held=0, other_held=_ELSEWHERE[side], gate=True)
    broker = stack.broker
    try:
        await _a_filled_bracket(stack, side)
        broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', broker.reject())

        result = await stack.api.place_standalone_order(audit(), closing, 100, 'TRAIL', trailing_percent=5.5)

        assert not result.is_success() and broker.staged() == []
        said = re.search(r're-placed as \[([\d, ]+)\]', result.error)
        re_placed = [int(order_id) for order_id in said.group(1).split(', ')] if said else []
        not_working = [(broker.record(order_id).order_type, order_id) for order_id in re_placed
                       if broker.status(order_id) in TERMINAL]
        assert not_working == [], (
            f'reported as re-placed and not working: {not_working}; the 100 shares are left with '
            f'{_exits(stack)} and the reply says: {result.error!r}')
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# BUG-05 / BUG-55, as the behaviour they should be
# ---------------------------------------------------------------------------
#
# The BUG-05 tests of this section were strict xfails until the repair: each of them
# failed on the tree before it, for the reason its docstring gives.

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('entry', ['approve', 'emergency'])
async def test_an_approve_style_close_names_every_exit_it_replaced(tmp_path, entry, book):
    """The close goes out and the caller's exits are cancelled to make room, as on the other
    two paths. Before the repair the reply's warnings were empty: the stop (and the
    take-profit) were gone and nobody was told."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, owner='proposal')
        result = await _replace(stack, entry)
        assert result.is_success(), result.error
        assert broker.working_reduction(audit()) <= broker.held(audit())
        unnamed = [terms for order_id, terms in before.items()
                   if broker.status(order_id) in TERMINAL and not names_order(result, order_id)]
        assert unnamed == [], f'cancelled to make room and not named in the reply: {unnamed}'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_refused_request_for_another_instrument_sends_nothing_for_a_flat_one(tmp_path):
    """`mmr protect OTHER --stop 0 --force` after an approved close of AUDIT has filled.
    Before the repair the refusal answered 'Previous protective order(s) re-placed' and a
    GTC SELL STP 100 AUDIT was working against a position of zero: it opens a short when it
    triggers."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _an_expressive_close_displaces_the_stop_and_fills(stack)

        refused = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')      # no stop price

        assert not refused.is_success()
        assert broker.sent[before:] == [], (
            f'a refused request for OTHER sent {[(s.symbol, s.order_type, s.action, s.quantity) for s in broker.sent[before:]]}')
        assert broker.working(audit()) == []
        # nothing was cancelled, sent or put back for this request: its reply names no order
        assert not any(names_order(refused, s.order_id) for s in broker.sent), refused.error
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_refused_request_never_resends_an_old_market_close(tmp_path):
    """The record holds whatever was cancelled, and that need not be a stop. An approved
    close of 25 is still working when an approved close of all 100 replaces it; the 100
    fill. The cancelled order was a MARKET SELL 25 - and before the repair a refused
    `protect` of another instrument "restored" it: a market order, at once, on a position
    of zero. (Found by the state machine in test_displaced_state_machine.py, 2026-12-10;
    the register describes only the re-placed stop.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        first = await stack.api.place_expressive_order(
            audit(), 'SELL', 25, {'order_type': 'MARKET'}, algo_name='proposal')
        second = await stack.api.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal')
        assert first.is_success() and second.is_success()
        assert broker.status(first.obj[0].order.orderId) == 'Cancelled'
        broker.fill(second.obj[0].order.orderId)
        assert broker.held(audit()) == 0
        before = len(broker.sent)

        refused = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')      # no stop price

        assert not refused.is_success()
        assert broker.sent[before:] == [], (
            f'a refused request for OTHER sent {[(s.symbol, s.order_type, s.action, s.quantity) for s in broker.sent[before:]]}')
        assert not any(names_order(refused, s.order_id) for s in broker.sent), refused.error
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_refused_order_for_another_instrument_claims_no_cancelled_exits(tmp_path):
    """The direct path read the same stale record: before the repair a refused BUY of OTHER
    was told that a working exit 'was CANCELLED to make room for this placement' - it had
    cancelled nothing. (Were that path to put back what it believed it cancelled, the same
    record would have re-placed the old stop on the flat AUDIT.)"""
    stack = staged_stack(tmp_path, held=100, other_held=0)        # no risk gate: an open is refused
    broker = stack.broker
    try:
        before = await _an_expressive_close_displaces_the_stop_and_fills(stack)
        refused = await stack.api.place_order_simple(
            other(), 'BUY', equity_amount=None, quantity=5, limit_price=None, market_order=True)
        assert not refused.is_success() and 'risk gate unavailable' in str(refused.error)
        assert broker.sent[before:] == []
        assert not any(names_order(refused, s.order_id) for s in broker.sent), refused.error
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_plain_close_names_the_stop_it_replaced(tmp_path):
    """The control for the flip below: same book, same stop, an order that does not cross."""
    stack = staged_stack(tmp_path, held=3, other_held=50, gate=True)
    try:
        stop_id = await _protect(stack, quantity=3)
        result = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=3, limit_price=None, market_order=True)
        assert result.is_success(), result.error
        assert result.warnings and f'(order {stop_id})' in result.warnings[0]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_fully_submitted_flip_names_the_stop_its_reduction_replaced(tmp_path):
    """`sell 5` against 3 held with the operator's stop working: both halves are placed and
    the stop is cancelled. Until BUG-55 was repaired the reply's `replaced` was empty: the
    record was reset on every pass through the chokepoint, and the opening half is a second
    pass. (A strict xfail until then.)"""
    stack = staged_stack(tmp_path, held=3, other_held=50, gate=True)
    try:
        stop_id = await _protect(stack, quantity=3)
        result = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=5, limit_price=None, market_order=True)
        assert result.is_success(), result.error
        assert result.execution_outcome['reduction']['status'] == 'SUBMITTED'
        assert result.execution_outcome['opening']['status'] == 'SUBMITTED'
        assert stack.broker.status(stop_id) not in TERMINAL or names_order(result, stop_id), (
            f'the stop is {stack.broker.status(stop_id)} and the reply does not name it: {result.warnings!r}')
    finally:
        stack.close()
