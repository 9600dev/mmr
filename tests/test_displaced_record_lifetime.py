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
caller remembers to read it. What that shape got wrong is section 3 of the
register (BUG-05, BUG-30, BUG-55) and is stated here as strict xfails. What it
gets right was pinned for one path and one shape; the rest - the remaining
quantity of a part-filled stop, the warnings of a successful `protect`, the
reset of the record, the exit claim under which a stop is restored - could be
changed with the suite green (register gap G08; S01 mutants M10, M10b, M55,
M19, M20, S05 M18 / M40, S06 D75 / D76).

Real stack throughout (tests/staged_broker.py): RPC entry, Trader, chokepoint,
reduction coordination, intent journal; a second instrument is always held, a
second account always has positions that must not count.
"""
import pytest

from staged_broker import audit, other, staged_stack

OPERATOR = ''                 # `mmr protect` sends no owner name: the operator class
STRATEGY = 'orb_audit'        # a strategy is its own owner class

BUG_05 = ('BUG-05: the displaced-order record outlives the placement that set it and the expressive '
          'path (approve, emergency close) never reads it: exits cancelled to make room are neither '
          'reported nor restored there, and a later refused request re-places or claims them')
BUG_30 = ('BUG-30: a failed close never restores the working exits it cancelled, because the '
          'not_submitted flag the restore keys on is lost before the RPC layer reads it')
BUG_55 = ('BUG-55: the displaced record is reset on every pass through the chokepoint, so the opening '
          'half of a fully submitted flip erases what its reduction cancelled')


def _reducing(stack, contract=None):
    """(type, side, quantity, stop price) of every order at the exchange for the instrument."""
    return [(s.order_type, s.action, s.quantity, s.aux_price) for s in stack.broker.working(contract or audit())]


async def _protect(stack, quantity=100, stop=8.25, owner=OPERATOR, contract=None):
    result = await stack.api.place_standalone_order(
        contract or audit(), 'SELL', quantity, 'STP', aux_price=stop, order_ref=owner)
    assert result.is_success(), result.error
    return result.obj.order.orderId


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
    operator replaces theirs with a take-profit for 60, which fills 30 and is then cancelled
    - the broker's answer reads as a rejection, so the stop is put back. 70 shares are left
    and 40 of them are spoken for: the stop goes back for 30, not for the 60 it had."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, quantity=40, stop=7.5, owner=STRATEGY)
        mine = await _protect(stack, quantity=60, stop=8.25)
        broker.on_exchange(lambda sent: sent.order_type == 'LMT', broker.part_fill_then_cancel(30))

        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'LMT', limit_price=12.5)

        assert not result.is_success() and 're-placed' in result.error
        assert broker.held(audit()) == 70
        assert broker.status(theirs) == 'Submitted' and broker.status(mine) == 'Cancelled'
        assert _reducing(stack) == [('STP', 'SELL', 40.0, 7.5), ('STP', 'SELL', 30.0, 8.25)]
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
        assert broker.sent == [] and broker.cancels == []
        assert stack.journal('trim')['orders'] == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 1. What the reply says
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['protect', 'close'])
async def test_a_successful_placement_names_the_exit_it_replaced(tmp_path, path):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _protect(stack)
        if path == 'protect':
            result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
        else:
            result = await stack.api.place_order_simple(
                audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)
        assert result.is_success(), result.error
        (line,) = result.warnings
        assert 'cancelled working STP SELL 100 AUDIT stop 8.25' in line and f'(order {stop_id})' in line
        assert stack.broker.status(stop_id) == 'Cancelled'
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
    flat and - today (BUG-05) - the record of the cancelled stop is still on the executioner."""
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


def _lost_silently_cells():
    for path in _PATHS:
        for failure in _FAILURES:
            if path == 'close' and failure == 'rejected':
                continue        # the direct path returns the receipt; it does not wait for a verdict
            marks = ()
            if path in ('approve', 'emergency'):
                marks = (pytest.mark.xfail(strict=True, reason=BUG_05),)
            elif path == 'close' and failure == 'refused':
                marks = (pytest.mark.xfail(strict=True, reason=BUG_30),)
            yield pytest.param(path, failure, marks=marks, id=f'{path}-{failure}')


async def _replace(stack, path):
    if path == 'protect':
        return await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
    if path == 'close':
        return await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True)
    if path == 'approve':
        return await stack.api.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='approve')
    return await stack.api.emergency_close_position(audit().conId, 100.0, 'proposal', 'emergency')


@pytest.mark.asyncio
@pytest.mark.parametrize('path, failure', list(_lost_silently_cells()))
async def test_a_failed_replacement_never_loses_protection_silently(tmp_path, path, failure):
    """Operator's stop working on 100 shares; a new exit cancels it and then fails.

      refused   nothing can have been sent  -> the stop is working again
      rejected  the broker refused it       -> the stop is working again
      lost      no receipt: outcome unknown -> nothing is re-placed (it would cancel a
                                               replacement that IS working) and the reply
                                               names the order that was cancelled
    """
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack, owner='proposal')
        replacement = (lambda sent: sent.order_type in ('TRAIL', 'MKT'))
        if failure == 'refused':
            broker.no_order_id()
        elif failure == 'lost':
            broker.lose_receipt(replacement)
        else:
            broker.on_exchange(replacement, broker.reject())

        result = await _replace(stack, path)

        assert not result.is_success()
        assert broker.status(stop_id) == 'Cancelled'
        if failure == 'lost':
            assert broker.working(audit()) == []
            assert f'[{stop_id}] were CANCELLED' in str(result.error) and 'NOT re-placed' in str(result.error)
        else:
            assert _reducing(stack) == [('STP', 'SELL', 100.0, 8.25)], (
                f'{path}: the stop was cancelled, the replacement was not sent or was refused, '
                f'and nothing protects the 100 shares; the reply says: {result.error!r}')
            assert 're-placed' in str(result.error)
        assert broker.working(other()) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# BUG-05 / BUG-55, as the behaviour they should be
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=BUG_05)
@pytest.mark.asyncio
@pytest.mark.parametrize('entry', ['approve', 'emergency'])
async def test_an_approve_style_close_names_the_stop_it_replaced(tmp_path, entry):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _protect(stack, owner='proposal')
        result = await _replace(stack, entry)
        assert result.is_success(), result.error
        assert stack.broker.status(stop_id) == 'Cancelled'
        assert result.warnings and f'(order {stop_id})' in result.warnings[0]
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=BUG_05)
@pytest.mark.asyncio
async def test_a_refused_request_for_another_instrument_sends_nothing_for_a_flat_one(tmp_path):
    """`mmr protect OTHER --stop 0 --force` after an approved close of AUDIT has filled.
    Today the refusal answers 'Previous protective order(s) re-placed' and a GTC SELL STP
    100 AUDIT is working against a position of zero: it opens a short when it triggers."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _an_expressive_close_displaces_the_stop_and_fills(stack)

        refused = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP')      # no stop price

        assert not refused.is_success()
        assert broker.sent[before:] == [], (
            f'a refused request for OTHER sent {[(s.symbol, s.order_type, s.action, s.quantity) for s in broker.sent[before:]]}')
        assert broker.working(audit()) == [] and 're-placed' not in refused.error
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=BUG_05)
@pytest.mark.asyncio
async def test_a_refused_request_never_resends_an_old_market_close(tmp_path):
    """The record holds whatever was cancelled, and that need not be a stop. An approved
    close of 25 is still working when an approved close of all 100 replaces it; the 100
    fill. The cancelled order on record is a MARKET SELL 25 - and a refused `protect` of
    another instrument "restores" it: a market order, at once, on a position of zero.
    (Found by the state machine in test_displaced_state_machine.py, 2026-12-10; the register
    describes only the re-placed stop.)"""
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
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=BUG_05)
@pytest.mark.asyncio
async def test_a_refused_order_for_another_instrument_claims_no_cancelled_exits(tmp_path):
    """The direct path reads the same stale record: a refused BUY of OTHER is told that
    working exits 'were CANCELLED to make room for this placement' - it cancelled nothing."""
    stack = staged_stack(tmp_path, held=100, other_held=0)        # no risk gate: an open is refused
    try:
        await _an_expressive_close_displaces_the_stop_and_fills(stack)
        refused = await stack.api.place_order_simple(
            other(), 'BUY', equity_amount=None, quantity=5, limit_price=None, market_order=True)
        assert not refused.is_success() and 'risk gate unavailable' in str(refused.error)
        assert 'CANCELLED' not in str(refused.error)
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


@pytest.mark.xfail(strict=True, reason=BUG_55)
@pytest.mark.asyncio
async def test_a_fully_submitted_flip_names_the_stop_its_reduction_replaced(tmp_path):
    """`sell 5` against 3 held with the operator's stop working: both halves are placed, the
    stop is cancelled, and today the reply's `replaced` is empty."""
    stack = staged_stack(tmp_path, held=3, other_held=50, gate=True)
    try:
        stop_id = await _protect(stack, quantity=3)
        result = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=5, limit_price=None, market_order=True)
        assert result.is_success(), result.error
        assert result.execution_outcome['reduction']['status'] == 'SUBMITTED'
        assert result.execution_outcome['opening']['status'] == 'SUBMITTED'
        assert stack.broker.status(stop_id) == 'Cancelled'
        assert result.warnings and f'(order {stop_id})' in result.warnings[0]
    finally:
        stack.close()
