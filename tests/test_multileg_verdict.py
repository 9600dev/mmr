"""What the broker says about a just-placed group, and what MMR does with it.

A placement receipt is not acceptance: IB validates asynchronously. After the
last order of a group is sent, ``place_expressive_order`` waits (8 s) for the
ENTRY's first decisive status and acts on it:

  rejected  (Cancelled / ApiCancelled / Inactive)  -> cancel every order of the
            group and fail the placement;
  accepted  (PreSubmitted / Submitted), filled     -> success;
  nothing decisive in time                         -> success, by design: the
            order is placed and may be working, and reporting a failure there
            would be the more dangerous lie.

Until 2026-12-10 the suite produced the verdict 'rejected' for single-order
placements only and never produced 'timeout' or 'filled' at all, so: a rejected
entry could cancel only itself and leave its legs working; a timeout could be
handled like a rejection, or fail without cancelling anything; the wait could
be removed; and PendingCancel could be read as a rejection - each with the
suite green (register gap G44; S04 'reject_cancel_entry_only', S07 d60_* and
d01_pendingcancel_is_rejected).

Two things MMR does today are wrong and are stated here as strict xfails
naming BUG-31: only the entry is judged (a rejected protective leg reads as
success), and "rejected" is decided from the status alone, so an entry that
part-filled before its remainder was cancelled has its stop cancelled.
"""
import asyncio

import pytest
from ib_async import OrderStatus

from staged_broker import audit, other, staged_stack

OWNER = 'orb_audit'
BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
           'take_profit_price': 12.5, 'stop_loss_price': 8.25}
STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
IOC_STOP = {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'IOC',
            'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
TRAIL = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}
PLAIN = {'order_type': 'LIMIT', 'limit_price': 10.0}

BUG_31 = ('BUG-31: multi-leg placement judges the entry alone and decides "rejected" from the status '
          'alone: a rejected protective leg is reported as success, and a part-filled-then-cancelled '
          'entry is handled as rejected and its stop cancelled')


def _entry(sent):
    return sent.parent_id == 0


def _leg(sent):
    return sent.parent_id != 0


# ---------------------------------------------------------------------------
# rejected: the whole group goes, not just the entry
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [BRACKET, STOP, TRAIL], ids=['bracket', 'stop-loss', 'trailing'])
@pytest.mark.parametrize('status', ['Inactive', 'Cancelled', 'ApiCancelled'])
async def test_a_rejected_entry_leaves_none_of_its_legs_working(tmp_path, spec, status):
    """The broker here does NOT end the children of the dead entry (the instant before IB
    does, or a venue that leaves them): what is left working is exactly what MMR failed to
    cancel. A leg left behind is an order on the closing side of a position that does not
    exist - for a BUY entry, a resting SELL."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.reject(status=status, end_children=False))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(spec), algo_name=OWNER, client_intent_id='rejected')
        assert not result.is_success()
        assert 'rejected by IB' in str(result.error) and status in str(result.error)
        assert broker.working() == [] and broker.staged() == []
        assert [broker.status(s.order_id) for s in broker.sent] == [status] + ['Cancelled'] * (len(broker.sent) - 1)
        assert stack.journal('rejected')['status'] == 'UNKNOWN'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [BRACKET, STOP, TRAIL], ids=['bracket', 'stop-loss', 'trailing'])
async def test_a_rejected_entry_takes_down_its_own_group_and_no_other_order(tmp_path, spec):
    """100 shares are already held under a stop, and another instrument has a working stop
    of its own. An add to the position - a new protected entry - is rejected by the broker.
    What MMR cancels is the group of THAT placement: the stop that protects the shares
    already held, and the other instrument's order, are not its to touch."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        held_stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25, order_ref=OWNER)
        elsewhere = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5, order_ref=OWNER)
        assert held_stop.is_success() and elsewhere.is_success()
        standing = [held_stop.obj.order.orderId, elsewhere.obj.order.orderId]
        broker.on_exchange(_entry, broker.reject(end_children=False))

        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(spec), algo_name=OWNER, client_intent_id='add')

        assert not result.is_success() and 'rejected by IB' in str(result.error)
        group = [s.order_id for s in broker.sent[2:]]
        assert len(group) >= 2 and sorted(broker.cancels) == sorted(group)
        assert [s.order_id for s in broker.working()] == standing and broker.staged() == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# no verdict in time: success, nothing touched
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [BRACKET, STOP, PLAIN], ids=['bracket', 'stop-loss', 'plain'])
async def test_no_verdict_in_time_is_a_success_and_nothing_is_cancelled(tmp_path, spec):
    """The documented timeout outcome. The entry is at the exchange (its group transmitted)
    and the broker simply has not answered yet."""
    stack = staged_stack(tmp_path, gate=True, verdict_wait=0.05)
    broker = stack.broker
    broker.on_exchange(_entry, broker.silent)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(spec), algo_name=OWNER, client_intent_id='silent')
        assert result.is_success(), result.error
        assert broker.cancels == []
        assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent]
        assert broker.status(broker.sent[0].order_id) == 'PendingSubmit'
        assert [t.order.orderId for t in result.obj] == [s.order_id for s in broker.sent]
        assert stack.journal('silent')['status'] == 'SUBMITTED'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# the wait is a wait
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [BRACKET, PLAIN], ids=['bracket', 'plain'])
async def test_a_rejection_that_arrives_after_the_receipt_is_still_acted_on(tmp_path, spec):
    """IB's rejection (321, 201, margin) arrives tens of milliseconds AFTER placeOrder
    returned. The placement has to still be listening."""
    stack = staged_stack(tmp_path, gate=True, verdict_wait=5.0)
    broker = stack.broker

    def reject_a_little_later(trade):
        asyncio.get_running_loop().call_later(0.02, lambda: broker.reject(end_children=False)(trade))

    broker.on_exchange(_entry, reject_a_little_later)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(spec), algo_name=OWNER, client_intent_id='late')
        assert not result.is_success() and 'rejected by IB' in str(result.error)
        assert broker.working() == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# the whole status vocabulary, at the placement
# ---------------------------------------------------------------------------

# What the entry shows when the verdict is read -> does the placement fail (and cancel)?
# Every status word ib_async knows is listed; a new one fails the completeness test below.
ENDS_THE_PLACEMENT = {
    'PendingSubmit': False,      # nothing from the broker yet
    'ApiPending': False,
    'PreSubmitted': False,       # accepted, held (a stop, an order outside the session)
    'Submitted': False,          # accepted, working
    'ApiUpdate': False,
    'PendingCancel': False,      # a cancel was REQUESTED; the order can still fill
    'ValidationError': False,    # ib_async's marker for warnings too (2109 on every MKT / STP)
    'Filled': False,
    'Cancelled': True,
    'ApiCancelled': True,
    'Inactive': True,
}


def test_the_table_covers_every_status_ib_async_defines():
    library = set(OrderStatus.ActiveStates) | set(OrderStatus.DoneStates)
    assert library == set(ENDS_THE_PLACEMENT), (
        f'ib_async status words changed: new {sorted(library - set(ENDS_THE_PLACEMENT))}, '
        f'gone {sorted(set(ENDS_THE_PLACEMENT) - library)} - decide what each means at the placement')


@pytest.mark.asyncio
@pytest.mark.parametrize('status, ends', sorted(ENDS_THE_PLACEMENT.items()))
async def test_only_a_dead_entry_fails_the_placement(tmp_path, status, ends):
    stack = staged_stack(tmp_path, gate=True, verdict_wait=0.05)
    broker = stack.broker
    broker.on_exchange(_entry, broker.filled if status == 'Filled' else
                       broker.reject(status=status, end_children=False) if ends else broker.report(status))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='vocabulary')
        entry, stop = broker.sent
        assert broker.status(entry.order_id) == status
        if ends:
            assert not result.is_success()
            assert broker.working() == []
        else:
            assert result.is_success(), result.error
            assert broker.cancels == []
            # the stop is at the exchange whatever the entry's status word is
            assert stop in broker.working()
            assert stack.journal('vocabulary')['status'] == 'SUBMITTED'
        if status == 'Filled':
            assert broker.held(audit()) == 23 and broker.working() == [stop]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_entry_without_legs_that_part_fills_and_is_cancelled_reads_as_rejected(tmp_path):
    """Deliberate, and pinned from the executor's side by three tests: with no legs there is
    nothing to cancel wrongly, and the caller reconciles the fill from the journal. Kept here
    beside the multi-leg case (BUG-31 below), where the same verdict cancels protection."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.part_fill_then_cancel(9))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'IOC'},
            algo_name=OWNER, client_intent_id='plain-part-fill')
        assert not result.is_success() and 'entry status=Cancelled' in str(result.error)
        assert broker.held(audit()) == 9 and broker.working() == []
        assert stack.journal('plain-part-fill')['status'] == 'UNKNOWN'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# BUG-31, as the behaviour it should be
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=BUG_31)
@pytest.mark.asyncio
async def test_a_stop_the_broker_refuses_is_not_reported_as_success(tmp_path):
    """BUY 23 MARKET with a stop at 8.25 whose stop the broker refuses after the receipt
    (a price off the tick grid, IB 110). Today: success, journal SUBMITTED - sdk.approve
    marks the proposal EXECUTED - and 23 shares are being bought with no stop."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_leg, broker.reject(code=110, message='The price does not conform to the minimum '
                                                              'price variation for this contract'))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='dead-stop')
        entry, stop = broker.sent
        assert broker.status(stop.order_id) == 'Inactive'
        assert not result.is_success(), 'the entry is working and its stop is dead, and the reply says success'
        assert stack.journal('dead-stop')['status'] != 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=BUG_31)
@pytest.mark.asyncio
async def test_an_entry_that_part_filled_before_its_cancel_keeps_its_stop(tmp_path):
    """BUY 23 LIMIT IOC with a stop: 9 fill, the venue cancels the other 14. Today MMR reads
    the entry's last status (Cancelled) as "rejected", cancels the stop itself and answers
    'Order rejected by IB' - 9 shares held with nothing protecting them."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.part_fill_then_cancel(9))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(IOC_STOP), algo_name=OWNER, client_intent_id='part-fill')
        entry, stop = broker.sent
        assert broker.held(audit()) == 9
        assert stop.order_id not in broker.cancels, 'MMR cancelled the stop of a position it had just opened'
        assert stop in broker.working()
        assert 'rejected' not in str(result.error or '').lower()
        assert result.is_success() or 'fill' in str(result.error).lower()      # the 9 shares are reported
    finally:
        stack.close()
