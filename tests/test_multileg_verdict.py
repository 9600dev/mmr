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

BUG-31 was two things, and since 2026-12 the placement REPORTS both (the
last section of this file):

  * only the entry was judged, so a protective leg the broker had ended
    unfilled read as success. Now: when the entry's verdict is read and the
    tracker ALREADY shows a leg ended unfilled - and no leg of the group has a
    fill - the reply is 'UNKNOWN: ...' naming every order of the group with
    its status, the journal says UNKNOWN, and nothing is cancelled;
  * "rejected" is decided from the entry's last status word alone, so an
    entry that part-filled before its remainder was cancelled is answered as
    rejected and its legs are cancelled. That is still what happens; the
    failure now says how much had filled and that a cancel went to the legs.

What MMR should DO in those two states - cancel an unprotected entry, keep or
replace the legs of a part-filled one, wait for each leg's own verdict - is
the owner's decision N2 (taken 2026-12-13 as "act on survivors, after three
paper measurements"; not built here). The tests that state it stay strict
xfails, reasoned 'decision needed: N2'.
"""
import asyncio
import datetime as dt
import logging
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import CommissionReport, Execution, Fill, OrderStatus

from staged_broker import audit, names_order, other, staged_stack
from trader.common.ib_compat import UNSET_DOUBLE
from trader.trading import trading_runtime as runtime

OWNER = 'orb_audit'
BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
           'take_profit_price': 12.5, 'stop_loss_price': 8.25}
STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
IOC_STOP = {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'IOC',
            'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
TRAIL = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}
PLAIN = {'order_type': 'LIMIT', 'limit_price': 10.0}

N2 = ('decision needed: N2 (BUG-31, the part that ACTS): "rejected" is decided from the entry\'s last status '
      'word alone, so a part-filled-then-cancelled entry is handled as rejected and its stop cancelled. '
      'The reply now says so (the fill, the cancel sent to the legs); whether the legs are kept, cancelled or '
      'replaced by a stop for what filled is the owner\'s decision - after the paper measurements it asks for')
N2_20 = ('decision needed: N2 / 20 (BUG-31, the part that WAITS): the report reads what the tracker shows when the '
         'entry\'s verdict is read and waits for no leg - a leg the broker ends a moment later still answers '
         'success. Waiting for each leg\'s own verdict is time under the account order lock (decision 20)')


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

@pytest.mark.asyncio
async def test_a_stop_the_broker_refuses_is_not_reported_as_success(tmp_path):
    """BUY 23 MARKET with a stop at 8.25 whose stop the broker refuses after the receipt
    (a price off the tick grid, IB 110). Until 2026-12: success, journal SUBMITTED -
    sdk.approve marked the proposal EXECUTED - and 23 shares were being bought with no stop."""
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


@pytest.mark.xfail(strict=True, reason=N2)
@pytest.mark.asyncio
async def test_an_entry_that_part_filled_before_its_cancel_keeps_its_stop(tmp_path):
    """BUY 23 LIMIT IOC with a stop: 9 fill, the venue cancels the other 14. Today MMR reads
    the entry's last status (Cancelled) as "rejected", cancels the stop itself and answers
    'Order rejected by IB' - 9 shares held with nothing protecting them."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.part_fill_then_cancel(9))
    try:
        await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(IOC_STOP), algo_name=OWNER, client_intent_id='part-fill')
        entry, stop = broker.sent
        assert broker.held(audit()) == 9
        # The outcome, in whatever words the reply chooses: the stop of the 9 shares that were
        # bought is still at the exchange, and MMR did not cancel it.
        assert stop.order_id not in broker.cancels, 'MMR cancelled the stop of a position it had just opened'
        assert stop in broker.working()
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=N2_20)
@pytest.mark.asyncio
async def test_a_stop_the_broker_refuses_a_moment_after_the_entry_was_accepted_is_not_a_success(tmp_path):
    """The same dead stop, 20 ms later: the entry is acknowledged at once and the broker's
    refusal of the stop arrives after the placement has read the entry's verdict. The report
    is best effort - it reads what is already known - so this one still answers success."""
    stack = staged_stack(tmp_path, gate=True, verdict_wait=5.0)
    broker = stack.broker

    def refuse_a_little_later(trade):
        broker.acknowledge(trade)
        asyncio.get_running_loop().call_later(0.02, lambda: broker.reject(code=110)(trade))

    broker.on_exchange(_leg, refuse_a_little_later)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='late-dead-stop')
        entry, stop = broker.sent
        await asyncio.sleep(0.05)
        assert broker.status(stop.order_id) == 'Inactive' and broker.cancels == []
        assert not result.is_success(), 'the entry is working and its stop is dead, and the reply said success'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# the report of a dead leg (BUG-31, the half that is fixed)
# ---------------------------------------------------------------------------
#
# Read when the entry's verdict is read, from what the tracker already shows:
#   a leg is DEAD when its status is Cancelled / ApiCancelled / Inactive and nothing of it filled;
#   a dead leg and no fill on any leg of the group -> 'UNKNOWN: ...', journal UNKNOWN;
#   anything else -> the reply the entry's verdict gives, as before.
# In every cell: MMR sends no cancel.

DEAD = ('Cancelled', 'ApiCancelled', 'Inactive')
SELL_BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                'take_profit_price': 7.5, 'stop_loss_price': 11.75}
SELL_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75}
SELL_TRAIL = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.75}
# The words a caller files a reply by (the executor, MMR.approve, the flip composer).
FILING_WORDS = ('unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                'risk gate', 'margin', 'leverage')


def _take_profit(sent):
    return sent.parent_id != 0 and sent.order_type == 'LMT'


def _stop(sent):
    return sent.parent_id != 0 and sent.order_type in ('STP', 'TRAIL')


def _leg_shows(broker, status, filled):
    """What the broker reports for a leg once the group is at the exchange: ``status``, with
    ``filled`` shares of it traded first (0 = none). 'Filled' is a complete fill."""
    def verdict(trade):
        if status in DEAD and filled:
            return broker.part_fill_then_cancel(filled, status)(trade)
        if status in DEAD or (status != 'Filled' and not filled):
            return broker.report(status)(trade)
        broker.fill(trade.order.orderId, None if status == 'Filled' else filled, notify=False)
        if status != 'Filled':
            trade.orderStatus.status = status
        broker.trader.order_tracker.on_trade(trade)
    return verdict


def _entry_answers(broker, entry):
    if entry != 'accepted':
        broker.on_exchange(_entry, broker.filled if entry == 'filled' else broker.silent)


ENTRY_STATUS = {'accepted': 'Submitted', 'filled': 'Filled', 'timeout': 'PendingSubmit'}


@pytest.mark.asyncio
@pytest.mark.parametrize('leg_filled', [0, 5], ids=['leg-unfilled', 'leg-filled-5'])
@pytest.mark.parametrize('leg_status', sorted(ENDS_THE_PLACEMENT))
@pytest.mark.parametrize('entry', list(ENTRY_STATUS))
async def test_a_dead_unfilled_leg_is_reported_and_any_other_leg_state_is_not(tmp_path, entry, leg_status, leg_filled):
    """Entry verdict x every status word ib_async knows on the stop x whether the stop had
    traded. BUY 23 MARKET with a stop."""
    stack = staged_stack(tmp_path, gate=True, verdict_wait=0.05)
    broker = stack.broker
    _entry_answers(broker, entry)
    broker.on_exchange(_leg, _leg_shows(broker, leg_status, leg_filled))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='table')
        entry_order, stop = broker.sent
        assert broker.status(entry_order.order_id) == ENTRY_STATUS[entry]
        assert broker.status(stop.order_id) == leg_status
        assert broker.cancels == [], 'the report cancels nothing: not the entry, not a leg'
        row = stack.journal('table')
        assert [o['orderId'] for o in row['orders']] == [entry_order.order_id, stop.order_id]

        if leg_status in DEAD and not leg_filled:
            assert not result.is_success() and result.not_submitted is not True
            error = str(result.error)
            assert error.startswith(f'UNKNOWN: intent table: UNKNOWN: protective order(s) [{stop.order_id}] of this '
                                    'placement were ended by IB unfilled; '
                                    f'entry order {entry_order.order_id} (status {ENTRY_STATUS[entry]}) was NOT cancelled')
            assert names_order(result, entry_order.order_id) and names_order(result, stop.order_id)
            assert f'STP SELL (order {stop.order_id}) status {leg_status}, ended unfilled' in error
            assert row['status'] == 'UNKNOWN'
            # the entry is where the broker left it: MMR did not touch it
            assert (entry_order in broker.working()) == (entry != 'filled')
        else:
            assert result.is_success(), result.error
            assert [t.order.orderId for t in result.obj] == [entry_order.order_id, stop.order_id]
            assert row['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, dead, legs', [
    ('BUY', BRACKET, [_take_profit], ['LMT SELL', 'STP SELL']),
    ('BUY', BRACKET, [_stop], ['LMT SELL', 'STP SELL']),
    ('BUY', BRACKET, [_take_profit, _stop], ['LMT SELL', 'STP SELL']),
    ('BUY', TRAIL, [_stop], ['TRAIL SELL']),
    ('SELL', SELL_BRACKET, [_take_profit], ['LMT BUY', 'STP BUY']),
    ('SELL', SELL_BRACKET, [_stop], ['LMT BUY', 'STP BUY']),
    ('SELL', SELL_STOP, [_stop], ['STP BUY']),
    ('SELL', SELL_TRAIL, [_stop], ['TRAIL BUY']),
], ids=['buy-bracket-target', 'buy-bracket-stop', 'buy-bracket-both', 'buy-trail',
        'sell-bracket-target', 'sell-bracket-stop', 'sell-stop', 'sell-trail'])
async def test_the_report_names_every_order_of_the_group_with_its_status(tmp_path, side, spec, dead, legs):
    """Every exit type, both sides. The reply names the entry, each dead leg and each leg that
    is STILL WORKING - a bracket with a dead take-profit still has its stop at the exchange -
    and none of them is cancelled."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    for which in dead:
        broker.on_exchange(which, broker.reject(code=110, message='The price does not conform to the minimum '
                                                                  'price variation for this contract'))
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 23, dict(spec), algo_name=OWNER, client_intent_id='shapes')
        entry_order, *sent_legs = broker.sent
        dead_ids = [s.order_id for s in sent_legs if broker.status(s.order_id) == 'Inactive']
        live = [s for s in sent_legs if s.order_id not in dead_ids]
        assert len(dead_ids) == len(dead) and len(sent_legs) == len(legs)

        assert not result.is_success()
        error = str(result.error)
        assert error.startswith(f'UNKNOWN: intent shapes: UNKNOWN: protective order(s) {dead_ids} of this placement')
        assert f'entry {entry_order.order_type} {side} (order {entry_order.order_id}) status Submitted' in error
        for sent, label in zip(sent_legs, legs):
            tail = 'status Inactive, ended unfilled' if sent.order_id in dead_ids else 'status Submitted'
            assert f'{label} (order {sent.order_id}) {tail}' in error
        assert all(names_order(result, s.order_id) for s in broker.sent)
        assert broker.cancels == [] and broker.working() == [entry_order] + live
        assert stack.journal('shapes')['status'] == 'UNKNOWN'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec', [('BUY', BRACKET), ('SELL', SELL_BRACKET)], ids=['buy', 'sell'])
async def test_a_take_profit_that_filled_and_ended_its_sibling_is_the_bracket_working(tmp_path, side, spec):
    """The take-profit trades; the broker cancels the stop, as it does for the other leg of
    a bracket. A leg of the group has a fill: nothing is reported, the reply is a success."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.filled)
    broker.on_exchange(_take_profit, broker.filled)
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 23, dict(spec), algo_name=OWNER, client_intent_id='target-hit')
        entry_order, target, stop = broker.sent
        assert [broker.status(s.order_id) for s in broker.sent] == ['Filled', 'Filled', 'Cancelled']
        assert result.is_success(), result.error
        assert broker.cancels == [] and stack.journal('target-hit')['status'] == 'SUBMITTED'
    finally:
        stack.close()


def _an_execution_of(trade, shares):
    return Fill(trade.contract, Execution(orderId=trade.order.orderId, shares=shares), CommissionReport(),
                dt.datetime.now(dt.timezone.utc))


@pytest.mark.asyncio
async def test_a_leg_whose_fill_cannot_be_read_is_not_called_dead(tmp_path):
    """The stop is Inactive and carries an execution report whose size is not a number. That
    is not "nothing filled": doubt leaves the reply as it was."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker

    def ended_with_an_unreadable_execution(trade):
        trade.fills.append(_an_execution_of(trade, float('nan')))
        broker.reject()(trade)

    broker.on_exchange(_leg, ended_with_an_unreadable_execution)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='unreadable-leg')
        assert broker.status(broker.sent[1].order_id) == 'Inactive'
        assert result.is_success(), result.error
        assert broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_report_that_cannot_be_made_leaves_the_reply_as_it_was(tmp_path, caplog):
    """The tracker cannot be asked about the leg (here: it raises). The report is extra
    information on a reply and never replaces it: success, as before, and one ERROR line."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_leg, broker.reject())
    tracker = stack.trader.order_tracker
    latest_status = tracker.latest_status

    def raises_for_a_leg(order_id, *, trade=None):
        if trade is not None and trade.order.parentId:
            raise RuntimeError('the tracker cannot say')
        return latest_status(order_id, trade=trade)

    tracker.latest_status = raises_for_a_leg
    try:
        with caplog.at_level(logging.ERROR):
            result = await stack.api.place_expressive_order(
                audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='no-report')
        assert result.is_success(), result.error
        assert broker.cancels == [] and stack.journal('no-report')['status'] == 'SUBMITTED'
        said = [r.getMessage() for r in caplog.records if 'could not read whether the broker has ended' in r.getMessage()]
        assert len(said) == 1 and 'the tracker cannot say' in said[0]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# an entry the broker ended after a partial fill: what the failure says
# ---------------------------------------------------------------------------

PREFIX = 'UNKNOWN: intent part-fill: Order rejected by IB (entry status=Cancelled)'


@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, said', [
    ('BUY', {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'IOC'},
     ' after 9 of 23 had filled - that fill stands, only the remainder ended'),
    ('SELL', {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'IOC'},
     ' after 9 of 23 had filled - that fill stands, only the remainder ended'),
    ('BUY', IOC_STOP,
     ' after 9 of 23 had filled - that fill stands, only the remainder ended; a cancel was sent for its '
     'protective order(s) [2], so what filled may have no protective order working: see `mmr orders` and '
     '`mmr portfolio`, then protect or close it'),
    ('SELL', {**SELL_BRACKET, 'tif': 'IOC'},
     ' after 9 of 23 had filled - that fill stands, only the remainder ended; a cancel was sent for its '
     'protective order(s) [2, 3], so what filled may have no protective order working: see `mmr orders` and '
     '`mmr portfolio`, then protect or close it'),
], ids=['buy-no-legs', 'sell-no-legs', 'buy-with-a-stop', 'sell-with-a-bracket'])
async def test_the_failure_for_an_entry_that_ended_after_a_partial_fill_says_what_filled(tmp_path, side, spec, said):
    """The prefix is kept to the letter (callers read 'rejected' and 'entry status='), the
    cancels are the ones that were always sent, and what follows the prefix adds no word a
    caller files a reply by."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.part_fill_then_cancel(9))
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 23, dict(spec), algo_name=OWNER, client_intent_id='part-fill')
        assert not result.is_success()
        assert str(result.error) == PREFIX + said
        assert not [word for word in FILING_WORDS if word in said.lower()]
        assert broker.cancels == [s.order_id for s in broker.sent] and broker.working() == []
        assert broker.held(audit()) == (9 if side == 'BUY' else -9)
        assert stack.journal('part-fill')['status'] == 'UNKNOWN'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [PLAIN, STOP, BRACKET], ids=['plain', 'stop-loss', 'bracket'])
async def test_the_failure_for_an_entry_that_ended_with_nothing_filled_is_what_it_was(tmp_path, spec):
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.on_exchange(_entry, broker.reject(status='Cancelled', end_children=False))
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(spec), algo_name=OWNER, client_intent_id='part-fill')
        assert str(result.error) == PREFIX
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_fill_that_cannot_be_read_is_said_to_be_a_fill(tmp_path):
    """The ended entry carries an execution report whose size is not a number: not zero, so
    the failure does not read as a clean rejection."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker

    def ended_with_an_unreadable_execution(trade):
        trade.fills.append(_an_execution_of(trade, float('nan')))
        broker.reject(status='Cancelled', end_children=False)(trade)

    broker.on_exchange(_entry, ended_with_an_unreadable_execution)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', 23, dict(STOP), algo_name=OWNER, client_intent_id='part-fill')
        said = str(result.error)[len(PREFIX):]
        assert str(result.error).startswith(PREFIX)
        assert said.startswith(' after a fill whose size could not be read (of 23) - what filled stands, '
                               'only the remainder ended; a cancel was sent for its protective order(s) [2]')
        assert not [word for word in FILING_WORDS if word in said.lower()]
    finally:
        stack.close()


def _trade(filled=None, fills=(), total=23):
    return SimpleNamespace(order=SimpleNamespace(totalQuantity=total, orderId=1),
                           orderStatus=SimpleNamespace(filled=filled),
                           fills=[SimpleNamespace(execution=SimpleNamespace(shares=shares)) for shares in fills])


@pytest.mark.parametrize('filled, fills, evidence', [
    (None, (), 0.0),                                   # ib_async 3 before TWS reports: nothing filled
    (Decimal('0'), (), 0.0),
    (Decimal('9'), (), 9.0),
    (Decimal('4'), (4, 5), 9.0),                       # the execution reports are ahead of the status
    (Decimal('9'), (4,), 9.0),                         # ... or behind it: the larger of the two
    (None, (Decimal('2.5'),), 2.5),
    (float('nan'), (), None),
    (float('inf'), (), None),
    (UNSET_DOUBLE, (), None),                          # IBKR's unset sentinel is finite and positive
    (-1.0, (), None),
    ('nine', (), None),
    (Decimal('9'), (float('nan'),), None),
    (Decimal('0'), ('x',), None),
])
def test_fill_evidence_is_the_larger_of_the_status_and_the_executions_or_unreadable(filled, fills, evidence):
    assert runtime._reported_fill(_trade(filled, fills)) == evidence


def test_fill_evidence_reads_only_a_list_of_executions():
    """A test double answers every attribute with a Mock; that is not a list of executions."""
    trade = _trade(Decimal('0'))
    trade.fills = object()
    assert runtime._reported_fill(trade) == 0.0


def test_the_note_names_the_quantity_ordered_only_when_it_can_be_read():
    assert runtime._ended_entry_fill_note([_trade(Decimal('0'))]) == ''
    assert runtime._ended_entry_fill_note([_trade(Decimal('9'), total=None)]) == (
        ' after 9 of the quantity ordered had filled - that fill stands, only the remainder ended')


# ---------------------------------------------------------------------------
# a position-crossing order whose opening half meets either state
# ---------------------------------------------------------------------------

def _opening_entry(sent):
    """The entry of the opening half: staged (its stop transmits it). The reduction is sent whole."""
    return sent.parent_id == 0 and not sent.transmit


@pytest.mark.asyncio
async def test_a_crossing_order_whose_opening_half_has_a_dead_leg_is_unknown_and_names_its_reduction(tmp_path, caplog):
    """100 held under the owner's stop; SELL 137 with a stop for the new short. The reduction
    of 100 goes out (replacing the owner's stop), the opening 37 go out with their stop, and
    the broker ends that stop. The opening half is UNKNOWN - it is at the broker - never
    REJECTED; the whole intent is journaled UNKNOWN; the reply carries the reduction's order,
    does not say the opening half was refused, and still reports the stop the reduction
    replaced."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        standing = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.0, order_ref=OWNER)
        assert standing.is_success(), standing.error
        (owners_stop,) = broker.sent
        broker.on_exchange(_leg, broker.reject(code=110))
        with caplog.at_level(logging.WARNING):
            result = await stack.api.place_expressive_order(
                audit(), 'SELL', 137, dict(SELL_STOP), algo_name=OWNER, client_intent_id='crossing')
        _stop_order, reduction, opening, dead_stop = broker.sent
        assert not result.is_success() and result.not_submitted is not True
        error = str(result.error)
        assert error.startswith('UNKNOWN: intent crossing: PARTIAL: flip split: reduction 100 submitted, but what '
                                'became of the opening remainder of 37 is not known (an order of it may be at the '
                                f'broker): UNKNOWN: protective order(s) [{dead_stop.order_id}] of this placement')
        assert 'was refused' not in error
        assert result.obj['reduction'] == {'status': 'SUBMITTED', 'quantity': 100.0,
                                           'order_ids': [reduction.order_id]}
        assert result.obj['opening']['status'] == 'UNKNOWN' and result.obj['opening']['quantity'] == 37
        assert stack.journal('crossing')['status'] == 'UNKNOWN'
        # what the reduction displaced is still reported (the accounting of the expressive path)
        assert names_order(result.warnings, owners_stop.order_id)
        # nothing was cancelled but the owner's stop, by reduction coordination, as before
        assert broker.cancels == [owners_stop.order_id] and broker.working() == [reduction, opening]
        flip_lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith('flip split: reduction of')]
        assert len(flip_lines) == 1 and 'is NOT KNOWN' in flip_lines[0] and 'REFUSED by the gates' not in flip_lines[0]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_crossing_order_whose_opening_half_ended_part_filled_keeps_the_label_it_had(tmp_path, caplog):
    """The opening 37 fill 9 and the broker ends the rest. The failure of that half now says
    what filled - and adds no UNKNOWN, so the half is labelled as it always was (REJECTED,
    the intent PARTIAL): what such a half should be CALLED is part of decision N2, and a
    report must not decide it by the wording."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    broker.on_exchange(_opening_entry, broker.part_fill_then_cancel(9))
    try:
        with caplog.at_level(logging.WARNING):
            result = await stack.api.place_expressive_order(
                audit(), 'SELL', 137, dict(SELL_STOP), algo_name=OWNER, client_intent_id='crossing')
        reduction, opening, stop = broker.sent
        opening_error = ('Order rejected by IB (entry status=Cancelled) after 9 of 37 had filled - that fill stands, '
                         f'only the remainder ended; a cancel was sent for its protective order(s) [{stop.order_id}], '
                         'so what filled may have no protective order working: see `mmr orders` and `mmr portfolio`, '
                         'then protect or close it')
        assert str(result.error) == ('PARTIAL: flip split: reduction 100 submitted, but the opening remainder of 37 '
                                     f'was refused: {opening_error}')
        assert result.obj['opening'] == {'status': 'REJECTED', 'quantity': 37, 'error': opening_error}
        assert stack.journal('crossing')['status'] == 'PARTIAL'
        assert broker.cancels == [opening.order_id, stop.order_id] and broker.working() == [reduction]
        flip_lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith('flip split: reduction of')]
        assert len(flip_lines) == 1 and 'REFUSED by the gates' in flip_lines[0]
    finally:
        stack.close()
