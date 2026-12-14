"""A working order's journal row must not outlive the order as live evidence.

HARM (H2 - an exit refused, delayed or stranded). The trader journals every
broker order it observes and, at start, hydrates those rows. A row that says
"working" for an order the broker no longer has - the order was filled or
cancelled while trader_service was down, a gateway restart dropped it, or the
journal was restored from an older snapshot - is not a broker observation of
THIS session. Counted as one, it reserves the whole position: every exit of
that instrument is DEFERRED behind an order that does not exist, and the
operator release documented for exactly that symptom (`mmr reservations
settle`) refuses because "broker evidence matches this identity". The position
cannot be reduced through MMR at all.

The usual such row is every strategy holding's own GTC disaster stop.

Properties of record:

* An exit is never stranded behind an order that ended while the service was
  down: it is placed, or a documented release succeeds and then it is placed.
* A COMPLETE execution snapshot never presents as observed on this connection
  an order the broker did not report on it: every row it reports with a
  working status either is in the broker's open-order answer of this
  connection or says ``observedSinceReplay`` False, and no row that says True
  is absent from that answer. (Owner decision 1, 2026-12-13: nothing
  automatic - a row known only from the journal is reported, marked, until
  the operator releases it; the executor decides "protected" and "must cancel
  first" from these rows and the mark.)
* The same order, when it IS still working at the broker, defers a foreign
  exit behind itself only - one reservation: its journal row adds nothing to
  what the live order holds - and ends when the broker says it ended.

BUG-62 (gap G92) was pinned here as strict xfails (they fail at a46ee8a). The
owner's decision 1 (question 17i) settled what counts as an observation "in
this session": a hydrated, never re-observed row goes on reserving - nothing
is automatic - but it is marked, and the operator's settlement (`mmr
reservations settle ... --attest`) releases it once this connection has
replayed and re-read its open orders and nothing matches.

Real stack throughout: the review harness's coordinated Trader, the real
server journal, lifecycle tracker (journaled beside the database as in
production - see ``stale_state_support.durable_trader``), reduction
coordinator and reservation classifier. Only the IB transport is a fake.
"""
from __future__ import annotations

import asyncio
import copy

import pytest
from ib_async import OrderStatus, Position, Stock, Trade

from review.test_review_order_contract import _stock
from stale_state_support import WORKING, durable_trader, stop_trader

# Two instruments, two sides: a long position protected by a SELL stop and a
# short one protected by a BUY stop. Nothing here is true only for a long.
LONG = _stock()                                     # AUDIT, conId 100
SHORT = Stock('HEDGE', 'SMART', 'USD', conId=300)
BOOK = {LONG.conId: (LONG, 40, 10.0), SHORT.conId: (SHORT, -25, 7.5)}
EXIT = {LONG.conId: ('SELL', 40), SHORT.conId: ('BUY', 25)}
STOP_PRICE = {LONG.conId: 8.0, SHORT.conId: 9.0}


def _hold(server, book=None):
    book = BOOK if book is None else book
    server.get_positions = lambda: [
        Position(server.ib_account, contract, quantity, cost)
        for contract, quantity, cost in book.values() if quantity]


async def _protect(server, contract, intent_id, owner='strat'):
    """The strategy's GTC disaster stop for the whole position."""
    action, quantity = EXIT[contract.conId]
    placed = await server.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=STOP_PRICE[contract.conId],
        order_ref=owner, client_intent_id=intent_id)
    assert placed.is_success(), placed.error
    return next(trade for trade in server.placed
                if trade.contract.conId == contract.conId and trade.order.orderType == 'STP')


def _journal(server, trade, status, filled=0.0):
    """The broker reports ``status`` for the order and the tracker journals it."""
    total = float(trade.order.totalQuantity)
    trade.orderStatus.status = status
    trade.orderStatus.filled = filled
    trade.orderStatus.remaining = total - filled
    if filled:
        trade.orderStatus.avgFillPrice = STOP_PRICE[trade.contract.conId]
    server.order_tracker.on_trade(trade)


def _still_working(server, trade):
    """The broker of the NEW session still has the order: its open-order
    answer contains it, and the session's order subscription delivered it to
    the tracker (which is what a connect does)."""
    live = Trade(trade.contract, copy.copy(trade.order), OrderStatus(
        orderId=trade.order.orderId, status='Submitted', filled=0,
        remaining=trade.order.totalQuantity))
    server.placed.append(live)
    server.order_tracker.on_trade(live)
    return live


async def _exit(server, contract, intent_id):
    action, quantity = EXIT[contract.conId]
    return await server.place_expressive_order(
        contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=intent_id)


def _exits_at_broker(server, contract):
    action, _quantity = EXIT[contract.conId]
    return [(trade.order.action, float(trade.order.totalQuantity)) for trade in server.placed
            if trade.contract.conId == contract.conId and trade.order.orderType == 'MKT'
            and trade.order.action == action]


async def _release_what_does_not_exist(server, contract):
    """Every documented release for a reservation with no order behind it:
    the operator settlement (`mmr reservations settle`). Returns the refusals."""
    working = {(trade.order.clientId, trade.order.orderId) for trade in server.working_trades(contract)}
    refusals = []
    for row in await server.list_order_reservations():
        if not row['blocking'] or row['conid'] != contract.conId:
            continue
        if (row['client_id'], row['order_id']) in working:
            continue          # a live order is released by its owner, not by this act
        answer = await server.settle_order_reservation(
            row['intent_id'], row['client_id'], row['order_id'],
            'the broker no longer reports this order; verified with mmr orders / mmr trades')
        if not answer.get('settled'):
            refusals.append((row['intent_id'], row['order_id'], answer.get('error')))
    return refusals


async def _restart_after_the_order_ended(tmp_path, contract, journaled_status):
    """Service A places the stop and journals ``journaled_status``; it stops;
    the order ends at the broker unobserved; service B starts on the same
    files against a broker that has no working order."""
    first = durable_trader(tmp_path, 40)
    _hold(first)
    stop = await _protect(first, contract, 'old-stop')
    if journaled_status != 'Submitted':
        _journal(first, stop, journaled_status)
    stop_trader(first)
    second = durable_trader(tmp_path, 40, first_order_id=101)
    _hold(second)
    return second, stop


@pytest.mark.xfail(strict=True, reason=(
    'BUG-62: a journal row for a working order that ended while the service was down reserves '
    'the position after the restart, and the operator settlement refuses it as broker evidence'))
@pytest.mark.parametrize('journaled_status', WORKING)
@pytest.mark.parametrize('contract', [LONG, SHORT], ids=['long-sell-stop', 'short-buy-stop'])
def test_an_exit_is_not_stranded_behind_an_order_that_ended_while_the_service_was_down(
        tmp_path, contract, journaled_status):
    async def scenario():
        server, _stop = await _restart_after_the_order_ended(tmp_path, contract, journaled_status)
        try:
            assert server.working_trades(contract) == [], 'the broker has no working order'
            first = await _exit(server, contract, 'exit-1')
            refusals = []
            if not first.is_success():
                refusals = await _release_what_does_not_exist(server, contract)
                second = await _exit(server, contract, 'exit-2')
            return first, refusals, _exits_at_broker(server, contract), locals().get('second')
        finally:
            stop_trader(server)

    first, refusals, exits, second = asyncio.run(scenario())
    assert not refusals, f'exit deferred ({first.error}) and every release refused: {refusals}'
    assert exits == [EXIT[contract.conId]], (
        f'the exit was never placed: first={first.error!r} second={getattr(second, "error", None)!r}')


@pytest.mark.parametrize('journaled_status', WORKING)
def test_a_complete_snapshot_reports_no_working_order_the_broker_does_not_have(
        tmp_path, journaled_status):
    """As restated for decision 1: the snapshot may LIST a working-status row
    for an order the broker no longer has, provided the row says it was not
    observed on this connection. What it may never do is present such an
    order as observed."""
    async def scenario():
        server, _stop = await _restart_after_the_order_ended(tmp_path, LONG, journaled_status)
        try:
            snapshot = await server.execution_snapshot()
            at_broker = {(trade.order.clientId, trade.order.orderId)
                         for trade in server.client.ib.openTrades()}
            return snapshot, at_broker
        finally:
            stop_trader(server)

    snapshot, at_broker = asyncio.run(scenario())
    assert snapshot['complete'] and snapshot['orders_complete'] and snapshot['executions_complete']
    working = [row for row in snapshot['orders'] if row['status'] in WORKING]
    assert working, 'the scenario: the journal row is reported'
    assert all(isinstance(row.get('observedSinceReplay'), bool) for row in working), working
    observed = {(row.get('clientId', 0), row['orderId']) for row in working if row['observedSinceReplay']}
    assert observed <= at_broker, (
        f'reported as observed: {sorted(observed)}; at the broker: {sorted(at_broker)}')


async def _restart_after_an_end_with_no_fill_quantity(tmp_path):
    """Service A places the stop; the broker's completedOrder says it ended
    without supplying a fill quantity (IB can omit it); A stops; service B
    starts on the same files against a broker that no longer reports the
    order. Returns B and what A's tracker held for the order when it stopped."""
    first = durable_trader(tmp_path, 40)
    _hold(first)
    stop = await _protect(first, LONG, 'old-stop')
    stop.orderStatus.status = 'Filled'           # completedOrder: Filled, quantity not supplied
    stop.orderStatus.filled = 0
    first.order_tracker.on_trade(stop, completed=True)
    journaled = [(row['status'], row['fillQuantityKnown']) for row in first.order_tracker.snapshot()]
    stop_trader(first)
    second = durable_trader(tmp_path, 40, first_order_id=101)
    _hold(second)
    return second, journaled


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: 17 - a hydrated row whose final fill quantity is unknown, for an order the '
    'broker of this session no longer reports, reserves the position and no release applies'))
def test_an_order_with_an_unknown_final_fill_that_the_broker_no_longer_reports_has_a_release(tmp_path):
    """The sibling of BUG-62 for a row that is TERMINAL at the broker with an
    unknown fill quantity (IB's completedOrder can omit it). In one process
    the refusal is the contract and is pinned ("only exact broker
    final-quantity evidence can retire it"). After a restart on a broker that
    no longer reports the order there is no such evidence left to obtain.

    Only the harm is asserted: the exit is placed, or a documented release
    succeeds and then it is placed. How the restarted service represents the
    row is the test below, so that a fix which represents it differently
    still turns this one XPASS."""
    async def scenario():
        server, _journaled = await _restart_after_an_end_with_no_fill_quantity(tmp_path)
        try:
            first_try = await _exit(server, LONG, 'exit-1')
            refusals = [] if first_try.is_success() else await _release_what_does_not_exist(server, LONG)
            if not first_try.is_success():
                await _exit(server, LONG, 'exit-2')
            return refusals, _exits_at_broker(server, LONG)
        finally:
            stop_trader(server)

    refusals, exits = asyncio.run(scenario())
    assert not refusals and exits == [EXIT[LONG.conId]], (refusals, exits)


def test_today_an_end_with_no_fill_quantity_is_journaled_and_hydrated_as_unknown(tmp_path):
    """The scenario of the test above, stated on its own: the service that
    saw the order end journals it as ended with an unknown fill, and the
    restarted service starts with exactly that row and nothing at the broker
    behind it. (Pinned as today's representation, not as a requirement.)"""
    async def scenario():
        server, journaled = await _restart_after_an_end_with_no_fill_quantity(tmp_path)
        try:
            hydrated = [(row['status'], row['fillQuantityKnown']) for row in server.order_tracker.snapshot()]
            return journaled, hydrated, server.working_trades(LONG)
        finally:
            stop_trader(server)

    journaled, hydrated, working = asyncio.run(scenario())
    assert journaled == [('Unknown', False)], journaled
    assert hydrated == [('Unknown', False)], hydrated
    assert working == [], 'the broker of the new session has no such order'


@pytest.mark.parametrize('contract', [LONG, SHORT], ids=['long-sell-stop', 'short-buy-stop'])
def test_an_order_still_working_after_the_restart_defers_a_foreign_exit_behind_itself_only(
        tmp_path, contract):
    """The control for the regressions above: when the broker DOES still have
    the order, the journal row and the live order are one reservation (the
    row reserves nothing on top of the order it describes), the operator
    settlement is refused (the order is real), and the exit goes out in full
    as soon as the broker confirms the order ended. The other instrument is
    untouched."""
    other = SHORT if contract is LONG else LONG

    async def scenario():
        first = durable_trader(tmp_path, 40)
        _hold(first)
        stop = await _protect(first, contract, 'old-stop')
        await _protect(first, other, 'other-stop')
        stop_trader(first)
        server = durable_trader(tmp_path, 40, first_order_id=101)
        _hold(server)
        live = _still_working(server, stop)
        try:
            deferred = await _exit(server, contract, 'exit-1')
            listing = {row['intent_id']: row for row in await server.list_order_reservations()}
            settlement = await server.settle_order_reservation(
                'old-stop', 7, stop.order.orderId, 'not true: the order is working')
            # The order's owner cancels it; the broker confirms; this session observes it.
            server.client.ib.cancelOrder(live.order)
            released = await _exit(server, contract, 'exit-2')
            return deferred, listing, settlement, released, _exits_at_broker(server, contract), live
        finally:
            stop_trader(server)

    deferred, listing, settlement, released, exits, live = asyncio.run(scenario())
    assert not deferred.is_success() and deferred.error.startswith('DEFERRED:')
    row = listing['old-stop']
    assert (row['blocking'], row['reserved_quantity']) == (False, 0.0), (
        'the journal row reserves shares on top of the live order it describes: counted twice')
    assert row['observation']['status'] == 'Submitted'
    assert settlement['settled'] is False
    assert live.orderStatus.status == 'Cancelled'
    assert released.is_success(), released.error
    assert exits == [EXIT[contract.conId]]


@pytest.mark.parametrize('filled', [0.0, 15.0])
def test_an_order_that_ended_before_the_stop_with_a_known_fill_holds_nothing_after_the_restart(
        tmp_path, filled):
    """The other control: the broker's own final word, journaled before the
    service stopped, retires the reservation after the restart - for exactly
    what did not fill."""
    remaining = 40 - filled

    async def scenario():
        first = durable_trader(tmp_path, 40)
        _hold(first)
        stop = await _protect(first, LONG, 'old-stop')
        _journal(first, stop, 'Cancelled', filled=filled)
        stop_trader(first)
        server = durable_trader(tmp_path, 40, first_order_id=101)
        _hold(server, {LONG.conId: (LONG, remaining, 10.0), SHORT.conId: BOOK[SHORT.conId]})
        try:
            result = await server.place_expressive_order(
                LONG, 'SELL', remaining, {'order_type': 'MARKET'}, client_intent_id='exit-1')
            listing = await server.list_order_reservations()
            return result, listing, _exits_at_broker(server, LONG)
        finally:
            stop_trader(server)

    result, listing, exits = asyncio.run(scenario())
    assert result.is_success(), result.error
    assert exits == [('SELL', remaining)]
    assert [row['intent_id'] for row in listing if row['blocking']] == []
