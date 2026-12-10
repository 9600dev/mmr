"""The executor and a protective stop the broker no longer has.

BUG-62, the executor's half (gap G92, X06-D46 / D47, the reader's exp2 and the
skeptic's flat variant). A strategy holding's GTC disaster stop ends while the
services are down - cancelled at the broker, dropped by a gateway restart,
filled overnight - and both services restart on their journals. The trader's
lifecycle tracker hydrates the stop's row as ``Submitted`` and nothing ever
downgrades it, so:

* the executor counts the row as the holding's working stop: the holding is
  reported protected and no stop is placed, while the broker has none;
* every close first cancels "its" stop, the cancel of an order id this
  session's book never saw is refused, and the close waits for ever
  (``protective cancellation remains pending``);
* a holding the broker no longer has at all is never retired, for the same
  reason.

X06 property 4: a holding is reported protected, and a close is held behind a
stop, only when that stop was observed in the broker's working set in the
current session. The strict xfails below state it; the control is the same
restart with the stop still working, where everything the xfails ask for
already happens.

Both services are real and share one trading database
(``stale_state_support.native_stack``): the real SDK, proposal store, trader
coordinator, journals, tracker, order book and executor. Only the IB transport
is the review fake; "the broker" is its inventory and its working orders.
"""
from __future__ import annotations

import pytest

from stale_state_support import Clock, WORKING, executor_environment, native_stack
from test_intent_support import age_opening_fills
from trader.objects import Action

QUANTITY = 40
MANUAL = 100          # shares of the same instrument the operator holds beside the strategy's


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='8')
    return clock


def _orders(ctx):
    return [(trade.order.orderType, trade.order.action, float(trade.order.totalQuantity),
             trade.orderStatus.status) for trade in ctx.server.placed]


def _open_with_stop(tmp_path, monkeypatch, manual, journaled_status='Submitted'):
    """Session one: the strategy buys 40 beside ``manual`` held shares, the
    fill is applied, and its disaster stop is working at the broker - last
    reported by it, and journaled by the trader, as ``journaled_status``."""
    first = native_stack(tmp_path, monkeypatch, held=manual)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor.manage_positions()
    opening, stop = first.server.placed
    assert (stop.order.orderType, stop.order.action, float(stop.order.totalQuantity)) == (
        'STP', 'SELL', float(QUANTITY))
    position = first.executor.state.open_position(first.owner, first.contract.conId)
    assert position['quantity'] == QUANTITY and position['protective_order_id'] == stop.order.orderId
    if journaled_status != 'Submitted':
        stop.orderStatus.status = journaled_status
        first.server.order_tracker.on_trade(stop)
    first.stop()
    return stop


def _restart(tmp_path, monkeypatch, *, broker_holds, stop=None):
    """Session two on the same files. ``stop`` is passed when the broker still
    has it; otherwise it ended while the services were down and the broker's
    open-order answer is empty."""
    second = native_stack(tmp_path, monkeypatch, held=broker_holds, first_order_id=101)
    if stop is not None:
        second.still_working(stop)
    age_opening_fills(second.executor)      # the services were down for a while
    return second


def test_control_a_stop_still_working_after_the_restart_protects_and_yields_to_the_close(
        tmp_path, monkeypatch, clock):
    """The restart itself is harmless when the broker still has the stop: the
    holding is protected by it, nothing is placed twice, and the strategy's
    SELL cancels it and sells exactly the strategy's 40 - not the operator's."""
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY, stop=stop)
    try:
        executor = second.executor
        executor.manage_positions()
        assert executor._own_live_protectives(second.sdk, second.owner, second.contract.conId) == [
            stop.order.orderId]
        assert executor.status_metrics()['unprotected_positions'] == 0
        assert _orders(second) == [('STP', 'SELL', 40.0, 'Submitted')], 'no second stop'

        executor._process_signal(second.work(action=Action.SELL, bar_ts=clock.next_bar()))
        executor.manage_positions()
        assert second.cancel_calls == [stop.order.orderId]
        assert _orders(second) == [('STP', 'SELL', 40.0, 'Cancelled'), ('MKT', 'SELL', 40.0, 'Submitted')]
    finally:
        second.stop()


@pytest.mark.xfail(strict=True, reason=(
    "BUG-62: the executor counts a hydrated journal row as the holding's working stop although "
    'the broker of this session has no such order'))
@pytest.mark.parametrize('journaled_status', ['PreSubmitted', 'Submitted', 'PendingCancel'])
def test_the_executor_counts_as_its_working_stops_only_orders_the_broker_has(
        tmp_path, monkeypatch, clock, journaled_status):
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL, journaled_status)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
        at_broker = [trade.order.orderId for trade in second.server.client.ib.openTrades()]
    finally:
        second.stop()
    assert stop.order.orderId not in at_broker
    assert set(believed) <= set(at_broker), f'believed working: {believed}; at the broker: {at_broker}'


@pytest.mark.xfail(strict=True, reason=(
    'BUG-62: a holding whose disaster stop ended while the services were down is reported '
    'protected after the restart and no stop is placed'))
def test_a_holding_is_not_left_reported_protected_by_a_stop_the_broker_no_longer_has(
        tmp_path, monkeypatch, clock):
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        for _ in range(3):
            second.executor.manage_positions()
        working_stops = [order for order in _orders(second)
                         if order[:3] == ('STP', 'SELL', 40.0) and order[3] in WORKING]
        metrics = second.executor.status_metrics()
    finally:
        second.stop()
    assert metrics['managed_positions'] == 1
    assert working_stops or metrics['unprotected_positions'] == 1, (
        'the broker has no stop for the holding, none was placed, and the metric says protected')


@pytest.mark.xfail(strict=True, reason=(
    'BUG-62: every close first cancels the recorded stop; the cancel of an order the broker no '
    'longer has is never confirmed, so the close waits for ever'))
def test_a_close_is_not_held_behind_a_stop_the_broker_no_longer_has(tmp_path, monkeypatch, clock):
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        executor = second.executor
        executor.manage_positions()
        executor._process_signal(second.work(action=Action.SELL, bar_ts=clock.next_bar()))
        for _ in range(3):
            executor.manage_positions()
        exits = [order for order in _orders(second) if order[:2] == ('MKT', 'SELL')]
        closes = [(intent['status'], intent['payload'].get('order_ids'))
                  for intent in executor.intents.all(kind='CLOSE')]
    finally:
        second.stop()
    assert [order[2] for order in exits] == [40.0], f'no exit reached the broker; close intents: {closes}'


@pytest.mark.xfail(strict=True, reason=(
    'BUG-62: a holding the broker no longer has is never retired while its recorded stop cannot '
    'be confirmed cancelled, and that stop no longer exists'))
def test_a_holding_the_broker_no_longer_has_is_retired_although_its_stop_is_gone_too(
        tmp_path, monkeypatch, clock):
    """The flat variant: the stop FILLED while the services were down and the
    broker's history no longer reports it. The account is flat in the
    instrument; the executor must stop attributing 40 shares to the strategy
    (a stale attribution blocks its next open and reads as exposure)."""
    _open_with_stop(tmp_path, monkeypatch, 0)
    second = _restart(tmp_path, monkeypatch, broker_holds=0)
    try:
        for _ in range(3):
            second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [], 'nothing may be sold: the account is flat'
    assert holding is None, f'still attributed: {holding and holding["quantity"]}'


def test_control_a_flat_holding_whose_stop_was_seen_cancelled_before_the_stop_is_retired(
        tmp_path, monkeypatch, clock):
    """Control for the flat variant: when the trader DID journal the stop's end
    before it stopped (an external close with the stop cancelled, observed),
    the restart retires the holding. Only the unobserved end strands it."""
    first = native_stack(tmp_path, monkeypatch, held=0)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor.manage_positions()
    _opening, stop = first.server.placed
    first.server.client.ib.cancelOrder(stop.order)      # broker confirms; the tracker journals it
    first.server.inventory = 0                          # ... and the shares were sold elsewhere
    first.stop()

    second = _restart(tmp_path, monkeypatch, broker_holds=0)
    try:
        second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [] and holding is None
