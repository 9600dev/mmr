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
current session. Strict xfails stated it here until the owner decided how it
is reached (decision 1, 2026-12-13): NOTHING AUTOMATIC. Until the operator
acts the three bullets above stay as they are, and are said (one ERROR per
stop, a count in the status metrics); after his two attested acts - the
trader's `mmr reservations settle`, the executor's `mmr strategies
resolve-intent ... --stop-filled QTY` - the property holds. Each former xfail
is two tests below, "until the operator acts" and "after". The control is the
same restart with the stop still working, where nothing needs releasing and
the release is refused.

What the operator states for the executor (the owner's answer, 2026-12-15):
how many shares the stop sold while MMR was down, 0 if it was cancelled. That
fill is booked to the strategy's holding first - the stop may have FILLED, and
the account may hold other shares of the instrument (MANUAL below): released
without it, the holding would keep its old size and the executor would place
a stop over, and later sell, shares that are the operator's.

Both services are real and share one trading database
(``stale_state_support.native_stack``): the real SDK, proposal store, trader
coordinator, journals, tracker, order book and executor. Only the IB transport
is the review fake; "the broker" is its inventory and its working orders.
"""
from __future__ import annotations

import asyncio
import logging

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from test_intent_support import age_opening_fills
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutionError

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


# ---------------------------------------------------------------------------
# Owner decision 1 (2026-12-13): "Operator release: nothing automatic; ... the
# executor gets the same attested act". Each test that stated X06 property 4
# as a strict xfail is now two: what holds UNTIL the operator acts (the state
# is kept, and said), and what holds AFTER the two acts -
#   mmr reservations settle INTENT CLIENT ORDER --reason ... --attest      (the trader's)
#   mmr strategies resolve-intent INTENT --reason ... --attest --stop-filled QTY
# The owner's answer of 2026-12-15 to what the operator states for the
# executor: "the filled quantity" - how many shares the stop sold while MMR
# was down, 0 if it was cancelled; booked to the strategy's position first.
# ---------------------------------------------------------------------------

REASON = 'the broker no longer reports this stop; looked up in TWS'


def _settle(ctx):
    """The trader's act, for every blocking reservation with no working order
    behind it. Returns the answers."""
    at_broker = {(trade.order.clientId, trade.order.orderId) for trade in ctx.server.client.ib.openTrades()}
    answers = []
    for row in asyncio.run(ctx.server.list_order_reservations()):
        if row['blocking'] and (row['client_id'], row['order_id']) not in at_broker:
            answers.append(asyncio.run(ctx.server.settle_order_reservation(
                row['intent_id'], row['client_id'], row['order_id'], REASON)))
    return answers


def _stop_intent(ctx):
    intent, = ctx.executor.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='PROTECTIVE',
                                       active=True)
    return intent


def _release(ctx, stop_filled):
    """The executor's act, as its worker runs it. The act ends by queueing a
    management pass, which would start the worker thread beside this one; the
    scenarios make every pass themselves, so nothing is queued here."""
    ctx.executor.submit_management = lambda: None
    return ctx.executor._resolve_execution_intent_on_worker(_stop_intent(ctx)['intent_id'], REASON, stop_filled)


def _both_acts(ctx, stop_filled):
    settled = _settle(ctx)
    assert [answer.get('settled') for answer in settled] == [True], settled
    return _release(ctx, stop_filled)


def _errors(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and 'has NOT reported it' in record.getMessage()]


@pytest.mark.parametrize('journaled_status', ['PreSubmitted', 'Submitted', 'PendingCancel'])
def test_until_the_operator_acts_the_journal_row_counts_as_the_stop_and_that_is_said(
        tmp_path, monkeypatch, clock, caplog, journaled_status):
    """Nothing automatic. The row the broker has not reported on this
    connection still counts as the holding's stop - and one ERROR per order
    says so, with the two commands that release it."""
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL, journaled_status)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        with caplog.at_level(logging.ERROR):
            for _ in range(3):
                second.executor.manage_positions()
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
        at_broker = [trade.order.orderId for trade in second.server.client.ib.openTrades()]
        metrics = second.executor.status_metrics()
        intent_id = _stop_intent(second)['intent_id']
    finally:
        second.stop()
    assert at_broker == [] and believed == [stop.order.orderId]
    assert metrics['stops_not_reported_by_broker'] == 1 and metrics['unprotected_positions'] == 0
    said = _errors(caplog)
    assert len(said) == 1, said                      # once per (strategy, instrument, order), not per pass
    assert f'protective stop order {stop.order.orderId} ' in said[0]
    assert f'mmr reservations settle {intent_id} ' in said[0] and f' {stop.order.orderId} --reason' in said[0]
    assert f'mmr strategies resolve-intent {intent_id} --reason "..." --attest --stop-filled QTY' in said[0]


@pytest.mark.parametrize('journaled_status', ['PreSubmitted', 'Submitted', 'PendingCancel'])
def test_after_both_acts_the_executor_counts_as_its_working_stops_only_orders_the_broker_has(
        tmp_path, monkeypatch, clock, journaled_status):
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL, journaled_status)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        answer = _both_acts(second, 0)
        second.executor.manage_positions()
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
        at_broker = [trade.order.orderId for trade in second.server.client.ib.openTrades()]
        metrics = second.executor.status_metrics()
    finally:
        second.stop()
    assert answer['released_order_ids'] == [stop.order.orderId] and answer['stated_fill'] == 0
    assert stop.order.orderId not in at_broker
    assert believed and set(believed) <= set(at_broker), f'believed working: {believed}; at the broker: {at_broker}'
    assert metrics['stops_not_reported_by_broker'] == 0


def test_until_the_operator_acts_a_holding_whose_stop_ended_reads_protected_and_is_counted(
        tmp_path, monkeypatch, clock):
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        for _ in range(3):
            second.executor.manage_positions()
        placed = _orders(second)
        metrics = second.executor.status_metrics()
    finally:
        second.stop()
    assert placed == [], 'nothing automatic: no stop is placed beside the journal row'
    assert (metrics['managed_positions'], metrics['unprotected_positions'],
            metrics['stops_not_reported_by_broker']) == (1, 0, 1)


def test_after_both_acts_a_holding_whose_stop_ended_has_a_working_stop_again(tmp_path, monkeypatch, clock):
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        _both_acts(second, 0)
        for _ in range(3):
            second.executor.manage_positions()
        placed = _orders(second)
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        metrics = second.executor.status_metrics()
    finally:
        second.stop()
    assert placed == [('STP', 'SELL', 40.0, 'Submitted')], "exactly one stop, for the strategy's 40"
    assert holding['quantity'] == QUANTITY and holding['protective_order_id'] is not None
    assert (metrics['unprotected_positions'], metrics['stops_not_reported_by_broker']) == (0, 0)


def _close_three_passes(ctx, clock):
    executor = ctx.executor
    executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
    for _ in range(3):
        executor.manage_positions()
    exits = [order for order in _orders(ctx) if order[:2] == ('MKT', 'SELL')]
    closes = [(intent['status'], intent['payload'].get('order_ids')) for intent in executor.intents.all(kind='CLOSE')]
    return exits, closes


def test_until_the_operator_acts_a_close_waits_behind_the_stop_the_broker_no_longer_has(
        tmp_path, monkeypatch, clock):
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        exits, closes = _close_three_passes(second, clock)
        cancels = list(second.cancel_calls)
    finally:
        second.stop()
    assert exits == [] and closes == [('WAITING', None)], 'nothing is sold, and nothing is sold twice'
    assert set(cancels) == {stop.order.orderId}, 'the cancel is asked, of the recorded stop only'


def test_after_both_acts_the_waiting_close_is_sent_once(tmp_path, monkeypatch, clock):
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        exits, closes = _close_three_passes(second, clock)
        assert exits == [] and closes == [('WAITING', None)]
        _both_acts(second, 0)
        for _ in range(3):
            second.executor.manage_positions()
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [('MKT', 'SELL', 40.0, 'Submitted')], (
        "the strategy's 40 are sold once; the operator's 100 are not, and no stop is placed beside a close")


def test_until_the_operator_acts_a_holding_the_broker_no_longer_has_stays_attributed(
        tmp_path, monkeypatch, clock):
    """The flat variant: the stop FILLED while the services were down and the
    broker's history no longer reports it. Nothing automatic."""
    _open_with_stop(tmp_path, monkeypatch, 0)
    second = _restart(tmp_path, monkeypatch, broker_holds=0)
    try:
        for _ in range(3):
            second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [] and holding['quantity'] == QUANTITY


@pytest.mark.parametrize('stated, closed_as', [(QUANTITY, 'CLOSED'), (0, 'CLOSED_EXTERNALLY')])
def test_after_the_executors_act_a_holding_the_broker_no_longer_has_is_retired_and_nothing_is_sold(
        tmp_path, monkeypatch, clock, stated, closed_as):
    """The executor's act alone is enough here: nothing is reserved against
    the exit of a flat account. Stated as filled (the truth), the fill itself
    closes the holding; stated as 0 (the stop cancelled, the shares sold some
    other way), the next pass retires it as closed externally."""
    _open_with_stop(tmp_path, monkeypatch, 0)
    second = _restart(tmp_path, monkeypatch, broker_holds=0)
    try:
        second.executor.manage_positions()
        _release(second, stated)
        for _ in range(3):
            second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        status = second.executor.state.db.execute(
            'SELECT status FROM auto_exec_positions WHERE strategy=? AND conid=?',
            [second.owner, second.contract.conId], fetch='all')
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [], 'nothing may be sold: the account is flat'
    assert holding is None and status == [(closed_as,)]


# -- the stop FILLED, and the account still holds another owner's shares ----

def test_the_stop_filled_and_stated_so_closes_the_holding_and_touches_nobody_elses_shares(
        tmp_path, monkeypatch, clock):
    """The stop sold the strategy's 40 while the services were down; the
    operator's 100 are still in the account. Released with `--stop-filled 40`
    the holding is closed by that fill: no SELL and no stop exists for the
    strategy, on this pass or after a SELL signal, and the 100 are untouched."""
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL)
    try:
        second.executor.manage_positions()
        answer = _both_acts(second, QUANTITY)
        for _ in range(3):
            second.executor.manage_positions()
        second.executor._process_signal(second.work(action=Action.SELL, bar_ts=clock.next_bar()))
        second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed, inventory = _orders(second), second.server.inventory
        intents = [(intent['kind'], intent['status'], intent['payload'].get('operator_stated_fill'))
                   for intent in second.executor.intents.all(kind='PROTECTIVE')]
    finally:
        second.stop()
    assert answer['stated_fill'] == QUANTITY
    assert holding is None, f'still attributed: {holding and holding["quantity"]}'
    assert placed == [] and inventory == MANUAL, "no SELL and no STP: the 100 are the operator's"
    assert intents == [('PROTECTIVE', 'RESOLVED', float(QUANTITY))]


@pytest.mark.parametrize('stated, why', [
    (None, 'state what became of the stop with --stop-filled QTY'),
    (QUANTITY + 1, f'--stop-filled {QUANTITY + 1} is more than the {QUANTITY} share(s)'),
    (-1, '--stop-filled must be a number of shares, 0 or more'),
    (float('nan'), '--stop-filled must be a number of shares, 0 or more'),
])
def test_the_release_is_refused_without_a_fill_the_holding_can_take_and_nothing_changes(
        tmp_path, monkeypatch, clock, stated, why):
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL)
    try:
        second.executor.manage_positions()
        assert [answer.get('settled') for answer in _settle(second)] == [True]
        before = _stop_intent(second)
        with pytest.raises(AutoExecutionError) as refused:
            _release(second, stated)
        second.executor.manage_positions()
        after = _stop_intent(second)
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert why in str(refused.value) and 'Nothing was changed' in str(refused.value)
    assert 'the broker snapshot still shows matching orders' in str(refused.value)
    assert (after['status'], after['payload']) == (before['status'], before['payload'])
    assert holding['quantity'] == QUANTITY and holding['protective_order_id'] == stop.order.orderId
    assert placed == []


def test_a_part_fill_stated_leaves_the_rest_of_the_holding_under_a_new_stop_of_its_size(
        tmp_path, monkeypatch, clock):
    """`--stop-filled 15` of 40: the holding is 25, and the stop that replaces
    the released one covers 25 - not the 40 it had before the outage."""
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY - 15)
    try:
        second.executor.manage_positions()
        _both_acts(second, 15)
        for _ in range(3):
            second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert holding['quantity'] == QUANTITY - 15
    assert placed == [('STP', 'SELL', 25.0, 'Submitted')]


def test_the_fill_is_stated_on_top_of_what_the_holding_already_carries_of_that_stop(
        tmp_path, monkeypatch, clock):
    """The stop had sold 10 of its 40 before the services stopped, and that
    fill is in the holding (30). It sold the other 30 while they were down:
    `--stop-filled 30` closes the holding. (Read as the stop's cumulative
    fill, 30 would have booked 20 and left 10 shares that nobody holds.)"""
    first = native_stack(tmp_path, monkeypatch, held=MANUAL)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor.manage_positions()
    _opening, stop = first.server.placed
    first.fill(stop, 10, status='Submitted')
    first.executor.manage_positions()
    assert first.executor.state.open_position(first.owner, first.contract.conId)['quantity'] == 30
    first.stop()
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL)
    try:
        second.executor.manage_positions()
        with pytest.raises(AutoExecutionError, match='is more than the 30 share'):
            _release(second, 40)
        _settle(second)
        _release(second, 30)
        second.executor.manage_positions()
        holding = second.executor.state.open_position(second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert holding is None and placed == []


# -- what the act is NOT accepted on ----------------------------------------

def test_a_stop_the_broker_reports_on_this_connection_is_not_released(tmp_path, monkeypatch, clock):
    """The control's state: the stop is working and this connection has seen
    it. The act is refused in the words it always was, whatever is stated."""
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY, stop=stop)
    try:
        second.executor.manage_positions()
        with pytest.raises(AutoExecutionError) as refused:
            _release(second, 0)
        second.executor.manage_positions()
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
        placed = _orders(second)
    finally:
        second.stop()
    assert str(refused.value).endswith(
        f'the broker snapshot still shows matching orders [{stop.order.orderId}:Submitted]; reconcile them '
        f'(mmr orders / mmr reservations) instead of resolving')
    assert believed == [stop.order.orderId] and placed == [('STP', 'SELL', 40.0, 'Submitted')]


@pytest.mark.parametrize('change, why', [
    (dict(broker_view_complete=False), "the trader's view of the broker is not complete"),
    (dict(trader_client_id=None), 'another API client id'),
    (dict(trader_client_id=99), 'another API client id'),
    (dict(complete=False), "the trader's snapshot of this intent is incomplete"),
])
def test_the_release_is_taken_on_no_less_evidence_than_the_traders_own(
        tmp_path, monkeypatch, clock, change, why):
    """A replay that is owed or could not read an order, an incomplete
    snapshot, a row of another client id: each refuses, with a stated fill."""
    _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        real = second.rpc.execution_snapshot
        second.rpc.execution_snapshot = lambda **kwargs: {**real(**kwargs), **change}
        with pytest.raises(AutoExecutionError) as refused:
            _release(second, 0)
        second.rpc.execution_snapshot = real
        intent = _stop_intent(second)
    finally:
        second.stop()
    assert why in str(refused.value) and intent['status'] == 'WORKING'


def test_a_row_that_carries_no_mark_is_not_released(tmp_path, monkeypatch, clock):
    """An older trader_service: its rows do not say whether the broker has
    reported them. Refused as it always was."""
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        real = second.rpc.execution_snapshot

        def unmarked(**kwargs):
            snapshot = real(**kwargs)
            for row in snapshot['orders']:
                row.pop('observedSinceReplay', None)
            return snapshot

        second.rpc.execution_snapshot = unmarked
        with pytest.raises(AutoExecutionError) as refused:
            _release(second, 0)
        second.rpc.execution_snapshot = real
    finally:
        second.stop()
    assert str(refused.value).endswith(f'[{stop.order.orderId}:Submitted]; reconcile them '
                                       '(mmr orders / mmr reservations) instead of resolving')


# -- the two acts, one without the other, and a restart after both ----------

def test_with_only_the_executors_act_the_new_stop_waits_for_the_traders_and_then_is_placed(
        tmp_path, monkeypatch, clock):
    """The account holds only the strategy's 40. Released by the executor
    alone, its new stop is asked of the trader, which still holds the 40 for
    the journal row: deferred, naming it, and tried again. After the trader's
    act the stop is placed."""
    stop = _open_with_stop(tmp_path, monkeypatch, 0)
    second = _restart(tmp_path, monkeypatch, broker_holds=QUANTITY)
    try:
        executor = second.executor
        executor.manage_positions()
        _release(second, 0)
        executor.manage_positions()
        assert _orders(second) == [], 'the trader still reserves the 40 for the journal row'
        refused = [intent['payload']['error'] for intent in executor.intents.all(kind='PROTECTIVE')
                   if intent['status'] == 'REJECTED']
        assert refused and all(error.startswith('DEFERRED: SELL 40 not placed') for error in refused), refused
        assert all(f'/{stop.order.orderId} (40, known from the journal only)' in error for error in refused)
        assert [answer.get('settled') for answer in _settle(second)] == [True]
        executor._retry_cleared('protective', second.owner, second.contract.conId)     # the backoff has run
        executor.manage_positions()
        placed = _orders(second)
    finally:
        second.stop()
    assert placed == [('STP', 'SELL', 40.0, 'Submitted')]


def test_with_only_the_traders_act_the_executor_still_counts_the_row_and_its_close_still_waits(
        tmp_path, monkeypatch, clock):
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        assert [answer.get('settled') for answer in _settle(second)] == [True]
        exits, closes = _close_three_passes(second, clock)
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
    finally:
        second.stop()
    assert believed == [stop.order.orderId] and exits == [] and closes == [('WAITING', None)]


def test_after_both_acts_a_restart_neither_counts_nor_adopts_the_released_stop_again(
        tmp_path, monkeypatch, clock, caplog):
    """Every start hydrates the journal row again. The released order id is
    not the holding's stop, is not adopted, and exactly one stop works."""
    stop = _open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = _restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        _both_acts(second, 0)
        second.executor.manage_positions()
        new_stop, = second.server.placed
    finally:
        second.stop()
    third = native_stack(tmp_path, monkeypatch, held=MANUAL + QUANTITY, first_order_id=201)
    third.still_working(new_stop)
    age_opening_fills(third.executor)
    caplog.clear()      # the second session said it once, before the acts
    try:
        with caplog.at_level(logging.ERROR):
            for _ in range(3):
                third.executor.manage_positions()
        believed = third.executor._own_live_protectives(third.sdk, third.owner, third.contract.conId)
        placed = _orders(third)
        stops = [(intent['status'], intent['payload'].get('order_ids'))
                 for intent in third.executor.intents.all(kind='PROTECTIVE')]
        metrics = third.executor.status_metrics()
    finally:
        third.stop()
    assert believed == [new_stop.order.orderId] and stop.order.orderId not in believed
    assert placed == [('STP', 'SELL', 40.0, 'Submitted')], 'the one stop of the second session, nothing new'
    assert stops == [('RESOLVED', [stop.order.orderId]), ('WORKING', [new_stop.order.orderId])]
    assert _errors(caplog) == [] and metrics['stops_not_reported_by_broker'] == 0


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
