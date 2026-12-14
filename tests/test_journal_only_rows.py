"""A journal row the broker has not reported on this connection: marked, and
released by the operator - the trader's half (owner decision 1, BUG-62).

The lifecycle tracker journals every order it observes and hydrates those rows
at start. A row that says "working" for an order that was filled or cancelled
while the service was down is not an observation of this connection. Until
this change it could not be told from one: it reserved the position, every
exit of the instrument was DEFERRED behind it, and `mmr reservations settle`
refused ("broker evidence matches this identity").

The decision: "nothing automatic; `reservations settle --attest` accepted once
this connection has replayed and read open orders and nothing matches". The
rules pinned here, numbered as in the unit's brief:

1. every tracker row says whether the broker has reported its order since the
   current connection's replay began (``observedSinceReplay``);
2. nothing automatic: such a row reserves and defers as it always did;
3. the operator's settlement is accepted for it when the broker view is
   complete, the reservation is under this trader's client id, an open-order
   read made for the act succeeded and did not list the order, and no session
   Trade or working order carries the identity; the audit row names the
   restored observation and the two reads;
4. a row observed since the replay began refuses as before, whatever its
   status; so does a failed or timed-out read;
5. the listing and the DEFERRED reason say which claims are in that state and
   name the command;
6. after the act the row carries ``operatorReleased`` in execution_snapshot
   for as long as the broker has not reported it - also after a restart;
7. execution_snapshot states ``broker_view_complete`` and
   ``trader_client_id``.

The spec's half is tests/invariants/test_stale_checkpoint_release.py and
test_reservation_release_exists.py; the differential of exits is
tests/test_exits_behind_a_journal_only_row.py.
"""
from __future__ import annotations

import asyncio
import copy
import itertools
import json
import logging

import pytest
from ib_async import Order, OrderStatus, Position, Trade

from review.test_review_order_contract import _stock
from stale_state_support import WORKING, durable_trader, stop_trader
from trader.data.event_store import EventStore
from trader.trading import reservation_release
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.reservation_release import operator_settlement_refusal, rule_before_the_mark

STOCK = _stock()                                    # AUDIT, conId 100
ACCOUNT = 'DU_TEST'
REASON = 'the broker no longer reports this order; verified with mmr orders / mmr trades'


# ---------------------------------------------------------------------------
# Rule 1: the stamp.
# ---------------------------------------------------------------------------

def _trade(order_id=5, status='Submitted', account=ACCOUNT):
    order = Order(orderId=order_id, clientId=7, account=account, action='SELL', totalQuantity=40,
                  orderType='STP', auxPrice=8.0, orderRef='strat|mmr:old-stop')
    return Trade(STOCK, order, OrderStatus(orderId=order_id, status=status, filled=0, remaining=40))


def _tracker(tmp_path):
    return OrderLifecycleTracker(EventStore(str(tmp_path / 'events.duckdb')))


def _close(tracker):
    tracker.flush(2.0)
    tracker.close(timeout=2)
    if tracker._journal is not None:
        tracker._journal.close()


def _marks(tracker):
    return [(row['orderId'], row['observedSinceReplay']) for row in tracker.marked_snapshot()]


def test_a_row_hydrated_from_the_journal_is_not_observed_until_the_broker_reports_it(tmp_path):
    first = _tracker(tmp_path)
    trade = _trade()
    first.on_trade(trade)
    assert _marks(first) == [(5, True)], 'an order the broker reported in this process'
    _close(first)

    second = _tracker(tmp_path)
    try:
        assert _marks(second) == [(5, False)], 'hydrated: journal evidence, not an observation'
        second.on_trade(_trade())
        assert _marks(second) == [(5, True)], 'the broker reported it on this connection'
    finally:
        _close(second)


def test_a_new_replay_makes_every_row_restored_until_the_broker_lists_it_again(tmp_path):
    """A row observed, then a new replay that does not list it -> restored
    only; lists it -> observed."""
    tracker = _tracker(tmp_path)
    try:
        tracker.on_trade(_trade(5))
        tracker.on_trade(_trade(6))
        tracker.begin_replay()
        assert _marks(tracker) == [(5, False), (6, False)]
        tracker.on_trade(_trade(6))                 # the replay's answer lists order 6 only
        tracker.flush(2.0)
        assert tracker.mark_replay_complete()
        assert _marks(tracker) == [(5, False), (6, True)]
    finally:
        _close(tracker)


def test_a_row_observed_between_two_replays_is_observed_until_the_next_one_begins(tmp_path):
    tracker = _tracker(tmp_path)
    try:
        tracker.begin_replay()
        tracker.flush(2.0)
        assert tracker.mark_replay_complete()
        tracker.on_trade(_trade(5))                 # a live callback after the replay
        assert _marks(tracker) == [(5, True)]
        tracker.begin_replay()
        assert _marks(tracker) == [(5, False)]
    finally:
        _close(tracker)


def test_the_stamp_is_memory_only(tmp_path):
    """Nothing is added to the persisted row: the mark is a fact of this
    process's connection and must not survive it."""
    tracker = _tracker(tmp_path)
    try:
        tracker.on_trade(_trade())
        tracker.flush(2.0)
        with tracker._journal.transaction() as conn:
            payloads = [json.loads(row[0]) for row in
                        conn.execute('SELECT snapshot FROM broker_order_progress').fetchall()]
        assert len(payloads) == 1 and 'observedSinceReplay' not in payloads[0], payloads
        # ... and snapshot() itself is the row as it always was: the mark is
        # asked for by name (marked_snapshot), by the readers that judge by it.
        assert all('observedSinceReplay' not in row for row in tracker.snapshot())
    finally:
        _close(tracker)


# ---------------------------------------------------------------------------
# The restarted service: a working stop's row that outlived its order.
# ---------------------------------------------------------------------------

def _hold(server):
    server.get_positions = lambda: [Position(server.ib_account, STOCK, 40, 10.0)]


async def _first_service(tmp_path, journaled_status='Submitted'):
    first = durable_trader(tmp_path, 40)
    _hold(first)
    placed = await first.place_standalone_order(
        STOCK, 'SELL', 40, 'STP', aux_price=8.0, order_ref='strat', client_intent_id='old-stop')
    assert placed.is_success(), placed.error
    stop, = first.placed
    if journaled_status != 'Submitted':
        stop.orderStatus.status = journaled_status
        first.order_tracker.on_trade(stop)
    stop_trader(first)
    return stop


def _restarted(tmp_path, first_order_id=101):
    server = durable_trader(tmp_path, 40, first_order_id=first_order_id)
    _hold(server)
    return server


def _exit(server, intent_id):
    return server.place_expressive_order(STOCK, 'SELL', 40, {'order_type': 'MARKET'},
                                         client_intent_id=intent_id)


def _settle(server, stop):
    return server.settle_order_reservation('old-stop', 7, stop.order.orderId, REASON)


def _the_broker_still_has(server, stop, *, tell_the_tracker):
    live = Trade(stop.contract, copy.copy(stop.order), OrderStatus(
        orderId=stop.order.orderId, status='Submitted', filled=0, remaining=stop.order.totalQuantity))
    server.placed.append(live)
    if tell_the_tracker:
        server.order_tracker.on_trade(live)
    return live


def _run(scenario):
    return asyncio.run(scenario())


# -- rule 2 and rule 5 -------------------------------------------------------

def test_before_the_act_the_row_reserves_as_it_did_and_the_listing_and_the_deferral_say_what_it_is(
        tmp_path, caplog):
    async def scenario():
        stop = await _first_service(tmp_path)
        server = _restarted(tmp_path)
        try:
            with caplog.at_level(logging.WARNING):
                first = await _exit(server, 'exit-1')
                second = await _exit(server, 'exit-2')
            listing = await server.list_order_reservations()
            snapshot = await server.execution_snapshot()
            return stop, first, second, listing, snapshot, list(server.placed)
        finally:
            stop_trader(server)

    stop, first, second, listing, snapshot, placed = _run(scenario)
    # Rule 2: nothing automatic.
    assert placed == [], 'an exit went out with no act of the operator'
    assert not first.is_success() and first.error.startswith('DEFERRED:'), first.error
    assert not second.is_success() and second.error.startswith('DEFERRED:'), second.error
    row, = listing
    assert (row['blocking'], row['reserved_quantity'], row['settled']) == (True, 40.0, False)
    order, = snapshot['orders']
    assert (order['status'], order['observedSinceReplay'], order['operatorReleased']) == (
        'Submitted', False, False)
    assert snapshot['complete'] is True
    # Rule 5: said where the operator reads it, with the command.
    assert f'old-stop/7/{stop.order.orderId} (40, known from the journal only)' in first.error, first.error
    assert 'mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest' in first.error
    assert 'refused while the broker has reported the identity on the current connection' in first.error
    assert row['observation']['observedSinceReplay'] is False
    assert reservation_release.JOURNAL_ONLY_NOTE in row['note'] and 'mmr reservations settle' in row['note']
    warnings = [record.getMessage() for record in caplog.records
                if 'on the word of a journal row from an earlier session' in record.getMessage()]
    assert len(warnings) == 1, 'one WARNING per claim per connection'
    assert f'mmr reservations settle old-stop 7 {stop.order.orderId} --reason' in warnings[0]


# -- rule 3 ------------------------------------------------------------------

@pytest.mark.parametrize('journaled_status', WORKING)
def test_the_operators_settlement_of_a_journal_only_row_is_accepted_and_the_exit_goes_out(
        tmp_path, journaled_status):
    """The restored-only twin of test_reservation_phantom_settlement.py::
    test_settlement_refused_while_a_broker_observation_matches."""
    async def scenario():
        stop = await _first_service(tmp_path, journaled_status)
        server = _restarted(tmp_path)
        try:
            deferred = await _exit(server, 'exit-1')
            reads_before = server.client.ib.reqOpenOrdersAsync.await_count
            answer = await _settle(server, stop)
            reads = server.client.ib.reqOpenOrdersAsync.await_count - reads_before
            sent = await _exit(server, 'exit-2')
            records = server.server_order_journal().settlements(server.ib_account)
            return deferred, answer, reads, sent, records, list(server.placed)
        finally:
            stop_trader(server)

    deferred, answer, reads, sent, records, placed = _run(scenario)
    assert not deferred.is_success()
    assert answer['settled'] is True and answer['durable'] is True, answer
    assert reads == 1, 'the act makes one open-order read of its own'
    assert sent.is_success(), sent.error
    assert [(t.order.orderType, t.order.action, float(t.order.totalQuantity)) for t in placed] == [
        ('MKT', 'SELL', 40.0)]
    record, = records
    evidence = record['evidence']
    assert (record['actor'], evidence['rule'], evidence['journal_only']) == ('operator', 'operator', True)
    restored, = evidence['restored_observations']
    assert (restored['orderId'], restored['clientId'], restored['observedSinceReplay']) == (1, 7, False)
    assert restored['status'] == journaled_status and restored['identity'] in evidence['restored_identities']
    assert evidence['broker_view_complete'] is True
    assert evidence['open_orders_read']['at'] and evidence['open_orders_read']['listed'] == 0


def test_a_row_last_reported_before_this_connections_replay_is_released_the_same_way(tmp_path):
    """Not only a hydrated row: one observed, then a new replay (a
    reconnect) that did not list its order."""
    async def scenario():
        server = _restarted(tmp_path)
        try:
            placed = await server.place_standalone_order(
                STOCK, 'SELL', 40, 'STP', aux_price=8.0, order_ref='strat', client_intent_id='old-stop')
            assert placed.is_success(), placed.error
            stop, = server.placed
            refused = await _settle(server, stop)       # observed on this connection: as before
            # The order ends unobserved and the socket is replaced: the new
            # connection's broker lists nothing and none of the old session's
            # Trade objects is tracked by it.
            server.placed.clear()
            server._submitted_trades = []
            server.order_tracker.begin_replay()
            pending = await _settle(server, stop)       # the replay has not completed
            server.order_tracker.flush(2.0)
            assert server.order_tracker.mark_replay_complete()
            return refused, pending, await _settle(server, stop)
        finally:
            stop_trader(server)

    refused, pending, accepted = _run(scenario)
    assert refused['settled'] is False and 'broker evidence matches this identity' in refused['error']
    assert pending['settled'] is False and 'broker view incomplete' in pending['error']
    assert accepted['settled'] is True, accepted


# -- rule 4: what still refuses ------------------------------------------------

def _raises(error):
    async def read():
        raise error
    return read


REFUSING = {
    'the broker reported it on this connection': (
        lambda server, stop: _the_broker_still_has(server, stop, tell_the_tracker=True),
        'refused: broker evidence matches this identity (Submitted)'),
    "the act's own read lists it": (
        lambda server, stop: _the_broker_still_has(server, stop, tell_the_tracker=False),
        'refused: broker evidence matches this identity (Submitted)'),
    'the open-order read fails': (
        lambda server, stop: setattr(server.client.ib, 'reqOpenOrdersAsync',
                                     _raises(ConnectionError('socket closed'))),
        "refused: this connection's open orders could not be read"),
    'the open-order read times out': (
        lambda server, stop: setattr(server.client.ib, 'reqOpenOrdersAsync',
                                     _raises(asyncio.TimeoutError())),
        "refused: this connection's open orders could not be read"),
    'the socket is down after the read': (
        lambda server, stop: setattr(server.client.ib, 'isConnected', lambda: False),
        'refused: broker view incomplete'),
    'the replay is still owed': (
        lambda server, stop: server.order_tracker.begin_replay(),
        'refused: broker view incomplete'),
    "the reservation is under another client's id": (
        lambda server, stop: setattr(server, 'trading_runtime_ib_client_id', 8),
        'refused: broker evidence matches this identity (Submitted)'),
}


@pytest.mark.parametrize('case', sorted(REFUSING))
def test_the_act_is_refused_and_nothing_is_released(tmp_path, case):
    arrange, words = REFUSING[case]

    async def scenario():
        stop = await _first_service(tmp_path)
        server = _restarted(tmp_path)
        try:
            arrange(server, stop)
            answer = await _settle(server, stop)
            records = server.server_order_journal().settlements(server.ib_account)
            listing = await server.list_order_reservations(include_settled=True)
            return answer, records, listing
        finally:
            stop_trader(server)

    answer, records, listing = _run(scenario)
    assert answer['settled'] is False and answer['error'].startswith(words), answer
    assert records == [], 'a refused act left a settlement record'
    assert [row['settled'] for row in listing] == [False]


# -- rule 6 ------------------------------------------------------------------

def test_after_the_act_the_row_says_the_operator_released_it_also_after_a_restart(tmp_path):
    async def scenario():
        stop = await _first_service(tmp_path)
        server = _restarted(tmp_path)
        try:
            before = (await server.execution_snapshot())['orders']
            assert (await _settle(server, stop))['settled'] is True
            after = (await server.execution_snapshot())['orders']
            settled = await server.list_order_reservations(include_settled=True)
        finally:
            stop_trader(server)
        again = _restarted(tmp_path, first_order_id=201)
        try:
            restarted = (await again.execution_snapshot())['orders']
            # The broker reports the order after all: a live observation.
            _the_broker_still_has(again, stop, tell_the_tracker=True)
            reported = (await again.execution_snapshot())['orders']
            return before, after, settled, restarted, reported
        finally:
            stop_trader(again)

    def marks(rows):
        return [(row['orderId'], row['observedSinceReplay'], row['operatorReleased']) for row in rows]

    before, after, settled, restarted, reported = _run(scenario)
    assert marks(before) == [(1, False, False)], 'before the act no reader sees a difference'
    assert marks(after) == [(1, False, True)]
    assert marks(restarted) == [(1, False, True)], 'read from the journal: the same after a restart'
    assert marks(reported) == [(1, True, False)], 'a row the broker reports again loses the mark'
    row, = settled
    assert row['settled'] is True and row['observation']['observedSinceReplay'] is False


def test_a_settlement_held_in_memory_marks_the_row_too(tmp_path):
    """The journal cannot take the record (decision 17b: the act stands in
    memory): the row is marked for this process all the same."""
    async def scenario():
        stop = await _first_service(tmp_path)
        server = _restarted(tmp_path)
        try:
            journal = server.server_order_journal()

            def cannot_write(*_args, **_kwargs):
                raise OSError('disk full')
            journal.record_settlement = cannot_write
            answer = await _settle(server, stop)
            return answer, (await server.execution_snapshot())['orders']
        finally:
            stop_trader(server)

    answer, orders = _run(scenario)
    assert answer['settled'] is True and answer['durable'] is False, answer
    assert [(row['observedSinceReplay'], row['operatorReleased']) for row in orders] == [(False, True)]


def test_a_settlement_of_a_send_with_no_row_at_all_marks_nothing(tmp_path):
    """Only the release of a journal-only row is a release of a row: the
    operator's older act (a send IB never acknowledged) names no tracker row,
    and an order later reported under that identity is not marked."""
    async def scenario():
        server = _restarted(tmp_path)
        try:
            acknowledged = server.client.subscribe_place_order.side_effect

            async def lost(contract, order):
                raise ConnectionError('send outcome unavailable')
            server.client.subscribe_place_order.side_effect = lost
            await server.place_standalone_order(
                STOCK, 'SELL', 40, 'STP', aux_price=8.0, order_ref='strat', client_intent_id='old-stop')
            server.client.subscribe_place_order.side_effect = acknowledged
            reservation, = await server.list_order_reservations()
            answer = await server.settle_order_reservation(
                'old-stop', 7, reservation['order_id'], REASON)
            records = server.server_order_journal().settlements(server.ib_account)
        finally:
            stop_trader(server)
        return reservation, answer, records

    reservation, answer, records = _run(scenario)
    assert reservation['observation'] is None
    assert answer['settled'] is True and answer['observation'] is None
    assert 'restored_identities' not in records[0]['evidence'], records


# -- rule 7 ------------------------------------------------------------------

def test_the_snapshot_states_the_evidence_the_operators_act_rests_on(tmp_path):
    async def scenario():
        await _first_service(tmp_path)
        server = _restarted(tmp_path)
        try:
            clean = await server.execution_snapshot()
            # The tracker owes a replay and the snapshot leaves it to the
            # 30 s retry (two replays in a row refused one observation on
            # this connection): history is "replayed", the replay is owed.
            server.order_tracker._replay_required = True
            server._execution_replay_refused = (server.client.ib, 2)
            server._execution_replay_retry_ib = server.client.ib
            owing = await server.execution_snapshot()
            return clean, owing
        finally:
            stop_trader(server)

    clean, owing = _run(scenario)
    assert (clean['complete'], clean['broker_view_complete'], clean['trader_client_id']) == (True, True, 7)
    assert owing['complete'] is True, 'complete does not read replay_required'
    assert owing['broker_view_complete'] is False


# ---------------------------------------------------------------------------
# The pure decision, over its whole domain.
# ---------------------------------------------------------------------------

_BOOLS = (False, True)
_COUNTS = (0, 1, 2)
DOMAIN = list(itertools.product(_BOOLS, _BOOLS, _COUNTS, _COUNTS, _BOOLS, _BOOLS, _BOOLS, _BOOLS))


def test_with_no_restored_observation_the_answer_is_the_rule_as_it_stood():
    """The differential: where no journal-only row is involved the function is
    today's inline rule, word for word, whatever the new arguments say."""
    for view, settles, live, restored, own, read, session, working in DOMAIN:
        if restored:
            continue
        assert operator_settlement_refusal(view, settles, live, restored, own, read, session, working) == (
            rule_before_the_mark(view, settles, live, session, working)), (
            view, settles, live, own, read, session, working)


def test_a_journal_only_row_is_released_in_exactly_one_family_of_states():
    """Beside a restored observation that exact broker evidence does not
    already settle, the act is accepted when - and only when - the view is
    complete, nothing live matches, it is this trader's client id, the read
    succeeded, and no session Trade or working order carries the identity."""
    accepted = [state for state in DOMAIN
                if state[3] > 0 and not state[1] and operator_settlement_refusal(*state) is None]
    assert accepted == [(True, False, 0, restored, True, True, False, False) for restored in (1, 2)]


def test_every_refusal_names_its_rule_and_a_live_observation_always_refuses():
    reasons = {operator_settlement_refusal(*state) for state in DOMAIN} - {None}
    assert reasons == set(reservation_release.REASONS) and len(reasons) == 5
    # A live observation refuses whatever else holds (unless the broker's own
    # final word already settles the claim) - and with today's words.
    for state in DOMAIN:
        if state[0] and state[2] > 0 and not state[1]:
            assert operator_settlement_refusal(*state) == reservation_release.EVIDENCE_MATCHES, state
