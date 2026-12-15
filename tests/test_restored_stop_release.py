"""A restored holding whose stop is on record but not tied to it: what releases it.

The state (BUG-81, the owner's question Q13 of 2026-12-15). One snapshot
copies the intent journal before the inventory. A strategy's stop that is
placed BETWEEN the two copies - the stop of an ordinary open, a stop repair, a
pyramid add's re-placed stop - restores as a holding whose row records the
stop's order id while the restored journal has never heard of that stop. The
restart adopts the stop from the broker's report with its attribution
unresolved, and an unresolved stop holds back the strategy's close and the
stop's own repair.

THE OWNER'S ANSWER ("Adopt ties, close direct"): "After a restore only, the
attested `adopt` shows the recorded stop and ties it to the position (also one
that already filled, so its fill is booked); refused if size or trigger do not
fit. A full `mmr close` is sent directly, without it."

What this file holds, on the real ``AutoExecutor`` with the real
``run_backup`` / ``restore_snapshot`` (the broker is the ``AccountBroker``
fake):

1. the operator's full close of the holding (``operator_close``, what a full
   ``mmr close`` hands to the strategy's executor) is SENT: the recorded stop
   is cancelled, the lot is sold, as on the tree that copied the inventory
   first. It does not wait for ``strategies adopt``;
2. the STRATEGY's own close waits for the attested adopt - the stop goes on
   working meanwhile - and the adopt releases it: the stop is tied to the
   holding's EXISTING ownership epoch (none is assigned, the cost basis is not
   touched), the reply shows the stop, and the close goes out;
3. a recorded stop that already FILLED is tied as well, so that its fill is
   booked and the holding closes;
4. the adopt is refused when the stop's size or its trigger does not fit the
   holding, with ``--avg-cost``, on a position read that is incomplete or
   short, and for a stop the holding's row does not record - and nothing is
   written in any refused case;
5. with NO restore record beside the database every refusal of today stands:
   ``adopt`` answers "already has ownership epoch", the operator's close is
   PENDING and nothing is repaired;
6. once a complete read shows the recorded stop CANCELLED - with nothing
   filled, or with a part filled before the rest was cancelled - protective
   repair proceeds: what the stop sold is booked and the holding gets a new
   stop for what is left on the next management pass, as on the
   inventory-first tree. A stop that FILLED is not repaired over: its fill
   waits for the adopt (or for an operator's close);
7. an operator's full close that could not be sent at the instant it was
   asked for (the read was incomplete, the order rows were not reported yet -
   the ordinary condition of a trader just restarted after a restore) stays
   the operator's: the tie is tried again on every management pass and the
   close goes out on the first pass with a complete read, with no second
   close;
8. a full ``mmr close`` (the real ``MMR.close_position``) of a position that
   also holds shares which are not the strategy's sells ALL of it: the direct
   part is the position less what the executor's reply says is left of the
   holding after the recorded stop's fill was booked - not less the listing
   read before it, which left the stop's fill held.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from stale_state_support import AMD, WDS, AccountBroker, Clock, FakeResult, executor_environment, signal, \
    start_executor, stop_executor
from test_intent_support import age_opening_fills, inline_worker
from trader.common.reactivex import SuccessFail
from trader.data import db_backup
from trader.data.db_backup import (
    ACKNOWLEDGED_MARKER_PREFIX, RESTORE_MARKER, acknowledge_restore_marker, restore_snapshot, run_backup)
from trader.objects import Action
from trader.sdk import MMR
from trader.strategy.auto_executor import AutoExecutionError

INVENTORY, JOURNAL = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'
LOT, COST, TRIGGER = 140.0, 100.0, 92.0
ALPHA = ('alpha', WDS.conId)


class Restored:
    """A strategy lot of 140 whose stop (order 900) was placed between the two
    copies of one real snapshot; that snapshot restored; the executor
    restarted on it. ``sent`` is everything asked of the broker since."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp_path, self.monkeypatch, self.clock = tmp_path, monkeypatch, Clock()
        executor_environment(monkeypatch, self.clock, protective_pct='8')
        live = tmp_path / 'data'
        live.mkdir()
        self.broker = AccountBroker(marker_dir=live)
        self.broker.manual_trade(AMD.conId, 60.0)
        executor = start_executor(live / INVENTORY, self.broker)
        place = self.broker.place_protective_order

        def refused(**kwargs):
            refusal = FakeResult(ok=False, error='refused: not submitted')
            refusal.not_submitted = True
            return refusal

        monkeypatch.setattr(self.broker, 'place_protective_order', refused)
        executor._process_signal(signal(*ALPHA, Action.BUY, self.clock.next_bar(), quantity=LOT))
        assert self.broker.own(*ALPHA) == LOT and not self.broker.active_stops

        def the_stop_is_placed():
            monkeypatch.setattr(self.broker, 'place_protective_order', place)
            for _ in range(3):
                self.clock.next_bar()
                executor.manage_positions()
            assert sorted(self.broker.active_stops) == [900]

        hashed, real_sha256 = [], db_backup._sha256

        def sha256_then_the_world_moves(path):
            digest = real_sha256(path)
            hashed.append(Path(path).name)
            if len(hashed) == 1:
                the_stop_is_placed()
            return digest

        monkeypatch.setattr(db_backup, '_sha256', sha256_then_the_world_moves)
        try:
            summary = run_backup(live, tmp_path / 'backups', name='nightly')
        finally:
            monkeypatch.setattr(db_backup, '_sha256', real_sha256)
        assert summary['complete'] is True and hashed == [JOURNAL, INVENTORY]
        stop_executor(executor)
        self.data = tmp_path / 'restored'
        restore_snapshot(summary['dir'], self.data)
        assert (self.data / RESTORE_MARKER).exists()
        self.broker.marker_dir = self.data
        self.before = len(self.broker.sent)
        self.executor = None

    def start(self):
        """The test's thread IS the executor's worker (``inline_worker``), as
        in every test of an operator act: the adoption and the operator's
        close are worker-owned work, and the adoption ends by asking for a
        management pass. Driven from another thread, that request starts the
        real worker beside the test's own passes - two threads advancing one
        close, which is two SELLs. In the service every one of these runs on
        the one worker, one after the other."""
        self.executor = inline_worker(start_executor(self.data / INVENTORY, self.broker))
        age_opening_fills(self.executor)
        self.executor.manage_positions()
        return self.executor

    @property
    def sent(self):
        return [(row['kind'], row.get('action'), row.get('quantity'), row['order_id'])
                for row in self.broker.sent[self.before:]]

    def blocks(self):
        return {row['kind']: (row['status'], row['blocking']) for row in self.executor.list_execution_intents()}

    def manage(self, passes=2):
        for _ in range(passes):
            self.clock.next_bar()
            self.executor.manage_positions()

    def strategy_sells(self):
        self.executor._process_signal(signal(*ALPHA, Action.SELL, self.clock.next_bar()))
        self.executor.manage_positions()

    def protective(self, order_id=900):
        """The intent of the recorded stop (the journal copy also holds the
        REJECTED intent of the placement that was refused at the open)."""
        intent, = [intent for intent in self.executor.intents.all(strategy='alpha', conid=WDS.conId,
                                                                    kind='PROTECTIVE')
                   if intent['payload'].get('order_ids') == [order_id]]
        return intent

    def close(self):
        if self.executor is not None:
            stop_executor(self.executor)


@pytest.fixture
def restored(tmp_path, monkeypatch):
    built = Restored(tmp_path, monkeypatch)
    yield built
    built.close()


def _the_state(restored):
    executor = restored.start()
    holding = executor.state.open_position(*ALPHA)
    assert holding is not None and holding['quantity'] == LOT and holding['protective_order_id'] == 900
    assert holding['ownership_epoch'] is not None and holding['avg_cost'] == COST
    status, blocking = restored.blocks()['PROTECTIVE']
    assert status == 'UNKNOWN' and 'attribution unresolved' in blocking
    assert restored.sent == [] and sorted(restored.broker.active_stops) == [900]
    return executor, holding


# ── 1. the operator's full close is sent ─────────────────────────────────────

def test_the_operators_full_close_of_a_restored_holding_is_sent_without_adopt(restored):
    executor, _holding = _the_state(restored)

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')
    restored.manage()

    assert report['status'] == 'SUBMITTED' and report['order_ids'] == [1001]
    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)], (
        'the rows of the tree that copied the inventory first: the recorded stop cancelled, the lot sold')
    assert restored.broker.own(*ALPHA) == 0.0 and executor.state.open_position(*ALPHA) is None
    assert not restored.broker.active_stops and sorted(restored.broker.cancelled_stops) == [900]
    assert restored.protective()['payload']['adopted_by_attestation'].startswith('operator-close:')


def test_the_operators_close_also_sends_the_strategys_own_close_that_was_waiting(restored):
    executor, _holding = _the_state(restored)
    restored.strategy_sells()
    assert restored.sent == [] and restored.blocks()['CLOSE'] == ('WAITING', 'blocks opens; exit pending')

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert report['status'] == 'SUBMITTED' and report['order_ids'] == [1001]
    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)]


# ── 2. the strategy's close waits for the attested adopt, which releases it ──

def test_the_strategys_close_waits_and_the_attested_adopt_ties_the_recorded_stop_and_releases_it(restored):
    executor, holding = _the_state(restored)
    restored.strategy_sells()
    restored.manage()
    assert restored.sent == [], "the strategy's close is not sent, and its stop is not cancelled"
    assert restored.blocks()['CLOSE'] == ('WAITING', 'blocks opens; exit pending')
    assert sorted(restored.broker.active_stops) == [900], 'the stop goes on working meanwhile'

    adopted = executor.adopt_legacy_holding(*ALPHA, None)

    assert adopted['adopted_stop'] == dict(order_id=900, quantity=LOT, filled=0.0, status='Submitted',
                                           trigger=TRIGGER), 'the reply shows the recorded stop'
    assert adopted['restored_stop'] is True and adopted['quantity'] == LOT and adopted['avg_cost'] == COST
    assert adopted['ownership_epoch'] == holding['ownership_epoch'], 'no new epoch is assigned'
    stop = restored.protective()
    assert adopted['adopted_protective_intents'] == [stop['intent_id']]
    assert stop['payload']['attribution_unresolved'] is False
    assert stop['payload']['ownership_epoch'] == holding['ownership_epoch']
    assert stop['payload']['adopted_by_attestation'] == adopted['attestation']
    assert adopted['attestation'].startswith('restore-adoption:'), 'the audit record of the attestation'
    after = executor.state.open_position(*ALPHA)
    assert (after['ownership_epoch'], after['ownership_started_at'], after['avg_cost'], after['quantity']) == (
        holding['ownership_epoch'], holding['ownership_started_at'], COST, LOT), 'epoch and cost basis untouched'

    restored.manage()

    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)], (
        "the strategy's close goes out once the stop is tied: stop cancelled first, then the lot sold")
    assert restored.broker.own(*ALPHA) == 0.0 and executor.state.open_position(*ALPHA) is None


def test_the_adopt_alone_sends_nothing_and_leaves_the_stop_working_as_the_holdings_own(restored):
    executor, _holding = _the_state(restored)

    executor.adopt_legacy_holding(*ALPHA, None)
    restored.manage(3)

    assert restored.sent == [] and sorted(restored.broker.active_stops) == [900]
    assert restored.blocks() == {'PROTECTIVE': ('WORKING', 'none')}


# ── 3. a recorded stop that already filled: its fill is booked ───────────────

def test_the_adopt_ties_a_recorded_stop_that_already_filled_and_its_fill_is_booked(restored):
    executor, _holding = _the_state(restored)
    restored.broker.fill_stop(900)
    restored.manage()
    assert executor.state.open_position(*ALPHA)['quantity'] == LOT, 'before the adopt the holding is stuck OPEN'
    assert restored.broker.broker.get(WDS.conId, 0.0) == 0.0 and restored.sent == [], 'and no stop is placed over it'

    adopted = executor.adopt_legacy_holding(*ALPHA, None)

    assert adopted['adopted_stop'] == dict(order_id=900, quantity=LOT, filled=LOT, status='Filled', trigger=None)
    assert executor.state.open_position(*ALPHA) is None, "the stop's fill is booked: the holding is closed"
    assert restored.protective()['status'] == 'FILLED'
    restored.manage()
    assert restored.sent == [], 'nothing is sent for a holding the stop already sold'


def test_the_operators_close_of_a_holding_whose_recorded_stop_already_filled_books_the_fill(restored):
    executor, _holding = _the_state(restored)
    restored.broker.fill_stop(900)
    restored.manage()

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert report['status'] == 'CLOSED' and report['order_ids'] == [] and '900' in report['detail']
    assert executor.state.open_position(*ALPHA) is None and restored.sent == []


# ── 4. what the adopt refuses, and that a refusal writes nothing ─────────────

def _refused(restored, match, avg_cost=None):
    executor = restored.executor

    def written():
        stop = restored.protective()
        return stop['status'], stop['payload'], executor.state.open_position(*ALPHA), list(restored.broker.sent)

    before = written()
    with pytest.raises(AutoExecutionError, match=match):
        executor.adopt_legacy_holding(*ALPHA, avg_cost)
    assert written() == before, 'a refused adoption wrote or sent something'
    assert restored.protective()['payload']['attribution_unresolved'] is True


def test_the_adopt_is_refused_when_the_stops_size_does_not_fit_the_holding(restored):
    _the_state(restored)
    restored.broker.active_stops[900]['quantity'] = 100.0
    _refused(restored, 'is for 100, not the 140 attributed .* its size does not fit')


@pytest.mark.parametrize('trigger', [COST, COST + 5.0])
def test_the_adopt_is_refused_when_the_stops_trigger_is_not_below_the_holdings_cost(restored, trigger):
    _the_state(restored)
    restored.broker.active_stops[900]['aux_price'] = trigger
    _refused(restored, 'its trigger does not fit')


def test_the_adopt_is_refused_when_the_trigger_of_a_working_stop_cannot_be_read(restored, monkeypatch):
    _the_state(restored)
    monkeypatch.setattr(restored.broker, 'working_order_trigger', lambda order_id: None)
    _refused(restored, 'trigger of the recorded protective order 900 cannot be read')


def test_the_adopt_is_refused_with_a_cost_basis(restored):
    _the_state(restored)
    _refused(restored, '--avg-cost is refused for alpha/', avg_cost=101.0)


def test_the_adopt_is_refused_on_an_incomplete_order_read(restored):
    _the_state(restored)
    restored.broker.complete = False
    _refused(restored, 'incomplete')


def test_the_adopt_is_refused_when_the_account_holds_less_than_is_attributed(restored):
    _the_state(restored)
    restored.broker.manual_trade(WDS.conId, -40.0)
    _refused(restored, 'less than the 140 attributed')


def test_the_adopt_is_refused_for_a_stop_the_holdings_row_does_not_record(restored):
    """Another working stop of the strategy for the instrument is not the
    recorded one: nothing ties it, whatever its size and trigger."""
    executor, _holding = _the_state(restored)
    executor.state.set_protective(*ALPHA, 777)
    before = restored.protective()['payload']
    with pytest.raises(AutoExecutionError, match='already has ownership epoch'):
        executor.adopt_legacy_holding(*ALPHA, None)
    assert restored.protective()['payload'] == before and before['attribution_unresolved'] is True


# ── 5. after a restore only ──────────────────────────────────────────────────

def test_with_no_restore_record_beside_the_database_every_refusal_of_today_stands(restored):
    (restored.data / RESTORE_MARKER).unlink()
    executor = restored.start()
    holding = executor.state.open_position(*ALPHA)
    assert 'attribution unresolved' in restored.blocks()['PROTECTIVE'][1]

    with pytest.raises(AutoExecutionError) as refusal:
        executor.adopt_legacy_holding(*ALPHA, None)
    assert str(refusal.value) == f'alpha/{WDS.conId} already has ownership epoch {holding["ownership_epoch"]}'

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')
    restored.manage()
    assert report['status'] == 'PENDING' and report['order_ids'] == [] and restored.sent == []

    restored.broker.cancelled_stops[900] = restored.broker.active_stops.pop(900)
    restored.manage(4)
    assert restored.sent == [] and not restored.broker.active_stops, 'and nothing is repaired'
    assert restored.protective()['payload']['attribution_unresolved'] is True


def test_an_acknowledged_restore_is_still_a_restore_record(restored):
    acknowledge_restore_marker(restored.data, 'reconciled against the broker')
    assert not (restored.data / RESTORE_MARKER).exists()
    assert [path.name for path in restored.data.iterdir() if path.name.startswith(ACKNOWLEDGED_MARKER_PREFIX)]
    executor = restored.start()

    adopted = executor.adopt_legacy_holding(*ALPHA, None)

    assert adopted['adopted_stop']['order_id'] == 900 and restored.blocks() == {'PROTECTIVE': ('WORKING', 'none')}


# ── 6. protective repair once the recorded stop is gone ──────────────────────

def test_a_recorded_stop_cancelled_at_the_broker_is_replaced_on_the_next_management_pass(restored):
    executor, holding = _the_state(restored)
    restored.broker.cancelled_stops[900] = restored.broker.active_stops.pop(900)     # by hand, at the broker

    restored.manage(1)

    assert restored.sent == [('stop', 'SELL', LOT, 901)], 'SELL STP 140, as on the inventory-first tree'
    assert restored.broker.sent[-1]['stop_price'] == TRIGGER
    assert sorted(restored.broker.active_stops) == [901]
    assert executor.state.open_position(*ALPHA)['protective_order_id'] == 901
    old = restored.protective(900)
    assert (old['status'], restored.protective(901)['status']) == ('CANCELLED', 'WORKING')
    assert old['payload']['adopted_by_attestation'].startswith('restored-stop-ended-unfilled:')
    assert old['payload']['ownership_epoch'] == holding['ownership_epoch']
    restored.manage(3)
    assert restored.sent == [('stop', 'SELL', LOT, 901)], 'one replacement, no churn'


def test_a_recorded_stop_cancelled_at_the_broker_lets_the_strategys_waiting_close_go_out(restored):
    executor, _holding = _the_state(restored)
    restored.strategy_sells()
    assert restored.sent == []
    restored.broker.cancelled_stops[900] = restored.broker.active_stops.pop(900)

    restored.manage()

    assert restored.sent == [('order', 'SELL', LOT, 1001)], 'nothing is left to wait behind'
    assert executor.state.open_position(*ALPHA) is None and not restored.broker.active_stops


def test_a_recorded_stop_that_filled_is_not_repaired_over(restored):
    """Its fill is the holding's to book, and booking it is the attested
    adopt's: until then nothing is placed (a new stop would protect shares
    the stop already sold)."""
    executor, _holding = _the_state(restored)
    restored.broker.manual_trade(WDS.conId, 500.0)       # the operator's own shares of the same instrument
    restored.broker.fill_stop(900)

    restored.manage(4)

    assert restored.sent == [] and not restored.broker.active_stops
    assert restored.protective()['payload']['attribution_unresolved'] is True
    assert executor.state.open_position(*ALPHA)['quantity'] == LOT


def test_an_incomplete_read_never_releases_a_recorded_stop(restored):
    executor, _holding = _the_state(restored)
    restored.broker.cancelled_stops[900] = restored.broker.active_stops.pop(900)
    restored.broker.complete = False

    restored.manage(3)

    assert restored.sent == [] and restored.protective()['payload']['attribution_unresolved'] is True


def test_a_recorded_stop_that_partly_filled_and_was_cancelled_has_its_fill_booked_and_the_rest_protected(restored):
    """The inventory-first tree's rows (measured on 9e1b0fd1): the 50 the
    stop sold are booked, SELL STP 90 (order 901) is placed on the next
    management pass, and the strategy's close then cancels 901 and sells 90.
    Left to the attested adopt, 90 shares sat with no stop at all."""
    executor, holding = _the_state(restored)
    restored.broker.partly_fill_stop_then_cancel(900, 50.0)

    restored.manage(1)

    assert restored.sent == [('stop', 'SELL', 90.0, 901)], 'a stop for what is left, on the first pass'
    position = executor.state.open_position(*ALPHA)
    assert (position['quantity'], position['protective_order_id']) == (90.0, 901)
    assert position['ownership_epoch'] == holding['ownership_epoch']
    assert {oid: stop['quantity'] for oid, stop in restored.broker.active_stops.items()} == {901: 90.0}
    assert restored.broker.broker[WDS.conId] == 90.0
    old = restored.protective(900)
    assert (old['status'], old['payload']['cumulative_filled']) == ('CANCELLED', 50.0)
    assert old['payload']['adopted_by_attestation'].startswith('restored-stop-cancelled-after-fill:')
    assert restored.blocks()['PROTECTIVE'] == ('WORKING', 'none')
    restored.manage(3)
    assert restored.sent == [('stop', 'SELL', 90.0, 901)], 'one replacement, no churn'

    restored.strategy_sells()
    restored.manage()

    assert restored.sent == [('stop', 'SELL', 90.0, 901), ('cancel', None, None, 901),
                             ('order', 'SELL', 90.0, 1001)], "and the strategy's close is not held"
    assert restored.broker.broker.get(WDS.conId, 0.0) == 0.0 and executor.state.open_position(*ALPHA) is None


def test_a_cancelled_stop_whose_fill_is_not_known_is_never_released(restored, monkeypatch):
    executor, _holding = _the_state(restored)
    restored.broker.partly_fill_stop_then_cancel(900, 50.0)
    reported = restored.broker.trades

    def fill_not_known():
        frame = reported()
        frame['fillQuantityKnown'] = frame['orderId'] != 900
        return frame

    monkeypatch.setattr(restored.broker, 'trades', fill_not_known)

    restored.manage(3)

    assert restored.sent == [] and restored.protective()['payload']['attribution_unresolved'] is True
    assert executor.state.open_position(*ALPHA)['quantity'] == LOT


# ── 7. an operator's close that could not be sent at once is retried ─────────

def test_an_operators_close_asked_during_an_incomplete_read_is_sent_on_the_first_complete_pass(restored):
    """Measured on both trees: the inventory-first tree answers PENDING and
    management sends cancel 900 + SELL 140 (order 1001); here nothing was sent
    by any pass until a SECOND close was asked for."""
    executor, _holding = _the_state(restored)
    restored.broker.complete = False

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert report['status'] == 'PENDING' and report['order_ids'] == [] and restored.sent == []
    assert 'retried every management pass' in report['detail']
    restored.manage(2)
    assert restored.sent == [] and sorted(restored.broker.active_stops) == [900], 'nothing on an incomplete read'

    restored.broker.complete = True
    restored.manage(1)

    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)], (
        'the first pass with a complete read sends the close, with no second request')
    assert restored.broker.own(*ALPHA) == 0.0 and executor.state.open_position(*ALPHA) is None
    assert restored.protective()['payload']['adopted_by_attestation'].startswith('operator-close:')
    restored.manage(3)
    assert len(restored.sent) == 2, 'once'


def test_an_operators_close_asked_while_the_order_rows_are_not_reported_is_sent_once_they_are(restored):
    executor, _holding = _the_state(restored)
    restored.broker.report_orders = False

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert report['status'] == 'PENDING' and restored.sent == []
    restored.broker.report_orders = True
    restored.manage(1)

    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)]
    assert restored.broker.own(*ALPHA) == 0.0 and executor.state.open_position(*ALPHA) is None


def test_an_operators_close_that_was_waiting_books_a_recorded_stop_that_filled_meanwhile(restored):
    executor, _holding = _the_state(restored)
    restored.broker.complete = False
    assert executor._operator_close_on_worker(*ALPHA, 'mmr close')['status'] == 'PENDING'
    restored.broker.fill_stop(900)
    restored.broker.complete = True

    restored.manage()

    assert executor.state.open_position(*ALPHA) is None, "the stop's fill is booked: nothing is left to close"
    assert restored.sent == [] and restored.protective()['status'] == 'FILLED'
    assert 'CLOSE' not in restored.blocks(), 'and the close is not left waiting on a holding that is gone'


def test_a_second_close_after_the_recorded_stop_filled_is_answered_closed_and_not_refused(restored):
    """The tie is then made by the replay inside the second request (the
    first request is still outstanding), not by the request's own attempt:
    the answer is CLOSED with what was booked - a refusal here would stop a
    full `mmr close` before its direct part."""
    executor, _holding = _the_state(restored)
    restored.broker.complete = False
    assert executor._operator_close_on_worker(*ALPHA, 'mmr close')['status'] == 'PENDING'
    restored.broker.fill_stop(900)
    restored.broker.complete = True

    report = executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert (report['status'], report['quantity'], report['order_ids']) == ('CLOSED', 0.0, [])
    assert report['tied_stop'] == dict(order_id=900, quantity=LOT, filled=LOT, status='Filled')
    assert executor.state.open_position(*ALPHA) is None and restored.sent == []


def test_the_strategys_own_waiting_close_is_not_what_gets_the_tie_retried(restored):
    """Only the operator's request does: the strategy's close waits for the
    attested adopt (the owner's answer), pass after pass."""
    executor, _holding = _the_state(restored)
    restored.strategy_sells()

    restored.manage(4)

    assert restored.sent == [] and sorted(restored.broker.active_stops) == [900]
    assert restored.protective()['payload']['attribution_unresolved'] is True
    assert not any(intent['payload'].get('operator_close_requested')
                   for intent in executor.intents.all(strategy='alpha', conid=WDS.conId, kind='CLOSE'))


def test_an_operators_close_that_is_sent_at_once_writes_no_request_on_the_journal(restored):
    executor, _holding = _the_state(restored)

    executor._operator_close_on_worker(*ALPHA, 'mmr close')

    assert not any(intent['payload'].get('operator_close_requested')
                   for intent in executor.intents.all(strategy='alpha', conid=WDS.conId, kind='CLOSE'))


# ── 8. a full `mmr close` sells the whole position ───────────────────────────

class _Service:
    """What ``MMR`` reaches over RPC, answered by this executor as
    strategy_service answers it, and the trader's ``place_order_simple``."""

    def __init__(self, executor):
        self.executor, self.direct = executor, []

    def rpc(self, **kwargs):
        return self

    def list_strategy_holdings(self, conid=None):
        return [dict(strategy=str(row['strategy_name']), conid=int(row['conid']), quantity=float(row['quantity']),
                     protective_order_id=row.get('protective_order_id'))
                for row in self.executor.managed_positions() if conid is None or int(row['conid']) == int(conid)]

    def close_strategy_holding(self, strategy, conid, reason=''):
        return SuccessFail.success(obj=self.executor._operator_close_on_worker(strategy, int(conid), reason))

    def place_order_simple(self, **kwargs):
        self.direct.append((kwargs['action'], kwargs['quantity'], kwargs['market_order']))
        return SuccessFail.success(obj=None)


def _full_mmr_close(restored):
    """``mmr close WDS``: the real ``MMR.close_position`` for the whole
    position the account reports. Returns (the result, the direct orders)."""
    service = _Service(restored.executor)
    service.is_setup = True
    mmr = MMR.__new__(MMR)
    mmr._client = service
    mmr._contract_by_conid = {WDS.conId: WDS}
    mmr._contract_map = {}
    result = mmr.close_position('WDS', con_id=WDS.conId, _pos_size=restored.broker.broker.get(WDS.conId, 0.0))
    return result, service.direct


def test_a_full_mmr_close_sells_the_operators_own_shares_when_the_recorded_stop_had_sold_the_lot(restored):
    """Inventory-first tree: no holder, direct SELL 500, flat. Here the
    listing still said 140 (the stop's fill was not booked yet), the executor
    booked it and answered CLOSED 0 - and 140 was subtracted all the same:
    direct SELL 360, 140 shares left held after a full close."""
    executor, _holding = _the_state(restored)
    restored.broker.manual_trade(WDS.conId, 500.0)       # the operator's own shares of the same instrument
    restored.broker.fill_stop(900)
    restored.manage()
    assert restored.broker.broker[WDS.conId] == 500.0 and executor.state.open_position(*ALPHA)['quantity'] == LOT

    result, direct = _full_mmr_close(restored)

    assert result.is_success() and direct == [('SELL', 500.0, True)], 'the whole position, as asked'
    report, = result.strategy_closes
    assert (report['status'], report['quantity'], report['order_ids']) == ('CLOSED', 0.0, [])
    assert report['tied_stop'] == dict(order_id=900, quantity=LOT, filled=LOT, status='Filled')
    assert executor.state.open_position(*ALPHA) is None and restored.sent == []


def test_a_full_mmr_close_sells_the_whole_position_when_the_recorded_stop_had_sold_a_part(restored):
    """The tie is made by the close itself (no management pass has run since
    the stop sold 50 and was cancelled): the executor sells the 90 that are
    left in the strategy's name and the direct part is 590 - 90, not 590 - 140."""
    executor, _holding = _the_state(restored)
    restored.broker.manual_trade(WDS.conId, 500.0)
    restored.broker.partly_fill_stop_then_cancel(900, 50.0)
    assert restored.broker.broker[WDS.conId] == 590.0

    result, direct = _full_mmr_close(restored)

    assert result.is_success() and direct == [('SELL', 500.0, True)]
    report, = result.strategy_closes
    assert (report['status'], report['quantity'], report['order_ids']) == ('SUBMITTED', 90.0, [1001])
    assert report['tied_stop'] == dict(order_id=900, quantity=LOT, filled=50.0, status='Cancelled')
    assert restored.sent == [('order', 'SELL', 90.0, 1001)]
    assert restored.broker.broker[WDS.conId] == 500.0, 'what is left is exactly what the direct order sells'
    assert executor.state.open_position(*ALPHA) is None


def test_a_full_mmr_close_after_management_booked_the_part_fill_is_the_inventory_first_trees(restored):
    """The inventory-first tree's rows: SELL STP 90 (901) by management, then
    the close cancels 901, sells 90 in the strategy's name and 500 directly."""
    executor, _holding = _the_state(restored)
    restored.broker.manual_trade(WDS.conId, 500.0)
    restored.broker.partly_fill_stop_then_cancel(900, 50.0)
    restored.manage(3)

    result, direct = _full_mmr_close(restored)

    assert result.is_success() and direct == [('SELL', 500.0, True)]
    report, = result.strategy_closes
    assert (report['status'], report['quantity'], report['order_ids']) == ('SUBMITTED', 90.0, [1001])
    assert 'tied_stop' not in report, 'nothing was tied by this close: the listing was already right'
    assert restored.sent == [('stop', 'SELL', 90.0, 901), ('cancel', None, None, 901), ('order', 'SELL', 90.0, 1001)]


def test_a_full_mmr_close_of_a_working_recorded_stop_is_sized_from_the_listing_as_before(restored):
    executor, _holding = _the_state(restored)
    restored.broker.manual_trade(WDS.conId, 500.0)

    result, direct = _full_mmr_close(restored)

    assert result.is_success() and direct == [('SELL', 500.0, True)]
    report, = result.strategy_closes
    assert (report['status'], report['quantity'], report['order_ids']) == ('SUBMITTED', LOT, [1001])
    assert 'tied_stop' not in report, 'a tie that booked no fill changes nothing in the reply'
    assert restored.sent == [('cancel', None, None, 900), ('order', 'SELL', LOT, 1001)]


@pytest.mark.parametrize('report, took', [
    (dict(quantity=90.0, tied_stop=dict(filled=50.0)), 90.0),
    (dict(quantity=0.0, tied_stop=dict(filled=140.0)), 0.0),
    (dict(quantity=90.0), 140.0),                                    # no tie: the listing, as always
    (dict(quantity=90.0, tied_stop=dict(filled=0.0)), 140.0),        # a tie that booked nothing
    (dict(quantity=150.0, tied_stop=dict(filled=50.0)), 140.0),      # a tie cannot have grown the holding
    (dict(quantity=None, tied_stop=dict(filled=50.0)), 140.0),
    (dict(quantity=float('nan'), tied_stop=dict(filled=50.0)), 140.0),
    (dict(quantity=90.0, tied_stop=dict(filled=float('nan'))), 140.0),
    (dict(quantity=90.0, tied_stop='900'), 140.0),
    (None, 140.0),
])
def test_what_the_executor_took_is_the_listing_unless_its_tie_booked_a_fill(report, took):
    assert MMR._quantity_the_executor_took(dict(strategy='alpha', quantity=140.0), report) == took


def test_the_marker_of_this_state_says_the_journal_was_copied_first(restored):
    marker = json.loads((restored.data / RESTORE_MARKER).read_text())
    assert marker['journal_copied_first'] is True
