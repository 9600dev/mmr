"""One snapshot is two copies, and a fill can land between them.

BUG-81 / gap G108 (X06-D07, D49, D50; X06 property 1). ``run_backup`` copies
the databases one after another. Each copy is consistent; the pair is not a
transaction. Until the owner's decision 10 (17iv: "snapshots copy the order
journal first") the order was the names': ``mmr.duckdb`` (the executor's
inventory, its fill checkpoints, the proposals) FIRST, then
``mmr.duckdb.execution.sqlite3`` (the intent journal). The executor's recovery
is written for the opposite skew - "the inventory commits before the journal
says so" - so a snapshot whose two copies straddled an executor open restored
as:

* an OPEN intent the journal calls FILLED whose fill is in no inventory: a
  FILLED intent is never read again, so the shares at the broker had no
  owner, no stop management and no exit, and the next BUY opened on top; or
* a SUBMITTING intent with no proposal row: once the broker's history no
  longer reports the order it was released as "never submitted" - while its
  order executed.

The nightly job fires on a minute boundary (22:17:00 New York), the instant a
one-minute ASX bar completes, and the backup's own read lock holds the DuckDB
writes back until that copy ends: exactly the writes that then land in between.

THE PROPERTY (judged against the broker's record of what the strategy's order
bought): restoring ONE snapshot and restarting never leaves those shares
without their attribution - or without the restart naming the open it cannot
account for - and never releases an intent as never-submitted when its order
executed. It holds since ``run_backup`` copies the journal BEFORE the
inventory (``db_backup._copy_order``): on one real ``run_backup`` with the
executor's open between its two copies, the real ``restore_snapshot`` and a
restarted executor.

WHAT THE JOURNAL-FIRST ORDER COSTS, pinned beside it: the restored journal
predates the stop (and, for an open in flight, the fill), so the holding's
stop is adopted with its attribution unresolved and the STRATEGY's own exit
waits for an operator (`mmr strategies adopt`, or `mmr strategies
resolve-intent` for an entry the journal copy caught mid-flight). Named, never
silent; the stop it had goes on working at the broker meanwhile. In the fill
case the inventory-first order had no exit to send at all. In its neighbour it
had: a holding that is in both copies and whose stop is placed (or re-placed)
between them. Inventory first, the restored journal knew that stop and the
strategy's close went out; journal first, the same close waits for `mmr
strategies adopt`
(test_a_stop_placed_between_the_two_copies_of_a_holding_both_copies_hold_...).

WHAT DOES NOT WAIT (the owner's answer to Q13, 2026-12-15: "A full `mmr close`
is sent directly, without it"): an operator's full close routed through the
executor. With the holding restored, its stop on record and no entry still
being resolved, that close is sent - the recorded stop cancelled, the lot sold
- as the inventory-first order sent it. What releases the strategy's own
close, and what happens once the recorded stop is gone, is
tests/test_restored_stop_release.py.

ALSO PINNED (they pass): each order's restart outcome on a hand-built pair -
what copying one lost file back by hand still produces - and the rule the
inventory-first outcome rests on: a FILLED intent is not read again.

Real ``AutoExecutor``, real DuckDB + SQLite, real ``ProposalStore``, the real
backup and restore; the broker is the ``AccountBroker`` fake.
"""
from __future__ import annotations

import threading
from pathlib import Path

import pytest

from stale_state_support import (
    AMD, WDS, AccountBroker, Clock, FakeResult, executor_environment, signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills
from trader.data import db_backup
from trader.data.db_backup import (
    RESTORE_MARKER, backup_database, backup_sqlite_database, restore_snapshot, run_backup)
from trader.objects import Action

INVENTORY, JOURNAL = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'
LOT = 140.0


class Site:
    """A data directory with a running executor, and the account behind it."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp_path = tmp_path
        self.clock = Clock()
        executor_environment(monkeypatch, self.clock, protective_pct='8')
        self.data = tmp_path / 'data'
        self.data.mkdir()
        self.broker = AccountBroker(marker_dir=self.data)
        self.broker.manual_trade(AMD.conId, 60.0)           # the operator's, another instrument
        self.executor = start_executor(self.data / INVENTORY, self.broker)
        assert sorted(path.name for path in self.data.iterdir()
                      if path.suffix in ('.duckdb', '.sqlite3')) == [INVENTORY, JOURNAL]

    def buy(self, strategy='alpha', conid=WDS.conId, quantity=LOT):
        self.executor._process_signal(signal(strategy, conid, Action.BUY, self.clock.next_bar(),
                                             quantity=quantity))

    def sell(self, strategy='alpha', conid=WDS.conId):
        self.executor._process_signal(signal(strategy, conid, Action.SELL, self.clock.next_bar()))

    def restart_on(self, directory):
        """strategy_service starts on ``directory`` (after the old one stopped)."""
        self.data = Path(directory)
        self.broker.marker_dir = self.data
        self.executor = start_executor(self.data / INVENTORY, self.broker)
        age_opening_fills(self.executor)
        self.executor.manage_positions()
        return self.executor

    def close(self):
        stop_executor(self.executor)


@pytest.fixture
def site(tmp_path, monkeypatch):
    built = Site(tmp_path, monkeypatch)
    yield built
    built.close()


def _backup_with_an_event_between_the_copies(site, monkeypatch, between, before=None):
    """ONE real run_backup. ``between`` runs when the first database has been
    copied and the second has not (run_backup hashes each copy right after
    making it, which is the only thing it does between the two). ``before``
    runs inside run_backup as well: it has listed the databases and copied
    none."""
    hashed = []
    real_sha256 = db_backup._sha256
    real_database_files = db_backup._database_files
    listed = []

    def list_then_the_world_moves(directory):
        files = real_database_files(directory)
        listed.append(directory)
        if before is not None and len(listed) == 1:
            before()
        return files

    monkeypatch.setattr(db_backup, '_database_files', list_then_the_world_moves)

    def sha256_then_the_world_moves(path):
        digest = real_sha256(path)
        hashed.append(Path(path).name)
        if len(hashed) == 1:
            between()
        return digest

    monkeypatch.setattr(db_backup, '_sha256', sha256_then_the_world_moves)
    try:
        summary = run_backup(site.data, site.tmp_path / 'backups', name='nightly')
    finally:
        monkeypatch.setattr(db_backup, '_sha256', real_sha256)
        monkeypatch.setattr(db_backup, '_database_files', real_database_files)
    assert summary['complete'] is True and len(hashed) == 2
    return summary, hashed


def _restore_and_restart(site, summary):
    stop_executor(site.executor)
    restored = site.tmp_path / 'restored'
    restore_snapshot(summary['dir'], restored)
    assert (restored / RESTORE_MARKER).exists()
    return site.restart_on(restored)


# ---------------------------------------------------------------------------
# The property.
# ---------------------------------------------------------------------------

def test_a_fill_between_the_two_copies_of_one_snapshot_is_still_attributed_after_the_restore(
        site, monkeypatch):
    summary, _order = _backup_with_an_event_between_the_copies(site, monkeypatch, site.buy)
    assert site.broker.own('alpha', WDS.conId) == LOT
    assert site.executor.state.open_position('alpha', WDS.conId)['quantity'] == LOT

    restarted = _restore_and_restart(site, summary)

    # Judged against the broker's record of what the strategy's order bought.
    # Either outcome satisfies the property (gap G108): the shares are
    # attributed, or the restart NAMES the open whose fill it cannot find - the
    # intent is listed for the operator (`mmr strategies intents`) with what it
    # blocks, so the shares are not silently nobody's. The owner's decision 10
    # (17iv) gives the first: the journal is copied first, so the inventory
    # copy - the later one - has the fill.
    bought = site.broker.own('alpha', WDS.conId)
    holding = restarted.state.open_position('alpha', WDS.conId)
    attributed = holding['quantity'] if holding else 0.0
    listed = {row['intent_id']: row for row in restarted.list_execution_intents(active_only=True)}
    named = [intent['intent_id'] for intent in restarted.intents.all(strategy='alpha', conid=WDS.conId, kind='OPEN')
             if listed.get(intent['intent_id'], {}).get('blocking', 'none') != 'none']
    assert attributed == bought or named, (
        f"the strategy's order bought {bought:g}; after the restore {attributed:g} are attributed and no "
        f'open is named for the rest: '
        f'{[(i["kind"], i["status"], i["payload"].get("cumulative_filled")) for i in restarted.intents.all()]}')


def test_an_open_in_flight_between_the_two_copies_is_never_released_as_never_submitted(
        site, monkeypatch):
    """The first copy is done; the executor claims its OPEN intent and is
    inside propose() when the second copy is taken; then the proposal is
    written, approved and filled. By the time the snapshot is restored the
    broker's history no longer reports the entry order.

    It holds because the first copy is the JOURNAL's: it predates the intent,
    so the restored journal has no SUBMITTING intent to release. (With the
    inventory copied first the journal copy - the later one - held a
    SUBMITTING intent with no proposal row behind it, and that was released.)
    The second copy, the inventory's, is taken while the open is inside
    propose(): it predates the proposal and the fill, so the restored pair is
    the state before the open, and the shares the order bought after the
    snapshot are the gap every restore reconciles against the broker (the
    marker). The case in which the journal copy does hold a SUBMITTING intent
    is the mirrored one, below."""
    entered, release = threading.Event(), threading.Event()
    propose = site.broker.propose

    def propose_after_the_second_copy(**kwargs):
        entered.set()
        assert release.wait(30)
        return propose(**kwargs)

    monkeypatch.setattr(site.broker, 'propose', propose_after_the_second_copy)
    worker = threading.Thread(target=site.buy)

    def the_open_starts():
        worker.start()
        assert entered.wait(30)

    summary, _order = _backup_with_an_event_between_the_copies(site, monkeypatch, the_open_starts)
    release.set()
    worker.join(30)
    assert not worker.is_alive() and site.broker.own('alpha', WDS.conId) == LOT
    executed = {row['intent_id'] for row in site.broker.executions}
    site.broker.accepted.clear()            # outside IB's execution-history window by now

    restarted = _restore_and_restart(site, summary)

    released = [(intent['intent_id'], intent['payload'].get('never_submitted_proof'))
                for intent in restarted.intents.all(kind='OPEN')
                if intent['payload'].get('never_submitted') and intent['intent_id'] in executed]
    assert not released, f'released as never submitted, but the broker executed it: {released}'


def test_an_open_in_flight_while_the_journal_is_copied_waits_for_the_operator_and_is_never_released(
        site, monkeypatch):
    """The mirrored case, and its END STATE. The executor has claimed its OPEN
    intent and is inside propose() when the JOURNAL is copied (SUBMITTING, no
    order id); the proposal, the order, the fill and the stop are written
    before the INVENTORY is copied. Restored after the broker's day has turned:

    * the restart finds the proposal behind the intent and gives the intent
      its order ids; the broker no longer reports that order, so the intent
      stays UNKNOWN - it is NOT released as never submitted;
    * the holding is attributed (the inventory copy has the fill) and keeps
      the stop it had; the next BUY does not open on top;
    * the strategy's exit, and an operator's close routed through the
      executor, wait: the close asks to cancel an entry order the broker no
      longer has, and returns. The open is named with what it blocks; what
      releases it is `mmr strategies resolve-intent`, not `adopt` alone."""
    entered, release = threading.Event(), threading.Event()
    propose = site.broker.propose

    def propose_after_the_journal_copy(**kwargs):
        entered.set()
        assert release.wait(30)
        return propose(**kwargs)

    monkeypatch.setattr(site.broker, 'propose', propose_after_the_journal_copy)
    worker = threading.Thread(target=site.buy)

    def the_open_starts():
        worker.start()
        assert entered.wait(30)

    def the_open_completes():
        release.set()
        worker.join(30)
        assert not worker.is_alive()

    summary, order = _backup_with_an_event_between_the_copies(
        site, monkeypatch, the_open_completes, before=the_open_starts)
    assert order == [JOURNAL, INVENTORY]
    assert site.broker.own('alpha', WDS.conId) == LOT and sorted(site.broker.active_stops) == [900]
    executed = {row['intent_id'] for row in site.broker.executions}
    site.broker.accepted.clear()            # outside IB's execution-history window by now

    restarted = _restore_and_restart(site, summary)

    entry, = restarted.intents.all(kind='OPEN')
    assert entry['intent_id'] in executed and entry['status'] == 'UNKNOWN'
    assert entry['payload'].get('order_ids') == [1000], 'the restart found the proposal behind the intent'
    assert not entry['payload'].get('never_submitted'), 'released as never submitted, but the broker executed it'
    holding = restarted.state.open_position('alpha', WDS.conId)
    assert holding is not None and holding['quantity'] == LOT == site.broker.own('alpha', WDS.conId)
    assert sorted(site.broker.active_stops) == [900], 'its stop is still the one it placed; no second one'

    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT, 'no second lot'

    site.sell()
    restarted.manage_positions()
    report = restarted._operator_close_on_worker('alpha', WDS.conId, 'flatten')
    restarted.manage_positions()

    assert report['status'] == 'PENDING' and report['order_ids'] == []
    assert site.broker.own('alpha', WDS.conId) == LOT, 'the exit has not been sent'
    assert sorted(site.broker.active_stops) == [900], 'and the stop still protects the lot'
    after_the_restore = site.broker.sent[2:]            # [0], [1]: the entry and its stop, before the snapshot
    assert after_the_restore and {(row['kind'], row['order_id']) for row in after_the_restore} == {('cancel', 1000)}, (
        'the close asks to cancel the entry order the broker no longer has - never the stop, and no order')
    blocks = {row['kind']: (row['status'], row['blocking']) for row in restarted.list_execution_intents()}
    assert blocks['OPEN'] == ('UNKNOWN', 'blocks opens')
    assert blocks['CLOSE'] == ('WAITING', 'blocks opens; exit pending')
    assert 'attribution unresolved' in blocks['PROTECTIVE'][1]


def test_a_stop_placed_between_the_two_copies_of_a_holding_both_copies_hold_leaves_the_strategys_close_waiting_for_adopt(
        site, monkeypatch):
    """The neighbour of the fill case, and the one state in which the
    journal-first order HOLDS BACK an exit that the inventory-first order sent:
    the strategy's own close.

    The entry has filled before the snapshot: the holding and its FILLED open
    are in BOTH copies. Its stop is placed BETWEEN the two copies - here the
    placement was refused at the open and the next management pass heals it;
    the same holds for the stop of an ordinary open that is placed after the
    journal copy, and for a stop re-placed (a pyramid add) between the copies.
    The journal copy (the earlier one) predates the stop; the inventory copy
    has the holding with that stop's id.

    Restored and restarted:

    * the strategy's SELL sends nothing - no order, no cancel: it is a durable
      CLOSE that WAITS, the stop goes on working at the broker and still
      protects the lot, the holding is attributed, and the stop is listed with
      its attribution unresolved and names what releases the close: `mmr
      strategies adopt`;
    * an operator's full close routed through the executor does NOT wait for
      it: the recorded stop is cancelled and the lot is sold.

    MEASURED ON THE INVENTORY-FIRST TREE (9e1b0fd1), same events at the same
    points: the journal copy - then the later one - held the stop's WORKING
    intent, the restart knew the stop as the strategy's own, and the
    strategy's SELL cancelled stop 900 and sent SELL 140 (order 1001); the
    operator's routed close answered SUBMITTED [1001]. So the strategy's own
    close is a difference in what reaches the broker after such a restore, in
    the direction "an exit waits for an operator", and it is inherent in
    copying the journal first. The sentence that accepts it is the owner's
    answer to Q13 (2026-12-15): "After a restore only, the attested `adopt`
    shows the recorded stop and ties it to the position". The operator's close
    is the same answer's "A full `mmr close` is sent directly, without it":
    cancel 900, SELL 140 (order 1001), the rows of the inventory-first tree."""
    place = site.broker.place_protective_order

    def refused(**kwargs):
        refusal = FakeResult(ok=False, error='refused: not submitted')
        refusal.not_submitted = True
        return refusal

    monkeypatch.setattr(site.broker, 'place_protective_order', refused)
    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT and not site.broker.active_stops
    assert site.executor.state.open_position('alpha', WDS.conId)['quantity'] == LOT

    def the_stop_is_placed():
        monkeypatch.setattr(site.broker, 'place_protective_order', place)
        for _ in range(3):
            site.clock.next_bar()
            site.executor.manage_positions()
        assert sorted(site.broker.active_stops) == [900]

    summary, order = _backup_with_an_event_between_the_copies(site, monkeypatch, the_stop_is_placed)
    assert order == [JOURNAL, INVENTORY]
    sent_before_the_restore = len(site.broker.sent)
    assert [row['kind'] for row in site.broker.sent] == ['order', 'stop']

    restarted = _restore_and_restart(site, summary)

    assert [(intent['kind'], intent['status']) for intent in restarted.intents.all(kind='OPEN')] == [
        ('OPEN', 'FILLED')], 'the entry is in both copies'
    holding = restarted.state.open_position('alpha', WDS.conId)
    assert holding is not None and holding['quantity'] == LOT == site.broker.own('alpha', WDS.conId)

    site.sell()                                  # the strategy's exit
    restarted.manage_positions()
    restarted.manage_positions()

    assert site.broker.sent[sent_before_the_restore:] == [], 'nothing is sent after the restore: no order, no cancel'
    assert site.broker.own('alpha', WDS.conId) == LOT == site.broker.broker[WDS.conId], 'the lot is still held'
    assert sorted(site.broker.active_stops) == [900] and not site.broker.cancelled_stops, (
        'the stop is still working and was never cancelled')
    holding = restarted.state.open_position('alpha', WDS.conId)
    assert holding is not None and holding['quantity'] == LOT, 'and the holding is still attributed'
    blocks = {row['kind']: (row['status'], row['blocking']) for row in restarted.list_execution_intents()}
    assert blocks['CLOSE'] == ('WAITING', 'blocks opens; exit pending')
    assert blocks['PROTECTIVE'][0] == 'UNKNOWN'
    assert 'blocks exits' in blocks['PROTECTIVE'][1] and 'attribution unresolved' in blocks['PROTECTIVE'][1]
    assert 'strategies adopt' in blocks['PROTECTIVE'][1], 'the block names what releases it'

    report = restarted._operator_close_on_worker('alpha', WDS.conId, 'flatten')     # a full `mmr close`
    restarted.manage_positions()

    assert report['status'] == 'SUBMITTED' and report['order_ids'] == [1001]
    assert [(row['kind'], row['order_id']) for row in site.broker.sent[sent_before_the_restore:]] == [
        ('cancel', 900), ('order', 1001)], 'what the inventory-first tree sent: the stop cancelled, the lot sold'
    assert site.broker.own('alpha', WDS.conId) == 0.0 and restarted.state.open_position('alpha', WDS.conId) is None


# ---------------------------------------------------------------------------
# The order of the copies, and each order's outcome, by name.
# ---------------------------------------------------------------------------

def test_one_backup_copies_the_intent_journal_before_the_inventory(site, monkeypatch):
    """The order the property rests on (the owner's decision 10, 17iv),
    observed on one real run_backup three ways: the copies as they are made,
    the manifest, and which side of the pair an event between the two copies
    ends up on. Reversing it changes the restart outcome of every such
    snapshot (below); it is a decision, not a detail."""
    summary, order = _backup_with_an_event_between_the_copies(site, monkeypatch, site.buy)
    assert order == [JOURNAL, INVENTORY]
    assert [item['db'] for item in summary['databases']] == [JOURNAL, INVENTORY]

    restarted = _restore_and_restart(site, summary)
    assert restarted.intents.all(kind='OPEN') == [], 'the journal copy is the earlier one: it predates the open'
    holding = restarted.state.open_position('alpha', WDS.conId)
    assert holding is not None and holding['quantity'] == LOT, 'the inventory copy is the later one: it has the fill'
    assert [row['strategy_name'] for row in restarted.managed_positions()] == ['alpha']
    assert sorted(site.broker.active_stops) == [900], 'its stop is still the one it placed; no second one'

    site.buy()                                   # the strategy's next BUY signal
    assert site.broker.own('alpha', WDS.conId) == LOT, 'no second lot'

    # What it costs: the journal that would prove the stop is the strategy's
    # own predates the stop. The strategy's exit waits behind it for an
    # attested adoption.
    site.sell()
    restarted.manage_positions()
    assert site.broker.own('alpha', WDS.conId) == LOT, 'the exit has not been sent'
    assert sorted(site.broker.active_stops) == [900], 'and the stop it waits behind still protects the lot'
    assert [row['kind'] for row in site.broker.sent] == ['order', 'stop'], 'nothing was sent after the restore'
    blocks = {row['kind']: row['blocking'] for row in restarted.list_execution_intents()}
    assert 'attribution unresolved' in blocks['PROTECTIVE'] and 'strategies adopt' in blocks['PROTECTIVE']
    assert blocks['CLOSE'] == 'blocks opens; exit pending'

    # An operator's full close does not wait (the owner's answer to Q13: "A
    # full `mmr close` is sent directly, without it"): the position came back
    # with its stop on record, and the close cancels that stop and sells the
    # lot.
    report = restarted._operator_close_on_worker('alpha', WDS.conId, 'flatten')
    restarted.manage_positions()
    assert report['status'] == 'SUBMITTED' and report['order_ids'] == [1001]
    assert [(row['kind'], row['order_id']) for row in site.broker.sent[2:]] == [('cancel', 900), ('order', 1001)]
    assert site.broker.own('alpha', WDS.conId) == 0.0


def _hand_built_pair(site, first, second):
    """Copy one store, let the strategy open, copy the other: the pair a
    single snapshot would hold if it copied in that order. No restore, no
    marker: this is also what copying one lost file back by hand produces."""
    pair = site.tmp_path / 'pair'
    pair.mkdir()
    copy = {INVENTORY: backup_database, JOURNAL: backup_sqlite_database}
    copy[first](str(site.data / first), str(pair / first))
    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT and sorted(site.broker.active_stops) == [900]
    copy[second](str(site.data / second), str(pair / second))
    stop_executor(site.executor)
    return site.restart_on(pair)


def test_a_pair_copied_by_hand_inventory_first_a_fill_in_between_belongs_to_nobody_and_the_next_buy_doubles_it(site):
    """No longer what a backup does (it copies the journal first): what a pair
    put together by hand in this order, or a snapshot taken before the order
    changed, restarts as."""
    restarted = _hand_built_pair(site, INVENTORY, JOURNAL)
    assert [(intent['kind'], intent['status']) for intent in restarted.intents.all()] == [
        ('OPEN', 'FILLED'), ('PROTECTIVE', 'WORKING')]
    assert restarted.state.open_position('alpha', WDS.conId) is None
    assert restarted.managed_positions() == []
    assert site.broker.broker[WDS.conId] == LOT, 'the shares are at the broker'

    site.buy()                                   # the strategy's next BUY signal

    assert site.broker.own('alpha', WDS.conId) == 2 * LOT
    assert restarted.state.open_position('alpha', WDS.conId)['quantity'] == LOT, 'it knows of one lot'


def test_today_journal_first_a_fill_in_between_is_attributed_and_not_bought_again(site):
    """The other order is not free either. The holding is attributed and is
    not bought again - but the journal that would prove its stop is the
    strategy's own predates the stop, so the stop is adopted with its
    attribution unresolved, and the strategy's exit waits behind it until an
    operator attests (`mmr strategies adopt`). The block is named, not silent."""
    restarted = _hand_built_pair(site, JOURNAL, INVENTORY)
    assert [intent['kind'] for intent in restarted.intents.all(kind='OPEN')] == [], (
        'the journal copy predates the open')
    holding = restarted.state.open_position('alpha', WDS.conId)
    assert holding is not None and holding['quantity'] == LOT
    assert [row['strategy_name'] for row in restarted.managed_positions()] == ['alpha']
    assert sorted(site.broker.active_stops) == [900], 'its stop is still the one it placed; no second one'

    site.buy()
    assert site.broker.own('alpha', WDS.conId) == LOT, 'no second lot'

    site.sell()
    restarted.manage_positions()
    assert site.broker.own('alpha', WDS.conId) == LOT, 'the exit has not been sent'
    assert sorted(site.broker.active_stops) == [900], 'and the stop it waits behind still protects the lot'
    blocks = {row['kind']: row['blocking'] for row in restarted.list_execution_intents()}
    assert 'attribution unresolved' in blocks['PROTECTIVE'] and 'strategies adopt' in blocks['PROTECTIVE']
    assert blocks['CLOSE'] == 'blocks opens; exit pending'


def test_a_filled_intent_is_not_read_again(site):
    """The rule the inventory-first outcome rests on: once an intent is FILLED
    (and priced) the executor never asks the broker about it again - which
    bounds a management pass to the live intents, and is why a FILLED intent
    with no inventory behind it stays that way. OPEN and CLOSE alike."""
    site.buy()
    site.buy(conid=AMD.conId, quantity=30.0)
    site.sell()
    statuses = {(intent['kind'], intent['conid']): (intent['intent_id'], intent['status'])
                for intent in site.executor.intents.all() if intent['kind'] != 'PROTECTIVE'}
    assert {key: status for key, (_id, status) in statuses.items()} == {
        ('OPEN', WDS.conId): 'FILLED', ('CLOSE', WDS.conId): 'FILLED', ('OPEN', AMD.conId): 'FILLED'}
    filled = {intent_id for intent_id, _status in statuses.values()}

    site.broker.snapshot_calls.clear()
    for _ in range(3):
        site.executor.manage_positions()

    reread = [intent_id for intent_id, _order_ids in site.broker.scoped_calls() if intent_id in filled]
    assert reread == [], f'{len(reread)} broker read(s) for intents that are FILLED'
    assert site.broker.snapshot_calls, 'the passes did read the broker (the unscoped snapshot)'
