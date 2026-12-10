"""One snapshot is two copies, and a fill can land between them.

BUG-81 / gap G108 (X06-D07, D49, D50; X06 property 1). ``run_backup`` copies
the databases one after another in name order: ``mmr.duckdb`` (the executor's
inventory, its fill checkpoints, the proposals) FIRST, then
``mmr.duckdb.execution.sqlite3`` (the intent journal). Each copy is
consistent; the pair is not a transaction. The executor's recovery is written
for the opposite skew - "the inventory commits before the journal says so" -
so a snapshot whose two copies straddle an executor open restores as:

* an OPEN intent the journal calls FILLED whose fill is in no inventory: a
  FILLED intent is never read again, so the shares at the broker have no
  owner, no stop management and no exit, and the next BUY opens on top; or
* a SUBMITTING intent with no proposal row: once the broker's history no
  longer reports the order it is released as "never submitted" - while its
  order executed.

The nightly job fires on a minute boundary (22:17:00 New York), the instant a
one-minute ASX bar completes, and the backup's own read lock holds the DuckDB
writes back until that copy ends: exactly the writes that then land in between.

THE PROPERTY (judged against the broker's record of what the strategy's order
bought): restoring ONE snapshot and restarting never leaves those shares
without their attribution - or without the restart naming the open it cannot
account for - and never releases an intent as never-submitted when its order
executed. Strict xfails naming BUG-81, on one real ``run_backup`` with the
executor's open between its two copies, the real ``restore_snapshot`` and a
restarted executor. Copy order, or a consistency stamp across the pair, is
the owner's decision 17.

PINNED AS TODAY'S BEHAVIOUR (they pass): the order of the two copies, each
order's restart outcome on a hand-built pair, and the rule the first outcome
rests on - a FILLED intent is not read again.

Real ``AutoExecutor``, real DuckDB + SQLite, real ``ProposalStore``, the real
backup and restore; the broker is the ``AccountBroker`` fake.
"""
from __future__ import annotations

import threading
from pathlib import Path

import pytest

from stale_state_support import (
    AMD, WDS, AccountBroker, Clock, executor_environment, signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills
from trader.data import db_backup
from trader.data.db_backup import (
    RESTORE_MARKER, backup_database, backup_sqlite_database, restore_snapshot, run_backup)
from trader.objects import Action

INVENTORY, JOURNAL = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'
LOT = 140.0
BUG_81 = 'BUG-81: one snapshot copies the inventory before the intent journal; a fill between the two copies '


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


def _backup_with_an_event_between_the_copies(site, monkeypatch, between):
    """ONE real run_backup. ``between`` runs when the first database has been
    copied and the second has not (run_backup hashes each copy right after
    making it, which is the only thing it does between the two)."""
    hashed = []
    real_sha256 = db_backup._sha256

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
    assert summary['complete'] is True and len(hashed) == 2
    return summary, hashed


def _restore_and_restart(site, summary):
    stop_executor(site.executor)
    restored = site.tmp_path / 'restored'
    restore_snapshot(summary['dir'], restored)
    assert (restored / RESTORE_MARKER).exists()
    return site.restart_on(restored)


# ---------------------------------------------------------------------------
# The property (strict xfails).
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=BUG_81 + 'is FILLED in the restored journal and attributed to nobody')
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
    # blocks, so the shares are not silently nobody's. Which of the two is the
    # owner's decision 17; today it is neither.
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


@pytest.mark.xfail(strict=True, reason=BUG_81 + 'of an open in flight is released as never submitted although it executed')
def test_an_open_in_flight_between_the_two_copies_is_never_released_as_never_submitted(
        site, monkeypatch):
    """The first copy is done; the executor claims its OPEN intent and is
    inside propose() when the second copy is taken; then the proposal is
    written, approved and filled. By the time the snapshot is restored the
    broker's history no longer reports the entry order."""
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


# ---------------------------------------------------------------------------
# Today's behaviour, by name.
# ---------------------------------------------------------------------------

def test_today_one_backup_copies_the_inventory_before_the_intent_journal(site, monkeypatch):
    """The order BUG-81 rests on, observed on one real run_backup three ways:
    the copies as they are made, the manifest, and which side of the pair an
    event between the two copies ends up on. Reversing it changes the restart
    outcome of every such snapshot (below); it is a decision, not a detail."""
    summary, order = _backup_with_an_event_between_the_copies(site, monkeypatch, site.buy)
    assert order == [INVENTORY, JOURNAL]
    assert [item['db'] for item in summary['databases']] == [INVENTORY, JOURNAL]

    restarted = _restore_and_restart(site, summary)
    intents = [(intent['kind'], intent['status'], intent['payload'].get('cumulative_filled'))
               for intent in restarted.intents.all()]
    assert ('OPEN', 'FILLED', LOT) in intents, 'the journal copy is the later one: it has the fill'
    assert restarted.state.open_position('alpha', WDS.conId) is None, 'the inventory copy is the earlier one'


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


def test_today_inventory_first_a_fill_in_between_belongs_to_nobody_and_the_next_buy_doubles_it(site):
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
