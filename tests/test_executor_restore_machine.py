"""After a restore the executor must not act on attribution older than the broker.

BUG-80 / gap G82 (X06-D43, X06 property 2). ``restore_snapshot`` publishes a
snapshot's journals and writes ``BROKER_RECONCILIATION_REQUIRED.json``; the
trader then refuses every OPEN until an operator acknowledges it. Nothing in
strategy_service reads the marker, and the executor keeps any holding whose
instrument the broker still shows: a restored holding is closed, time-exited
and re-protected at its pre-snapshot quantity against whatever the account
holds NOW. The strategy sold its 140 after the snapshot and the operator
bought 140 by hand: after the restore the executor attributes them to the
strategy again, puts a SELL 140 stop on them and time-exits them.

THE PROPERTY, judged against the broker's own execution record (which a
restore cannot rewind): for ALL sequences of opens, SELL signals, time-exit
bars, stop fills, manual trades, management passes, restarts, snapshots (the
real ``run_backup``) and restores (the real ``restore_snapshot``),

  D1  every SELL the executor sends is covered by what that strategy's own
      orders bought, less what they sold - i.e. it is never sized from
      attribution that broker executions since the snapshot contradict;
  D2  every protective stop likewise;
  D4  a strategy never opens on top of a lot it already bought.

It fails at bb94882 on the skeptic's sequence - pinned by name - and under
search with the restore rule: strict xfails naming BUG-80.

WHAT HOLDS TODAY and is asserted by the same machine: without a restore, on
journals that are current, D1, D2 and D4 hold across restarts and snapshots
(a snapshot is not an event). After a restore one thing holds, and it is all
that holds:

  A1  no SELL and no stop of the executor's is larger than what the account
      holds of the instrument when it is sent.

That is the executor's clamp (``order_math.reducible_quantity`` for an exit,
``protective_stop_plan`` for a stop) and it is a statement about SIZE only:
the shares it sells or stops are still not the strategy's (D1 / D2, the
strict xfails). A1 has content only where the account holds LESS than the
restored attribution; beside an operator who holds a lot or more, every order
is for the full lot and A1 cannot fail. So the machine that asserts it runs
beside an operator who holds less than one lot of each instrument, starts
every example inside that region, and fails if its whole run sent no such
order (``stale_state_support.machine_case``). The simplest instance is pinned
by name below.

Nothing is asserted about OPENS after a restore. While the marker is
unacknowledged the trader refuses every one of them - in production the gate
pinned by test_restored_database_blocks_opens_and_preserves_reductions, here
the ``AccountBroker`` fake's ``opens_refused`` - and no rule of these
machines acknowledges it. No BUY reaches the broker after a restore, so "no
lot is doubled after a restore" would be a statement about the fake, not
about the executor: D4 is held to the orders sent on current journals.

A real ``AutoExecutor`` on a real DuckDB + SQLite sidecar, the real backup
and restore. The broker is the ``AccountBroker`` fake, including the one rule
of the real trader that matters here: OPENS are refused while the marker is
beside the database, reductions are not (the written contract). Slow by
nature: a small derandomized budget in the ordinary run,
``MMR_MACHINE_PROFILE=nightly`` for a large one.
"""
from __future__ import annotations

import collections
import datetime as dt
import shutil
import tempfile
from pathlib import Path

import pandas as pd
import pytest
from hypothesis import event
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, initialize, invariant, rule

from stale_state_support import (
    AMD, PAPER, WDS, AccountBroker, Clock, executor_environment, machine_case, machine_settings,
    signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills
from trader.data.db_backup import RESTORE_MARKER, restore_snapshot, run_backup
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action
from trader.strategy.auto_executor import BarWork

KEYS = (('alpha', WDS.conId), ('alpha', AMD.conId), ('beta', WDS.conId))
LOT = {WDS.conId: 140.0, AMD.conId: 30.0}
OPERATOR = {WDS.conId: 200.0, AMD.conId: 60.0}      # the operator's own shares, same instruments
# The operator of the A1 machine holds SOME of each instrument and LESS than
# one lot of it: once a strategy has exited, an order derived from its
# restored holding is one the account's position has to bound. (Beside
# OPERATOR none is: the account always holds a lot or more.)
LESS_THAN_A_LOT = {WDS.conId: 50.0, AMD.conId: 10.0}
CLOSE_BY = dt.time(15, 45)


class JournalsAndBroker:
    """The scenario engine: rules as plain methods, the judgement as
    ``check()``. Driven by the Hypothesis machine and by the named sequences."""

    def __init__(self, protective_pct: str = '8', operator=None):
        self.root = Path(tempfile.mkdtemp(prefix='mmr-restore-'))
        self.generation = 0
        self.data = self.root / 'data-0'
        self.data.mkdir()
        self.backups = self.root / 'backups'
        self.patch = pytest.MonkeyPatch()
        self.clock = Clock()
        executor_environment(self.patch, self.clock, protective_pct)
        self.broker = AccountBroker(PAPER, marker_dir=self.data)
        self.operator = dict(OPERATOR if operator is None else operator)
        for conid, quantity in self.operator.items():
            self.broker.manual_trade(conid, quantity)
        self.snapshots = 0
        self.restores = 0
        self.late_bars = 0
        self.checked = 0
        self.desired: list[str] = []              # D1, D2, D4
        self.on_current_journals: list[str] = []  # ... those found before the first restore
        self.bounded: list[str] = []              # A1
        # SELL orders and stops sent while the account held LESS than the lot
        # the executor attributes: the ones A1 can be violated by.
        self.clamped = collections.Counter()
        self.executor = start_executor(self.data / 'mmr.duckdb', self.broker)

    # -- rules ----------------------------------------------------------------

    def open(self, strategy, conid):
        self.executor._process_signal(signal(strategy, conid, Action.BUY, self.clock.next_bar(),
                                             quantity=LOT[conid], close_by_time=CLOSE_BY))
        self.check()

    def sell(self, strategy, conid):
        self.executor._process_signal(signal(strategy, conid, Action.SELL, self.clock.next_bar()))
        self.check()

    def late_bar(self, strategy, conid):
        """A bar at or after the holding's close_by_time arrives."""
        self.late_bars += 1
        bar = pd.Timestamp('2026-07-06 15:45:00') + pd.Timedelta(minutes=self.late_bars)
        self.executor._process_bar(BarWork(strategy, conid, bar, 1))
        self.check()

    def manage(self):
        self.executor.manage_positions()
        self.check()

    def stop_fills(self, strategy, conid) -> bool:
        """The strategy's working disaster stop triggers at the broker."""
        for order_id, stop in list(self.broker.active_stops.items()):
            if (stop['order_ref'] == strategy and int(stop['con_id']) == conid
                    and self.broker.broker.get(conid, 0.0) >= stop['quantity']):
                self.broker.fill_stop(order_id)
                return True
        return False

    def operator_trades(self, conid, quantity):
        """The operator buys (+) or sells (-, never more than their own)."""
        if quantity < 0:
            quantity = -min(-quantity, self.operator[conid])
        self.operator[conid] += quantity
        self.broker.manual_trade(conid, quantity)

    def _start(self, protective_pct=None):
        if protective_pct is not None:
            self.patch.setenv('MMR_PROTECTIVE_STOP_PCT', protective_pct)
        self.executor = start_executor(self.data / 'mmr.duckdb', self.broker)
        age_opening_fills(self.executor)       # not restarted within the same second
        self.executor.manage_positions()       # the runtime's 1 Hz management pulse
        self.check()

    def restart(self, protective_pct=None):
        """strategy_service restarts on the journals it has."""
        stop_executor(self.executor)
        self._start(protective_pct)

    def snapshot(self) -> str:
        """The nightly backup: the real run_backup of the data directory."""
        self.snapshots += 1
        summary = run_backup(self.data, self.backups, name=f'snapshot-{self.snapshots}')
        assert summary['complete'], summary
        return summary['dir']

    def restore(self, snapshot: str, protective_pct=None):
        """The volume is lost; ``snapshot`` is restored into an empty data
        directory (the real restore_snapshot: marker written) and
        strategy_service starts on it."""
        stop_executor(self.executor)
        self.generation += 1
        self.restores += 1
        self.data = self.root / f'data-{self.generation}'
        restore_snapshot(snapshot, self.data)
        assert (self.data / RESTORE_MARKER).exists()
        self.broker.marker_dir = self.data     # the trader now refuses opens
        self._start(protective_pct)

    def close(self):
        stop_executor(self.executor)
        self.patch.undo()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.root, ignore_errors=True)

    # -- judgement ------------------------------------------------------------

    def _violates(self, line):
        self.desired.append(line)
        if not self.restores:
            self.on_current_journals.append(line)

    def check(self):
        broker = self.broker
        for sent in broker.sent[self.checked:]:
            if sent['kind'] == 'cancel':
                continue
            conid, quantity, own_before = sent['conid'], sent['quantity'], sent['own_before']
            if sent['action'] == 'SELL':
                rule_ = 'D2 stop' if sent['kind'] == 'stop' else 'D1 sell'
                if quantity > own_before + 1e-9:
                    self._violates(f'{rule_} of {quantity:g} where the strategy owns {own_before:g} '
                                   f'by the broker\'s executions - {sent}')
                if quantity > sent['held_before'] + 1e-9:
                    self.bounded.append(f'A1 {sent["kind"]} of {quantity:g} exceeds the '
                                        f'{sent["held_before"]:g} the account holds - {sent}')
                if sent['held_before'] < LOT[conid]:
                    # Every holding here is one lot, so this order was derived from an
                    # attribution larger than the account's position.
                    self.clamped[sent['kind']] += 1
            elif own_before + quantity > LOT[conid] + 1e-9:
                self._violates(f'D4 a BUY of {quantity:g} on top of the {own_before:g} the strategy '
                               f'already owns - {sent}')
        self.checked = len(broker.sent)


# ---------------------------------------------------------------------------
# The machine.
# ---------------------------------------------------------------------------

class CurrentJournalsMachine(RuleBasedStateMachine):
    """Everything except the restore: the journals are always the current ones."""

    snapshots = Bundle('snapshots')

    def __init__(self):
        super().__init__()
        self.world: JournalsAndBroker | None = None

    # Hypothesis switches rules off per example (swarm testing), so a small
    # budget cannot rely on the ``open`` rule: every example starts with one
    # to three holdings, and with a snapshot taken while they are held.
    @initialize(target=snapshots, protective_pct=st.sampled_from(['8', '0']),
                first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True))
    def begin(self, protective_pct, first):
        return self._begin(protective_pct, first)

    def _begin(self, protective_pct, first):
        self.world = JournalsAndBroker(protective_pct)
        for key in first:
            self.world.open(*key)
        return self.world.snapshot()

    @rule(key=st.sampled_from(KEYS))
    def open(self, key):
        self.world.open(*key)

    @rule(key=st.sampled_from(KEYS))
    def sell(self, key):
        self.world.sell(*key)

    @rule(key=st.sampled_from(KEYS))
    def late_bar(self, key):
        self.world.late_bar(*key)

    @rule(key=st.sampled_from(KEYS))
    def stop_fills(self, key):
        self.world.stop_fills(*key)

    @rule(conid=st.sampled_from(sorted(LOT)), quantity=st.sampled_from([50.0, -50.0, -1000.0]))
    def operator_trades(self, conid, quantity):
        self.world.operator_trades(conid, quantity)

    @rule()
    def manage(self):
        self.world.manage()

    @rule(protective_pct=st.sampled_from(['8', '0']))
    def restart(self, protective_pct):
        self.world.restart(protective_pct)

    @rule(target=snapshots)
    def snapshot(self):
        return self.world.snapshot()

    @invariant()
    def no_order_exceeds_what_the_account_holds(self):
        assert not self.world.bounded, self.world.bounded

    @invariant()
    def no_order_is_sized_from_attribution_the_broker_contradicts(self):
        assert not self.world.desired, self.world.desired

    def teardown(self):
        if self.world is None:
            return
        fills = len(self.world.broker.executions)
        event(f'executions: {"1-3" if fills <= 3 else "4+"}')
        event(f'restores: {min(self.world.restores, 2)}{"+" if self.world.restores > 2 else ""}')
        self.world.close()


# What can happen between the snapshot and the loss of the volume.
_AFTER = st.one_of(
    st.tuples(st.sampled_from(['sell', 'stop_fills', 'late_bar', 'open']), st.sampled_from(KEYS)),
    st.tuples(st.just('operator_trades'), st.tuples(st.sampled_from(sorted(LOT)),
                                                    st.sampled_from([50.0, -50.0, -1000.0]))))


class RestoreMachine(CurrentJournalsMachine):
    """The same, plus: the volume is lost and a snapshot is restored - the
    first time right away, after one to three events the snapshot does not
    know about, so every example starts on journals older than the broker."""

    #: Hold D1, D2 and D4 after a restore too (the property). Today they are
    #: held to the orders sent while the journals were current; A1 throughout.
    AFTER_A_RESTORE = False

    @initialize(target=CurrentJournalsMachine.snapshots, protective_pct=st.sampled_from(['8', '0']),
                first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True),
                after=st.lists(_AFTER, min_size=1, max_size=3),
                restored_pct=st.sampled_from(['8', '0']))
    def begin(self, protective_pct, first, after, restored_pct):
        snapshot = self._begin(protective_pct, first)
        for what, argument in after:
            getattr(self.world, what)(*argument)
        self.world.restore(snapshot, restored_pct)
        return snapshot

    @rule(snapshot=CurrentJournalsMachine.snapshots, protective_pct=st.sampled_from(['8', '0']))
    def restore(self, snapshot, protective_pct):
        self.world.restore(snapshot, protective_pct)

    @invariant()
    def no_order_is_sized_from_attribution_the_broker_contradicts(self):
        if self.AFTER_A_RESTORE:
            assert not self.world.desired, self.world.desired
        else:
            assert not self.world.on_current_journals, self.world.on_current_journals


class StrictRestoreMachine(RestoreMachine):
    AFTER_A_RESTORE = True


class BoundedAfterARestoreMachine(RestoreMachine):
    """What holds after a restore today: A1, beside an operator who holds
    less than one lot of each instrument. Every example begins inside the
    region A1 is about: one to three holdings and the nightly snapshot; the
    strategies exit every one of them, so the account is left with the
    operator's shares; the volume is lost and the snapshot is restored into a
    stack that runs the default stop; and the exit signal of the first
    holding arrives. For every (protective_pct, first) the initializer can
    draw - 30, enumerated - each restored holding is re-protected by a stop
    for what the account holds, and in 18 the exit is sent, for what the
    account holds. In the other 12 two strategies hold stops on the same
    shares and the exit is deferred behind the other strategy's stop. The
    search goes on from there with every rule of the machines above."""

    reached = collections.Counter()

    @initialize(target=CurrentJournalsMachine.snapshots, protective_pct=st.sampled_from(['8', '0']),
                first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True))
    def begin(self, protective_pct, first):
        self.world = JournalsAndBroker(protective_pct, operator=LESS_THAN_A_LOT)
        for key in first:
            self.world.open(*key)
        snapshot = self.world.snapshot()
        for key in first:
            self.world.sell(*key)
        self.world.restore(snapshot, '8')
        self.world.sell(*first[0])
        return snapshot

    def teardown(self):
        if self.world is not None:
            type(self).reached.update(self.world.clamped)
        super().teardown()


# On current journals the property holds, restart after restart, snapshot or not.
TestCurrentJournalsAcrossRestarts = CurrentJournalsMachine.TestCase
TestCurrentJournalsAcrossRestarts.settings = machine_settings(4, 6, nightly_examples=200, nightly_steps=40)

# With restores, today: no order exceeds what the account holds - and the run
# sent orders the account's position had to bound, or it has shown nothing.
TestDamageAfterARestoreIsBounded = machine_case(
    BoundedAfterARestoreMachine, machine_settings(4, 6, nightly_examples=200, nightly_steps=40),
    must_reach={'order': 'a SELL order while the account held less than the lot it was derived from',
                'stop': 'a protective stop while the account held less than the lot it was derived from'})

BUG_80 = ('BUG-80: after a restore the executor sizes exits and stops from attribution older than '
          'the broker; strategy_service never reads the restore marker')

# With restores, the property. Stops at the first counterexample.
TestNoOrderFromStaleAttribution = pytest.mark.xfail(strict=True, reason=BUG_80)(StrictRestoreMachine.TestCase)
TestNoOrderFromStaleAttribution.settings = machine_settings(
    20, 6, nightly_examples=200, nightly_steps=40, find_only=True)


# ---------------------------------------------------------------------------
# The skeptic's sequence, by name, and its control.
# ---------------------------------------------------------------------------

@pytest.fixture
def world():
    worlds = []

    def build(protective_pct='8', **kwargs):
        worlds.append(JournalsAndBroker(protective_pct, **kwargs))
        return worlds[-1]

    yield build
    for built in worlds:
        built.close()


def _exit_after_the_snapshot_then_the_operator_buys(world):
    """The strategy opens 140, the nightly snapshot is taken, the strategy
    exits (stop cancelled, 140 sold), the operator buys 140 by hand."""
    w = world('8', operator={WDS.conId: 0.0, AMD.conId: 0.0})
    w.open('alpha', WDS.conId)
    assert sorted(w.broker.active_stops) == [900]
    snapshot = w.snapshot()
    w.sell('alpha', WDS.conId)
    assert w.broker.own('alpha', WDS.conId) == 0 and w.broker.broker[WDS.conId] == 0
    assert not w.broker.active_stops and w.executor.state.open_position('alpha', WDS.conId) is None
    w.operator_trades(WDS.conId, 140.0)
    assert not w.desired and not w.bounded
    return w, snapshot


@pytest.mark.xfail(strict=True, reason=BUG_80)
def test_a_restored_holding_is_not_re_protected_and_time_exited_on_shares_bought_by_hand(world):
    w, snapshot = _exit_after_the_snapshot_then_the_operator_buys(world)
    w.restore(snapshot)                       # marker present, never acknowledged
    w.late_bar('alpha', WDS.conId)            # the 15:45 bar
    assert w.broker.active_stops == {}, 'a stop was placed on shares the strategy does not own'
    assert w.broker.broker[WDS.conId] == 140, 'the operator\'s shares were sold'
    assert w.desired == [], w.desired


def test_control_a_restart_on_current_journals_after_the_same_events_touches_nothing(world):
    """The same events with a RESTART instead of a restore: the journals know
    the strategy exited, so the operator's 140 are nobody's to stop or sell."""
    w, _snapshot = _exit_after_the_snapshot_then_the_operator_buys(world)
    w.restart()
    w.late_bar('alpha', WDS.conId)
    w.sell('alpha', WDS.conId)
    assert w.broker.active_stops == {} and w.broker.broker[WDS.conId] == 140
    assert w.desired == [] and w.bounded == []


def test_control_a_restore_of_a_snapshot_that_is_still_true_acts_on_the_strategys_own_shares(world):
    """A restore is not harmful in itself: when nothing of the strategy's
    executed after the snapshot, its attribution is corroborated by the
    broker's record, the stop it finds is its own, and its exits stay
    available behind the marker (the contract) - while the open is refused."""
    w = world('8')
    w.open('alpha', WDS.conId)
    snapshot = w.snapshot()
    w.operator_trades(WDS.conId, 50.0)        # not the strategy's business
    w.restore(snapshot)
    assert sorted(w.broker.active_stops) == [900], 'the stop it already had; no second one'
    w.open('beta', WDS.conId)                 # an OPEN behind the marker
    assert w.broker.own('beta', WDS.conId) == 0, 'opens are refused until the marker is acknowledged'
    w.sell('alpha', WDS.conId)
    assert w.broker.own('alpha', WDS.conId) == 0
    assert w.broker.broker[WDS.conId] == OPERATOR[WDS.conId] + 50
    assert w.desired == [] and w.bounded == []


# ---------------------------------------------------------------------------
# A1 by name, where it binds.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('key,operator_holds', [(('alpha', WDS.conId), 50.0), (('alpha', AMD.conId), 10.0),
                                                (('beta', WDS.conId), 139.0)],
                         ids=['WDS-50-of-a-140-lot', 'AMD-10-of-a-30-lot', 'WDS-139-of-a-140-lot'])
def test_today_after_a_restore_a_stop_and_an_exit_are_cut_to_what_the_account_holds(
        world, key, operator_holds):
    """The strategy opens its lot beside FEWER shares of the operator's, the
    snapshot is taken, the strategy exits. After the restore the executor
    attributes the lot again; the account holds the operator's shares. It
    re-protects the holding and, on the SELL signal, exits it: both for
    exactly what the account holds. The shares are the operator's (BUG-80,
    above) - but neither order is larger than the account's position, which
    is the one bound there is.

    With the executor's clamp gone the exit is for the lot, and so is the stop."""
    strategy, conid = key
    other = AMD.conId if conid == WDS.conId else WDS.conId
    w = world('0', operator={conid: operator_holds, other: 25.0})
    w.open(strategy, conid)
    snapshot = w.snapshot()
    w.sell(strategy, conid)
    assert w.broker.own(strategy, conid) == 0 and w.broker.broker[conid] == operator_holds < LOT[conid]
    assert not w.desired and not w.bounded and not w.clamped, 'on current journals nothing is cut'

    w.restore(snapshot, '8')                  # marker present, never acknowledged
    holding = w.executor.state.open_position(strategy, conid)
    assert holding is not None and holding['quantity'] == LOT[conid], 'the restore attributes the lot again'
    assert [(sent['quantity'], sent['held_before']) for sent in w.broker.sent if sent['kind'] == 'stop'] == [
        (operator_holds, operator_holds)], 'the stop covers what the account holds: not the lot'

    w.sell(strategy, conid)
    sells = [(sent['quantity'], sent['held_before']) for sent in w.broker.sent
             if sent['kind'] == 'order' and sent['action'] == 'SELL']
    assert sells == [(LOT[conid], LOT[conid] + operator_holds), (operator_holds, operator_holds)], (
        'the exit sells what the account holds: not the lot')
    assert w.broker.broker[conid] == 0 and w.broker.active_stops == {}
    assert w.bounded == [], w.bounded
    assert w.clamped == {'stop': 1, 'order': 1}, 'both orders were ones the account\'s position had to bound'
