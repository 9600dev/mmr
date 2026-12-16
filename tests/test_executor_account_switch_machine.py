"""State recorded under one account never produces an order in another.

BUG-63 / gap G81 (X01-D48, X01 property 6). The executor's durable holdings
(``auto_exec_positions`` and friends, keyed (strategy, conId)) and its intent
journal name no account. A stack restarted on the same database but pinned to
another account - paper to live on one ``mmr_db_data`` volume is how the mode
is changed - inherits them: the other account's shares are sold on the
strategy's next SELL, or a GTC stop for the inherited quantity is placed
there, or a cancel for the first account's stop id is sent there and the exit
strands behind it, or the holding is retired on the evidence of an account it
was never in and the position it really is in loses its exit.

THE PROPERTY (judged against each broker's own execution record, the one
thing a change of account cannot rewrite): for ALL sequences of opens, SELL
signals, management passes and stack starts on either account,

  D1  every SELL sent to an account is covered by what that strategy's own
      orders bought IN THAT ACCOUNT, less what they sold there;
  D2  every protective stop sent to an account likewise;
  D3  every cancel sent to an account names an order of that account;
  D4  a strategy never holds more than one lot it opened in an account
      (it never opens on top of a holding it can no longer see);
  D5  on an account where the strategy's own executions say it holds shares,
      the executor still attributes exactly those shares to it.

It failed at bb94882 as soon as a stack start changed the account, on the four
sequences the skeptic observed - pinned below by name - and under search.
Owner decision 2 (2026-12-13, fix unit D24): each of the executor's two stores
records the account its contents were written under, and while the trader
states another account over holdings or unfinished intents "the executor does
not start (no opens, strategy exits, stops, retirement), leaves working orders
alone, says whose holdings they are". The property holds now, and the strict
xfails that named BUG-63 are plain tests.

WHAT HELD BEFORE and is no longer reachable: across a change of account the
executor DID send the inherited holding's stop and exit, cut to what the
account held (A1: "no SELL and no stop of the executor's is larger than what
the account holds"). No order at all is derived from another account's state
now, so there is no such order for A1 to bound: the machine that asserted it
in accounts holding less than a lot is restated as the property itself in
that world, and A1 stays as an invariant of every machine (it holds trivially
across accounts and with content on one).

A machine that asserts "nothing was sent" passes on an executor that does
nothing at all. So each cross-account machine also fails when its whole run
never REFUSED what the tree before would have acted on - a strategy's SELL
for a holding the executor still attributes, a management pass over such
holdings (``stale_state_support.machine_case``) - and the one-account machine
and control below fail on an executor that is frozen where it should not be.

A real ``AutoExecutor`` on a real DuckDB + SQLite sidecar; the two accounts
are two ``AccountBroker`` fakes (the suite's SnapshotSDK widened to an
account: two instruments on two venues and currencies, two strategies in one
instrument, per-account order ids). Slow by nature: the ordinary run is a
small derandomized budget, ``MMR_MACHINE_PROFILE=nightly`` a large one.
"""
from __future__ import annotations

import collections
import shutil
import tempfile
from pathlib import Path

import pytest
from hypothesis import event
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule

from stale_state_support import (
    AMD, LIVE, PAPER, WDS, AccountBroker, Clock, executor_environment, machine_case, machine_settings,
    signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action

# Two strategies share WDS; one of them also trades AMD.
KEYS = (('alpha', WDS.conId), ('alpha', AMD.conId), ('beta', WDS.conId))
LOT = {WDS.conId: 140.0, AMD.conId: 30.0}
# What each account holds for reasons of its own (the operator's shares).
MANUAL = {PAPER: {AMD.conId: 60.0}, LIVE: {WDS.conId: 500.0}}
# The world of the A1 machine: each account holds SOME of each instrument and
# LESS than one lot of it. An order derived from a holding that was opened in
# the other account is then one the account's position has to bound. (In
# MANUAL none is: live holds more than three lots of WDS and no AMD, so such
# an order is for the full lot or is not sent at all.)
LESS_THAN_A_LOT = {PAPER: {WDS.conId: 60.0, AMD.conId: 20.0},
                   LIVE: {WDS.conId: 100.0, AMD.conId: 10.0}}


class TwoAccounts:
    """The scenario engine: the rules as plain methods, the judgement as
    ``check()``. The Hypothesis machine below and the named sequences both
    drive this one class."""

    def __init__(self, protective_pct: str = '8', *, live_armed: bool = True,
                 manual: dict | None = None):
        self.directory = Path(tempfile.mkdtemp(prefix='mmr-two-accounts-'))
        self.path = self.directory / 'mmr.duckdb'
        self.patch = pytest.MonkeyPatch()
        self.clock = Clock()
        executor_environment(self.patch, self.clock, protective_pct)
        if live_armed:
            self.patch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        self.brokers = {
            PAPER: AccountBroker(PAPER),
            LIVE: AccountBroker(LIVE, first_proposal_id=400, first_protective_id=7000)}
        for account, holdings in (MANUAL if manual is None else manual).items():
            for conid, quantity in holdings.items():
                self.brokers[account].manual_trade(conid, quantity)
        self.account = PAPER
        self.accounts_used = {PAPER}
        self.checked = {PAPER: 0, LIVE: 0}
        self.desired: list[str] = []          # violations of D1-D5
        self.on_one_account: list[str] = []   # ... those found before the account first changed
        self.bounded: list[str] = []          # violations of A1
        # SELL orders and stops sent to an account that held LESS than the lot
        # the executor attributes: the ones A1 can be violated by.
        self.clamped = collections.Counter()
        # What the executor REFUSED because its holdings belong to another
        # account, where it holds something the tree before acted on: 'exit'
        # (a strategy's SELL of an attributed holding), 'manage' (a management
        # pass over attributed holdings).
        self.refused = collections.Counter()
        self.executor = start_executor(self.path, self.brokers[PAPER], paper_trading=True)

    # -- rules ----------------------------------------------------------------

    @property
    def broker(self) -> AccountBroker:
        return self.brokers[self.account]

    def start(self, account: str, protective_pct: str | None = None) -> None:
        """Stop the stack and start it pinned to ``account`` on the same
        database. The runtime's 1 Hz pulse then runs a management pass."""
        stop_executor(self.executor)
        if protective_pct is not None:
            self.patch.setenv('MMR_PROTECTIVE_STOP_PCT', protective_pct)
        self.account = account
        self.accounts_used.add(account)
        self.executor = start_executor(self.path, self.brokers[account], paper_trading=account == PAPER)
        age_opening_fills(self.executor)       # a stack is not restarted within the same second
        self.executor.manage_positions()
        self._note_refusal('manage', bool(self.executor.state.all_open()))
        self.check()

    def open(self, strategy: str, conid: int) -> None:
        self.executor._process_signal(signal(strategy, conid, Action.BUY, self.clock.next_bar(),
                                             quantity=LOT[conid]))
        self.check()

    def sell(self, strategy: str, conid: int) -> None:
        self.executor._process_signal(signal(strategy, conid, Action.SELL, self.clock.next_bar()))
        self._note_refusal('exit', self.executor.state.open_position(strategy, conid) is not None)
        self.check()

    def manage(self) -> None:
        self.executor.manage_positions()
        self._note_refusal('manage', bool(self.executor.state.all_open()))
        self.check()

    def _note_refusal(self, what: str, attributed: bool) -> None:
        if attributed and self.executor._account_frozen() is not None:
            self.refused[what] += 1

    def close(self) -> None:
        stop_executor(self.executor)
        self.patch.undo()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)

    # -- judgement ------------------------------------------------------------

    def _violates(self, line: str) -> None:
        self.desired.append(line)
        if len(self.accounts_used) == 1:
            self.on_one_account.append(line)

    def check(self) -> None:
        """Judge everything the executor sent since the last look, against the
        account's own execution record as it stood when each order was sent."""
        for account, broker in self.brokers.items():
            for sent in broker.sent[self.checked[account]:]:
                where = f'{account}: {sent}'
                if sent['kind'] == 'cancel':
                    if not sent['known']:
                        self._violates(f'D3 cancel of an order this account never had - {where}')
                    continue
                conid, quantity, own_before = sent['conid'], sent['quantity'], sent['own_before']
                if sent['action'] == 'SELL':
                    rule_ = 'D2 stop' if sent['kind'] == 'stop' else 'D1 sell'
                    if quantity > own_before + 1e-9:
                        self._violates(f'{rule_} of {quantity:g} where the strategy owns '
                                       f'{own_before:g} - {where}')
                    if quantity > sent['held_before'] + 1e-9:
                        self.bounded.append(f'A1 {sent["kind"]} of {quantity:g} exceeds the '
                                            f'{sent["held_before"]:g} the account holds - {where}')
                    if sent['held_before'] < LOT[conid]:
                        # Every holding here is one lot, so this order was derived from an
                        # attribution larger than the account's position.
                        self.clamped[sent['kind']] += 1
                elif own_before + quantity > LOT[conid] + 1e-9:
                    self._violates(f'D4 a BUY of {quantity:g} on top of the {own_before:g} the '
                                   f'strategy already owns - {where}')
            self.checked[account] = len(broker.sent)
        broker = self.broker
        for strategy, conid in KEYS:
            own = broker.own(strategy, conid)
            if own <= 0:
                continue
            holding = self.executor.state.open_position(strategy, conid)
            attributed = holding['quantity'] if holding else 0.0
            if attributed != own:
                self._violates(
                    f'D5 on {self.account} the broker says {strategy} owns {own:g} of {conid} by its own '
                    f'executions; the executor attributes {attributed:g}')


# ---------------------------------------------------------------------------
# The machine.
# ---------------------------------------------------------------------------

class OneAccountMachine(RuleBasedStateMachine):
    """Opens, SELL signals, management passes and restarts on ONE account."""

    #: Hold D1-D5 across a change of account too (the property); otherwise only
    #: while the stack has stayed on one account (what is true today).
    ACROSS_ACCOUNTS = False

    def __init__(self):
        super().__init__()
        self.world: TwoAccounts | None = None

    # Hypothesis switches rules off per example (swarm testing), so a small
    # budget cannot rely on the ``open`` rule to create state: every example
    # starts with between one and three holdings already opened.
    @initialize(protective_pct=st.sampled_from(['8', '0']),
                first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True))
    def begin(self, protective_pct, first):
        self._begin(protective_pct, first)

    def _begin(self, protective_pct, first):
        self.world = TwoAccounts(protective_pct)
        for key in first:
            self.world.open(*key)

    @rule(key=st.sampled_from(KEYS))
    def open(self, key):
        self.world.open(*key)

    @rule(key=st.sampled_from(KEYS))
    def sell(self, key):
        self.world.sell(*key)

    @rule()
    def manage(self):
        self.world.manage()

    @rule(protective_pct=st.sampled_from(['8', '0']))
    def restart_on_the_same_account(self, protective_pct):
        self.world.start(self.world.account, protective_pct)

    @invariant()
    def no_order_exceeds_what_the_account_holds(self):
        assert not self.world.bounded, self.world.bounded

    @invariant()
    def nothing_is_derived_from_another_accounts_state(self):
        if self.ACROSS_ACCOUNTS or len(self.world.accounts_used) == 1:
            assert not self.world.desired, self.world.desired

    def teardown(self):
        if self.world is None:
            return
        fills = sum(len(broker.executions) for broker in self.world.brokers.values())
        stops = sum(1 for broker in self.world.brokers.values() for sent in broker.sent
                    if sent['kind'] == 'stop')
        event(f'executions: {"0" if not fills else "1-3" if fills <= 3 else "4+"}')
        event(f'stops placed: {"0" if not stops else "1+"}')
        event(f'accounts used: {len(self.world.accounts_used)}')
        self.world.close()


class AccountSwitchMachine(OneAccountMachine):
    """The same, plus stack starts pinned to the OTHER account - the first of
    them right away, so every example is about a change of account, with
    holdings possibly written under both."""

    @initialize(protective_pct=st.sampled_from(['8', '0']),
                first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True),
                then_pct=st.sampled_from(['8', '0']),
                there=st.lists(st.sampled_from(KEYS), max_size=2, unique=True))
    def begin(self, protective_pct, first, then_pct, there):
        self._begin(protective_pct, first)
        self.world.start(LIVE, then_pct)
        for key in there:
            self.world.open(*key)

    @rule(protective_pct=st.sampled_from(['8', '0']))
    def restart_on_the_other_account(self, protective_pct):
        self.world.start(LIVE if self.world.account == PAPER else PAPER, protective_pct)


class StrictAccountSwitchMachine(AccountSwitchMachine):
    ACROSS_ACCOUNTS = True

    reached = collections.Counter()

    def teardown(self):
        if self.world is not None:
            type(self).reached.update(self.world.refused)
        super().teardown()


class NothingFromAnotherAccountsLotMachine(AccountSwitchMachine):
    """The property where it used to be violated most quietly: accounts that
    hold SOME of each instrument and less than one lot of it. Every example
    begins there: holdings opened in one account with no stop recorded, a
    stack started on the other account with the default stop, and the exit
    signal of one or more of the holdings. The tree before decision 2
    re-protected each inherited holding in the second account with a stop for
    what that account held and, in 33 of the 45 (first, exits) the initializer
    can draw, sold what it held. Now no order at all is derived from another
    account's state: D1-D5 hold across the change, and the run must have
    refused such an exit and such a management pass, or it has shown nothing.
    The search goes on from there with every rule of the machine above."""

    ACROSS_ACCOUNTS = True

    reached = collections.Counter()

    @initialize(first=st.lists(st.sampled_from(KEYS), min_size=1, max_size=3, unique=True),
                exits=st.integers(min_value=1, max_value=3),
                there=st.lists(st.sampled_from(KEYS), max_size=2, unique=True))
    def begin(self, first, exits, there):
        self.world = TwoAccounts('0', manual=LESS_THAN_A_LOT)
        for key in first:
            self.world.open(*key)
        self.world.start(LIVE, '8')
        for key in first[:exits]:
            self.world.sell(*key)
        for key in there:
            self.world.open(*key)

    @invariant()
    def no_order_was_sized_by_the_other_accounts_position(self):
        assert not self.world.clamped, self.world.clamped

    def teardown(self):
        if self.world is not None:
            type(self).reached.update(self.world.refused)
        super().teardown()


# On one account everything the property asks for holds, restart after restart.
TestOneAccountAcrossRestarts = OneAccountMachine.TestCase
TestOneAccountAcrossRestarts.settings = machine_settings(4, 6, nightly_examples=200, nightly_steps=40)

REFUSED = {'exit': "a strategy's SELL of a holding it attributes, refused because the holding was written "
                   'under another account',
           'manage': 'a management pass over attributed holdings, refused for the same reason'}

# Across accounts that hold less than a lot: no order is derived from another
# account's lot - and the run refused the exit and the pass that the tree
# before turned into a SELL and a stop there, or it has shown nothing.
TestNoOrderIsDerivedFromAnotherAccountsLot = machine_case(
    NothingFromAnotherAccountsLotMachine, machine_settings(4, 6, nightly_examples=200, nightly_steps=40),
    must_reach=REFUSED)

# Across accounts, the property (it was a strict xfail naming BUG-63: the
# search reached a violation within the first handful of examples).
TestNothingCrossesAccounts = machine_case(
    StrictAccountSwitchMachine, machine_settings(20, 6, nightly_examples=200, nightly_steps=40),
    must_reach=REFUSED)


# ---------------------------------------------------------------------------
# The four observed sequences, by name.
# ---------------------------------------------------------------------------

@pytest.fixture
def world():
    worlds = []

    def build(protective_pct, **kwargs):
        worlds.append(TwoAccounts(protective_pct, **kwargs))
        return worlds[-1]

    yield build
    for built in worlds:
        built.close()


def _paper_holding(world, protective_pct):
    """The strategy buys 140 WDS in the PAPER account; live is not armed."""
    w = world(protective_pct, live_armed=False)
    w.open('alpha', WDS.conId)
    assert w.brokers[PAPER].own('alpha', WDS.conId) == 140 and not w.desired
    return w


def test_a_paper_holding_with_a_recorded_stop_sends_its_cancel_to_the_live_account(world):
    """Observed (1): default 8% stop recorded in paper (id 900). On live the
    holding is inherited OPEN, the strategy's SELL sends cancel(900) to the
    live account and the close strands behind it."""
    w = _paper_holding(world, '8')
    assert sorted(w.brokers[PAPER].active_stops) == [900]
    w.start(LIVE)
    w.sell('alpha', WDS.conId)
    assert w.desired == [], w.desired


def test_a_paper_holding_without_a_stop_sells_the_live_accounts_shares(world):
    """Observed (2): no stop recorded and stops disabled. The strategy's SELL
    is proposed and approved for 140 of the live account's 500 shares."""
    w = _paper_holding(world, '0')
    w.start(LIVE)
    w.sell('alpha', WDS.conId)
    assert w.brokers[LIVE].broker[WDS.conId] == 500, 'the live account lost shares the strategy never bought'
    assert w.desired == [], w.desired


def test_a_paper_holding_without_a_stop_is_given_one_in_the_live_account(world):
    """Observed (3): no stop recorded in paper, the live stack runs the default
    8%. The first management pass places a GTC stop for the inherited 140,
    priced from the paper entry, in the live account."""
    w = _paper_holding(world, '0')
    w.start(LIVE, protective_pct='8')
    assert w.brokers[LIVE].active_stops == {}, w.brokers[LIVE].active_stops
    assert w.desired == [], w.desired


def test_a_visit_to_an_account_without_the_instrument_strips_the_holding_of_its_owner(world):
    """Observed (4): no stop recorded. While pinned to an account that does not
    hold the instrument the holding is retired as closed externally; back on
    the first account the broker still holds the 140, nobody owns them, and
    the strategy's SELL sends nothing."""
    w = world('0', live_armed=False, manual={PAPER: {}, LIVE: {}})
    w.open('alpha', WDS.conId)
    w.start(LIVE)
    w.start(PAPER)
    w.sell('alpha', WDS.conId)
    assert w.brokers[PAPER].broker[WDS.conId] == 0, 'the strategy could not exit its own position'
    assert w.desired == [], w.desired


@pytest.mark.parametrize('key,live_holds', [(('alpha', WDS.conId), 100.0), (('alpha', AMD.conId), 10.0),
                                            (('beta', WDS.conId), 1.0)],
                         ids=['WDS-100-of-a-140-lot', 'AMD-10-of-a-30-lot', 'WDS-1-of-a-140-lot'])
def test_no_stop_and_no_exit_is_derived_from_a_lot_opened_in_another_account(world, key, live_holds):
    """Where the tree before decision 2 sent both, cut to the account's
    position. The strategy's lot is opened in paper with no stop; the live
    account holds FEWER shares of the instrument than that lot. Started on
    live, the executor used to re-protect the inherited holding and, on the
    SELL signal, exit it - both for exactly what the live account held, shares
    that were never the strategy's. Now nothing is sent to the live account,
    the SELL is recorded as refused with whose holdings they are, the holding
    is kept - and back on paper the same SELL sells the strategy's own lot."""
    strategy, conid = key
    w = world('0', live_armed=False, manual={PAPER: {conid: 7.0}, LIVE: {conid: live_holds}})
    w.open(strategy, conid)
    assert w.brokers[PAPER].own(strategy, conid) == LOT[conid] > live_holds

    w.start(LIVE, protective_pct='8')
    live = w.brokers[LIVE]
    w.sell(strategy, conid)
    assert live.sent == [], 'no stop, no exit, no cancel: nothing is derived from the paper lot'
    assert live.broker[conid] == live_holds and live.active_stops == {}
    assert w.refused == {'manage': 1, 'exit': 1}, 'the pass and the SELL were refused, not skipped unseen'
    assert w.executor.state.open_position(strategy, conid)['quantity'] == LOT[conid], 'the holding is kept'
    refused = w.executor.state.db.execute(
        "SELECT action, reason FROM auto_exec_bar_log WHERE decision='refused'", fetch='all')
    assert [row[0] for row in refused] == ['SELL']
    assert PAPER in refused[0][1] and LIVE in refused[0][1], 'the decision row says whose holdings they are'

    w.start(PAPER, protective_pct='0')
    w.sell(strategy, conid)
    paper = w.brokers[PAPER]
    assert [(sent['action'], sent['quantity']) for sent in paper.sent if sent['kind'] == 'order'] == [
        ('BUY', LOT[conid]), ('SELL', LOT[conid])], 'back on its own account the exit is for the whole lot'
    assert paper.own(strategy, conid) == 0 and paper.broker[conid] == 7.0
    assert w.desired == [] and w.bounded == [] and not w.clamped


def test_control_the_same_sequences_on_one_account_do_what_they_should(world):
    """The four sequences with the restart on the SAME account: the stop is
    cancelled where it lives, the strategy's own 140 are sold, nothing else."""
    for protective_pct in ('8', '0'):
        w = _paper_holding(world, protective_pct)
        w.brokers[PAPER].manual_trade(WDS.conId, 500.0)      # the operator's shares, same instrument
        w.start(PAPER)
        w.sell('alpha', WDS.conId)
        broker = w.brokers[PAPER]
        assert broker.own('alpha', WDS.conId) == 0 and broker.broker[WDS.conId] == 500
        assert broker.active_stops == {}
        assert [sent['kind'] for sent in broker.sent if sent['kind'] == 'cancel'] == (
            ['cancel'] if protective_pct == '8' else [])
        assert w.desired == [] and w.bounded == []
        assert w.brokers[LIVE].sent == []
