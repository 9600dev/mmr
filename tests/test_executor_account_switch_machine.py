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

It fails at a46ee8a as soon as a stack start changes the account, on the four
sequences the skeptic observed - pinned below by name - and under search:
strict xfails naming BUG-63. The implementation it needs (an account recorded
beside the attribution database and treated like the restore marker) is the
owner's decision 17.

WHAT HOLDS TODAY and is asserted by the same machine: on ONE account, across
any number of restarts, D1-D5 hold; and across a change of account the damage
is at least bounded by the account's own position (A1: no order of the
executor's exceeds what the account holds of the instrument).

A real ``AutoExecutor`` on a real DuckDB + SQLite sidecar; the two accounts
are two ``AccountBroker`` fakes (the suite's SnapshotSDK widened to an
account: two instruments on two venues and currencies, two strategies in one
instrument, per-account order ids). Slow by nature: the ordinary run is a
small derandomized budget, ``MMR_MACHINE_PROFILE=nightly`` a large one.
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

import pytest
from hypothesis import event
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule

from stale_state_support import (
    AMD, LIVE, PAPER, WDS, AccountBroker, Clock, executor_environment, machine_settings, signal,
    start_executor, stop_executor)
from test_intent_support import age_opening_fills
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action

# Two strategies share WDS; one of them also trades AMD.
KEYS = (('alpha', WDS.conId), ('alpha', AMD.conId), ('beta', WDS.conId))
LOT = {WDS.conId: 140.0, AMD.conId: 30.0}
# What each account holds for reasons of its own (the operator's shares).
MANUAL = {PAPER: {AMD.conId: 60.0}, LIVE: {WDS.conId: 500.0}}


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
        self.bounded: list[str] = []          # violations of A1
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
        self.check()

    def open(self, strategy: str, conid: int) -> None:
        self.executor._process_signal(signal(strategy, conid, Action.BUY, self.clock.next_bar(),
                                             quantity=LOT[conid]))
        self.check()

    def sell(self, strategy: str, conid: int) -> None:
        self.executor._process_signal(signal(strategy, conid, Action.SELL, self.clock.next_bar()))
        self.check()

    def manage(self) -> None:
        self.executor.manage_positions()
        self.check()

    def close(self) -> None:
        stop_executor(self.executor)
        self.patch.undo()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)

    # -- judgement ------------------------------------------------------------

    def check(self) -> None:
        """Judge everything the executor sent since the last look, against the
        account's own execution record as it stood when each order was sent."""
        for account, broker in self.brokers.items():
            for sent in broker.sent[self.checked[account]:]:
                where = f'{account}: {sent}'
                if sent['kind'] == 'cancel':
                    if not sent['known']:
                        self.desired.append(f'D3 cancel of an order this account never had - {where}')
                    continue
                conid, quantity, own_before = sent['conid'], sent['quantity'], sent['own_before']
                if sent['action'] == 'SELL':
                    rule_ = 'D2 stop' if sent['kind'] == 'stop' else 'D1 sell'
                    if quantity > own_before + 1e-9:
                        self.desired.append(f'{rule_} of {quantity:g} where the strategy owns '
                                            f'{own_before:g} - {where}')
                    if quantity > sent['held_before'] + 1e-9:
                        self.bounded.append(f'A1 {sent["kind"]} of {quantity:g} exceeds the '
                                            f'{sent["held_before"]:g} the account holds - {where}')
                elif own_before + quantity > LOT[conid] + 1e-9:
                    self.desired.append(f'D4 a BUY of {quantity:g} on top of the {own_before:g} the '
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
                self.desired.append(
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


# On one account everything the property asks for holds, restart after restart.
TestOneAccountAcrossRestarts = OneAccountMachine.TestCase
TestOneAccountAcrossRestarts.settings = machine_settings(4, 6, nightly_examples=200, nightly_steps=40)

# Across accounts, today: the damage is bounded by the account's own position.
TestDamageIsBoundedByTheAccountsPosition = AccountSwitchMachine.TestCase
TestDamageIsBoundedByTheAccountsPosition.settings = machine_settings(4, 6, nightly_examples=200, nightly_steps=40)

# Across accounts, the property. The search reaches a violation within the
# first handful of derandomized examples; the budget leaves room, and it stops
# at the first counterexample without shrinking it.
TestNothingCrossesAccounts = pytest.mark.xfail(strict=True, reason=(
    'BUG-63: the executor acts on holdings and intents written under another account'))(
    StrictAccountSwitchMachine.TestCase)
TestNothingCrossesAccounts.settings = machine_settings(
    20, 6, nightly_examples=200, nightly_steps=40, find_only=True)


# ---------------------------------------------------------------------------
# The four observed sequences, by name.
# ---------------------------------------------------------------------------

BUG_63 = 'BUG-63: the executor acts on holdings and intents written under another account'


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


@pytest.mark.xfail(strict=True, reason=BUG_63)
def test_a_paper_holding_with_a_recorded_stop_sends_its_cancel_to_the_live_account(world):
    """Observed (1): default 8% stop recorded in paper (id 900). On live the
    holding is inherited OPEN, the strategy's SELL sends cancel(900) to the
    live account and the close strands behind it."""
    w = _paper_holding(world, '8')
    assert sorted(w.brokers[PAPER].active_stops) == [900]
    w.start(LIVE)
    w.sell('alpha', WDS.conId)
    assert w.desired == [], w.desired


@pytest.mark.xfail(strict=True, reason=BUG_63)
def test_a_paper_holding_without_a_stop_sells_the_live_accounts_shares(world):
    """Observed (2): no stop recorded and stops disabled. The strategy's SELL
    is proposed and approved for 140 of the live account's 500 shares."""
    w = _paper_holding(world, '0')
    w.start(LIVE)
    w.sell('alpha', WDS.conId)
    assert w.brokers[LIVE].broker[WDS.conId] == 500, 'the live account lost shares the strategy never bought'
    assert w.desired == [], w.desired


@pytest.mark.xfail(strict=True, reason=BUG_63)
def test_a_paper_holding_without_a_stop_is_given_one_in_the_live_account(world):
    """Observed (3): no stop recorded in paper, the live stack runs the default
    8%. The first management pass places a GTC stop for the inherited 140,
    priced from the paper entry, in the live account."""
    w = _paper_holding(world, '0')
    w.start(LIVE, protective_pct='8')
    assert w.brokers[LIVE].active_stops == {}, w.brokers[LIVE].active_stops
    assert w.desired == [], w.desired


@pytest.mark.xfail(strict=True, reason=BUG_63)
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
