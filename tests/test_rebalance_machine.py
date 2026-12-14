"""The sleeve never asks the broker for the same shares twice - over sequences, not single states.

Every other rebalancer test builds ONE state by hand and asks one question of it. What goes wrong with
a sleeve goes wrong between states: a batch is approved, its orders rest at the broker, one fills in
part, one is cancelled, `reconcile` runs or does not, and `propose` is typed again. No test contained a
non-terminal order of an EXECUTED proposal, so neither of these was pinned (gap register G38):

    BUG-09  a proposal is EXECUTED on the submission receipt, the journal check compares executions with
            the journal and never looks at what is still WORKING, and DUPLICATE_BATCH / SLEEVE_BUSY count
            only PENDING / APPROVED. `propose` typed while the first batch rests at the broker (MARKET DAY
            orders approved after the close are held until 09:30) creates the whole batch again.

`Sleeve` below is one sleeve with its operator and its broker: the REAL command line
(`python -m trader.rebalance plan | propose | reconcile`) over `rebalance_fakes.FakeGateway`, whose
broker side is the small account model of `rebalance_broker`. The property is stated on broker truth,
not on the journal:

    for every name, what the sleeve's own orders have executed, plus what is still working at the
    broker, plus what sits in PENDING / APPROVED proposals, stays between what it holds and its target.

It is checked after every step of a Hypothesis state machine and on pinned sequences. The pinned BUG-09
sequences were strict xfails until `check_journal_current` refused on an order that has not finished
(``ORDERS_WORKING``): the description of BUG-09 above is of the code before that, and the sequences now
pass because `plan` and `propose` are refused there and create nothing.

The machine is a random SEARCH - 250 sleeves a run, up to 30 steps each - and what a search finds it
finds with a probability, not for certain. Measured on 2026-12-11 over fresh example databases, each
against a wrong implementation written into a scratch copy: BUG-09 with the machine let into it (12 of
12 runs), an APPROVED proposal that does not block a new batch (20 of 20), `propose` ignoring
--sells-only (12 of 12), an open SELL proposal that does not block a new batch (12 of 12), only the
first - or only the last - broker order of a proposal read as inventory evidence (12 of 12 each). Each
of them also fails a pinned sequence of this file or the spec, and that - not the search - is what
catches a defect every time.

The machine stays out of `propose` while orders are working for as long as the pinned BUG-09 sequence
still reproduces - it would only rediscover BUG-09 on every run - and searches there from the moment
it stops reproducing, which it has: the machine now types `propose` beside working orders too.
(MMR_REBALANCE_MACHINE_UNNARROWED=1 let it in before the fix, to watch it find the defect by
itself.) When it does find something it spends a minute or more shrinking the sequence: under the
suite's 60-second timeout that is reported as a timeout, so run it alone (`--timeout=600`) to read
the sequence.

Its journal is the fake's, which drops a repeated execution by itself: that the REBALANCER journals
an execution once is shown over the production journal, by the pinned sequences further down and by
P13 of tests/invariants/test_rebalance_journal_current.py.

A sleeve has a NAME, and until the second review every sleeve here - and in every other rebalancer
test - was called `s2p`: journal rows written under `s2p`, the journal of `s2p` read by the planner
and `reconcile --sleeve` reconciling `s2p` whatever it was told all passed. The machine now draws the
name, and the (fake) journal table also holds another sleeve's journal - 1,000 AAA under the name
`s2p` whenever the sleeve is called something else - which must be as it was after every step. Two
pinned sequences run two sleeves in ONE account, one proposal store and one production journal
through the command line. P14 of the spec says the same for all pairs of histories.

Measured again with the name drawn (five runs each, as above): the six wrong implementations of the
earlier list, 5 of 5 each; journal rows written under `s2p`, the planner reading the journal of
`s2p`, the journal check and `reconcile --sleeve` asking about `s2p`, every sleeve's group being
`sleeve_s2p`: 5 of 5 each; reconcile reporting the journal sums of `s2p` (which only its journal
check reads): 3 of 5; nothing changed: 5 of 5 pass. Each of them fails a pinned sequence too.

A sleeve also DECIDES more than once, and until the third review every sleeve here had one targets
file: `propose` was typed again and again for the same decision, and the only earlier batch was one
journaled before the first step. Two things passed because of it. A journal check that looks at the
newest batch only (sixty shares journaled last month hide forty bought this morning) failed no pinned
sequence - only the machine, in about half its runs. And a HALF fix of BUG-09, which refuses a batch
while orders of THAT batch are working, made all four BUG-09 markers expire exactly as the right fix
does and left the machine green, while the next decision - a new targets file, so a new batch - was
still proposed in full beside the working orders. `Sleeve.decide_again` writes the sleeve's next
targets file (the next session, the same weights unless told otherwise); the machine has a rule for
it; and both defects have pinned sequences below, the second as sequences that name BUG-09 and fail
under the half fix - strict xfails until the right fix landed (fix unit U14, commit 76f3f876).

Measured with that rule (2026-12-14, ten fresh example databases each, the shrink phase off): nothing
changed, 0 of 10 runs fail; the right fix of BUG-09 (any working order of the sleeve refuses), 0 of 10;
the half fix keyed on the batch - told apart by its source, or by the as_of in its metadata - 10 of 10
each, where it was 0 of 6 without the rule; the three journal checks that look at the newest batch
only, 7, 5 and 5 of 10 - a search still finds those about every other time, and what finds them every
time is the pinned sequences and the spec's histories of several batches.

And an order at the broker is the sleeve's whoever proposed it, however long ago, and in whatever
status it is not yet over. Until the verifier of that follow-up every working order here - of every
BUG-09 marker and of the machine - belonged to a proposal the rebalancer itself had stamped, was at
most one session older than the decision typed, and was PreSubmitted or Submitted: the two statuses
the broker model produces. Three more half fixes of BUG-09 expired all twelve markers exactly as the
right fix does: one that looks only at working orders of proposals carrying the rebalancer's stamp
(the machine passed 6 of 6 with it - while BUY 50 AAA typed into the sleeve's group by hand and
resting at the broker, target 100, was answered with BUY 100), one that looks back a single session
(told apart by the machine alone), one that counts only those two statuses as working. Section (3)
of the BUG-09 sequences pins all three, and two more of the same kind (only a proposal's FIRST broker
order looked at; only orders with shares LEFT, computed from a size the broker did not report):
seventeen more sequences - strict xfails until the right fix landed -, each of which fails under the
half fix it is named for and passes under the right one, with the controls that say what the sleeve
does once the order in question is over.

The same verifier found the journal check's counterpart: every pinned sequence of section (1) types
the command for targets that still hold the name the journal is behind in, and so does the machine,
whose next decision keeps the weights. A check that looks only at the names of the decision being
planned passed all of them (the machine 5 runs of 5). Section (4) is the day the strategy rotates out
of a name it bought and has not journaled: `plan`, `propose`, `propose --sells-only` and `status` each
answer for that name, by name and quantity, over the fake journal, the production journal and the
real stack; P12 of the spec says it for all histories.

The machine walks those states as well since then. The operator types a proposal into the sleeve's
group by hand (twice a sleeve at most, and never for more than the sleeve still wants in the name);
the next decision can ROTATE - other weights, while nothing of the sleeve's is open or working; the
broker can have any status ib_async has for an order that is not over; and one sleeve in three begins
BEHIND - its seed batch filled and was never journaled, in names its targets may not hold. Measured
with them (2026-12-14, ten fresh example databases each, the shrink phase off): nothing changed, 0 of
10 - and 0 of 30 as the suite runs it; the right fix of BUG-09, 0 of 10; the two half fixes that look
only at proposals the rebalancer stamped, 10 of 10 each (0 of 6 and 0 of 4 before); the one that counts
two statuses as working, 10 of 10 (0 of 4); the one that looks back a session and the one keyed on the
batch, 10 of 10 each; the journal check that looks only at the names being planned, 10 of 10 (0 of 5);
the three that look at the newest batch only, 9, 8 and 10 of 10 (7, 5 and 5). Two things it still does
not walk, and which pinned sequences alone hold: an order whose size the broker did not report (0 of
10 for the half fix that counts shares left), and shares of a name the sleeve trades that somebody
buys or sells OUTSIDE it - the property of this file measures the sleeve against its own executions,
and WP16-F3 is a defect in exactly that state.

The fix that landed REFUSES (fix unit U14), and the BUG-09 sequences of sections (2) and (3) are held
to that since the review of their adaptation to it (2026-12-14): exit 1, nothing created, and
`refused (ORDERS_WORKING)` first on standard error - stating harm and that word alone, they passed
for a command that printed it as a warning, exited 0 and proposed a batch sized net of the working
orders. Sequences written after the fix are plain tests, each for an implementation that passed
every pinned sequence before it:

    the FIRST order of a proposal sent as two rests and the second has filled - for a fix that looks
        only at a proposal's last order (the machine found it in 4 runs of 5, nothing pinned did);
    an order the broker has no status word for - for a fix that counts as working only the statuses
        ib_async has for an order that is not over, and for one that takes no word to mean "over"
        (the machine draws ib_async's words and passed with both);
    a fill nobody journaled beside the order that is still working - for a fix that judges the
        working orders before the journal, where U14 judges the journal first (nothing is created
        either way, so the machine cannot tell them apart).

NEW-WP-16-3 (strict xfail, its own section): an order can rest at the broker under a FAILED proposal -
the reduction `approve` placed before the opening half of a position-crossing SELL was refused - and
the rebalancer reads EXECUTED proposals only, so nobody asks about it: `propose --sells-only` creates
the same sale again. It is the working half of BUG-37, and it is NOT closed by the fix of BUG-09 that
refuses for the working orders `reconcile` reports: this one is not reported.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import functools
import io
import json
import os
import tempfile
from pathlib import Path

import ib_async
import pytest
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from rebalance_broker import Broker, BrokerGateway, Operator, StoredJournalBrokerGateway
from rebalance_fakes import make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.plan import PositionLimits
from trader.rebalance.ports import TERMINAL_ORDER_STATUSES, ProposalRecord
from trader.rebalance.targets import load_targets

CAPITAL = 10_000.0
PRICES = {'AAA': 50.0, 'BBB': 20.0, 'CCC': 125.0, 'DDD': 8.0}
OUTSIDE_ONLY = 'ZZZ'                 # held in the account, never by the sleeve
# Weights of 1/2, 1/4, 1/8 and these prices divide exactly in binary: a target is floor(weight * capital
# / price) with no rounding to argue about.
WEIGHTS = [
    {'AAA': 0.5, 'BBB': 0.25},                       # 100 AAA, 125 BBB
    {'AAA': 0.25, 'CCC': 0.5},                       # 50 AAA, 40 CCC
    {'BBB': 0.25, 'CCC': 0.25, 'DDD': 0.125},        # 125 BBB, 20 CCC, 156 DDD
    {'DDD': 0.5, 'AAA': 0.125},                      # 625 DDD, 25 AAA
]
READS = {'proposals_in_group', 'sleeve_holdings', 'stock_positions', 'execution_evidence', 'price',
         'account_net_liquidation'}
# Consecutive sessions. A sleeve's first decision is as of the first (rebalance_fakes.AS_OF) and its
# commands are typed the morning after, as they always were here. Each further decision is as of the
# next session and its commands are typed that same evening: a decision is made after the close, and
# an order approved after the close rests at the broker until the next open. (Typed the morning after
# as well, every command of a later decision would build a new exchange calendar to count the sessions
# in between, which is all the freshness gate does with the day: the machine took six times as long.)
SESSIONS = ['2026-09-28', '2026-09-29', '2026-09-30', '2026-10-01', '2026-10-02']


class Sleeve:
    """One sleeve, its operator and its broker.

    Its journal is the fake's (fast: what the state machine needs) or, with ``stored_journal``, the
    production ``SleeveFillsStore`` in a DuckDB file of its own - the only journal over which "an
    execution is journaled once" says anything about the rebalancer rather than about the fake.

    ``name`` is the sleeve's: every test of this file was of a sleeve called ``s2p`` until the second
    review, and a rebalancer that journaled, read or reconciled ``s2p`` whatever it was asked passed
    them all. ``beside`` is another ``Sleeve`` to share the broker ACCOUNT, the proposal store and the
    journal table with - two sleeves trading the same names, as two sleeves of one paper account do.
    ``neighbour`` puts a journal of that name into the same (fake) table: rows that are not this
    sleeve's, and that nothing it does may change or count.
    """

    NEIGHBOURS_ROWS = {'AAA': 1000.0, 'DDD': 3.0}

    def __init__(self, weights, seed=None, band: str = '0.25', outside: float = 0.0, stored_journal: bool = False,
                 name: str = 's2p', beside: 'Sleeve | None' = None, neighbour: str = '', seed_journaled: bool = True):
        self._tmp = tempfile.TemporaryDirectory()
        self.name, self.group, self.neighbour = name, f'sleeve_{name}', neighbour
        self.path = write_targets(Path(self._tmp.name), make_doc(weights=weights, capital_usd=CAPITAL, sleeve=name))
        self.targets = load_targets(self.path)
        self.target = {name: int(weights.get(name, 0.0) * CAPITAL // price) for name, price in PRICES.items()}
        self.weights, self.decisions, self.today = dict(weights), 1, SESSIONS[1]
        self.band = band
        if beside is not None:
            self.broker, self.gateway = beside.broker, beside.gateway
        else:
            self.broker = Broker()
            seeded = {'fills': {neighbour: dict(self.NEIGHBOURS_ROWS)}} if neighbour else {}
            self.gateway = (StoredJournalBrokerGateway(self.broker, prices=PRICES,
                                                       duckdb_path=Path(self._tmp.name) / 'sleeve.duckdb')
                            if stored_journal else BrokerGateway(self.broker, prices=PRICES, **seeded))
        self.stored_journal = isinstance(self.gateway, StoredJournalBrokerGateway)
        self.operator = Operator(self.gateway)
        self.refusal = ''
        self.exit_code = None                                # no command typed yet
        if outside:
            self.broker.trade_outside_the_sleeve(OUTSIDE_ONLY, outside)
        for ticker, shares in sorted((seed or {}).items()):
            self._earlier_batch(ticker, shares)
        if seed and seed_journaled:                          # not journaled: the sleeve begins BEHIND in its seed
            assert self.reconcile() == 0

    def close(self) -> None:
        self._tmp.cleanup()

    def decide_again(self, weights=None, as_of: str | None = None) -> None:
        """The strategy's NEXT decision: a new targets file as of the next session, with the same
        weights unless told otherwise. To everything that tells batches apart it is a new batch -
        its proposals will carry `rebalance:<sleeve>:<the new as_of>` and the new as_of in their
        metadata. The command line is typed that evening, after the close. ``as_of``: a later day
        than the next session (a weekday) - a decision made long after the one before it."""
        self.decisions += 1
        as_of = self.today = as_of or SESSIONS[self.decisions - 1]
        if weights is not None:
            self.weights = dict(weights)
            self.target = {name: int(self.weights.get(name, 0.0) * CAPITAL // price) for name, price in PRICES.items()}
        self.path = write_targets(
            Path(self._tmp.name), name=f'{as_of}.json',
            doc=make_doc(weights=self.weights, capital_usd=CAPITAL, sleeve=self.name, as_of=as_of, prices_as_of=as_of,
                         generated_at=f'{as_of}T21:05:00Z'))
        self.targets = load_targets(self.path)

    def _earlier_batch(self, name: str, shares: int) -> None:
        """Last month's BUY: proposed, approved, filled - and journaled by the reconcile that follows
        (unless the sleeve is built with ``seed_journaled=False``: filled last month, and never journaled)."""
        record = ProposalRecord(id=len(self.gateway.proposals) + 1, symbol=name, action='BUY', quantity=float(shares),
                                status='PENDING', source=f'rebalance:{self.name}:2026-08-31', group=self.group)
        self.gateway.proposals.append(record)
        order = self.operator.approve(record)
        self.broker.fill(order.order_id, shares)

    def typed_by_hand(self, symbol: str, action: str, shares: float, created_at=None) -> ProposalRecord:
        """`mmr propose SYMBOL ACTION --quantity N --group sleeve_<name>`, typed by the operator: a PENDING
        proposal in the sleeve's group with nothing of a batch about it - the SDK's default source
        (`manual`: trader/sdk.py, MMR.propose) and no `metadata['rebalance']`. It is the sleeve's all the
        same: the group is the sleeve's ledger, and once EXECUTED its fills are the sleeve's inventory."""
        self.gateway._next_id += 1                           # the id the fake store would have given it
        record = ProposalRecord(id=self.gateway._next_id, symbol=symbol, action=action, quantity=float(shares),
                                status='PENDING', source='manual', group=self.group, created_at=created_at)
        self.gateway.proposals.append(record)
        return record

    # -- what is this sleeve's, in an account and a proposal store it may share --------------------
    def proposals(self, *statuses: str) -> list[ProposalRecord]:
        return [record for record in self.gateway.proposals
                if record.group == self.group and (not statuses or record.status in statuses)]

    def orders(self) -> list:
        mine = {record.id for record in self.proposals()}
        return [order for order in self.broker.orders.values() if order.proposal_id in mine]

    # -- the command line ------------------------------------------------------------------------
    def _run(self, argv) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = main(argv, gateway_factory=lambda: self.gateway, limits=PositionLimits(), out=out)
        self.refusal = err.getvalue().strip()
        self.exit_code = code                                # like `refusal`: of the command typed last
        return code, out.getvalue()

    def plan(self) -> int:
        return self._run(['plan', str(self.path), '--today', self.today, '--band-pct', self.band])[0]

    def planned(self) -> list[tuple[str, float, str]] | None:
        """The dry run's orders as (action, shares, name) - or None when the plan is refused."""
        code, out = self._run(['plan', str(self.path), '--today', self.today, '--band-pct', self.band, '--json'])
        if code != 0:
            return None
        return [(order['action'], float(order['quantity']), order['symbol']) for order in json.loads(out)['orders']]

    def propose(self, sells_only: bool = False) -> tuple[int, list[ProposalRecord]]:
        before = len(self.gateway.proposals)
        code, _ = self._run(['propose', str(self.path), '--today', self.today, '--band-pct', self.band,
                             *(['--sells-only'] if sells_only else [])])
        return code, self.gateway.proposals[before:]

    def journal_is_current(self) -> bool | None:
        """What `status --json` says of the journal: current, or not - None when the command fails."""
        code, out = self._run(['status', self.name, '--targets-file', str(self.path), '--json'])
        return bool(json.loads(out)['journal']['current']) if code == 0 else None

    def reconcile(self) -> int:
        return self._run(['reconcile', '--sleeve', self.name])[0]

    def newly_journaled(self) -> int | None:
        """`reconcile --json`: how many executions it reports as new to the journal - None when it fails."""
        code, out = self._run(['reconcile', '--sleeve', self.name, '--json'])
        return int(json.loads(out)['inserted']) if code == 0 else None

    # -- broker truth ----------------------------------------------------------------------------
    def held(self, name: str) -> float:
        """What the sleeve's own orders have executed: its position, whatever the journal says."""
        return float(sum(order.sign * order.filled for order in self.orders() if order.symbol == name))

    def working(self, name: str) -> float:
        """Signed shares its orders can still execute."""
        return float(sum(order.sign * order.remaining for order in self.orders()
                         if order.working and order.symbol == name))

    def proposed(self, name: str) -> float:
        """Signed shares in proposals an approval would still send."""
        return float(sum((1 if record.action == 'BUY' else -1) * float(record.quantity or 0)
                         for record in self.proposals('PENDING', 'APPROVED') if record.symbol == name))

    def journal_of(self, sleeve: str) -> dict:
        """The per-name sums the journal holds under a sleeve's name - this one's or another's."""
        if self.stored_journal:
            return dict(self.gateway.store.holdings(sleeve))
        return {name: quantity for name, quantity in self.gateway.journal.get(sleeve, {}).items()}

    def journal(self, name: str) -> float:
        return float(self.journal_of(self.name).get(name, 0.0))

    def journal_is_behind(self) -> bool:
        """Some name's executions are not all in the journal: the sleeve reads as holding less than it does."""
        return any(self.held(name) - self.journal(name) > 1e-9 for name in PRICES)

    def asked_twice(self) -> dict[str, str]:
        """Per name, how the sleeve is asking for more than the distance between its holding and its
        target - empty when it is not. The harm BUG-09 causes, in shares."""
        found = {}
        for name in PRICES:
            held, target = self.held(name), self.target[name]
            asking = held + self.working(name) + self.proposed(name)
            if not min(held, target) <= asking <= max(held, target):
                found[name] = (f'holds {held:g}, target {target}, working {self.working(name):+g}, '
                               f'proposed {self.proposed(name):+g}: would end at {asking:g}')
        return found

    def room(self, name: str) -> int:
        """Whole shares between what the sleeve has asked for in a name - held, working, proposed - and
        its target (+ to buy, - to sell): what can still be asked for without asking for anything twice."""
        return int(self.target[name] - (self.held(name) + self.working(name) + self.proposed(name)))

    def is_idle(self) -> bool:
        """Nothing of the sleeve's is open or working: every share it asked for has executed or lapsed."""
        return not self.proposals('PENDING', 'APPROVED') and not any(order.working for order in self.orders())

    def check(self) -> None:
        assert self.asked_twice() == {}
        for name in PRICES:
            selling = -sum(order.sign * order.remaining for order in self.orders()
                           if order.working and order.symbol == name and order.action == 'SELL')
            selling += sum(float(record.quantity or 0) for record in self.proposals('PENDING', 'APPROVED')
                           if record.symbol == name and record.action == 'SELL')
            assert selling <= self.held(name), f'{name}: selling {selling:g} of the {self.held(name):g} it holds'
            assert self.broker.positions.get(name, 0.0) >= 0
        assert all(record.symbol != OUTSIDE_ONLY for record in self.gateway.proposals)
        if self.neighbour:
            # the other journal in the table is as it was, and nothing of this sleeve's is filed
            # under any name but its own
            assert self.journal_of(self.neighbour) == self.NEIGHBOURS_ROWS
            assert set(self.gateway.journal) <= {self.name, self.neighbour}
            assert all(fill.sleeve == self.name for fill in self.gateway.recorded)


# ---------------------------------------------------------------------------
# BUG-09, pinned
# ---------------------------------------------------------------------------

def _first_batch_working() -> Sleeve:
    """Targets 100 AAA and 125 BBB; the batch is proposed, the operator approves both proposals after the
    close, and IB is holding the two MARKET DAY orders for the open: EXECUTED, PreSubmitted, nothing filled."""
    sleeve = Sleeve(WEIGHTS[0])
    _, batch = sleeve.propose()
    for record in batch:
        sleeve.operator.approve(record)
    return sleeve


def _second_propose_while_working(partly_filled: bool) -> Sleeve:
    sleeve = _first_batch_working()
    if partly_filled:
        aaa, bbb = sorted(sleeve.broker.working_orders(), key=lambda order: order.symbol)
        sleeve.broker.fill(aaa.order_id, 80)                 # 80 of 100 AAA: still working
        sleeve.broker.fill(bbb.order_id, 125)                # BBB complete
        sleeve.reconcile()                                   # ... and journaled
    sleeve.propose()
    return sleeve


def test_the_scenario_a_batch_approved_after_the_close_is_executed_working_and_unfilled():
    sleeve = _first_batch_working()
    try:
        assert [(r.status, r.action, r.quantity, r.symbol) for r in sleeve.gateway.proposals] == [
            ('EXECUTED', 'BUY', 100.0, 'AAA'), ('EXECUTED', 'BUY', 125.0, 'BBB')]
        assert [(o.symbol, o.status, o.filled, o.remaining) for o in sleeve.broker.working_orders()] == [
            ('AAA', 'PreSubmitted', 0.0, 100.0), ('BBB', 'PreSubmitted', 0.0, 125.0)]
        assert (sleeve.working('AAA'), sleeve.working('BBB')) == (100.0, 125.0)
        sleeve.check()                                       # one batch, working: nothing asked twice
    finally:
        sleeve.close()


@pytest.mark.parametrize('partly_filled', [False, True], ids=['nothing filled', '80 of 100 filled and journaled'])
def test_a_second_propose_while_the_first_batch_is_working_asks_for_no_share_twice(partly_filled):
    """Either answer was right for the marker: create nothing, or size net of what is still working.
    The fix that landed refuses, and P15 of the spec does not leave the second answer open."""
    sleeve = _second_propose_while_working(partly_filled)
    try:
        assert sleeve.asked_twice() == {}
    finally:
        sleeve.close()


def test_a_plan_made_while_the_first_batch_is_working_does_not_size_the_working_shares_again():
    sleeve = _first_batch_working()
    try:
        planned = sleeve.planned()
        twice = {}
        for action, shares, name in planned or []:
            held, target = sleeve.held(name), sleeve.target[name]
            asking = held + sleeve.working(name) + (shares if action == 'BUY' else -shares)
            if not min(held, target) <= asking <= max(held, target):
                twice[name] = f'{action} {shares:g} beside {sleeve.working(name):+g} working: would end at {asking:g}'
        assert twice == {}
    finally:
        sleeve.close()


def _bug_09_reproduces() -> bool:
    sleeve = _second_propose_while_working(partly_filled=False)
    try:
        return bool(sleeve.asked_twice())
    finally:
        sleeve.close()


def test_once_the_orders_have_filled_and_are_journaled_a_second_propose_has_nothing_to_do():
    sleeve = _first_batch_working()
    try:
        for order in list(sleeve.broker.working_orders()):
            sleeve.broker.fill(order.order_id, order.remaining)
        code, created = sleeve.propose()                     # filled, not journaled: refused, not re-bought
        assert (code, created) == (1, []) and 'UNRECONCILED_EXECUTIONS' in sleeve.refusal
        assert sleeve.reconcile() == 0
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        assert (sleeve.held('AAA'), sleeve.held('BBB')) == (100.0, 125.0)
        sleeve.check()
    finally:
        sleeve.close()


def test_a_cancelled_remainder_is_what_the_next_batch_asks_for_and_no_more():
    """80 of 100 AAA filled, then the DAY order expired: the next batch is BUY 20 AAA, exactly."""
    sleeve = _first_batch_working()
    try:
        aaa, bbb = sorted(sleeve.broker.working_orders(), key=lambda order: order.symbol)
        sleeve.broker.fill(aaa.order_id, 80)
        sleeve.broker.cancel(aaa.order_id)
        sleeve.broker.fill(bbb.order_id, 125)
        assert sleeve.reconcile() == 0
        code, created = sleeve.propose()
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [('BUY', 20.0, 'AAA')]
        sleeve.check()
    finally:
        sleeve.close()


@pytest.mark.parametrize('held_as', ['PENDING', 'APPROVED'])
def test_an_open_sell_proposal_blocks_the_next_batch_like_any_other(held_as):
    """The sleeve holds 100 AAA and AAA has left the targets. `propose --sells-only` creates SELL 100 AAA
    and nothing else; while that proposal is open - PENDING, or claimed by an approval in flight - typing
    `propose` again creates neither the SELL a second time nor the BUYs it was to fund. (Until this, the
    state machine was the only test in the repository that failed when an open SELL did not block, or
    when `propose` ignored --sells-only.)"""
    sleeve = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0')              # targets: BBB, CCC, DDD
    try:
        code, batch = sleeve.propose(sells_only=True)
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in batch] == [('SELL', 100.0, 'AAA')]
        if held_as == 'APPROVED':
            sleeve.operator.claim(batch[0])
        for sells_only in (True, False):
            code, created = sleeve.propose(sells_only)
            assert (code, created) == (1, []) and 'DUPLICATE_BATCH' in sleeve.refusal
        sleeve.check()
    finally:
        sleeve.close()


def test_the_models_working_order_is_what_the_real_order_tracker_reports_for_one():
    """The broker model's observation of a just-approved order, against a row built by the real
    OrderLifecycleTracker from real ib_async objects for a MARKET DAY order IB is holding (ib_async 3:
    orderStatus.filled is None until TWS reports)."""
    from ib_async import Contract, Order, OrderStatus, Trade

    from trader.rebalance.sdk_gateway import evidence_from_snapshot
    from trader.trading.order_lifecycle import OrderLifecycleTracker
    from test_rebalance_gateway import snapshot_reply

    sleeve = _first_batch_working()
    try:
        modelled = {order.order_id: sleeve.broker.observation(order) for order in sleeve.broker.working_orders()}
        tracker = OrderLifecycleTracker()
        try:
            for order in sleeve.broker.working_orders():
                tracker.on_trade(Trade(
                    contract=Contract(conId=1, symbol=order.symbol, secType='STK', exchange='SMART', currency='USD'),
                    order=Order(orderId=order.order_id, action=order.action, totalQuantity=order.total,
                                orderType='MKT', tif='DAY', account='DUM000001', orderRef='proposal'),
                    orderStatus=OrderStatus(orderId=order.order_id, status='PreSubmitted'), fills=[], log=[]))
            rows = tracker.snapshot()
        finally:
            tracker.close(timeout=0)
        real = evidence_from_snapshot(snapshot_reply(orders=rows), list(modelled))
        assert {observation.order_id: observation for observation in real.orders} == modelled
    finally:
        sleeve.close()


# ---------------------------------------------------------------------------
# Over the production journal: each execution once, however it arrives and however often it is asked
# ---------------------------------------------------------------------------

def _receipts(sleeve: Sleeve) -> list[str]:
    """The id of every execution the broker has reported for the sleeve's orders."""
    return sorted(receipt.exec_id for order in sleeve.broker.orders.values() for receipt in order.receipts)


def test_over_the_production_journal_executions_that_arrive_in_pieces_are_each_journaled_once():
    """The fake journal drops a repeated execution by itself, so nothing else in this file - the machine
    included - shows that the REBALANCER journals an execution once: with the store's exec_id check
    deleted, every test here passed. This is the same command line over the real ``SleeveFillsStore``:
    one order fills in three pieces across three reconciles, one proposal is at the broker as two
    orders, and reconcile is run again each time with nothing new to find."""
    sleeve = Sleeve(WEIGHTS[0], stored_journal=True)         # targets: 100 AAA, 125 BBB
    try:
        _, batch = sleeve.propose()
        aaa_record, bbb_record = sorted(batch, key=lambda record: record.symbol)
        aaa = sleeve.operator.approve(aaa_record)                                    # order 901
        bbb_first, bbb_second = sleeve.operator.approve_in_two(bbb_record, 100)      # orders 902 (100) and 903 (25)
        assert sleeve.newly_journaled() == 0                 # nothing has executed

        sleeve.broker.fill(aaa.order_id, 30)
        assert sleeve.newly_journaled() == 1
        sleeve.broker.fill(aaa.order_id, 50)
        sleeve.broker.fill(bbb_first.order_id, 100)
        assert sleeve.newly_journaled() == 2                 # the two new ones: the first 30 are not journaled again
        assert sleeve.newly_journaled() == 0
        sleeve.broker.fill(aaa.order_id, 20)
        sleeve.broker.fill(bbb_second.order_id, 25)
        assert sleeve.newly_journaled() == 2
        assert sleeve.newly_journaled() == 0

        rows = sleeve.gateway.store.list_fills('s2p')
        assert sorted(row.exec_id for row in rows) == _receipts(sleeve)
        assert sorted((row.ticker, row.quantity, row.order_id) for row in rows) == [
            ('AAA', 20.0, '901'), ('AAA', 30.0, '901'), ('AAA', 50.0, '901'),
            ('BBB', 25.0, '903'), ('BBB', 100.0, '902')]
        assert sleeve.gateway.store.holdings('s2p') == {'AAA': 100.0, 'BBB': 125.0}
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        sleeve.check()
    finally:
        sleeve.close()


def test_over_the_production_journal_a_sale_sent_as_two_orders_leaves_the_sleeve_flat():
    """The sleeve holds 100 AAA and AAA has left the targets. SELL 100 goes out as a reduction of 60 and a
    remainder of 40 (both order ids on the proposal) and both fill: the journal is 100 - 60 - 40, not
    100 - 60 with forty sold shares still counted as held."""
    sleeve = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0', stored_journal=True)     # targets: BBB, CCC, DDD
    try:
        _, batch = sleeve.propose(sells_only=True)
        (sale,) = batch
        assert (sale.action, sale.quantity, sale.symbol) == ('SELL', 100.0, 'AAA')
        reduction, remainder = sleeve.operator.approve_in_two(sale, 60)
        sleeve.broker.fill(reduction.order_id, 60)
        sleeve.broker.fill(remainder.order_id, 40)
        assert sleeve.newly_journaled() == 2 and sleeve.newly_journaled() == 0
        assert sleeve.gateway.store.holdings('s2p') == {'AAA': 0.0}
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.broker.positions['AAA']) == (0.0, 0.0, 0.0)
        assert all(action == 'BUY' and name != 'AAA' for action, _, name in sleeve.planned())
        sleeve.check()
    finally:
        sleeve.close()


# ---------------------------------------------------------------------------
# Two sleeves in one account, one proposal store and one journal table
# ---------------------------------------------------------------------------

def _filed(sleeve: Sleeve) -> dict:
    """Every row of the journal table by the sleeve it is filed under, read off the table itself."""
    return {name: sorted((row.ticker, row.quantity) for row in rows)
            for name, rows in sleeve.gateway.journals().items()}


def _approved_and_filled(sleeve: Sleeve, batch) -> None:
    for record in batch:
        order = sleeve.operator.approve(record)
        sleeve.broker.fill(order.order_id, order.remaining)


def test_two_sleeves_in_one_account_and_one_journal_keep_their_own_books_through_the_command_line():
    """`alpha` targets 100 AAA and 125 BBB, `s2p_live` 50 AAA and 40 CCC: the same account, the same
    proposal store, the same `sleeve_fills` table, and one name in common. Each command is typed for one
    of them and is about that one: what it journals is filed under its name, what it plans is sized
    from its journal, and the other's unjournaled executions are the other's problem."""
    alpha = Sleeve(WEIGHTS[0], name='alpha', stored_journal=True)
    live = Sleeve(WEIGHTS[1], name='s2p_live', beside=alpha)
    try:
        code, batch = alpha.propose()
        assert code == 0 and sorted((r.action, r.quantity, r.symbol, r.group, r.source) for r in batch) == [
            ('BUY', 100.0, 'AAA', 'sleeve_alpha', 'rebalance:alpha:2026-09-28'),
            ('BUY', 125.0, 'BBB', 'sleeve_alpha', 'rebalance:alpha:2026-09-28')]
        code, created = alpha.propose()                      # its own open batch blocks a second one ...
        assert (code, created) == (1, []) and 'DUPLICATE_BATCH' in alpha.refusal
        _approved_and_filled(alpha, batch)
        code, created = alpha.propose()                      # filled and not journaled: alpha may not plan
        assert (code, created) == (1, []) and 'UNRECONCILED_EXECUTIONS' in alpha.refusal
        assert _filed(alpha) == {}

        # ... and the other sleeve may: nothing of ITS is unjournaled or open, and the 100 AAA in the
        # account are not its own - it buys its whole target
        code, batch = live.propose()
        assert code == 0 and sorted((r.action, r.quantity, r.symbol, r.group, r.source) for r in batch) == [
            ('BUY', 40.0, 'CCC', 'sleeve_s2p_live', 'rebalance:s2p_live:2026-09-28'),
            ('BUY', 50.0, 'AAA', 'sleeve_s2p_live', 'rebalance:s2p_live:2026-09-28')]
        code, created = live.propose()
        assert (code, created) == (1, []) and 'DUPLICATE_BATCH' in live.refusal
        assert sorted(live.gateway.groups) == ['sleeve_alpha', 'sleeve_s2p_live']       # each batch made its own group
        assert {record.metadata['rebalance']['sleeve'] for record in batch} == {'s2p_live'}
        _approved_and_filled(live, batch)
        assert alpha.broker.positions == {'AAA': 150.0, 'BBB': 125.0, 'CCC': 40.0}

        assert alpha.newly_journaled() == 2                  # `reconcile --sleeve alpha`: alpha's two, under alpha
        assert _filed(alpha) == {'alpha': [('AAA', 100.0), ('BBB', 125.0)]}
        code, created = alpha.propose()                      # alpha is current and on target ...
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in alpha.refusal
        code, created = live.propose()                       # ... and the other sleeve is still behind
        assert (code, created) == (1, []) and 'UNRECONCILED_EXECUTIONS' in live.refusal

        assert live.newly_journaled() == 2
        assert _filed(alpha) == {'alpha': [('AAA', 100.0), ('BBB', 125.0)], 's2p_live': [('AAA', 50.0), ('CCC', 40.0)]}
        assert alpha.journal_of('alpha') == {'AAA': 100.0, 'BBB': 125.0}
        assert live.journal_of('s2p_live') == {'AAA': 50.0, 'CCC': 40.0} and live.journal_of('s2p') == {}
        for sleeve in (alpha, live):                         # again, for each: nothing new, nothing to do
            assert sleeve.newly_journaled() == 0
            code, created = sleeve.propose()
            assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
            sleeve.check()
        assert (alpha.held('AAA'), live.held('AAA'), alpha.broker.positions['AAA']) == (100.0, 50.0, 150.0)
    finally:
        live.close()
        alpha.close()


def test_a_sleeve_that_leaves_a_name_sells_its_own_shares_of_it_and_the_other_sleeves_stay():
    """`s2p` holds 100 AAA and AAA has left its targets; `s2p_live` - a sleeve whose name begins with the
    other's - holds 50 AAA and is on target in it. The account holds 150. `s2p` sells its 100, not 150,
    its sale is journaled against ITS journal, and the other sleeve's 50 are neither sold nor bought."""
    s2p = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0', stored_journal=True)             # targets: BBB, CCC, DDD
    live = Sleeve(WEIGHTS[1], seed={'AAA': 50}, band='0', name='s2p_live', beside=s2p)     # targets: 50 AAA, 40 CCC
    try:
        assert _filed(s2p) == {'s2p': [('AAA', 100.0)], 's2p_live': [('AAA', 50.0)]}
        assert s2p.broker.positions == {'AAA': 150.0}
        code, batch = s2p.propose(sells_only=True)
        assert code == 0 and [(r.action, r.quantity, r.symbol, r.group) for r in batch] == [
            ('SELL', 100.0, 'AAA', 'sleeve_s2p')]
        _approved_and_filled(s2p, batch)
        assert s2p.newly_journaled() == 1
        assert _filed(s2p) == {'s2p': [('AAA', -100.0), ('AAA', 100.0)], 's2p_live': [('AAA', 50.0)]}
        assert (s2p.journal('AAA'), live.journal('AAA'), s2p.broker.positions['AAA']) == (0.0, 50.0, 50.0)
        code, batch = live.propose()                         # on target in AAA: it buys its CCC and nothing else
        assert code == 0 and [(r.action, r.quantity, r.symbol, r.group) for r in batch] == [
            ('BUY', 40.0, 'CCC', 'sleeve_s2p_live')]
        assert all(action == 'BUY' and name != 'AAA' for action, _, name in s2p.planned())
        for sleeve in (s2p, live):
            sleeve.check()
    finally:
        live.close()
        s2p.close()


@pytest.mark.parametrize('order_ids, receipts, resolved', [
    ((901,), [('a', 901, 40.0)], True),                              # one order: its receipt covers the 40
    ((901, 902), [('a', 901, 25.0), ('b', 902, 15.0)], False),       # two orders: 25 + 15 cover the 40 - refused
])
def test_today_receipts_alone_never_resolve_a_proposal_that_was_sent_as_two_orders(order_ids, receipts, resolved):
    """WP16-F5, a finding recorded for the owner. TODAY'S ANSWER, pinned - fail-closed, so not a defect
    marker. When the order tracker never observed an order, reconcile accepts receipts that account for
    the whole SUBMITTED quantity, which is the proposal's. A proposal sent as two orders has two chains
    of receipts and each is measured against that whole: neither order resolves, reconcile refuses and
    plan / propose refuse with it for as long as the tracker has no observation - where the same 40
    shares sent as one order are journaled. Nothing wrong is journaled or bought; the sleeve is stuck."""
    from rebalance_fakes import FakeGateway, evidence, executed, receipt
    from trader.rebalance.fills import check_journal_current, reconcile_sleeve
    from trader.rebalance.plan import Refusal
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 40, order_ids=order_ids)], positions={'AAPL': 40.0},
        evidence=evidence([], [receipt(*one) for one in receipts], complete=False))      # no observation at all
    if resolved:
        assert reconcile_sleeve('s2p', gateway).holdings == {'AAPL': 40.0}
        check_journal_current('s2p', gateway)
        return
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE'
    assert 'receipts cover 25 of the submitted 40' in refusal.value.message and gateway.recorded == []
    with pytest.raises(Refusal) as refusal:
        check_journal_current('s2p', gateway)
    assert refusal.value.code == 'JOURNAL_UNCONFIRMED'


# ---------------------------------------------------------------------------
# BUG-09 on the real stack: ProposalStore, MMR.propose, SdkGateway, tracker rows
# ---------------------------------------------------------------------------

def _tracker_row(order_id: int, symbol: str, quantity: float) -> dict:
    from ib_async import Contract, Order, OrderStatus, Trade

    from trader.trading.order_lifecycle import OrderLifecycleTracker
    tracker = OrderLifecycleTracker()
    try:
        tracker.on_trade(Trade(
            contract=Contract(conId=1, symbol=symbol, secType='STK', exchange='SMART', currency='USD'),
            order=Order(orderId=order_id, action='BUY', totalQuantity=quantity, orderType='MKT', tif='DAY',
                        account='DUM000001', orderRef='proposal'),
            orderStatus=OrderStatus(orderId=order_id, status='PreSubmitted'), fills=[], log=[]))
        (row,) = tracker.snapshot()
        return row
    finally:
        tracker.close(timeout=0)


def _real_stack_after_the_first_batch_was_approved(tmp_path, duckdb_path):
    from test_rebalance_integration import GatewayWithFakedIB, _shell_mmr
    from trader.data.proposal_store import ProposalStore
    gateway = GatewayWithFakedIB(_shell_mmr(duckdb_path), positions={}, prices={'AAPL': 200.0, 'MSFT': 400.0})
    path = write_targets(tmp_path)                           # 25 AAPL, 7 MSFT of $10,000
    argv = ['propose', str(path), '--today', '2026-09-29']
    first = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    store = ProposalStore(duckdb_path)
    for proposal in store.query(limit=50):
        store.update_metadata(proposal.id, {'submission_quantity': float(proposal.quantity)})
        store.try_transition(proposal.id, 'PENDING', 'APPROVED')
        store.try_transition(proposal.id, 'APPROVED', 'EXECUTED', order_ids=[900 + proposal.id])
        gateway._mmr.broker_orders.append(_tracker_row(900 + proposal.id, proposal.symbol, float(proposal.quantity)))
    return gateway, store, argv, first


def test_the_real_stack_scenario_two_executed_proposals_whose_orders_ib_is_holding(tmp_path, tmp_duckdb_path):
    gateway, store, _, first = _real_stack_after_the_first_batch_was_approved(tmp_path, tmp_duckdb_path)
    assert first == 0
    assert sorted((p.status, p.action, p.quantity, p.symbol, list(p.order_ids)) for p in store.query(limit=50)) == [
        ('EXECUTED', 'BUY', 7.0, 'MSFT', [902]), ('EXECUTED', 'BUY', 25.0, 'AAPL', [901])]
    assert sorted((row['orderId'], row['status'], row['filled'], row['fillQuantityKnown'], row['totalQuantity'])
                  for row in gateway._mmr.broker_orders) == [(901, 'PreSubmitted', 0.0, True, 25.0),
                                                              (902, 'PreSubmitted', 0.0, True, 7.0)]


def test_on_the_real_stack_a_second_propose_while_the_orders_rest_at_the_broker_stores_nothing_new(
        tmp_path, tmp_duckdb_path):
    gateway, store, argv, _ = _real_stack_after_the_first_batch_was_approved(tmp_path, tmp_duckdb_path)
    with contextlib.redirect_stderr(io.StringIO()):
        main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    asked = {}
    for proposal in store.query(limit=50):                   # EXECUTED and resting, or PENDING
        asked[proposal.symbol] = asked.get(proposal.symbol, 0.0) + float(proposal.quantity)
    assert asked == {'AAPL': 25.0, 'MSFT': 7.0}


# ---------------------------------------------------------------------------
# A sequence the machine does not walk: outside shares of a name the sleeve trades
# ---------------------------------------------------------------------------

def _sold_not_yet_journaled(outside: float) -> Sleeve:
    """The sleeve holds 100 AAA and its target is now 50: SELL 50 is proposed, approved and FILLS.
    `reconcile` has not been run, and the account also holds ``outside`` AAA the sleeve never bought."""
    sleeve = Sleeve(WEIGHTS[1], seed={'AAA': 100, 'CCC': 40}, band='0')
    _, batch = sleeve.propose()
    for record in batch:
        order = sleeve.operator.approve(record)
        sleeve.broker.fill(order.order_id, order.remaining)
    if outside:
        sleeve.broker.trade_outside_the_sleeve('AAA', outside)
    return sleeve


def test_the_scenario_a_filled_sell_not_yet_journaled():
    sleeve = _sold_not_yet_journaled(outside=40.0)
    try:
        assert [(r.status, r.action, r.quantity, r.symbol) for r in sleeve.gateway.proposals[2:]] == [
            ('EXECUTED', 'SELL', 50.0, 'AAA')]
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.broker.positions['AAA']) == (50.0, 100.0, 90.0)
        assert sleeve.broker.working_orders() == [] and not sleeve.journal_is_behind()
        sleeve.check()
    finally:
        sleeve.close()


def test_without_outside_shares_the_clamp_to_ib_makes_an_unjournaled_sell_harmless():
    """fills.unjournaled_quantities: "A journal that holds more than the executions explain is clamped
    to IB by the plan". True when IB shows only the sleeve's shares: nothing is proposed (today because
    there is nothing to do; a sleeve that asked for `reconcile` first would be as harmless)."""
    sleeve = _sold_not_yet_journaled(outside=0.0)
    try:
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and sleeve.refusal
        sleeve.check()
    finally:
        sleeve.close()


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='WP16-F3 (new finding, no BUG id in the register): an EXECUTED SELL that has filled '
                          'but is not yet journaled is proposed AGAIN when the account also holds outside '
                          'shares of the name - check_journal_current ignores an unjournaled sell because '
                          '"the plan clamps to IB", and IB then shows more than the sleeve owns')
def test_a_filled_sell_is_not_proposed_again_because_outside_shares_hide_it():
    sleeve = _sold_not_yet_journaled(outside=40.0)
    try:
        sleeve.propose()
        assert sleeve.asked_twice() == {}
    finally:
        sleeve.close()


def test_control_after_reconcile_the_outside_shares_change_nothing():
    sleeve = _sold_not_yet_journaled(outside=40.0)
    try:
        assert sleeve.reconcile() == 0
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        sleeve.check()
    finally:
        sleeve.close()


# ---------------------------------------------------------------------------
# A sleeve decides again (1): what an earlier batch journaled does not hide what the newest bought
# ---------------------------------------------------------------------------

THE_SIXTY_CAME_FROM = ['an earlier decision typed at the command line', 'a batch that carries no rebalance metadata']


def _topped_up_this_morning(stored_journal: bool = False, the_sixty_came_from: str = THE_SIXTY_CAME_FROM[0]) -> Sleeve:
    """The sleeve's target is 100 AAA. It holds 60, journaled, from an earlier batch - and the newest
    batch, BUY 40 AAA, was proposed, approved and FILLS. `reconcile` has not run since.

    The sixty came from an earlier DECISION typed at the command line (BUY 100 proposed and approved, 60
    filled, the DAY order expired, `reconcile`; then the next decision - a new targets file, the same
    weights - is the batch of the forty), or from last month's batch as this harness seeds one: a
    proposal with a source and NO `metadata['rebalance']`, as a row written by hand or by an older
    version is (then the forty are the first decision's batch)."""
    if the_sixty_came_from == THE_SIXTY_CAME_FROM[1]:
        sleeve = Sleeve({'AAA': 0.5}, seed={'AAA': 60}, stored_journal=stored_journal)
    else:
        sleeve = Sleeve({'AAA': 0.5}, stored_journal=stored_journal)
        _, (first,) = sleeve.propose()
        order = sleeve.operator.approve(first)
        sleeve.broker.fill(order.order_id, 60)
        sleeve.broker.cancel(order.order_id)
        assert sleeve.reconcile() == 0
        sleeve.decide_again()
    _, (second,) = sleeve.propose()
    order = sleeve.operator.approve(second)
    sleeve.broker.fill(order.order_id, 40)
    return sleeve


def test_the_scenario_two_decisions_are_two_batches_and_the_journal_holds_the_first():
    """Both batches are written by the command line itself, so each proposal carries what production
    stamps a batch with: the source and - in its metadata - the decision's as_of and targets file."""
    sleeve = _topped_up_this_morning()
    try:
        first, second = sleeve.gateway.proposals
        assert [(r.status, r.action, r.quantity, r.symbol, r.source, r.metadata['rebalance']['as_of'],
                 Path(r.metadata['rebalance']['targets_file']).name) for r in (first, second)] == [
            ('EXECUTED', 'BUY', 100.0, 'AAA', 'rebalance:s2p:2026-09-28', '2026-09-28', '2026-09-28.json'),
            ('EXECUTED', 'BUY', 40.0, 'AAA', 'rebalance:s2p:2026-09-29', '2026-09-29', '2026-09-29.json')]
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.broker.positions['AAA']) == (100.0, 60.0, 100.0)
        assert sleeve.broker.working_orders() == [] and sleeve.journal_is_behind()
        sleeve.check()
    finally:
        sleeve.close()


def test_the_scenario_the_sixty_can_also_be_a_batch_with_no_rebalance_metadata():
    sleeve = _topped_up_this_morning(the_sixty_came_from=THE_SIXTY_CAME_FROM[1])
    try:
        first, second = sleeve.gateway.proposals
        assert (first.status, first.quantity, first.source, dict(first.metadata)) == (
            'EXECUTED', 60.0, 'rebalance:s2p:2026-08-31', {'submission_quantity': 60.0})
        assert (second.status, second.quantity, second.source, second.metadata['rebalance']['as_of']) == (
            'EXECUTED', 40.0, 'rebalance:s2p:2026-09-28', '2026-09-28')
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.broker.positions['AAA']) == (100.0, 60.0, 100.0)
        assert sleeve.broker.working_orders() == [] and sleeve.journal_is_behind()
    finally:
        sleeve.close()


@pytest.mark.parametrize('stored_journal', [False, True], ids=['the fake journal', 'the production journal'])
@pytest.mark.parametrize('typed_for', ['the same decision', 'the next decision'])
@pytest.mark.parametrize('the_sixty_came_from', THE_SIXTY_CAME_FROM)
def test_sixty_shares_journaled_by_an_earlier_batch_do_not_hide_forty_the_newest_batch_bought(
        the_sixty_came_from, typed_for, stored_journal):
    """The sleeve holds 100 AAA and its journal says 60: read from that journal it is 40 short of its
    target and would buy them again. `plan`, `propose` and `status` each say the journal is behind - by
    the forty, whatever the sixty of the earlier batch add up to - and nothing is created; after
    `reconcile` there is nothing to do. A journal check that sets the NEWEST batch's fills against the
    journal of all of them finds 40 <= 60 and lets the plan through (third review; three such checks
    failed no pinned sequence)."""
    sleeve = _topped_up_this_morning(stored_journal, the_sixty_came_from)
    try:
        if typed_for == 'the next decision':
            sleeve.decide_again()
        assert sleeve.plan() == 1, 'planned on a journal that is 40 AAA behind the broker'
        assert 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'AAA +40' in sleeve.refusal
        assert sleeve.journal_is_current() is False
        code, created = sleeve.propose()
        assert (code, created) == (1, []), f'proposed {[(r.action, r.quantity, r.symbol) for r in created]} again'
        assert 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'AAA +40' in sleeve.refusal
        sleeve.check()

        assert sleeve.newly_journaled() == 1 and sleeve.journal('AAA') == 100.0
        assert sleeve.journal_is_current() is True
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        assert (sleeve.held('AAA'), sleeve.broker.positions['AAA']) == (100.0, 100.0)
        sleeve.check()
    finally:
        sleeve.close()


def test_on_the_real_stack_last_months_journal_does_not_hide_this_mornings_fill(tmp_path, tmp_duckdb_path, capsys):
    """The same through the real ProposalStore, MMR.propose, SdkGateway and the production journal, a
    month apart: the decision of 2026-08-31 bought 15 AAPL (journaled on 1 September); the decision of
    2026-09-28 wants 25, so BUY 10 was approved and filled on the 29th. The store's rows are the batch
    as production writes it - source, metadata, and a time of creation a month before the next."""
    import datetime as dt

    from test_rebalance_integration import GatewayWithFakedIB, _fill_everything, _shell_mmr
    from trader.data.proposal_store import ProposalStore
    from trader.rebalance.fills import SleeveFillsStore
    gateway = GatewayWithFakedIB(_shell_mmr(tmp_duckdb_path), positions={}, prices={'AAPL': 200.0, 'MSFT': 400.0})
    store, journal = ProposalStore(tmp_duckdb_path), SleeveFillsStore(tmp_duckdb_path)
    targets_dir = tmp_path / 'targets'
    sleeve = ['--sleeve', 's2p', '--targets-dir', str(targets_dir)]

    def typed(*argv) -> tuple[int, str]:
        out = io.StringIO()
        return main(list(argv), gateway_factory=lambda: gateway, limits=PositionLimits(), out=out), out.getvalue()

    write_targets(targets_dir, make_doc(as_of='2026-08-31', prices_as_of='2026-08-31', weights={'AAPL': 0.3},
                                        generated_at='2026-08-31T21:05:00Z'), name='2026-08-31.json', sleeve_dir=True)
    assert typed('propose', *sleeve, '--today', '2026-09-01')[0] == 0
    _fill_everything(store, gateway._mmr, dt.datetime(2026, 9, 1, 14, 31, tzinfo=dt.timezone.utc))
    gateway._positions = {'AAPL': 15.0}
    assert typed('reconcile', *sleeve[:2])[0] == 0 and journal.holdings('s2p') == {'AAPL': 15.0}

    def created(source: str, when: dt.datetime) -> None:
        """The store stamps a row with the wall clock of this test: put it where the calendar says it was."""
        store.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE source = ?',
                         [when, when + dt.timedelta(minutes=1), source])

    created('rebalance:s2p:2026-08-31', dt.datetime(2026, 9, 1, 9, 35))
    write_targets(targets_dir, make_doc(weights={'AAPL': 0.5}), sleeve_dir=True)          # as of 2026-09-28
    assert typed('propose', *sleeve, '--today', '2026-09-29')[0] == 0
    _fill_everything(store, gateway._mmr, dt.datetime(2026, 9, 29, 13, 31, tzinfo=dt.timezone.utc))
    created('rebalance:s2p:2026-09-28', dt.datetime(2026, 9, 29, 9, 35))
    gateway._positions = {'AAPL': 25.0}
    last_month, this_month = sorted(store.query(limit=50), key=lambda proposal: proposal.id)
    assert [(p.status, p.action, p.quantity, p.symbol, p.source, p.metadata['rebalance']['as_of'], list(p.order_ids),
             p.created_at) for p in (last_month, this_month)] == [
        ('EXECUTED', 'BUY', 15.0, 'AAPL', 'rebalance:s2p:2026-08-31', '2026-08-31', [901], dt.datetime(2026, 9, 1, 9, 35)),
        ('EXECUTED', 'BUY', 10.0, 'AAPL', 'rebalance:s2p:2026-09-28', '2026-09-28', [902], dt.datetime(2026, 9, 29, 9, 35))]
    assert journal.holdings('s2p') == {'AAPL': 15.0}

    capsys.readouterr()
    for command in ('plan', 'propose'):
        assert typed(command, *sleeve, '--today', '2026-09-29') == (1, '')
        assert capsys.readouterr().err.startswith(
            'refused (UNRECONCILED_EXECUTIONS): broker executions of sleeve s2p are not in the sleeve_fills '
            'journal for 1 ticker(s): AAPL +10.')
    code, out = typed('status', 's2p', '--targets-dir', str(targets_dir), '--json')
    assert code == 0 and json.loads(out)['journal']['current'] is False
    assert len(store.query(limit=50)) == 2 and journal.holdings('s2p') == {'AAPL': 15.0}     # nothing stored

    assert typed('reconcile', *sleeve[:2])[0] == 0 and journal.holdings('s2p') == {'AAPL': 25.0}
    assert typed('propose', *sleeve, '--today', '2026-09-29') == (1, '')
    assert capsys.readouterr().err.startswith('refused (NOTHING_TO_DO)') and len(store.query(limit=50)) == 2


# ---------------------------------------------------------------------------
# A sleeve decides again (2): BUG-09, the half a fix keyed on the batch leaves open
# ---------------------------------------------------------------------------
#
# Every BUG-09 sequence above types `propose` twice for the SAME decision. A fix that refuses a batch
# while orders of that batch are working - the shape DUPLICATE_BATCH already has - stops all of them,
# and the next decision, which is a new batch, is still proposed in full beside the working orders
# (third review: such a fix expired the four markers above exactly as the right one does, and nothing
# else failed). The sequences below are BUG-09's as well and fail under that fix; they were strict
# xfails until the right one landed (fix unit U14, 76f3f876). Each states harm in shares or dollars -
# "create nothing" and "size net of what is still working" both satisfied the markers - and, since
# the fix that landed REFUSES, that the command is refused: it exits 1, creates nothing, and what it
# says on standard error begins `refused (ORDERS_WORKING)`. Harm alone passed for a command that
# created nothing and said nothing; harm and the WORD on standard error passed for one that printed
# it as a warning, exited 0 and proposed a batch sized net of the working orders - SELL 40 CCC of
# the 0 the sleeve holds - and for one that refused, said so and exited 0 (review of this file's
# adaptation to U14, 2026-12-14).

def _the_scenario_is(as_described: bool, what: str) -> None:
    """A precondition INSIDE a strict-xfail test (the BUG-09 sequences were such tests until fix unit
    U14; NEW-WP-16-3's still is). Written as an assertion it would fail as an AssertionError - which
    is exactly what the marker expects of the defect - and a scenario that had stopped being the one
    the marker is about would go on reading as the defect."""
    if not as_described:
        raise RuntimeError(f'the scenario is no longer the one this marker is about: {what}')


def _the_next_decision_while_the_previous_batch_is_working(partly_filled: bool, weights=None) -> Sleeve:
    """The first batch (BUY 100 AAA, BUY 125 BBB) is approved after the close and rests at the broker.
    The strategy decides again - the next session's targets file - and `propose` is typed for it."""
    sleeve = _first_batch_working()
    if partly_filled:
        aaa, bbb = sorted(sleeve.broker.working_orders(), key=lambda order: order.symbol)
        sleeve.broker.fill(aaa.order_id, 80)                 # 80 of 100 AAA: still working
        sleeve.broker.fill(bbb.order_id, 125)                # BBB complete
        sleeve.reconcile()                                   # ... and journaled
    sleeve.decide_again(weights)
    sleeve.propose()
    return sleeve


def test_the_scenario_the_next_decision_is_another_batch_than_the_one_resting_at_the_broker():
    sleeve = _first_batch_working()
    try:
        sleeve.decide_again()
        assert {record.source for record in sleeve.gateway.proposals} == {'rebalance:s2p:2026-09-28'}
        assert (sleeve.targets.source, sleeve.targets.as_of.isoformat(), sleeve.today) == (
            'rebalance:s2p:2026-09-29', '2026-09-29', '2026-09-29')
        assert sleeve.target == {'AAA': 100, 'BBB': 125, 'CCC': 0, 'DDD': 0}             # the same weights
        assert [(o.symbol, o.status, o.remaining) for o in sleeve.broker.working_orders()] == [
            ('AAA', 'PreSubmitted', 100.0), ('BBB', 'PreSubmitted', 125.0)]
        sleeve.check()                                       # deciding again asks for nothing
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix keyed on the batch being planned fails it.
@pytest.mark.parametrize('partly_filled', [False, True], ids=['nothing filled', '80 of 100 filled and journaled'])
def test_the_next_decision_proposed_while_the_previous_batch_is_working_asks_for_no_share_twice(partly_filled):
    """Either answer was right for the marker: create nothing, or size net of what is still working.
    The fix that landed refuses: exit 1, nothing created, `refused (ORDERS_WORKING)`."""
    sleeve = _the_next_decision_while_the_previous_batch_is_working(partly_filled)
    try:
        assert sleeve.asked_twice() == {}
        assert (sleeve.exit_code, sleeve.proposals('PENDING', 'APPROVED')) == (1, [])     # of the helper's `propose`
        assert sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09, the dry run of the next decision: a strict xfail until fix unit U14 (76f3f876) refused the plan too.
def test_a_plan_of_the_next_decision_made_while_the_previous_batch_is_working_does_not_size_it_again():
    sleeve = _first_batch_working()
    try:
        sleeve.decide_again()
        twice = {}
        for action, shares, name in sleeve.planned() or []:
            held, target = sleeve.held(name), sleeve.target[name]
            asking = held + sleeve.working(name) + (shares if action == 'BUY' else -shares)
            if not min(held, target) <= asking <= max(held, target):
                twice[name] = f'{action} {shares:g} beside {sleeve.working(name):+g} working: would end at {asking:g}'
        assert twice == {}
        assert sleeve.exit_code == 1 and sleeve.refusal.startswith('refused (ORDERS_WORKING)')    # of that dry run
        assert sleeve.plan() == 1 and sleeve.refusal.startswith('refused (ORDERS_WORKING)')       # ... and without --json
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that refuses only an identical working order fails it.
def test_a_next_decision_that_wants_more_of_a_working_name_asks_only_for_the_difference():
    """The first decision targets 50 AAA and its order rests at the broker; the next targets 100 AAA and
    125 BBB. Fifty are already asked for: for the marker the sleeve could ask for fifty more, or wait.
    The fix that landed makes it wait: the command is refused, and nothing is created."""
    sleeve = Sleeve({'AAA': 0.25})
    try:
        _, (first,) = sleeve.propose()
        sleeve.operator.approve(first)
        _the_scenario_is((sleeve.working('AAA'), sleeve.target['AAA']) == (50.0, 50), 'BUY 50 AAA working, target 50')
        sleeve.decide_again({'AAA': 0.5, 'BBB': 0.25})
        _the_scenario_is((sleeve.target['AAA'], sleeve.target['BBB']) == (100, 125), 'the next targets: 100 and 125')
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def _asked_for_in_dollars(sleeve: Sleeve) -> float:
    """What the sleeve holds, plus everything it has asked the broker and the operator for, at the
    prices it plans at: its exposure once all of it has executed."""
    return float(sum((sleeve.held(name) + sleeve.working(name) + sleeve.proposed(name)) * price
                     for name, price in PRICES.items()))


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that looks only at the NAMES being planned fails it.
def test_a_next_decision_in_other_names_does_not_spend_the_capital_the_working_batch_is_spending():
    """The first decision puts half the sleeve into CCC and its order rests at the broker. The strategy
    then rotates completely: AAA, BBB and DDD for $8,748. Proposed beside the working order - as it was
    until the fix - no share would be asked for twice, and if all of it executed the sleeve would hold
    $13,748 of a capital of $10,000 (D15 refuses a plan whose exposure exceeds the capital)."""
    sleeve = Sleeve({'CCC': 0.5})
    try:
        _, (first,) = sleeve.propose()
        sleeve.operator.approve(first)
        _the_scenario_is(_asked_for_in_dollars(sleeve) == 5_000.0, '40 CCC at $125 working, nothing else')
        sleeve.decide_again({'AAA': 0.5, 'BBB': 0.25, 'DDD': 0.125})
        code, created = sleeve.propose()
        assert _asked_for_in_dollars(sleeve) <= CAPITAL
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that looks only at working BUYs fails it.
@pytest.mark.parametrize('typed_for', ['the same decision', 'the next decision'])
def test_a_sale_resting_at_the_broker_is_not_proposed_a_second_time(typed_for):
    """The sleeve holds 100 AAA and AAA has left its targets. `propose --sells-only` creates SELL 100
    AAA; it is approved after the close and rests at the broker. Typed again, the command may create
    nothing or wait - it may not ask to sell the same hundred shares twice. The fix that landed
    refuses it."""
    sleeve = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0')                 # targets: BBB, CCC, DDD
    try:
        _, (sale,) = sleeve.propose(sells_only=True)
        sleeve.operator.approve(sale)
        _the_scenario_is((sleeve.held('AAA'), sleeve.working('AAA'), sleeve.asked_twice()) == (100.0, -100.0, {}),
                         'holds 100 AAA, SELL 100 working, nothing asked for twice yet')
        if typed_for == 'the next decision':
            sleeve.decide_again()
        code, created = sleeve.propose(sells_only=True)
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def test_control_once_the_previous_batch_has_filled_and_is_journaled_the_next_decision_has_nothing_to_do():
    sleeve = _first_batch_working()
    try:
        for order in list(sleeve.broker.working_orders()):
            sleeve.broker.fill(order.order_id, order.remaining)
        assert sleeve.reconcile() == 0
        sleeve.decide_again()
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        assert _asked_for_in_dollars(sleeve) == 100 * 50.0 + 125 * 20.0
        sleeve.check()
    finally:
        sleeve.close()


def test_control_once_the_previous_batch_has_expired_unfilled_the_next_decision_asks_for_it_once():
    """Nothing is working any more and nothing filled: the next decision is the whole batch, exactly
    once, under its own source. (A fix of BUG-09 that refused every later decision of a sleeve that
    has ever sent an order would pass the sequences above too - and fail here.)"""
    sleeve = _first_batch_working()
    try:
        for order in list(sleeve.broker.working_orders()):
            sleeve.broker.cancel(order.order_id)
        sleeve.decide_again()
        code, created = sleeve.propose()
        assert code == 0 and sorted((r.action, r.quantity, r.symbol, r.source) for r in created) == [
            ('BUY', 100.0, 'AAA', 'rebalance:s2p:2026-09-29'), ('BUY', 125.0, 'BBB', 'rebalance:s2p:2026-09-29')]
        assert _asked_for_in_dollars(sleeve) == 7_500.0
        sleeve.check()
    finally:
        sleeve.close()


def test_control_an_open_proposal_of_the_previous_decision_blocks_the_next_one_as_another_batch():
    """Not BUG-09: PENDING / APPROVED proposals of an earlier decision are counted today (SLEEVE_BUSY),
    which is why the defect needed the batch to be at the broker."""
    sleeve = Sleeve(WEIGHTS[0])
    try:
        _, batch = sleeve.propose()
        sleeve.decide_again()
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'SLEEVE_BUSY' in sleeve.refusal
        assert 'rebalance:s2p:2026-09-28' in sleeve.refusal and len(batch) == 2
        sleeve.check()
    finally:
        sleeve.close()


# A plain test, written after fix unit U14 (76f3f876) had landed: U14 judges the journal first ("its
# remedy, `reconcile`, comes first for an order that is part-filled, unjournaled and still working").
# A fix that judges the working orders first fails it.
def test_a_fill_nobody_journaled_is_answered_for_before_the_order_that_is_still_working():
    """80 of the 100 AAA have filled and BBB has filled whole; `reconcile` has not run and the AAA order
    is still working, so both refusals apply to the next decision. The journal's comes first - what
    this state was answered with before there was a second one - and once the journal is current the
    working order refuses in its turn. Nothing is created at either step."""
    sleeve = _first_batch_working()
    try:
        aaa, bbb = sorted(sleeve.broker.working_orders(), key=lambda order: order.symbol)
        sleeve.broker.fill(aaa.order_id, 80)                 # 80 of 100 AAA: still working
        sleeve.broker.fill(bbb.order_id, 125)                # BBB complete
        sleeve.decide_again()
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (UNRECONCILED_EXECUTIONS)')
        assert 'AAA +80, BBB +125' in sleeve.refusal and 'ORDERS_WORKING' not in sleeve.refusal
        assert sleeve.reconcile() == 0
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
        sleeve.check()
    finally:
        sleeve.close()


# BUG-09 on the real stack, the next decision: a strict xfail until fix unit U14 (76f3f876) - AAPL 50 / MSFT 14 stored.
def test_on_the_real_stack_the_next_decision_proposed_while_the_orders_rest_at_the_broker_stores_nothing_new(
        tmp_path, tmp_duckdb_path):
    gateway, store, _, first = _real_stack_after_the_first_batch_was_approved(tmp_path, tmp_duckdb_path)
    _the_scenario_is(first == 0, 'the first batch was proposed')
    next_decision = write_targets(tmp_path, make_doc(as_of='2026-09-29', prices_as_of='2026-09-29',
                                                     generated_at='2026-09-29T21:05:00Z'), name='2026-09-29.json')
    told = io.StringIO()
    with contextlib.redirect_stderr(told):
        code = main(['propose', str(next_decision), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                    limits=PositionLimits(), out=io.StringIO())
    asked = {}
    for proposal in store.query(limit=50):                   # EXECUTED and resting, or PENDING
        asked[proposal.symbol] = asked.get(proposal.symbol, 0.0) + float(proposal.quantity)
    assert asked == {'AAPL': 25.0, 'MSFT': 7.0}
    assert code == 1 and told.getvalue().startswith('refused (ORDERS_WORKING)')


# ---------------------------------------------------------------------------
# A sleeve decides again (3): BUG-09, the halves a fix keyed on WHOSE the order is, how OLD, or in
# what STATUS leaves open
# ---------------------------------------------------------------------------
#
# Every working order above - of every BUG-09 sequence, and of the machine - is of a proposal the REBALANCER
# stamped, is at most one session older than the decision typed, and is in a status the broker model
# of this file produces by itself (PreSubmitted, or Submitted after a part). Three half fixes passed
# for the right one because of it (verifier of the follow-up, 2026-12-14):
#
#   * refuse only while an order of a proposal that carries `metadata['rebalance']` is working - or of
#     one whose source begins `rebalance:`. All twelve markers above expired exactly as under the right
#     fix and the machine passed 6 of 6 runs. But a sleeve's inventory is its GROUP: a proposal the
#     operator types into `sleeve_<name>` carries no stamp, its fills are journaled like any other (P12
#     of the spec: "a batch put into the group by hand"), and its working order is shares already
#     asked for. BUY 50 AAA typed by hand and resting, target 100: `propose` creates BUY 100;
#   * look back ONE session and take an older order to have expired: the twelve expired, and only the
#     machine - a search - told it from the right fix;
#   * count as working only the two statuses the broker model produces: the twelve expired and the
#     machine passed, while an order IB has not acknowledged yet (PendingSubmit), or whose cancel it has
#     not confirmed (PendingCancel), can still fill.
#
# The sequences below are BUG-09's as well and fail under each of those; they were strict xfails until
# the right fix landed (fix unit U14, 76f3f876). As above, each states harm in shares and that the
# command is refused (exit 1, nothing created, `refused (ORDERS_WORKING)`) - "create nothing" and
# "size net of what is still working" both satisfied the markers - and each has its control: what
# the sleeve does once the order in question is no longer working.

TYPED_A_MONTH_BEFORE = dt.datetime(2026, 8, 31, 10, 5)       # when the operator typed it: a month before the decision
A_MONTH_LATER = '2026-10-30'                                 # a Friday, 32 days after the first decision


def _sized_twice(sleeve: Sleeve) -> dict:
    """Per name, how the dry run sizes shares that are already working at the broker - empty when it
    does not (or refuses)."""
    twice = {}
    for action, shares, name in sleeve.planned() or []:
        held, target = sleeve.held(name), sleeve.target[name]
        asking = held + sleeve.working(name) + (shares if action == 'BUY' else -shares)
        if not min(held, target) <= asking <= max(held, target):
            twice[name] = f'{action} {shares:g} beside {sleeve.working(name):+g} working: would end at {asking:g}'
    return twice


def _a_purchase_typed_by_hand_rests_at_the_broker() -> Sleeve:
    """Target 100 AAA. A month before the sleeve's decision the operator typed BUY 50 AAA into the
    sleeve's group - a limit order good till cancelled - and approved it: EXECUTED, resting at the
    broker, nothing filled."""
    sleeve = Sleeve({'AAA': 0.5})
    sleeve.operator.approve(sleeve.typed_by_hand('AAA', 'BUY', 50, created_at=TYPED_A_MONTH_BEFORE))
    return sleeve


def test_the_scenario_a_proposal_typed_into_the_sleeves_group_carries_nothing_of_a_batch_and_its_order_rests():
    sleeve = _a_purchase_typed_by_hand_rests_at_the_broker()
    try:
        (typed,) = sleeve.gateway.proposals
        assert (typed.status, typed.action, typed.quantity, typed.symbol, typed.group, typed.source) == (
            'EXECUTED', 'BUY', 50.0, 'AAA', 'sleeve_s2p', 'manual')
        assert dict(typed.metadata) == {'submission_quantity': 50.0}          # nothing of a batch: no 'rebalance'
        assert typed.created_at == TYPED_A_MONTH_BEFORE and sleeve.targets.as_of.isoformat() == '2026-09-28'
        assert [(o.proposal_id, o.symbol, o.status, o.filled, o.remaining) for o in sleeve.broker.working_orders()] == [
            (typed.id, 'AAA', 'PreSubmitted', 0.0, 50.0)]
        assert (sleeve.held('AAA'), sleeve.working('AAA'), sleeve.target['AAA']) == (0.0, 50.0, 100)
        sleeve.check()                                       # fifty of the hundred are asked for: nothing twice
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that looks only at stamped or recent proposals fails it.
@pytest.mark.parametrize('typed_for', ['the first decision', 'the next decision', 'a decision a month later'])
def test_a_working_order_typed_into_the_sleeves_group_by_hand_is_shares_already_asked_for(typed_for):
    """Either answer was right for the marker: create nothing, or ask for the other fifty. The fix
    that landed refuses: exit 1, nothing created, `refused (ORDERS_WORKING)`."""
    sleeve = _a_purchase_typed_by_hand_rests_at_the_broker()
    try:
        if typed_for == 'the next decision':
            sleeve.decide_again()
        elif typed_for == 'a decision a month later':
            sleeve.decide_again(as_of=A_MONTH_LATER)
        _the_scenario_is((sleeve.working('AAA'), sleeve.target['AAA'], sleeve.asked_twice()) == (50.0, 100, {}),
                         'BUY 50 AAA typed by hand is working, the target is 100, nothing asked for twice yet')
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09, the dry run beside an order typed by hand: a strict xfail until fix unit U14 (76f3f876) refused the plan too.
def test_a_plan_made_while_an_order_typed_by_hand_is_working_does_not_size_its_shares_again():
    sleeve = _a_purchase_typed_by_hand_rests_at_the_broker()
    try:
        assert _sized_twice(sleeve) == {}
        assert sleeve.exit_code == 1 and sleeve.refusal.startswith('refused (ORDERS_WORKING)')    # of that dry run
        assert sleeve.plan() == 1 and sleeve.refusal.startswith('refused (ORDERS_WORKING)')       # ... and without --json
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that looks only at stamped proposals or at BUYs fails it.
def test_a_sale_typed_by_hand_and_resting_at_the_broker_is_not_proposed_on_top_of():
    """The sleeve holds 100 AAA and AAA has left its targets. The operator typed SELL 60 AAA into the
    sleeve's group and approved it after the close. `propose --sells-only` may not ask for the whole
    hundred beside the sixty: for the marker it could ask for the other forty, or wait. The fix that
    landed makes it wait: the command is refused, and nothing is created."""
    sleeve = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0')                 # targets: BBB, CCC, DDD
    try:
        sleeve.operator.approve(sleeve.typed_by_hand('AAA', 'SELL', 60))
        _the_scenario_is((sleeve.held('AAA'), sleeve.working('AAA'), sleeve.asked_twice()) == (100.0, -60.0, {}),
                         'holds 100 AAA, SELL 60 typed by hand is working, nothing asked for twice yet')
        code, created = sleeve.propose(sells_only=True)
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def test_control_once_the_order_typed_by_hand_has_filled_and_is_journaled_the_batch_asks_for_the_rest():
    """The fifty are the sleeve's inventory like any other: unjournaled they refuse the plan, journaled
    they count - the batch is BUY 50 AAA, exactly. (A fix of BUG-09 that left proposals typed by hand
    out of the sleeve altogether would pass the sequences above too - and buy a hundred here.)"""
    sleeve = _a_purchase_typed_by_hand_rests_at_the_broker()
    try:
        (order,) = sleeve.broker.working_orders()
        sleeve.broker.fill(order.order_id, 50)
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'AAA +50' in sleeve.refusal
        assert sleeve.reconcile() == 0 and sleeve.journal('AAA') == 50.0
        code, created = sleeve.propose()
        assert code == 0 and [(r.action, r.quantity, r.symbol, r.source) for r in created] == [
            ('BUY', 50.0, 'AAA', 'rebalance:s2p:2026-09-28')]
        sleeve.check()
    finally:
        sleeve.close()


def test_control_once_the_order_typed_by_hand_is_cancelled_unfilled_the_batch_is_the_whole_target_once():
    sleeve = _a_purchase_typed_by_hand_rests_at_the_broker()
    try:
        (order,) = sleeve.broker.working_orders()
        sleeve.broker.cancel(order.order_id)
        code, created = sleeve.propose()
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [('BUY', 100.0, 'AAA')]
        sleeve.check()
    finally:
        sleeve.close()


LATER = {'two sessions later': '2026-09-30', 'four sessions later': '2026-10-02', 'a month later': A_MONTH_LATER}


def _a_decision_made(later: str) -> Sleeve:
    """The first batch (BUY 100 AAA, BUY 125 BBB) rests at the broker, and the strategy has decided
    again - twice, four times, or once a month on: its newest targets file is ``later`` than the batch
    whose orders are still working by more than one session."""
    sleeve = _first_batch_working()
    if later == 'a month later':
        sleeve.decide_again(as_of=A_MONTH_LATER)
    else:
        for _ in range({'two sessions later': 2, 'four sessions later': 4}[later]):
            sleeve.decide_again()
    return sleeve


@pytest.mark.parametrize('later', list(LATER))
def test_the_scenario_a_decision_made_long_after_the_batch_whose_orders_are_still_working(later):
    sleeve = _a_decision_made(later)
    try:
        assert {record.source for record in sleeve.gateway.proposals} == {'rebalance:s2p:2026-09-28'}
        assert (sleeve.targets.as_of.isoformat(), sleeve.today) == (LATER[later], LATER[later])
        assert sleeve.targets.source == f'rebalance:s2p:{LATER[later]}'
        assert sleeve.target == {'AAA': 100, 'BBB': 125, 'CCC': 0, 'DDD': 0}             # the same weights
        assert [(o.symbol, o.status, o.remaining) for o in sleeve.broker.working_orders()] == [
            ('AAA', 'PreSubmitted', 100.0), ('BBB', 'PreSubmitted', 125.0)]
        sleeve.check()
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that looks back one session, or a week, fails it.
@pytest.mark.parametrize('later', list(LATER))
def test_a_decision_made_long_after_the_batch_whose_orders_are_still_working_asks_for_no_share_twice(later):
    sleeve = _a_decision_made(later)
    try:
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def test_control_a_month_later_with_the_batch_filled_and_journaled_there_is_nothing_to_do():
    """What the month changes is nothing: the decision is typed for its own day and is fresh, and a
    sleeve that is on target has nothing to do. (Typed for a stale file, or refused for its date, the
    sequences above would be about the calendar and not about the working orders.)"""
    sleeve = _first_batch_working()
    try:
        for order in list(sleeve.broker.working_orders()):
            sleeve.broker.fill(order.order_id, order.remaining)
        assert sleeve.reconcile() == 0
        sleeve.decide_again(as_of=A_MONTH_LATER)
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'NOTHING_TO_DO' in sleeve.refusal
        sleeve.check()
    finally:
        sleeve.close()


# Every status ib_async has for an order that is not over (read off ib_async, so that one it adds is a
# case here), less the two the broker model produces by itself - the sequences above are in those.
NOT_OVER_AND_NOT_THE_MODELS = sorted(
    {value for name, value in vars(ib_async.OrderStatus).items() if isinstance(value, str) and name[:1].isupper()}
    - TERMINAL_ORDER_STATUSES - {'PreSubmitted', 'Submitted'})


def test_the_statuses_an_order_can_be_working_in_are_ib_asyncs():
    assert {'PendingSubmit', 'PendingCancel', 'ApiPending'} <= set(NOT_OVER_AND_NOT_THE_MODELS)
    assert not set(NOT_OVER_AND_NOT_THE_MODELS) & {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}


def _first_batch_working_as(status: str) -> Sleeve:
    """The first batch at the broker, both orders in ``status``: not acknowledged yet, a cancel not
    confirmed, a modification in flight - anything but over."""
    sleeve = _first_batch_working()
    for order in sleeve.broker.working_orders():
        order.status = status
    return sleeve


@pytest.mark.parametrize('status', NOT_OVER_AND_NOT_THE_MODELS)
def test_the_scenario_an_order_in_any_status_that_is_not_over_is_one_the_rebalancer_reads_as_working(status):
    """Through `reconcile --json`, so that "working" is the rebalancer's own word for it and not this
    file's: nothing is journaled, and both orders are reported as still working at the broker."""
    sleeve = _first_batch_working_as(status)
    try:
        code, out = sleeve._run(['reconcile', '--sleeve', 's2p', '--json'])
        assert code == 0, sleeve.refusal
        report = json.loads(out)
        assert report['inserted'] == 0 and sorted(order['broker_status'] for order in report['working']) == [status] * 2
        assert (sleeve.working('AAA'), sleeve.working('BBB')) == (100.0, 125.0)
        sleeve.check()
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that counts only two statuses as working fails it.
@pytest.mark.parametrize('status', NOT_OVER_AND_NOT_THE_MODELS)
def test_an_order_that_is_not_over_is_not_asked_for_again_whatever_status_the_broker_has_for_it(status):
    sleeve = _first_batch_working_as(status)
    try:
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09: a plain test, written after fix unit U14 (76f3f876) had landed. A fix that counts as working
# only the statuses ib_async HAS for an order that is not over, or takes no word to mean "over", fails it.
def test_an_order_the_broker_has_no_status_word_for_is_not_asked_for_again():
    """Not one of ib_async's words, and not one of the four that end an order: an observation with no
    status word at all. Nobody has reported it finished, so it is working, and nothing is proposed
    beside it. Every status above IS one of ib_async's: a positive list of them passed every sequence,
    and so did taking an order without a word to be over - each proposes the whole batch again here."""
    sleeve = _first_batch_working_as('')
    try:
        assert (sleeve.working('AAA'), sleeve.working('BBB')) == (100.0, 125.0)      # the scenario: not over
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def _first_batch_working_with_no_size_reported() -> Sleeve:
    """The first batch at the broker, as the tracker shows an order whose SIZE the broker has not
    reported: `totalQuantity` 0, which the ports define as "not reported". How many shares are left to
    fill cannot then be computed - and the order is working all the same."""
    sleeve = _first_batch_working()
    as_the_model_sees_it = sleeve.broker.observation
    sleeve.broker.observation = lambda order: dataclasses.replace(as_the_model_sees_it(order), total_quantity=0.0)
    return sleeve


def test_the_scenario_an_order_whose_size_the_broker_did_not_report_is_one_the_rebalancer_reads_as_working():
    sleeve = _first_batch_working_with_no_size_reported()
    try:
        code, out = sleeve._run(['reconcile', '--sleeve', 's2p', '--json'])
        assert code == 0, sleeve.refusal
        assert sorted((order['broker_status'], order['filled'], order['total_quantity'])
                      for order in json.loads(out)['working']) == [('PreSubmitted', 0.0, 0.0)] * 2
        assert (sleeve.working('AAA'), sleeve.working('BBB')) == (100.0, 125.0)
        sleeve.check()
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that refuses only for shares LEFT to fill fails it.
def test_an_order_whose_size_the_broker_did_not_report_is_not_asked_for_again():
    sleeve = _first_batch_working_with_no_size_reported()
    try:
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09: a strict xfail until fix unit U14 (76f3f876). A fix that reads only a proposal's FIRST order id fails it.
def test_the_second_order_of_a_proposal_sent_as_two_is_not_asked_for_again_while_it_rests():
    sleeve = Sleeve({'AAA': 0.5})
    try:
        _, (record,) = sleeve.propose()
        first, _second = sleeve.operator.approve_in_two(record, 60)
        sleeve.broker.fill(first.order_id, 60)
        _the_scenario_is(sleeve.reconcile() == 0, 'the first order\'s fill was journaled')
        _the_scenario_is((sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.working('AAA'), sleeve.asked_twice())
                         == (60.0, 60.0, 40.0, {}), 'holds 60 AAA, journaled; 40 working; nothing asked for twice yet')
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


# BUG-09, the mirror of the sequence above: a plain test, written after fix unit U14 (76f3f876) had
# landed. A fix that reads only a proposal's LAST order id fails it.
def test_the_first_order_of_a_proposal_sent_as_two_is_not_asked_for_again_while_it_rests():
    """BUY 100 AAA goes out as 60 and 40; the SECOND order fills and is journaled, the first rests.
    The follow-up's verifier asked for this sequence and it was not written: a fix that looks only at
    a proposal's last order passed every pinned BUG-09 sequence, and only the machine - a search - told
    it from the right one. Here it proposes BUY 60 AAA beside the sixty that rest."""
    sleeve = Sleeve({'AAA': 0.5})
    try:
        _, (record,) = sleeve.propose()
        _first, second = sleeve.operator.approve_in_two(record, 60)
        sleeve.broker.fill(second.order_id, 40)
        assert sleeve.reconcile() == 0                       # the second order's fill is journaled
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.working('AAA'), sleeve.asked_twice()) == (
            40.0, 40.0, 60.0, {})                            # 40 held, 60 working: nothing asked for twice yet
        code, created = sleeve.propose()
        assert sleeve.asked_twice() == {}
        assert (code, created) == (1, []) and sleeve.refusal.startswith('refused (ORDERS_WORKING)')
    finally:
        sleeve.close()


def _typed_by_hand_on_the_real_stack(tmp_duckdb_path):
    """Through the real ``MMR.propose`` with ITS defaults - so the row is what production writes for a
    proposal nobody stamped - and the real ProposalStore: BUY 10 AAPL, a limit order good till
    cancelled, in the sleeve's group; approved as the SDK's approve leaves it, with the broker row the
    real order tracker builds for an order IB is holding."""
    from test_rebalance_integration import GatewayWithFakedIB, _shell_mmr
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec
    gateway = GatewayWithFakedIB(_shell_mmr(tmp_duckdb_path), positions={}, prices={'AAPL': 200.0, 'MSFT': 400.0})
    proposal_id, _, _ = gateway._mmr.propose(
        symbol='AAPL', action='BUY', quantity=10.0, group='sleeve_s2p', exchange='SMART', currency='USD',
        execution=ExecutionSpec(order_type='LIMIT', limit_price=195.0, tif='GTC'), reasoning='typed by hand')
    store = ProposalStore(tmp_duckdb_path)
    store.update_metadata(proposal_id, {'submission_quantity': 10.0})
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    assert store.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=[901])
    gateway._mmr.broker_orders.append(_tracker_row(901, 'AAPL', 10.0))
    return gateway, store


def test_the_real_stack_scenario_a_proposal_typed_by_hand_is_stored_with_no_stamp_of_a_batch(tmp_duckdb_path):
    gateway, store = _typed_by_hand_on_the_real_stack(tmp_duckdb_path)
    (typed,) = store.query(limit=50)
    assert (typed.status, typed.action, typed.quantity, typed.symbol, typed.group, typed.source, list(typed.order_ids)) == (
        'EXECUTED', 'BUY', 10.0, 'AAPL', 'sleeve_s2p', 'manual', [901])
    assert 'rebalance' not in typed.metadata and typed.execution.tif == 'GTC'
    assert [(record.source, 'rebalance' in record.metadata) for record in gateway.proposals_in_group('sleeve_s2p')] == [
        ('manual', False)]                                   # ... and that is how the rebalancer reads it
    assert [(row['orderId'], row['status'], row['filled'], row['fillQuantityKnown'], row['totalQuantity'])
            for row in gateway._mmr.broker_orders] == [(901, 'PreSubmitted', 0.0, True, 10.0)]


# BUG-09 on the real stack, an order typed by hand: a strict xfail until fix unit U14 (76f3f876) - 35 AAPL asked for.
def test_on_the_real_stack_a_resting_order_typed_by_hand_is_not_bought_on_top_of(tmp_path, tmp_duckdb_path):
    gateway, store = _typed_by_hand_on_the_real_stack(tmp_duckdb_path)
    path = write_targets(tmp_path, make_doc(weights={'AAPL': 0.5}))          # 25 AAPL of $10,000
    told = io.StringIO()
    with contextlib.redirect_stderr(told):
        code = main(['propose', str(path), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                    limits=PositionLimits(), out=io.StringIO())
    asked = sum(float(proposal.quantity) for proposal in store.query(limit=50))      # EXECUTED and resting, or PENDING
    assert asked <= 25.0, f'{asked:g} AAPL asked for, where the target is 25'
    assert code == 1 and told.getvalue().startswith('refused (ORDERS_WORKING)')
    assert len(store.query(limit=50)) == 1                   # nothing stored beside the order typed by hand


# ---------------------------------------------------------------------------
# A sleeve decides again (4): the next decision holds none of the names the journal is behind in
# ---------------------------------------------------------------------------
#
# Every sequence of section (1) types the command for targets that hold the name the journal is
# behind in: AAA is topped up, and the next decision keeps the weights. A journal check that looks
# only at the names of the decision being planned - `missing` kept for `targets.weights` - passed all
# of them, the spec's properties (whose two targets files weigh every name a history trades) and the
# machine (whose next decision keeps the weights) 5 runs of 5 (verifier of the follow-up, 2026-12-14).
# It is wrong the day the strategy ROTATES: what the sleeve bought yesterday and has not journaled is
# exactly what today's targets no longer hold. The sleeve reads as flat in it - nothing is sold - and
# the whole capital goes into the new names: $13,748 in a sleeve of $10,000.

ROTATION = {'AAA': 0.5, 'BBB': 0.25, 'DDD': 0.125}           # 100 AAA, 125 BBB, 156 DDD: $8,748 - and no CCC


def _bought_then_rotated_out_of(stored_journal: bool = False) -> Sleeve:
    """The first decision puts half the sleeve into CCC: BUY 40 is proposed, approved and FILLS.
    `reconcile` has not run. The strategy then rotates completely - AAA, BBB and DDD, no CCC."""
    sleeve = Sleeve({'CCC': 0.5}, stored_journal=stored_journal)
    _, (first,) = sleeve.propose()
    order = sleeve.operator.approve(first)
    sleeve.broker.fill(order.order_id, 40)
    sleeve.decide_again(ROTATION)
    return sleeve


def test_the_scenario_the_next_decision_holds_none_of_what_the_sleeve_bought_and_did_not_journal():
    sleeve = _bought_then_rotated_out_of()
    try:
        (bought,) = sleeve.gateway.proposals
        assert (bought.status, bought.action, bought.quantity, bought.symbol, bought.source) == (
            'EXECUTED', 'BUY', 40.0, 'CCC', 'rebalance:s2p:2026-09-28')
        assert (sleeve.held('CCC'), sleeve.journal('CCC'), sleeve.broker.positions['CCC']) == (40.0, 0.0, 40.0)
        assert sleeve.broker.working_orders() == [] and sleeve.journal_is_behind()
        assert sleeve.targets.source == 'rebalance:s2p:2026-09-29' and 'CCC' not in sleeve.targets.weights
        assert sleeve.target == {'AAA': 100, 'BBB': 125, 'CCC': 0, 'DDD': 156}
        assert _asked_for_in_dollars(sleeve) == 5_000.0
    finally:
        sleeve.close()


@pytest.mark.parametrize('stored_journal', [False, True], ids=['the fake journal', 'the production journal'])
def test_a_fill_nobody_journaled_refuses_the_next_decision_though_it_holds_none_of_that_name(stored_journal):
    """`plan`, `propose`, `propose --sells-only` and `status` each answer for the forty CCC - a name the
    decision being planned does not hold - and nothing is created. After `reconcile` the decision is
    proposed: the forty are SOLD first, and what the sleeve has asked for fits its capital."""
    sleeve = _bought_then_rotated_out_of(stored_journal)
    try:
        assert sleeve.plan() == 1, 'planned in other names on a journal that is 40 CCC behind the broker'
        assert 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'CCC +40' in sleeve.refusal
        assert sleeve.journal_is_current() is False
        for sells_only in (False, True):
            code, created = sleeve.propose(sells_only)
            assert (code, created) == (1, []), f'proposed {[(r.action, r.quantity, r.symbol) for r in created]}'
            assert 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'CCC +40' in sleeve.refusal
        assert _asked_for_in_dollars(sleeve) == 5_000.0 and len(sleeve.gateway.proposals) == 1
        sleeve.check()

        assert sleeve.newly_journaled() == 1 and sleeve.journal('CCC') == 40.0
        assert sleeve.journal_is_current() is True
        code, created = sleeve.propose()
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [
            ('SELL', 40.0, 'CCC'), ('BUY', 100.0, 'AAA'), ('BUY', 125.0, 'BBB'), ('BUY', 156.0, 'DDD')]
        assert _asked_for_in_dollars(sleeve) == 8_748.0 <= CAPITAL
        sleeve.check()
    finally:
        sleeve.close()


@pytest.mark.parametrize('the_sixty_came_from', THE_SIXTY_CAME_FROM)
def test_forty_shares_nobody_journaled_refuse_a_decision_that_has_left_the_name_they_are_in(the_sixty_came_from):
    """Section (1)'s sleeve - 100 AAA held, 60 of them journaled - on the day AAA leaves the targets.
    Read from its journal the sleeve would sell sixty and keep forty shares it does not know it has."""
    sleeve = _topped_up_this_morning(the_sixty_came_from=the_sixty_came_from)
    try:
        sleeve.decide_again({'BBB': 0.25, 'CCC': 0.25, 'DDD': 0.125})
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.target['AAA']) == (100.0, 60.0, 0)
        assert sleeve.plan() == 1 and 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'AAA +40' in sleeve.refusal
        assert sleeve.journal_is_current() is False
        for sells_only in (False, True):
            code, created = sleeve.propose(sells_only)
            assert (code, created) == (1, []), f'proposed {[(r.action, r.quantity, r.symbol) for r in created]}'
            assert 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'AAA +40' in sleeve.refusal
        sleeve.check()

        assert sleeve.newly_journaled() == 1
        code, created = sleeve.propose(sells_only=True)
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [('SELL', 100.0, 'AAA')]
        sleeve.check()
    finally:
        sleeve.close()


def test_the_fill_refuses_the_next_decision_when_somebody_else_has_sold_the_name_out_of_the_account():
    """The forty CCC the sleeve bought were sold outside it: the ACCOUNT shows none. The journal is
    behind by what the sleeve's orders executed all the same - a check that looks only at names the
    account still holds would call it current."""
    sleeve = _bought_then_rotated_out_of()
    try:
        sleeve.broker.trade_outside_the_sleeve('CCC', -40.0)
        assert sleeve.broker.positions['CCC'] == 0.0 and sleeve.journal_is_behind()
        assert sleeve.plan() == 1 and 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'CCC +40' in sleeve.refusal
        assert sleeve.journal_is_current() is False
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'CCC +40' in sleeve.refusal
    finally:
        sleeve.close()


def test_a_sleeve_that_begins_behind_in_a_name_its_targets_do_not_hold_is_refused_for_it():
    """Last month's BUY 60 CCC filled and `reconcile` has never been run; this month's targets are AAA
    and BBB. (How one sleeve in three of the machine begins - and the state the paper sleeve was found
    in on 2026-11-14: filled orders, no journal at all.) Nothing is planned until the sixty are in the
    journal; then they are sold, and the two names bought."""
    sleeve = Sleeve(WEIGHTS[0], seed={'CCC': 60}, seed_journaled=False)
    try:
        assert (sleeve.held('CCC'), sleeve.journal('CCC'), sleeve.target['CCC']) == (60.0, 0.0, 0)
        assert sleeve.plan() == 1 and 'UNRECONCILED_EXECUTIONS' in sleeve.refusal and 'CCC +60' in sleeve.refusal
        assert sleeve.journal_is_current() is False
        code, created = sleeve.propose()
        assert (code, created) == (1, []) and 'CCC +60' in sleeve.refusal
        assert sleeve.newly_journaled() == 1 and sleeve.journal_is_current() is True
        code, created = sleeve.propose()
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [
            ('SELL', 60.0, 'CCC'), ('BUY', 100.0, 'AAA'), ('BUY', 125.0, 'BBB')]
        sleeve.check()
    finally:
        sleeve.close()


def test_on_the_real_stack_a_decision_in_another_name_is_refused_for_the_fill_nobody_journaled(
        tmp_path, tmp_duckdb_path, capsys):
    """Through the real ProposalStore, MMR.propose, SdkGateway and the production journal: the decision
    of 2026-09-28 bought 25 AAPL, filled on the 29th and not journaled; the decision of the 29th holds
    MSFT only. `plan` and `propose` name AAPL and store nothing; after `reconcile` the sale of the 25
    AAPL and the purchase of the MSFT are stored."""
    from test_rebalance_integration import GatewayWithFakedIB, _fill_everything, _shell_mmr
    from trader.data.proposal_store import ProposalStore
    from trader.rebalance.fills import SleeveFillsStore
    gateway = GatewayWithFakedIB(_shell_mmr(tmp_duckdb_path), positions={}, prices={'AAPL': 200.0, 'MSFT': 400.0})
    store, journal = ProposalStore(tmp_duckdb_path), SleeveFillsStore(tmp_duckdb_path)

    def typed(*argv) -> tuple[int, str]:
        out = io.StringIO()
        return main(list(argv), gateway_factory=lambda: gateway, limits=PositionLimits(), out=out), out.getvalue()

    first = write_targets(tmp_path, make_doc(weights={'AAPL': 0.5}))                    # as of 2026-09-28: 25 AAPL
    assert typed('propose', str(first), '--today', '2026-09-29')[0] == 0
    _fill_everything(store, gateway._mmr, dt.datetime(2026, 9, 29, 13, 31, tzinfo=dt.timezone.utc))
    gateway._positions = {'AAPL': 25.0}
    rotated = write_targets(tmp_path, name='2026-09-29.json',                           # 7 MSFT - and no AAPL
                            doc=make_doc(as_of='2026-09-29', prices_as_of='2026-09-29',
                                         generated_at='2026-09-29T21:05:00Z', weights={'MSFT': 0.3}))
    capsys.readouterr()
    for command in ('plan', 'propose'):
        assert typed(command, str(rotated), '--today', '2026-09-29') == (1, '')
        assert capsys.readouterr().err.startswith(
            'refused (UNRECONCILED_EXECUTIONS): broker executions of sleeve s2p are not in the sleeve_fills '
            'journal for 1 ticker(s): AAPL +25.')
    code, out = typed('status', 's2p', '--targets-file', str(rotated), '--json')
    assert code == 0 and json.loads(out)['journal']['current'] is False
    assert len(store.query(limit=50)) == 1 and journal.holdings('s2p') == {}                # nothing stored

    assert typed('reconcile', '--sleeve', 's2p')[0] == 0 and journal.holdings('s2p') == {'AAPL': 25.0}
    assert typed('propose', str(rotated), '--today', '2026-09-29')[0] == 0
    assert sorted((p.status, p.action, p.quantity, p.symbol, p.source) for p in store.query(limit=50)) == [
        ('EXECUTED', 'BUY', 25.0, 'AAPL', 'rebalance:s2p:2026-09-28'),
        ('PENDING', 'BUY', 7.0, 'MSFT', 'rebalance:s2p:2026-09-29'),
        ('PENDING', 'SELL', 25.0, 'AAPL', 'rebalance:s2p:2026-09-29')]


# ---------------------------------------------------------------------------
# NEW-WP-16-3: a reduction resting at the broker under a FAILED proposal
# ---------------------------------------------------------------------------
#
# Found while asking whose working orders a fix of BUG-09 has to look at. A proposal can be FAILED and
# still have an order at the broker: when `mmr approve` sends a SELL that crosses the account's position,
# the server places the reduction and refuses the opening remainder, and the SDK ends the proposal FAILED
# carrying the reduction's order id (trader/sdk.py: "A refused opening half does not erase the already
# submitted reduction"). The rebalancer reads EXECUTED proposals only (fills.executed_order_ids), so that
# order is asked about by nobody: once it has FILLED the sale is never journaled - BUG-37, pinned in the
# spec - and while it is still WORKING it is not a working order of the sleeve to anything the rebalancer
# computes. That second half is pinned here. It is not BUG-09's: the fix of BUG-09 that refuses while
# any order `reconcile` reports as working leaves it exactly as it is, because `reconcile` does not
# report this one.

def _a_reduction_rests_under_a_failed_proposal() -> Sleeve:
    """The sleeve holds 100 AAA (journaled) and AAA has left its targets: SELL 100 is proposed. Before it
    is approved, 40 AAA are sold outside the sleeve - the account holds 60. `mmr approve` sends SELL 100:
    the server places the 60-share reduction, refuses the 40-share opening remainder, and the SDK ends
    the proposal FAILED carrying the reduction's order id. Approved after the close, the reduction rests."""
    sleeve = Sleeve(WEIGHTS[2], seed={'AAA': 100}, band='0')                 # targets: BBB, CCC, DDD
    _, (sale,) = sleeve.propose(sells_only=True)
    sleeve.broker.trade_outside_the_sleeve('AAA', -40.0)
    reduction = sleeve.broker.submit(sale.id, 'AAA', 'SELL', 60.0)
    sleeve.gateway.proposals[sleeve.gateway.proposals.index(sale)] = dataclasses.replace(
        sale, status='FAILED', order_ids=(reduction.order_id,),
        metadata={**sale.metadata, 'submission_quantity': 100.0})
    return sleeve


def test_the_scenario_a_reduction_rests_at_the_broker_under_a_failed_proposal():
    """The state of the world, and nothing about what the rebalancer makes of it: this must stay true
    under a repair of BUG-37, of BUG-09, or of both."""
    sleeve = _a_reduction_rests_under_a_failed_proposal()
    try:
        bought, sale = sleeve.gateway.proposals
        assert (bought.status, tuple(bought.order_ids)) == ('EXECUTED', (901,))
        assert (sale.status, sale.action, sale.quantity, sale.symbol, tuple(sale.order_ids)) == (
            'FAILED', 'SELL', 100.0, 'AAA', (902,))
        assert [(o.order_id, o.action, o.status, o.remaining) for o in sleeve.broker.working_orders()] == [
            (902, 'SELL', 'PreSubmitted', 60.0)]
        assert (sleeve.held('AAA'), sleeve.journal('AAA'), sleeve.broker.positions['AAA'], sleeve.working('AAA')) == (
            100.0, 100.0, 60.0, -60.0)
        sleeve.check()                                       # sixty of its hundred are being sold: nothing twice
    finally:
        sleeve.close()


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='NEW-WP-16-3: a reduction resting at the broker under a FAILED proposal that carries its '
                          'order id (what `approve` leaves when the opening half of a position-crossing SELL is '
                          'refused: trader/sdk.py:2740) is not looked at - fills.executed_order_ids reads EXECUTED '
                          'proposals only - so `propose --sells-only` creates SELL 60 AAA beside the working SELL '
                          '60, of the 60 the account holds. The working half of BUG-37; a fix of BUG-09 that '
                          'refuses for the working orders `reconcile` reports leaves it open')
def test_a_reduction_resting_under_a_failed_proposal_is_not_sold_a_second_time():
    """Either answer is right: create nothing, or wait - not a second sale of the same sixty shares."""
    sleeve = _a_reduction_rests_under_a_failed_proposal()
    try:
        _the_scenario_is((sleeve.working('AAA'), sleeve.broker.positions['AAA'], sleeve.asked_twice()) == (-60.0, 60.0, {}),
                         'SELL 60 AAA is working under a FAILED proposal, the account holds 60, nothing asked twice yet')
        sleeve.propose(sells_only=True)
        assert sleeve.asked_twice() == {}
    finally:
        sleeve.close()


def test_control_once_that_reduction_has_been_cancelled_the_sleeve_sells_what_the_account_holds_once():
    """With nothing resting, SELL 60 is the right batch: the account holds sixty of the sleeve's hundred
    (the clamp to IB), and they are asked for once."""
    sleeve = _a_reduction_rests_under_a_failed_proposal()
    try:
        (reduction,) = sleeve.broker.working_orders()
        sleeve.broker.cancel(reduction.order_id)
        code, created = sleeve.propose(sells_only=True)
        assert code == 0 and [(r.action, r.quantity, r.symbol) for r in created] == [('SELL', 60.0, 'AAA')]
        assert sleeve.asked_twice() == {}
    finally:
        sleeve.close()


# ---------------------------------------------------------------------------
# The machine
# ---------------------------------------------------------------------------

@functools.lru_cache(maxsize=None)
def _walks_everything() -> bool:
    """False while the pinned BUG-09 sequence still ends with shares asked for twice: the machine then
    stays out of `propose` while orders are working. Not a setting anyone can leave on - it is the pinned
    sequence, re-run - and MMR_REBALANCE_MACHINE_UNNARROWED=1 overrides it."""
    return os.environ.get('MMR_REBALANCE_MACHINE_UNNARROWED') == '1' or not _bug_09_reproduces()


class SleeveMachine(RuleBasedStateMachine):
    """propose / plan / approve (as one broker order or as two) / claim / reject / fill / cancel /
    reconcile / outside trades, in any order - and the strategy deciding again (up to four more targets
    files, each a new batch), at any point between them: with the same weights, or - while nothing of
    the sleeve's is open or working - with others, so that names leave its targets and names enter
    them. The operator also types proposals into the sleeve's group by hand (twice at most): rows that
    carry nothing of a batch and are the sleeve's all the same."""

    def __init__(self):
        super().__init__()
        self.sleeve: Sleeve | None = None
        self._planned_in = self._reconciled_in = None
        self._outside_trades = self._typed_by_hand = self._other_statuses = 0

    def teardown(self):
        if self.sleeve is not None:
            self.sleeve.close()

    # The steps are what the search is made of. A dry run in a state one has already been made in, and
    # a reconcile when the broker has done nothing since the last one, repeat a deterministic answer;
    # and the account's other name moves at most twice. Left unconditioned, those three rules took four
    # steps in five (measured: 81%, against 2% for fills and cancels; now 38% and 8%). `propose` is
    # never conditioned that way: with no order working it can always be typed again, so there is
    # always a step to take. (With the three kinds of step the second round of the follow-up added -
    # a proposal typed by hand, a decision that rotates, another status, each a twentieth of the
    # steps or less - those shares are 37% and 8%: measured over one run's 5,249 steps.)
    def _at_the_broker(self) -> tuple:
        return tuple((order.order_id, order.status, order.filled) for order in self.sleeve.broker.orders.values())

    def _what_a_plan_reads(self) -> tuple:
        sleeve = self.sleeve
        return (tuple((record.id, record.status) for record in sleeve.gateway.proposals), len(sleeve.gateway.recorded),
                self._at_the_broker(), tuple(sorted(sleeve.broker.positions.items())), sleeve.decisions)

    @initialize(weights=st.sampled_from(WEIGHTS),
                seed=st.dictionaries(st.sampled_from(sorted(PRICES)), st.sampled_from([10, 60, 130]), max_size=3),
                band=st.sampled_from(['0', '0.25', '2']), outside=st.sampled_from([0.0, 0.0, 40.0]),
                name=st.sampled_from(['s2p', 'alpha', 's2p_live']), seed_journaled=st.sampled_from([True, True, False]))
    def a_sleeve(self, weights, seed, band, outside, name, seed_journaled):
        # The table also holds the journal of another sleeve, which holds two of the same names - under
        # the name `s2p` whenever this sleeve is called something else, so that a rebalancer that reads
        # or writes `s2p` whatever it is asked finds 1,000 AAA there, or leaves its rows there.
        # One sleeve in three begins BEHIND: last month's batch filled and was never journaled - in names
        # its targets may not hold (a seed is drawn from all four names, the weights hold two or three),
        # which is where a journal check that looks only at the names being planned does not look.
        self.sleeve = Sleeve(weights, seed=seed, band=band, outside=outside, name=name,
                             neighbour='s2p' if name != 's2p' else 's2p_live', seed_journaled=seed_journaled)

    # -- the strategy ----------------------------------------------------------------------------
    @precondition(lambda self: self.sleeve.decisions < len(SESSIONS))
    @rule()
    def the_next_decision_is_written(self):
        """A new targets file, as of the next session, with the SAME weights: the sleeve's targets do
        not move, and everything typed from here on is for another batch - another source for
        DUPLICATE_BATCH, another as_of in the metadata, and (for a fix of BUG-09 keyed on the batch)
        not the batch whose orders may be resting at the broker."""
        target = dict(self.sleeve.target)
        self.sleeve.decide_again()
        assert self.sleeve.target == target

    @precondition(lambda self: self.sleeve.decisions < len(SESSIONS) and self.sleeve.is_idle())
    @rule(weights=st.sampled_from(WEIGHTS))
    def the_next_decision_rotates(self, weights):
        """A new targets file with OTHER weights: names leave the targets and names enter them - the
        day a journal check that looks only at the names being planned stops seeing the name the
        sleeve bought and has not journaled. Only while nothing of the sleeve's is open or working:
        the property of this file is stated against ONE target a name, and shares asked for under
        the old target would be measured against the new."""
        self.sleeve.decide_again(weights)
        assert self.sleeve.asked_twice() == {}               # a decision asks for nothing by itself

    # -- the operator, by hand -------------------------------------------------------------------
    @precondition(lambda self: self._typed_by_hand < 2 and any(self.sleeve.room(name) for name in PRICES))
    @rule(data=st.data())
    def a_proposal_is_typed_into_the_group_by_hand(self, data):
        """`mmr propose ... --group sleeve_<name>` for a part of what the sleeve still wants in a name
        (never more: the operator's own hand asks for nothing twice either). The row carries nothing
        of a batch - no rebalance source, no metadata - and is the sleeve's like any other: open, it
        blocks a new batch; approved, its order is working; filled, it is inventory to journal."""
        name = data.draw(st.sampled_from([name for name in sorted(PRICES) if self.sleeve.room(name)]))
        room = self.sleeve.room(name)
        shares = data.draw(st.one_of(st.just(abs(room)), st.integers(1, abs(room))))
        self.sleeve.typed_by_hand(name, 'BUY' if room > 0 else 'SELL', shares)
        self._typed_by_hand += 1

    # -- the rebalancer --------------------------------------------------------------------------
    @precondition(lambda self: self._what_a_plan_reads() != self._planned_in)
    @rule()
    def plan(self):
        sleeve = self.sleeve
        before = (list(sleeve.gateway.proposals), list(sleeve.gateway.recorded), json.dumps(sleeve.gateway.journal),
                  dict(sleeve.gateway.groups))
        calls = len(sleeve.gateway.calls)
        assert sleeve.plan() in (0, 1)
        assert (list(sleeve.gateway.proposals), list(sleeve.gateway.recorded), json.dumps(sleeve.gateway.journal),
                dict(sleeve.gateway.groups)) == before                    # a dry run creates nothing
        assert {name for name, _ in sleeve.gateway.calls[calls:]} <= READS
        self._planned_in = self._what_a_plan_reads()

    @precondition(lambda self: _walks_everything() or not self.sleeve.broker.working_orders())
    @rule(sells_only=st.booleans())
    def propose(self, sells_only):
        sleeve = self.sleeve
        behind = sleeve.journal_is_behind()
        journal = json.dumps(sleeve.gateway.journal)
        code, created = sleeve.propose(sells_only)
        assert code in (0, 1)
        if code != 0:
            assert created == [], sleeve.refusal                          # a refusal creates nothing
        if behind:
            # executions the journal lacks: the sleeve would read as holding less than it does
            assert code == 1 and created == [], 'proposed on a journal that is behind the broker'
        if code == 0:
            assert created and all(record.status == 'PENDING' and record.group == sleeve.group
                                   and record.source == sleeve.targets.source for record in created)
            assert all(float(record.quantity) == int(record.quantity) >= 1 for record in created)
            assert not sells_only or all(record.action == 'SELL' for record in created)
            actions = [record.action for record in created]
            assert actions == sorted(actions, key=lambda action: action != 'SELL')   # SELLs first
        assert json.dumps(sleeve.gateway.journal) == journal              # propose never journals

    @precondition(lambda self: self._at_the_broker() != self._reconciled_in)
    @rule()
    def reconcile(self):
        sleeve = self.sleeve
        assert sleeve.reconcile() == 0, sleeve.refusal                    # healthy evidence always settles
        for name in PRICES:
            assert sleeve.journal(name) == sleeve.held(name), name       # every execution is in the journal
        assert sorted(fill.exec_id for fill in sleeve.gateway.recorded) == _receipts(sleeve)
        # That none is there TWICE is not this journal's to show - it is the fake's, which drops a
        # repeated execution by itself. Over the production journal: the two pinned sequences above and
        # P13 of tests/invariants/test_rebalance_journal_current.py.
        assert not sleeve.journal_is_behind()
        self._reconciled_in = self._at_the_broker()

    # -- the operator ----------------------------------------------------------------------------
    @precondition(lambda self: self.sleeve.operator.proposals('PENDING', 'APPROVED'))
    @rule(data=st.data())
    def approve(self, data):
        record = data.draw(st.sampled_from(self.sleeve.operator.proposals('PENDING', 'APPROVED')))
        self.sleeve.operator.approve(record)

    @precondition(lambda self: [record for record in self.sleeve.operator.proposals('PENDING', 'APPROVED')
                                if float(record.quantity or 0) >= 2])
    @rule(data=st.data())
    def approve_as_two_orders(self, data):
        """The server sends the proposal as two broker orders; both order ids are on the proposal."""
        record = data.draw(st.sampled_from([record for record in self.sleeve.operator.proposals('PENDING', 'APPROVED')
                                            if float(record.quantity or 0) >= 2]))
        self.sleeve.operator.approve_in_two(record, data.draw(st.integers(1, int(record.quantity) - 1)))

    @precondition(lambda self: self.sleeve.operator.proposals('PENDING'))
    @rule(data=st.data())
    def claim(self, data):
        self.sleeve.operator.claim(data.draw(st.sampled_from(self.sleeve.operator.proposals('PENDING'))))

    @precondition(lambda self: self.sleeve.operator.proposals('PENDING', 'APPROVED'))
    @rule(data=st.data())
    def reject(self, data):
        self.sleeve.operator.reject(data.draw(st.sampled_from(self.sleeve.operator.proposals('PENDING', 'APPROVED'))))

    # -- the broker ------------------------------------------------------------------------------
    @precondition(lambda self: self.sleeve.broker.working_orders())
    @rule(data=st.data())
    def fill(self, data):
        order = data.draw(st.sampled_from(self.sleeve.broker.working_orders()))
        remaining = int(order.remaining)
        shares = data.draw(st.one_of(st.just(remaining), st.integers(1, remaining)))
        self.sleeve.broker.fill(order.order_id, shares)

    @precondition(lambda self: self.sleeve.broker.working_orders())
    @rule(data=st.data())
    def cancel(self, data):
        self.sleeve.broker.cancel(data.draw(st.sampled_from(self.sleeve.broker.working_orders())).order_id)

    @precondition(lambda self: self._other_statuses < 2 and self.sleeve.broker.working_orders())
    @rule(data=st.data())
    def the_broker_has_another_status_for_a_working_order(self, data):
        """Not acknowledged yet, a cancel not confirmed, a modification in flight: an order that is not
        over is working in whatever status the broker has for it - it can still fill, and be cancelled."""
        order = data.draw(st.sampled_from(self.sleeve.broker.working_orders()))
        order.status = data.draw(st.sampled_from(NOT_OVER_AND_NOT_THE_MODELS))
        self._other_statuses += 1

    @precondition(lambda self: self._outside_trades < 2)
    @rule(shares=st.sampled_from([15.0, 40.0, -15.0, -40.0]))
    def someone_else_trades_another_name(self, shares):
        broker = self.sleeve.broker
        self._outside_trades += 1
        if broker.positions.get(OUTSIDE_ONLY, 0.0) + shares >= 0:
            broker.trade_outside_the_sleeve(OUTSIDE_ONLY, shares)

    # -- what must hold after every step ---------------------------------------------------------
    @invariant()
    def no_share_is_asked_for_twice_and_nothing_is_sold_that_is_not_held(self):
        if self.sleeve is not None:
            self.sleeve.check()


# 250 sleeves that ran to the end of their steps. Hypothesis also switches a random subset of the rules
# off for each example, and abandons - without counting it - an example in which no rule it left on
# can be taken (a sleeve that may not `propose` has nothing else to do). Measured: 250 passing, about
# 300 abandoned early, six seconds. That is what filter_too_much is suppressed for.
SleeveMachine.TestCase.settings = settings(
    max_examples=250, stateful_step_count=30, deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much, HealthCheck.data_too_large])
TestSleeveMachine = SleeveMachine.TestCase
