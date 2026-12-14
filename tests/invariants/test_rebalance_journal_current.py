"""The sleeve's journal and the broker's executions: nothing is planned on a journal that is behind, and
the journal is exactly what the broker executed for the sleeve - or it is untouched.

Additions to the paper-sleeve spec (``test_rebalance_sleeve.py``, P1-P7), which is left exactly as it
is. A sleeve's inventory IS its ``sleeve_fills`` journal (clamped to IB), so the two harms here are the
two ways that inventory goes wrong (gap register G67):

  P12  plan and propose create nothing unless every execution of the sleeve is in the journal. For ALL
       histories of EXECUTED proposals, broker fills and journaled subsets: the journal check refuses
       when some EXECUTION of the sleeve is not a row of its journal - a purchase or a sale, whatever
       the per-name sums say and however much surplus another name carries - and when the broker's
       evidence cannot settle what filled; and then no proposal and no journal row is created. A
       sell-funds-buy batch that was never journaled is short in one name and long in another:
       "short in total" lets it through and the buy side is proposed again. (Restated 2026-12-14,
       decision 70 / BUG-124: until then the check was "some NAME's executions exceed its journal
       sum". A sale that is missing never exceeds anything, and a purchase and a sale of one name
       that are both missing cancel: the sleeve then sold shares it had already sold, out of the
       account's other holding of the name.)
  P13  reconcile writes every execution of the sleeve's orders exactly once, in whatever order the
       evidence arrives, or - when any one order cannot be resolved - writes nothing for ANY order.
       Journaling the orders that resolve and skipping the one that does not leaves a filled order
       out of the inventory for good: the next check passes and the name is bought again.

Until these, both were examples; the two wrong implementations above passed every test (S14-D57, D51).

Two things about what "every execution" and "exactly once" are quantified over:

  * a proposal can sit at the broker as TWO orders. ``mmr approve`` stores every order id of the
    server's reply on the EXECUTED proposal (a position-crossing SELL goes out as a reduction and a
    remainder), so the histories below approve some proposals into two broker orders, each with its
    own fate. Reading only a proposal's first order id passed every test before they did;
  * "not twice" is decided by the journal, and the journal of ``rebalance_fakes.FakeGateway`` drops a
    repeated execution by itself. So that half of P13 is stated over the PRODUCTION journal
    (``fills.SleeveFillsStore`` on a temporary DuckDB): the store without its exec_id check passed
    every test of this file while it was stated over the fake.

Added after the second review, which found two more things those properties were not quantified over:

  * the broker's evidence does not always NAME the side of an order: an observation can come without
    an action and a symbol ("the broker never said"), and an order the tracker never observed is
    resolved by its receipts alone. On both paths the side and the name of a journal row are the
    proposal's - and every history above gave reconcile one fully named observation per order, so a
    row signed BUY whenever the broker was silent passed every test: a sale journaled as a purchase.
    P13 is now also stated over evidence that says less;
  * every history was of the sleeve called ``s2p``.

  P14  a sleeve's journal is its own. For ALL pairs of sleeves that trade the same names in one
       account and share one journal table: reconciling one files every execution of ITS orders
       under ITS name and leaves every other sleeve's journal exactly as it was - and each sleeve's
       journal check is about its own journal. An execution filed under another sleeve's name is
       inventory that sleeve never bought, and inventory this one will buy again.

  BUG-37: executions under a FAILED proposal whose reduction was submitted. ``approve`` ends a
       proposal FAILED with the reduction's order id when the reduction of a position-crossing order
       was placed and its opening remainder refused, and stores the server's reply beside it
       (``metadata['submission_outcome']``, whose ``reduction`` says SUBMITTED with the order ids and
       the quantity placed). That sale is journaled, or reconcile refuses: the sleeve does not go on
       counting shares it sold. (A strict xfail until 2026-12-15, decision 44 d: the journal counted
       EXECUTED proposals only. The fixture then built a FAILED row with an order id and NO such
       block - a row no code writes, and one the owner's answer keeps outside the journal.)

Added after the third review, which found a third thing those properties were not quantified over:

  * every history was ONE batch. Each proposal carried the same ``source`` and no
    ``metadata['rebalance']`` - the state of a sleeve in its first month and never again. From its
    second decision on, a sleeve's EXECUTED proposals belong to several batches: the earlier ones
    journaled long ago, the newest one's fill - the morning after it was approved - not yet. A journal
    check that looks at the newest batch only passed every property and every pinned case (reconcile
    asking the broker about the newest decision's orders alone; the check netting the newest batch's
    fills against the WHOLE journal): sixty shares journaled last month hid forty bought this morning,
    and the forty were proposed again. P12, P13 and P14 are now also stated over histories of several
    batches, each written the way production writes one (the last section of this file), and "ALL
    histories of EXECUTED proposals" means that too.

Added after the verifier of that follow-up, which found what P12's "nothing is created" was not
quantified over:

  * the DECISION typed. Every `propose` these properties type was for a targets file that weighs AAA,
    BBB and CCC - all three names a history can be behind in. A journal check that looks only at the
    names of the decision being planned (`missing` kept for `targets.weights` alone) passed every
    property and every pinned case; with it, BUY 40 CCC filled and never journaled, followed by a
    decision in AAA, BBB and DDD, is answered with $8,748 of purchases and no sale of the CCC: a sleeve
    of $10,000 holding $13,748. P12 is about the JOURNAL, whatever is being planned: for ALL histories
    that are behind and for the decision that weighs none of the names they are behind in, nothing is
    created (`_a_decision_in_none_of`, and the last section of this file).
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import io
import math
import random
import tempfile
from pathlib import Path

import pytest
from hypothesis import assume, event, example, given, settings, strategies as st

from rebalance_broker import Broker, BrokerGateway, Operator, StoredJournalGateway
from rebalance_fakes import TODAY, FakeGateway, evidence, executed, filled_order, make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.fills import check_journal_current, reconcile_sleeve
from trader.rebalance.plan import PositionLimits, Refusal, make_plan
from trader.rebalance.ports import Fill, ProposalRecord
from trader.rebalance.targets import validate_targets

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)
NAMES = ['AAA', 'BBB', 'CCC']
PRICES = {'AAA': 50.0, 'BBB': 20.0, 'CCC': 125.0}
FATES = ['filled', 'filled in two', 'cancelled', 'cancelled after a part', 'working', 'working after a part']

# One EXECUTED proposal of the sleeve and what the broker did with its order: (name, side, shares, fate).
# With a fifth element - (the first order's share of the quantity, the fate of the second order) - it is
# a proposal the server sent as TWO broker orders: both ids are on the record, each order meets its own
# fate. The shares and the splits are binary fractions, so every part and every half of a part is exact.
_names, _sides, _fates = st.sampled_from(NAMES), st.sampled_from(['BUY', 'SELL']), st.sampled_from(FATES)
_shares = st.sampled_from([1.0, 7.0, 25.0, 40.0, 0.5, 12.5])
_as_one_order = st.tuples(_names, _sides, _shares, _fates)
_as_two_orders = st.tuples(_names, _sides, _shares, _fates,
                           st.tuples(st.sampled_from([0.25, 0.5, 0.625]), _fates))
orders_ = st.one_of(_as_one_order, _as_two_orders)
histories = st.lists(orders_, min_size=1, max_size=5)
flags = st.lists(st.booleans(), min_size=20, max_size=20)        # which receipts are already journaled


@pytest.fixture(scope='module')
def targets_file(tmp_path_factory):
    return write_targets(tmp_path_factory.mktemp('targets'),
                         make_doc(weights={'AAA': 0.25, 'BBB': 0.25, 'CCC': 0.25}))


class History:
    """A sleeve whose proposals were approved, what the broker did, and what has been journaled so far."""

    def __init__(self, orders, journaled):
        self.broker = Broker()
        self.gateway = BrokerGateway(self.broker, prices=PRICES)
        operator = Operator(self.gateway)
        for index, (symbol, action, total, fate, *second) in enumerate(orders, start=1):
            record = ProposalRecord(id=index, symbol=symbol, action=action, quantity=total, status='PENDING',
                                    source='rebalance:s2p:2026-08-31', group='sleeve_s2p')
            self.gateway.proposals.append(record)
            if second:
                (share, fate_of_the_second), = second
                first_order, second_order = operator.approve_in_two(record, total * share)
                self._meets(first_order, fate)
                self._meets(second_order, fate_of_the_second)
            else:
                self._meets(operator.approve(record), fate)
        self.receipts = [(order, receipt) for order in self.broker.orders.values() for receipt in order.receipts]
        self.rows = [self.row(order, receipt) for order, receipt in self.receipts]
        already = [row for row, is_journaled in zip(self.rows, journaled) if is_journaled]
        self.gateway.record_fills(already)
        self.gateway.calls.clear()

    def _meets(self, order, fate: str) -> None:
        """What the market, and then the end of the session, do to one broker order."""
        if fate == 'filled':
            self.broker.fill(order.order_id, order.total)
        elif fate == 'filled in two':
            self.broker.fill(order.order_id, order.total / 2)
            self.broker.fill(order.order_id, order.total / 2)
        elif fate.endswith('after a part'):
            self.broker.fill(order.order_id, order.total / 2)
        if fate.startswith('cancelled'):
            self.broker.cancel(order.order_id)

    @staticmethod
    def row(order, receipt) -> Fill:
        return Fill(sleeve='s2p', ticker=order.symbol, trade_date=dt.date(2026, 9, 29),
                    quantity=order.sign * receipt.shares, price=receipt.price, commission=None,
                    exec_id=receipt.exec_id, order_id=str(order.order_id), proposal_id=order.proposal_id,
                    recorded_at=NOW)

    def executed(self, name: str) -> float:
        return self.broker.executed(name)

    def journal(self, name: str) -> float:
        return float(self.gateway.journal.get('s2p', {}).get(name, 0.0))

    def behind(self) -> dict[str, float]:
        """Per name, executions the journal does not hold (the truth, from the model)."""
        short = {name: self.executed(name) - self.journal(name) for name in NAMES}
        return {name: quantity for name, quantity in short.items() if quantity > 1e-9}

    def exact(self) -> bool:
        """Every execution of the sleeve is a row of its journal: `reconcile` would add nothing. By
        execution id, not by sum - two missing executions of one name can cancel in a sum."""
        in_the_journal = {fill.exec_id for fill in self.gateway.recorded if fill.sleeve == 's2p'}
        return all(row.exec_id in in_the_journal for row in self.rows)

    def settled(self) -> bool:
        """Every order is finished at the broker: nothing more can execute."""
        return not self.broker.working_orders()

    def evidence_in_some_order(self, shuffle: int):
        """The broker's evidence - complete and consistent - with its observations and its receipts
        in an arbitrary order of arrival."""
        sound = self.broker.evidence(sorted(self.broker.orders))
        observations, receipts = list(sound.orders), list(sound.executions)
        random.Random(shuffle).shuffle(observations)
        random.Random(shuffle + 1).shuffle(receipts)
        return evidence(observations, receipts)

    def with_evidence(self, doctored=None, *, fail=False, stored_in=None) -> FakeGateway:
        """The same proposals and the same journal behind a broker whose evidence is ``doctored``. The
        journal is the fake's - or, in the DuckDB file ``stored_in``, the production store."""
        world = dict(proposals=list(self.gateway.proposals), prices=PRICES,
                     positions={s: q for s, q in self.broker.positions.items() if q > 0},
                     evidence=doctored, fail_evidence=fail)
        gateway = (FakeGateway(**world) if stored_in is None
                   else StoredJournalGateway(duckdb_path=stored_in, **world))
        gateway.record_fills(list(self.gateway.recorded))
        gateway.calls.clear()
        return gateway


def _refuses(action) -> bool:
    try:
        action()
    except Refusal:
        return True
    return False


def _propose(gateway, targets_file) -> tuple[int, list]:
    before = len(gateway.proposals)
    code = main(['propose', str(targets_file), '--today', '2026-09-29', '--band-pct', '0'],
                gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    return code, gateway.proposals[before:]


def _snapshot(gateway) -> tuple:
    return ([fill.exec_id for fill in gateway.recorded], {s: dict(t) for s, t in gateway.journal.items()},
            list(gateway.proposals), dict(gateway.groups))


# ---------------------------------------------------------------------------
# P12 - nothing is planned on a journal that is behind
# ---------------------------------------------------------------------------

# An unjournaled ROTATION: last month's BUY 40 AAA is journaled; this month's SELL 40 AAA and BUY 25 BBB
# filled and are not. AAA's journal is 40 above its executions, BBB's is 25 below: short in one name,
# long in total.
ROTATION = [('AAA', 'BUY', 40.0, 'filled'), ('AAA', 'SELL', 40.0, 'filled'), ('BBB', 'BUY', 25.0, 'filled')]
ONLY_THE_FIRST = [True] + [False] * 9
# A proposal the server sent as two orders, both filled. BOUGHT_IN_TWO: BUY 40 AAA went out as 25 and 15.
# SOLD_IN_TWO: last month's BUY 40 AAA, then SELL 40 AAA sent as a reduction of 25 and a remainder of 15.
BOUGHT_IN_TWO = [('AAA', 'BUY', 40.0, 'filled', (0.625, 'filled'))]
SOLD_IN_TWO = [('AAA', 'BUY', 40.0, 'filled'), ('AAA', 'SELL', 40.0, 'filled', (0.625, 'filled'))]


@settings(max_examples=200, deadline=None)
@example(orders=ROTATION, journaled=ONLY_THE_FIRST)
@example(orders=BOUGHT_IN_TWO, journaled=ONLY_THE_FIRST)            # the proposal's SECOND order is not journaled
@example(orders=[('AAA', 'BUY', 0.5, 'filled')], journaled=[False] * 10)                  # half a share
@example(orders=[('AAA', 'BUY', 25.0, 'filled'), ('AAA', 'BUY', 0.5, 'filled')], journaled=ONLY_THE_FIRST)
@example(orders=[('CCC', 'BUY', 25.0, 'filled in two')], journaled=ONLY_THE_FIRST)        # one of two receipts
@example(orders=[('AAA', 'BUY', 7.0, 'filled'), ('BBB', 'BUY', 7.0, 'filled'), ('CCC', 'BUY', 7.0, 'filled')],
         journaled=[True, True, False] + [False] * 7)                                     # the LAST name is short
# no name is short and two executions are missing: a purchase and a sale of one name that cancel
@example(orders=[('AAA', 'BUY', 7.0, 'filled'), ('AAA', 'SELL', 7.0, 'filled')], journaled=[False] * 10)
# ... and one: last month's purchase is journaled, the sale is not (BUG-124)
@example(orders=[('AAA', 'BUY', 40.0, 'filled'), ('AAA', 'SELL', 25.0, 'filled')], journaled=ONLY_THE_FIRST)
@given(orders=histories, journaled=flags)
def test_p12_a_journal_that_is_behind_in_any_name_refuses_and_nothing_is_created(orders, journaled, targets_file):
    history = History(orders, journaled)
    behind, gateway = history.behind(), history.gateway
    before = _snapshot(gateway)
    refused = _refuses(lambda: check_journal_current('s2p', gateway, now=NOW))
    assert _snapshot(gateway) == before                                   # asking writes nothing
    assert 'record_fills' not in gateway.method_names
    if behind:
        event('behind')
        assert refused, f'executions missing from the journal: {behind}'
        code, created = _propose(gateway, targets_file)
        assert code != 0 and created == [], f'proposed {created} on a journal behind by {behind}'
        assert _snapshot(gateway) == before                               # no proposal, no journal row, no group
        # ... whatever is being planned: nor for the decision that weighs NONE of the names it is behind in
        # (exit 1: refused - not 2, a targets file that would not load)
        code, created = _propose_as_of(_priced_elsewhere(gateway), _a_decision_in_none_of(behind), '2026-09-29')
        assert code == 1 and created == [], f'proposed {created} in other names on a journal behind by {behind}'
        assert _snapshot(gateway) == before
    elif not history.exact():
        # No name is short and an execution is missing all the same: a sale (the journal is AHEAD of the
        # broker in that name), or a purchase and a sale that cancel. `reconcile` would add a row, so
        # nothing is planned (decision 70; BUG-124 is what the sum rule let through).
        event('an execution is missing and no name is short')
        assert refused, 'an execution of the sleeve is not in its journal'
        code, created = _propose(gateway, targets_file)
        assert code != 0 and created == [], f'proposed {created} on a journal that lacks an execution'
        assert _snapshot(gateway) == before
    elif history.settled():
        # Every order is finished and every execution is a journal row: nothing to refuse for.
        # Deliberately not answered here: what a sleeve may do while orders are still WORKING (BUG-09,
        # pinned in tests/test_rebalance_machine.py).
        event('current')
        assert not refused


@settings(max_examples=150, deadline=None)
@example(orders=ROTATION, journaled=ONLY_THE_FIRST)
@example(orders=SOLD_IN_TWO, journaled=ONLY_THE_FIRST)               # both orders of the SELL are the sleeve's
@example(orders=SOLD_IN_TWO, journaled=[True, True] + [False] * 8)   # ... the remainder's 15 as much as the 25
@given(orders=histories, journaled=flags)
def test_p12_after_reconcile_the_same_sleeve_is_current_whatever_was_journaled_before(orders, journaled):
    history = History(orders, journaled)
    gateway = history.gateway
    reconcile_sleeve('s2p', gateway, now=NOW)
    assert history.behind() == {} and history.exact()
    if history.settled():
        assert not _refuses(lambda: check_journal_current('s2p', gateway, now=NOW))


# Ways the broker's evidence can fail to say what filled. Each makes reconcile itself refuse. The first
# nine are about ONE order - the evidence for every other order stays sound - and the last six about the
# snapshot as a whole.
ABOUT_ONE_ORDER = ['a receipt is missing', 'no evidence at all for one order', 'the fill quantity is unknown',
                   'the identity is ambiguous', 'the fill quantity is not a number', 'a receipt has no time',
                   'a receipt is there twice', 'the observation is of another instrument',
                   'the observation is of the other side']
ABOUT_THE_SNAPSHOT = ['receipts cannot be read', 'the history replay is incomplete', 'the open-orders refresh failed',
                      'the account is not confirmed', 'the snapshot says it is incomplete', 'the read fails']
DEFECTS = ABOUT_ONE_ORDER + ABOUT_THE_SNAPSHOT


def _break(history: History, defect: str, victim: int):
    """(doctored evidence, read fails) for ``defect`` applied to the ``victim``-th order, or None when
    that order has nothing the defect could apply to."""
    ids = sorted(history.broker.orders)
    sound = history.broker.evidence(ids)
    oid = ids[victim % len(ids)]
    observations, receipts = list(sound.orders), list(sound.executions)
    mine = [receipt for receipt in receipts if receipt.order_id == oid]
    index = next(i for i, observation in enumerate(observations) if observation.order_id == oid)

    def observed(**changes):
        return observations[:index] + [dataclasses.replace(observations[index], **changes)] + observations[index + 1:]

    def rebuilt(orders=None, executions=None, **over):
        return evidence(observations if orders is None else orders, receipts if executions is None else executions,
                        **over)

    if defect == 'the read fails':
        return sound, True
    if defect in ('a receipt is missing', 'a receipt has no time', 'a receipt is there twice') and not mine:
        return None
    doctored = {
        'a receipt is missing': lambda: rebuilt(executions=[r for r in receipts if r is not mine[-1]]),
        'no evidence at all for one order': lambda: rebuilt(
            orders=[o for o in observations if o.order_id != oid],
            executions=[r for r in receipts if r.order_id != oid], complete=False),
        'the fill quantity is unknown': lambda: rebuilt(orders=observed(fill_quantity_known=False, status='Unknown')),
        'the identity is ambiguous': lambda: rebuilt(orders=observed(identity_ambiguous=True)),
        'the fill quantity is not a number': lambda: rebuilt(orders=observed(filled=float('nan'))),
        'a receipt has no time': lambda: rebuilt(
            executions=[dataclasses.replace(r, time=None) if r is mine[0] else r for r in receipts]),
        'a receipt is there twice': lambda: rebuilt(executions=receipts + [mine[0]]),
        'the observation is of another instrument': lambda: rebuilt(orders=observed(symbol='ZZZ')),
        'the observation is of the other side': lambda: rebuilt(
            orders=observed(action='SELL' if observations[index].action == 'BUY' else 'BUY')),
        'receipts cannot be read': lambda: rebuilt(receipts_available=False),
        'the history replay is incomplete': lambda: rebuilt(history_complete=False),
        'the open-orders refresh failed': lambda: rebuilt(orders_complete=False),
        'the account is not confirmed': lambda: rebuilt(account_confirmed=False),
        'the snapshot says it is incomplete': lambda: rebuilt(complete=False),
    }[defect]()
    return doctored, False


TWO_FILLED = [('AAA', 'BUY', 25.0, 'filled'), ('BBB', 'BUY', 7.0, 'filled')]
# Three broker orders: 901 is a proposal's only order (25 AAA); 902 and 903 are the two orders of one
# proposal (25 and 15 BBB). All filled.
ONE_AND_A_PAIR = [('AAA', 'BUY', 25.0, 'filled'), ('BBB', 'BUY', 40.0, 'filled', (0.625, 'filled'))]


def _nothing_is_planned_and_nothing_is_journaled(history: History, broken, defect: str, targets_file) -> None:
    doctored, fails = broken
    gateway = history.with_evidence(doctored, fail=fails)
    before = _snapshot(gateway)
    assert _refuses(lambda: check_journal_current('s2p', gateway, now=NOW)), defect
    assert _refuses(lambda: reconcile_sleeve('s2p', gateway, now=NOW)), defect
    assert _snapshot(gateway) == before and 'record_fills' not in gateway.method_names, (
        f'{defect}: reconcile wrote {[fill.exec_id for fill in gateway.recorded]}')
    code, created = _propose(gateway, targets_file)
    assert code != 0 and created == [] and _snapshot(gateway) == before, defect


@settings(max_examples=300, deadline=None)
# one order resolves and the other does not - in both orders of their ids
@example(orders=TWO_FILLED, journaled=[False] * 10, defect='a receipt is missing', victim=0)
@example(orders=TWO_FILLED, journaled=[False] * 10, defect='a receipt is missing', victim=1)
@example(orders=TWO_FILLED, journaled=[True, True] + [False] * 8, defect='no evidence at all for one order', victim=0)
@example(orders=TWO_FILLED, journaled=[False] * 10, defect='the fill quantity is unknown', victim=0)
@given(orders=histories, journaled=flags, defect=st.sampled_from(DEFECTS), victim=st.integers(0, 9))
def test_p12_p13_evidence_that_does_not_settle_what_filled_plans_nothing_and_journals_nothing(
        orders, journaled, defect, victim, targets_file):
    """Whatever the journal already holds - even when it happens to hold everything - and however many
    of the OTHER orders the evidence does settle."""
    history = History(orders, journaled)
    broken = _break(history, defect, victim)
    assume(broken is not None)
    _nothing_is_planned_and_nothing_is_journaled(history, broken, defect, targets_file)


@pytest.mark.parametrize('victim', [0, 1, 2], ids=['the only order of a proposal', 'the first of two orders',
                                                   'the second of two orders'])
@pytest.mark.parametrize('defect', ABOUT_ONE_ORDER)
def test_p12_p13_pinned_one_order_the_evidence_does_not_settle_stops_all_three(defect, victim, targets_file):
    """Every per-order defect, for each order in turn - a proposal's only order, then the first and the
    second of another proposal's two - while the evidence for the other two orders is sound."""
    history = History(ONE_AND_A_PAIR, [False] * 20)
    _nothing_is_planned_and_nothing_is_journaled(history, _break(history, defect, victim), defect, targets_file)


@pytest.mark.parametrize('journaled', [[False] * 20, [True] * 20],
                         ids=['nothing journaled yet', 'everything journaled already'])
@pytest.mark.parametrize('defect', ABOUT_THE_SNAPSHOT)
def test_p12_p13_pinned_a_snapshot_that_cannot_be_believed_stops_everything(defect, journaled, targets_file):
    """Every whole-snapshot defect, with each order's own evidence sound and consistent."""
    history = History(ONE_AND_A_PAIR, journaled)
    _nothing_is_planned_and_nothing_is_journaled(history, _break(history, defect, 0), defect, targets_file)


# ---------------------------------------------------------------------------
# P13 - every execution exactly once, or nothing
# ---------------------------------------------------------------------------

def _every_execution_is_a_row_under_its_own_order(history: History, rows) -> None:
    assert sorted(row.exec_id for row in rows) == sorted(receipt.exec_id for _, receipt in history.receipts)
    by_exec = {row.exec_id: row for row in rows}
    for order, receipt in history.receipts:                 # signed by side, sized by the receipt, under its order
        row = by_exec[receipt.exec_id]
        assert row.quantity == order.sign * receipt.shares and row.ticker == order.symbol
        assert (row.order_id, row.proposal_id) == (str(order.order_id), order.proposal_id)


@settings(max_examples=200, deadline=None)
@example(orders=ROTATION, journaled=ONLY_THE_FIRST, shuffle=3)
@example(orders=[('CCC', 'SELL', 12.5, 'working after a part'), ('CCC', 'BUY', 25.0, 'filled in two')],
         journaled=[False] * 10, shuffle=1)
@example(orders=SOLD_IN_TWO, journaled=ONLY_THE_FIRST, shuffle=7)
@given(orders=histories, journaled=flags, shuffle=st.integers(0, 1_000))
def test_p13_reconcile_journals_every_execution_of_the_sleeve_under_its_own_order_in_any_order_of_arrival(
        orders, journaled, shuffle):
    """None is left out, whatever the journal held before. That none is there TWICE is not shown here -
    this journal is the fake's, which drops a repeated execution by itself - but by the next property."""
    history = History(orders, journaled)
    gateway = history.with_evidence(history.evidence_in_some_order(shuffle))
    already = len(gateway.recorded)
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert report.inserted == len(history.receipts) - already
    _every_execution_is_a_row_under_its_own_order(history, gateway.recorded)
    for name in NAMES:
        assert math.isclose(gateway.journal.get('s2p', {}).get(name, 0.0), history.executed(name), abs_tol=1e-9), name


# A journal row of another sleeve, in the same table: the same name, a quantity nobody could miss.
OF_ANOTHER_SLEEVE = Fill(sleeve='another', ticker='AAA', trade_date=dt.date(2026, 9, 1), quantity=1000.0, price=50.0,
                         commission=None, exec_id='another-sleeve-1', order_id='77', proposal_id=77, recorded_at=NOW)


@settings(max_examples=50, deadline=None)
@example(orders=ROTATION, journaled=ONLY_THE_FIRST, shuffle=3)
@example(orders=SOLD_IN_TWO, journaled=ONLY_THE_FIRST, shuffle=7)
@example(orders=[('CCC', 'BUY', 25.0, 'filled in two')], journaled=[True, True], shuffle=0)     # all there already
@example(orders=[('CCC', 'BUY', 25.0, 'working')], journaled=[], shuffle=0)                       # nothing executed
@given(orders=histories, journaled=flags, shuffle=st.integers(0, 1_000))
def test_p13_the_production_journal_holds_each_execution_once_however_often_reconcile_runs(
        orders, journaled, shuffle):
    """``SleeveFillsStore`` on a DuckDB file, wired as ``SdkGateway`` wires it. Whatever part of the
    executions the journal holds already, one reconcile leaves it holding each of them once - and
    running it again, as the nightly job does, changes nothing."""
    history = History(orders, journaled)
    with tempfile.TemporaryDirectory() as folder:
        gateway = history.with_evidence(history.evidence_in_some_order(shuffle),
                                        stored_in=Path(folder) / 'sleeve.duckdb')
        gateway.store.record([OF_ANOTHER_SLEEVE])           # the table is shared: this row is not this sleeve's
        first = reconcile_sleeve('s2p', gateway, now=NOW)
        rows = gateway.recorded
        assert first.inserted == len(history.receipts) - len(history.gateway.recorded)
        _every_execution_is_a_row_under_its_own_order(history, rows)
        for name in NAMES:                                  # the sums the next plan will read as the sleeve
            assert math.isclose(first.holdings.get(name, 0.0), history.executed(name), abs_tol=1e-9), name
        again = reconcile_sleeve('s2p', gateway, now=NOW + dt.timedelta(days=1))
        assert again.inserted == 0 and gateway.recorded == rows
        assert dict(again.holdings) == dict(first.holdings)


# ---------------------------------------------------------------------------
# BUG-37 - a sale under a FAILED proposal
# ---------------------------------------------------------------------------

def _a_reduction_executed_under_a_failed_proposal(status: str = 'FAILED') -> FakeGateway:
    """The sleeve bought 25 AAPL (order 900, journaled). AAPL leaves the targets and SELL 25 is proposed.
    Before it is approved the account's AAPL falls to 15 (sold outside the sleeve). `mmr approve` sends
    SELL 25: the server places the 15-share reduction (order 901) and refuses the 10-share opening
    remainder, and the SDK ends the proposal FAILED carrying order 901 and, in its metadata, the server's
    reply as `approve` stores it: a reduction SUBMITTED for 15 shares as order 901, an opening REJECTED.
    The reduction fills; the account is flat in AAPL."""
    bought, bought_receipt = filled_order(900, 'AAPL', 'BUY', 25, 200.0, exec_id='b1')
    sold, sold_receipt = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    sale = executed(2, 'AAPL', 'SELL', 15 if status == 'EXECUTED' else 25, status=status, order_ids=[901],
                    source='rebalance:s2p:2026-09-28')
    if status == 'FAILED':
        sale = dataclasses.replace(sale, metadata={**sale.metadata, 'submission_outcome': {
            'reduction': {'status': 'SUBMITTED', 'quantity': 15.0, 'order_ids': [901]},
            'opening': {'status': 'REJECTED', 'quantity': 10.0,
                        'error': 'opening exposure requires an approved proposal matching this exact order'}}})
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, order_ids=[900]), sale],
        evidence=evidence([bought, sold], [bought_receipt, sold_receipt]),
        positions={}, prices={'AAPL': 200.0, 'MSFT': 400.0})
    gateway.record_fills([Fill(sleeve='s2p', ticker='AAPL', trade_date=dt.date(2026, 9, 1), quantity=25.0,
                               price=200.0, commission=None, exec_id='b1', order_id='900', proposal_id=1,
                               recorded_at=NOW)])
    gateway.calls.clear()
    return gateway


def test_bug_37_control_the_same_sale_under_an_executed_proposal_is_journaled():
    gateway = _a_reduction_executed_under_a_failed_proposal(status='EXECUTED')
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert report.inserted == 1 and gateway.journal['s2p']['AAPL'] == 10.0


def test_bug_37_the_journal_does_not_keep_shares_a_failed_proposals_reduction_sold():
    """Either answer is right: journal the sale, or refuse to reconcile until it is dealt with."""
    gateway = _a_reduction_executed_under_a_failed_proposal()
    try:
        reconcile_sleeve('s2p', gateway, now=NOW)
    except Refusal:
        return
    assert gateway.journal['s2p']['AAPL'] == 10.0


def test_bug_37_the_sleeve_never_sells_shares_it_no_longer_owns():
    gateway = _a_reduction_executed_under_a_failed_proposal()
    try:
        reconcile_sleeve('s2p', gateway, now=NOW)
    except Refusal:
        return
    gateway.positions = {'AAPL': 20.0}                       # bought by a strategy, or by the operator
    targets = validate_targets(make_doc(weights={'MSFT': 0.3}))
    try:
        plan = make_plan(targets, gateway, today=TODAY)
    except Refusal:
        return
    assert sum(order.quantity for order in plan.sells if order.symbol == 'AAPL') <= 10


# ---------------------------------------------------------------------------
# P13, continued - a row is on its PROPOSAL's side when the broker does not say which
# ---------------------------------------------------------------------------

from rebalance_broker import StoredJournalBrokerGateway    # noqa: E402 - added with the properties below

order_flags = st.lists(st.booleans(), min_size=10, max_size=10)      # one per broker order a history can have
# Which orders the tracker never observed. An order nobody observed is settled by its receipts alone
# when they account for everything its proposal submitted - it is its proposal's only order and it
# filled completely - and by nothing else; so "some orders, at random" would nearly always lose one
# that cannot be settled, and the history would journal nothing.
LOST = ['none', 'one that its receipts settle', 'every one that its receipts settle', 'one that they do not settle']
# ... and histories in which two proposals in three are of that kind: sent as one order, filled whole
_filled_whole = st.tuples(_names, _sides, _shares, st.sampled_from(['filled', 'filled in two']))
histories_receipts_often_settle = st.lists(st.one_of(orders_, _filled_whole, _filled_whole), min_size=1, max_size=5)
# Last month's BUY 25 AAA is journaled; this month AAA left the targets and SELL 25 AAA filled.
BOUGHT_THEN_SOLD = [('AAA', 'BUY', 25.0, 'filled'), ('AAA', 'SELL', 25.0, 'filled')]
THE_SALE = [False, True] + [False] * 8                                # the second order: the SELL


def _says_less(history: History, unnamed, lost: str, pick: int, shuffle: int):
    """The broker's evidence for ``history`` with less in it - and whether it still settles what filled.

    ``unnamed[i]``: the observation of the i-th order carries no symbol and no action: "the broker never
    said" (ports.OrderObservation). ``lost``: which orders the order tracker never saw at all (one of
    LOST; ``pick`` chooses among the candidates) - the snapshot then says so by calling itself
    incomplete."""
    sound = history.evidence_in_some_order(shuffle)
    ids = sorted(history.broker.orders)
    orders_of: dict = {}
    for order in history.broker.orders.values():
        orders_of.setdefault(order.proposal_id, []).append(order)
    settled_by_receipts = [oid for oid in ids if history.broker.orders[oid].status == 'Filled'
                           and len(orders_of[history.broker.orders[oid].proposal_id]) == 1]
    the_rest = [oid for oid in ids if oid not in settled_by_receipts]

    def one_of(candidates: list) -> list:
        return [candidates[pick % len(candidates)]] if candidates else []

    gone = set({'none': [], 'one that its receipts settle': one_of(settled_by_receipts),
                'every one that its receipts settle': settled_by_receipts,
                'one that they do not settle': one_of(the_rest)}[lost])
    blank = {oid for oid, flag in zip(ids, unnamed) if flag}
    observations = [dataclasses.replace(observation, symbol='', action='') if observation.order_id in blank
                    else observation for observation in sound.orders if observation.order_id not in gone]
    return evidence(observations, list(sound.executions), complete=not gone), gone <= set(settled_by_receipts)


@settings(max_examples=200, deadline=None)
@example(orders=BOUGHT_THEN_SOLD, journaled=ONLY_THE_FIRST, unnamed=THE_SALE, lost='none', pick=0, shuffle=0)
@example(orders=BOUGHT_THEN_SOLD, journaled=ONLY_THE_FIRST, unnamed=[False] * 10,
         lost='one that its receipts settle', pick=1, shuffle=0)                         # the SELL, by receipts alone
@example(orders=BOUGHT_THEN_SOLD, journaled=[False] * 10, unnamed=[True] * 10, lost='none', pick=0, shuffle=5)
@example(orders=BOUGHT_THEN_SOLD, journaled=[False] * 10, unnamed=[False] * 10,
         lost='every one that its receipts settle', pick=0, shuffle=5)
@example(orders=[('CCC', 'SELL', 12.5, 'filled in two'), ('BBB', 'BUY', 7.0, 'working after a part')],
         journaled=[False] * 10, unnamed=[True, True] + [False] * 8, lost='none', pick=0, shuffle=2)
@example(orders=[('CCC', 'SELL', 12.5, 'filled in two'), ('BBB', 'BUY', 7.0, 'working after a part')],
         journaled=[False] * 10, unnamed=[False] * 10, lost='one that they do not settle', pick=0, shuffle=2)
@given(orders=histories_receipts_often_settle, journaled=flags, unnamed=order_flags, lost=st.sampled_from(LOST),
       pick=st.integers(0, 9), shuffle=st.integers(0, 1_000))
def test_p13_a_row_is_on_its_proposals_side_and_under_its_proposals_name_when_the_broker_gives_neither(
        orders, journaled, unnamed, lost, pick, shuffle):
    """Evidence that names less is still evidence: a blank side is not a contradiction, and receipts
    that account for a whole order settle it. What is journaled then is signed and named by the
    proposal - a sale is never journaled as a purchase - and evidence that no longer settles an order
    journals nothing for any."""
    history = History(orders, journaled)
    said, settles_every_order = _says_less(history, unnamed, lost, pick, shuffle)
    gateway = history.with_evidence(said)
    before = _snapshot(gateway)
    if not settles_every_order:
        event('no longer settles every order')
        assert _refuses(lambda: reconcile_sleeve('s2p', gateway, now=NOW))
        assert _snapshot(gateway) == before
        return
    seen = {observation.order_id: observation for observation in said.orders}
    for order in history.broker.orders.values():
        if order.action == 'SELL' and order.receipts:
            if order.order_id not in seen:
                event('a sale settled by its receipts alone')
            elif not seen[order.order_id].action:
                event('a sale the broker names no side for')
    reconcile_sleeve('s2p', gateway, now=NOW)
    _every_execution_is_a_row_under_its_own_order(history, gateway.recorded)
    for name in NAMES:
        assert math.isclose(gateway.journal.get('s2p', {}).get(name, 0.0), history.executed(name), abs_tol=1e-9), name


@pytest.mark.parametrize('the_broker', ['names no side for the sale', 'never observed the sale'])
def test_p13_pinned_a_sale_the_broker_did_not_name_leaves_the_sleeve_flat_not_twice_as_long(the_broker):
    """The sleeve bought 25 AAA and sold 25. Journaled as +25 and +25 it holds 50 where it holds none:
    with 30 AAA of somebody else's in the account, the next plan sells 30 shares that are not its own."""
    history = History(BOUGHT_THEN_SOLD, ONLY_THE_FIRST)
    unnamed, lost = ((THE_SALE, 'none') if the_broker.startswith('names')
                     else ([False] * 10, 'one that its receipts settle'))
    said, settles_every_order = _says_less(history, unnamed, lost, pick=1, shuffle=0)      # pick 1: the SELL
    assert settles_every_order
    assert [(o.order_id, o.action) for o in said.orders] == (
        [(901, 'BUY'), (902, '')] if the_broker.startswith('names') else [(901, 'BUY')])
    gateway = history.with_evidence(said)
    report = reconcile_sleeve('s2p', gateway, now=NOW)
    assert [(row.ticker, row.quantity) for row in gateway.recorded] == [('AAA', 25.0), ('AAA', -25.0)]
    assert report.holdings.get('AAA', 0.0) == 0.0
    gateway.positions = {'AAA': 30.0}                        # a strategy's, or the operator's
    targets = validate_targets(make_doc(weights={'BBB': 0.25}))
    plan = make_plan(targets, gateway, today=TODAY, limits=PositionLimits())
    assert plan.holdings == {} and plan.sells == []


# ---------------------------------------------------------------------------
# P14 - a sleeve's journal is its own
# ---------------------------------------------------------------------------

SLEEVES = ['s2p', 's2p_live', 'alpha', 'beta']               # two of them begin alike


class SleeveInAnAccount:
    """One of the sleeves that trade the same names in ONE broker account and share ONE journal table.
    Its proposals are in its own group, its orders take the account's next order ids, and each order
    meets its fate exactly as a ``History``'s does."""

    def __init__(self, name: str, orders, account: Broker, gateway, journaled):
        self.name, self.broker, self.orders = name, account, []
        operator = Operator(gateway)
        for symbol, action, total, fate, *second in orders:
            record = ProposalRecord(id=len(gateway.proposals) + 1, symbol=symbol, action=action, quantity=total,
                                    status='PENDING', source=f'rebalance:{name}:2026-08-31', group=f'sleeve_{name}')
            gateway.proposals.append(record)
            if second:
                (share, fate_of_the_second), = second
                placed = operator.approve_in_two(record, total * share)
                fates = (fate, fate_of_the_second)
            else:
                placed, fates = (operator.approve(record),), (fate,)
            for order, its_fate in zip(placed, fates):
                History._meets(self, order, its_fate)        # fills and cancels on self.broker, the one account
                self.orders.append(order)
        self.receipts = [(order, receipt) for order in self.orders for receipt in order.receipts]
        rows = [dataclasses.replace(History.row(order, receipt), sleeve=name) for order, receipt in self.receipts]
        gateway.store.record([row for row, is_journaled in zip(rows, journaled) if is_journaled])

    def executed(self, ticker: str) -> float:
        """Net shares THIS sleeve's orders executed - not the account's."""
        return float(sum(order.sign * order.filled for order in self.orders if order.symbol == ticker))

    def short_of(self, rows) -> dict[str, float]:
        """Per name, what this sleeve's orders executed that ``rows`` - its journal - do not hold."""
        short = {ticker: self.executed(ticker) - sum(row.quantity for row in rows if row.ticker == ticker)
                 for ticker in NAMES}
        return {ticker: quantity for ticker, quantity in short.items() if quantity > 1e-9}

    def settled(self) -> bool:
        return not any(order.working for order in self.orders)


def _every_execution_of_the_sleeve_is_one_row_under_its_name(sleeve: SleeveInAnAccount, rows) -> None:
    assert sorted(row.exec_id for row in rows) == sorted(receipt.exec_id for _, receipt in sleeve.receipts)
    by_exec = {row.exec_id: row for row in rows}
    for order, receipt in sleeve.receipts:
        row = by_exec[receipt.exec_id]
        assert row.sleeve == sleeve.name
        assert row.quantity == order.sign * receipt.shares and row.ticker == order.symbol
        assert (row.order_id, row.proposal_id) == (str(order.order_id), order.proposal_id)


@settings(max_examples=20, deadline=None)
# the sleeve 'beta' bought 25 AAA; nothing else in the account or the table
@example(names=('beta', 's2p'), mine=[('AAA', 'BUY', 25.0, 'filled')], theirs=[], journaled=[False] * 20,
         theirs_journaled=[False] * 20)
# two sleeves whose names begin alike rotate through the same names; one of them is half journaled
@example(names=('s2p_live', 's2p'), mine=ROTATION,
         theirs=[('AAA', 'BUY', 7.0, 'filled'), ('BBB', 'SELL', 7.0, 'filled in two')],
         journaled=ONLY_THE_FIRST, theirs_journaled=[False, True, False])
@example(names=('alpha', 'beta'), mine=SOLD_IN_TWO, theirs=BOUGHT_IN_TWO, journaled=[False] * 20,
         theirs_journaled=[True] * 20)
@given(names=st.permutations(SLEEVES).map(lambda shuffled: tuple(shuffled[:2])), mine=histories,
       theirs=st.lists(orders_, max_size=4), journaled=flags, theirs_journaled=flags)
def test_p14_reconciling_a_sleeve_files_its_executions_under_its_own_name_and_leaves_every_other_journal_alone(
        names, mine, theirs, journaled, theirs_journaled):
    """Over the production journal (``SleeveFillsStore`` on a DuckDB file), one table for both sleeves,
    and one broker account whose order ids the two sleeves' orders share. Which sleeve a row is filed
    under is read off the table itself (``StoredJournal.journals``), not asked of the code under test."""
    with tempfile.TemporaryDirectory() as folder:
        account = Broker()
        gateway = StoredJournalBrokerGateway(account, duckdb_path=Path(folder) / 'sleeves.duckdb', prices=PRICES)
        one = SleeveInAnAccount(names[0], mine, account, gateway, journaled)
        other = SleeveInAnAccount(names[1], theirs, account, gateway, theirs_journaled)
        after = gateway.journals()
        for sleeve, neighbour in ((one, other), (other, one)):
            before = after
            report = reconcile_sleeve(sleeve.name, gateway, now=NOW)
            after = gateway.journals()
            _every_execution_of_the_sleeve_is_one_row_under_its_name(sleeve, after.get(sleeve.name, []))
            assert report.inserted == len(after.get(sleeve.name, [])) - len(before.get(sleeve.name, []))
            for ticker in NAMES:                             # what this sleeve's next plan reads as its inventory
                assert math.isclose(report.holdings.get(ticker, 0.0), sleeve.executed(ticker), abs_tol=1e-9), ticker
            # nobody else's inventory moved - under any name at all, a sleeve's or not
            assert ({name: rows for name, rows in after.items() if name != sleeve.name}
                    == {name: rows for name, rows in before.items() if name != sleeve.name}), (
                f'reconciling {sleeve.name} changed the journal of another sleeve')
            # each sleeve's journal check is about its own journal
            if sleeve.settled():
                assert not _refuses(lambda: check_journal_current(sleeve.name, gateway, now=NOW))
            if neighbour.short_of(after.get(neighbour.name, [])):
                event('the other sleeve is still behind')
                assert _refuses(lambda: check_journal_current(neighbour.name, gateway, now=NOW))
        for sleeve in (one, other):                          # again, as the nightly job does: nothing new for either
            assert reconcile_sleeve(sleeve.name, gateway, now=NOW + dt.timedelta(days=1)).inserted == 0
        assert gateway.journals() == after and set(after) <= {one.name, other.name}
        for sleeve in (one, other):                          # ... and what the journal answers for a sleeve is its own
            assert gateway.store.list_fills(sleeve.name) == after.get(sleeve.name, [])
            for ticker, quantity in gateway.store.holdings(sleeve.name).items():
                assert math.isclose(quantity, sleeve.executed(ticker), abs_tol=1e-9), (sleeve.name, ticker)


# ---------------------------------------------------------------------------
# P12 / P13, pinned - each flag of the snapshot by itself
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('journaled', [[False] * 20, [True] * 20],
                         ids=['nothing journaled yet', 'everything journaled already'])
@pytest.mark.parametrize('flag', ['receipts_available', 'history_complete', 'orders_complete', 'account_confirmed'])
def test_p12_p13_pinned_one_flag_that_says_no_stops_everything_whatever_the_snapshot_calls_itself(
        flag, journaled, targets_file):
    """The pinned whole-snapshot cases above turn one flag off through ``rebalance_fakes.evidence``, which
    then turns the snapshot's own verdict to "incomplete" as well - so they cannot tell a reconcile that
    reads each flag from one that reads only the verdict. Here the verdict says "complete" and one flag
    says no: receipts that cannot be read, a replay that has not finished, order statuses that may be
    stale and an account nobody confirmed are each a reason by themselves."""
    history = History(ONE_AND_A_PAIR, journaled)
    sound = history.broker.evidence(sorted(history.broker.orders))
    doctored = evidence(list(sound.orders), list(sound.executions), complete=True, **{flag: False})
    assert doctored.complete and not getattr(doctored, flag)
    _nothing_is_planned_and_nothing_is_journaled(history, (doctored, False), flag, targets_file)


# ---------------------------------------------------------------------------
# P12 / P13 / P14, continued - a sleeve is more than one batch
# ---------------------------------------------------------------------------
#
# Every history above is ONE batch (third review): the same `source` on every proposal, no
# `metadata['rebalance']`, no time of creation, and every execution on one day. The histories below are
# of a sleeve that has decided several times. Each decision's proposals are written the way production
# writes a batch - by `propose_plan` itself, from that decision's targets document - so that a batch is
# stamped with everything production stamps it with: its `source` (`rebalance:<sleeve>:<as_of>`), the
# sleeve's group and `metadata['rebalance']` (sleeve, as_of, targets file, strategy, capital). The rows
# are then given a time of creation, as the proposal store gives one, the morning after the decision;
# they are approved and executed that morning, so a batch's receipts carry its own day; and what is
# journaled is chosen receipt by receipt or batch by batch - "every batch but the newest" is the
# state of a sleeve on the morning after its newest batch was approved. Some batches are not a
# decision's at all: proposals somebody typed into the sleeve's group, which carry no batch stamp and
# are the sleeve's inventory like any other (the group is the ledger).
#
# The properties are P12, P13 and P14 exactly as stated above. What a wrong journal check may be keyed
# on is anything that tells one batch from another - a stamp, a day, an age, a place in the list, or
# having a stamp at all - so the histories vary all of it at once.

from trader.rebalance.plan import Order, Plan                    # noqa: E402 - added with the properties below
from trader.rebalance.propose import propose_plan                # noqa: E402

DECISIONS = [dt.date(2026, 6, 30), dt.date(2026, 7, 31), dt.date(2026, 8, 31), dt.date(2026, 9, 28)]
BY_BATCH = ['every batch but the newest', 'only the newest batch', 'every batch but the oldest', 'every batch',
            'no batch']

# One decision's batch: whole shares, and one order a name, as a plan has.
_whole_shares = st.sampled_from([1.0, 7.0, 25.0, 40.0, 60.0])
_the_rest_of_one_order = st.tuples(_sides, _whole_shares, _fates)
_the_rest_of_two_orders = st.tuples(_sides, _whole_shares, _fates, st.tuples(st.sampled_from([0.25, 0.5, 0.625]), _fates))


@st.composite
def _a_batch(draw) -> list:
    names = draw(st.lists(_names, min_size=1, max_size=3, unique=True))
    return [(name, *draw(st.one_of(_the_rest_of_one_order, _the_rest_of_one_order, _the_rest_of_two_orders)))
            for name in names]


batches_ = _a_batch()


def _after_the_close(batches: list, of_the_newest_too: bool) -> list:
    """The same batches once their sessions are over: an order that was still working has expired - a
    MARKET DAY order of an earlier month always has. ``of_the_newest_too``: the newest batch's as well."""
    over = {'working': 'cancelled', 'working after a part': 'cancelled after a part'}

    def expired(order):
        symbol, action, total, fate, *second = order
        return (symbol, action, total, over.get(fate, fate),
                *[(share, over.get(fate_of_the_second, fate_of_the_second)) for share, fate_of_the_second in second])

    closed = [[expired(order) for order in batch] for batch in batches]
    return closed if of_the_newest_too else closed[:-1] + [batches[-1]]


# a third of the histories as drawn (an order of any month may still be working), a third with only the
# newest batch's orders still able to work, a third with every session over
_any_batches = st.lists(batches_, min_size=2, max_size=4)
sleeves_of_batches = st.one_of(_any_batches, _any_batches.map(lambda batches: _after_the_close(batches, False)),
                               _any_batches.map(lambda batches: _after_the_close(batches, True)))
# which receipts are already journaled: whole batches (three times in four - and every batch in one
# of the four, so that a sleeve with nothing missing is common too), or receipt by receipt
journaled_batches = st.one_of(st.sampled_from(BY_BATCH), st.sampled_from(BY_BATCH[:4]), st.just('every batch'),
                              st.lists(st.booleans(), min_size=48, max_size=48))
# which batches were typed into the sleeve's group by hand: none (half the time), the oldest, any
typed_by_hand = st.one_of(st.just(frozenset()), st.just(frozenset()), st.just(frozenset({0})),
                          st.frozensets(st.integers(0, 3), max_size=2))

# Sixty AAA bought and journaled last month; the target is 100, so BUY 40 was approved after the close
# and filled this morning. (The review's own case.)
TOPPED_UP = [[('AAA', 'BUY', 60.0, 'filled')], [('AAA', 'BUY', 40.0, 'filled')]]
# ... the same after a month in another name
THREE_MONTHS = [[('BBB', 'BUY', 25.0, 'filled')], [('AAA', 'BUY', 60.0, 'filled')], [('AAA', 'BUY', 40.0, 'filled')]]
# last month BUY 40 AAA; this month AAA left the targets: SELL 40 AAA (sent as 25 and 15) funds BUY 25 BBB
ROTATED = [[('AAA', 'BUY', 40.0, 'filled')],
           [('AAA', 'SELL', 40.0, 'filled', (0.625, 'filled')), ('BBB', 'BUY', 25.0, 'filled')]]
# last month's order filled in part and expired; this month's is still working after a part
PARTS = [[('CCC', 'BUY', 40.0, 'cancelled after a part')], [('CCC', 'BUY', 25.0, 'working after a part')]]


def _the_morning_after(as_of: dt.date) -> dt.date:
    """The next weekday: when a decision made after the close is proposed, approved and executed."""
    day = as_of + dt.timedelta(days=1)
    while day.weekday() >= 5:
        day += dt.timedelta(days=1)
    return day


def _a_batch_as_production_writes_it(gateway, sleeve: str, as_of: dt.date, orders) -> list:
    """The PENDING proposals of ONE decision, created by ``propose_plan`` from that decision's targets
    document - the batch stamps are production's own, not this file's idea of them - and then given
    the time of creation the proposal store gives a row (the wall clock: here the morning after the
    decision). In the order of ``orders``."""
    day = as_of.isoformat()
    targets = validate_targets(make_doc(sleeve=sleeve, as_of=day, prices_as_of=day, generated_at=f'{day}T21:05:00Z',
                                        weights={'AAA': 0.25, 'BBB': 0.25, 'CCC': 0.25}),
                               path=f'/targets/{sleeve}/{day}.json')
    planned = tuple(Order(symbol=symbol, action=action, quantity=int(total), price=PRICES[symbol], held_before=0,
                          target_shares=int(total) if action == 'BUY' else 0, target_weight=targets.weights[symbol])
                    for symbol, action, total, *_ in orders)
    plan = Plan(sleeve=sleeve, as_of=as_of, capital_usd=targets.capital_usd, holdings={}, prices=PRICES,
                orders=planned, skipped=(), cash_before=targets.capital_usd, cash_after=0.0, turnover_notional=0.0,
                gross_exposure_after=0.0)
    first = len(gateway.proposals)
    result = propose_plan(targets, plan, gateway, gateway)
    assert result.complete and len(gateway.proposals) - first == len(orders)
    created = dt.datetime.combine(_the_morning_after(as_of), dt.time(9, 35))
    gateway.proposals[first:] = [dataclasses.replace(record, created_at=created) for record in gateway.proposals[first:]]
    return gateway.proposals[first:]


def _a_batch_put_into_the_group_by_hand(gateway, sleeve: str, as_of: dt.date, orders) -> list:
    """The same orders as proposals somebody typed (`mmr propose ... --group sleeve_<name>`) on the
    morning after ``as_of``: in the sleeve's group, with nothing of a batch about them - no rebalance
    source, no ``metadata['rebalance']``. They are the sleeve's all the same: the group is the sleeve's
    ledger, and an EXECUTED proposal in it is inventory whoever proposed it."""
    first = len(gateway.proposals)
    created = dt.datetime.combine(_the_morning_after(as_of), dt.time(10, 5))
    for symbol, action, total, *_ in orders:
        gateway._next_id += 1                                # the id the fake store would have given it
        gateway.proposals.append(ProposalRecord(
            id=gateway._next_id, symbol=symbol, action=action, quantity=float(int(total)), status='PENDING',
            source='manual', group=f'sleeve_{sleeve}', created_at=created))
    return gateway.proposals[first:]


def _decisions_for(batches, decisions=None) -> list:
    """One decision a batch, the newest batch being of the newest decision."""
    return list(decisions) if decisions is not None else DECISIONS[len(DECISIONS) - len(batches):]


def _approved_and_executed(sleeve, operator: Operator, account: Broker, gateway, name: str, batches, decisions,
                           by_hand=()) -> dict:
    """Every batch proposed, approved and met by its fates, in turn, on the morning after its decision.
    ``by_hand``: the indices of the batches that somebody typed into the sleeve's group instead.
    Returns {proposal id: the decision it is of}; the broker orders go to ``sleeve.orders``."""
    decision_of = {}
    for index, (as_of, orders) in enumerate(zip(_decisions_for(batches, decisions), batches, strict=True)):
        account.clock = dt.datetime.combine(_the_morning_after(as_of), dt.time(14, 0), tzinfo=dt.timezone.utc)
        written = _a_batch_put_into_the_group_by_hand if index in by_hand else _a_batch_as_production_writes_it
        for record, (_, _, total, fate, *second) in zip(written(gateway, name, as_of, orders), orders, strict=True):
            decision_of[record.id] = as_of
            if second:
                (share, fate_of_the_second), = second
                placed, fates = operator.approve_in_two(record, total * share), (fate, fate_of_the_second)
            else:
                placed, fates = (operator.approve(record),), (fate,)
            for order, its_fate in zip(placed, fates):
                History._meets(sleeve, order, its_fate)              # fills and cancels on sleeve.broker
                sleeve.orders.append(order)
    return decision_of


def _already_journaled(rows, decisions, journaled) -> list:
    """The rows the journal holds before anything is asked: ``journaled`` is one flag a receipt, in the
    order the broker executed them, or names whole batches (one of BY_BATCH). ``decisions[i]`` is the
    decision the i-th row's proposal is of."""
    if not isinstance(journaled, str):
        return [row for row, is_journaled in zip(rows, journaled) if is_journaled]
    newest, oldest = max(decisions, default=None), min(decisions, default=None)
    keep = {'every batch but the newest': lambda as_of: as_of != newest,
            'only the newest batch': lambda as_of: as_of == newest,
            'every batch but the oldest': lambda as_of: as_of != oldest,
            'every batch': lambda as_of: True, 'no batch': lambda as_of: False}[journaled]
    return [row for row, as_of in zip(rows, decisions) if keep(as_of)]


class SleeveOfBatches(History):
    """A ``History`` of several batches. ``batches[i]`` are the orders of the sleeve's i-th decision -
    the last is the newest - each as ``History`` writes an order: (name, side, whole shares, fate) or,
    sent as two broker orders, with a fifth element. ``by_hand``: the batches (by index) that were not
    a decision's at all but typed into the sleeve's group."""

    def __init__(self, batches, journaled, decisions=None, by_hand=()):
        self.broker, self.orders = Broker(), []
        self.gateway = BrokerGateway(self.broker, prices=PRICES)
        self.decision_of = _approved_and_executed(self, Operator(self.gateway), self.broker, self.gateway, 's2p',
                                                  batches, decisions, by_hand)
        self.receipts = [(order, receipt) for order in self.orders for receipt in order.receipts]
        self.rows = [dataclasses.replace(self.row(order, receipt), trade_date=receipt.time.date())
                     for order, receipt in self.receipts]
        self.gateway.record_fills(_already_journaled(
            self.rows, [self.decision_of[order.proposal_id] for order, _ in self.receipts], journaled))
        self.gateway.calls.clear()


@pytest.fixture(scope='module')
def next_decision_file(tmp_path_factory):
    """The decision AFTER every batch of these histories: as of 2026-09-29, typed that evening."""
    return write_targets(tmp_path_factory.mktemp('next-decision'),
                         make_doc(as_of='2026-09-29', prices_as_of='2026-09-29', generated_at='2026-09-29T21:05:00Z',
                                  weights={'AAA': 0.25, 'BBB': 0.25, 'CCC': 0.25}), name='2026-09-29.json')


def _propose_as_of(gateway, path, today: str) -> tuple[int, list]:
    before = len(gateway.proposals)
    code = main(['propose', str(path), '--today', today, '--band-pct', '0'],
                gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    return code, gateway.proposals[before:]


def test_the_batches_of_these_histories_are_stamped_the_way_production_stamps_a_batch():
    """The fixture, before the properties: two decisions are two batches by every stamp a batch has, and
    by the day their orders executed - and the stamps are the ones `propose_plan` writes, read back."""
    history = SleeveOfBatches(TOPPED_UP, 'every batch but the newest')
    last_month, this_month = history.gateway.proposals
    assert [(r.status, r.action, r.quantity, r.symbol, r.group) for r in (last_month, this_month)] == [
        ('EXECUTED', 'BUY', 60.0, 'AAA', 'sleeve_s2p'), ('EXECUTED', 'BUY', 40.0, 'AAA', 'sleeve_s2p')]
    assert (last_month.source, this_month.source) == ('rebalance:s2p:2026-08-31', 'rebalance:s2p:2026-09-28')
    assert [(r.metadata['rebalance']['sleeve'], r.metadata['rebalance']['as_of'], r.metadata['rebalance']['targets_file'])
            for r in (last_month, this_month)] == [('s2p', '2026-08-31', '/targets/s2p/2026-08-31.json'),
                                                   ('s2p', '2026-09-28', '/targets/s2p/2026-09-28.json')]
    assert (last_month.created_at, this_month.created_at) == (dt.datetime(2026, 9, 1, 9, 35),
                                                              dt.datetime(2026, 9, 29, 9, 35))
    assert [(r.metadata['submission_quantity'], tuple(r.order_ids)) for r in (last_month, this_month)] == [
        (60.0, (901,)), (40.0, (902,))]
    assert [receipt.time.date() for _, receipt in history.receipts] == [dt.date(2026, 9, 1), dt.date(2026, 9, 29)]
    assert [(row.ticker, row.quantity, row.trade_date) for row in history.gateway.recorded] == [
        ('AAA', 60.0, dt.date(2026, 9, 1))]
    assert (history.executed('AAA'), history.journal('AAA'), history.behind()) == (100.0, 60.0, {'AAA': 40.0})


def _nothing_is_planned_while_any_batch_is_behind(history: History, targets_file, next_decision_file) -> None:
    """P12, over a history of several batches - for the decision the newest batch is of, typed again,
    and for the NEXT decision, which is a new batch to everything that tells batches apart."""
    behind, gateway = history.behind(), history.gateway
    before = _snapshot(gateway)
    refused = _refuses(lambda: check_journal_current('s2p', gateway, now=NOW))
    assert _snapshot(gateway) == before and 'record_fills' not in gateway.method_names     # asking writes nothing
    if behind:
        assert refused, f'executions missing from the journal: {behind}'
        for path, today in ((targets_file, '2026-09-29'), (next_decision_file, '2026-09-29')):
            code, created = _propose_as_of(gateway, path, today)
            assert code != 0 and created == [], f'proposed {created} on a journal behind by {behind}'
            assert _snapshot(gateway) == before                           # no proposal, no journal row, no group
        # ... and for the next decision when it weighs NONE of the names the journal is behind in: the
        # two files above weigh all three names of these histories, so that a check which looks only
        # at the names being planned always found the one that is behind among them (exit 1: refused -
        # not 2, a targets file that would not load)
        code, created = _propose_as_of(_priced_elsewhere(gateway), _a_decision_in_none_of(behind), '2026-09-29')
        assert code == 1 and created == [], f'proposed {created} in other names on a journal behind by {behind}'
        assert _snapshot(gateway) == before
        # ... and as a --sells-only run, which "cannot buy anything twice" and sells the wrong number of
        # shares of a name it has left: what the journal holds of it, not what the sleeve does
        code, created = _propose_sells_only_as_of(gateway, _a_decision_in_none_of(behind), '2026-09-29')
        assert code == 1 and created == [], f'proposed the sales {created} on a journal behind by {behind}'
        assert _snapshot(gateway) == before
    elif not history.exact():
        assert refused, 'an execution of the sleeve is not in its journal'       # a missing sale, or a pair that cancels
        for path, today in ((targets_file, '2026-09-29'), (next_decision_file, '2026-09-29')):
            code, created = _propose_as_of(gateway, path, today)
            assert code != 0 and created == [], f'proposed {created} on a journal that lacks an execution'
            assert _snapshot(gateway) == before
    elif history.settled():
        assert not refused


NONE_BY_HAND, THE_OLDEST_BY_HAND, THE_NEWEST_BY_HAND = frozenset(), frozenset({0}), frozenset({1})


@settings(max_examples=200, deadline=None)
@example(batches=TOPPED_UP, journaled='every batch but the newest', by_hand=NONE_BY_HAND)     # 60 journaled hide 40
@example(batches=TOPPED_UP, journaled='only the newest batch', by_hand=NONE_BY_HAND)          # ... the other way round
@example(batches=THREE_MONTHS, journaled='every batch but the oldest', by_hand=NONE_BY_HAND)  # three months ago
@example(batches=ROTATED, journaled='every batch but the newest', by_hand=NONE_BY_HAND)       # short in BBB, long in AAA
@example(batches=PARTS, journaled=[True, False], by_hand=NONE_BY_HAND)                        # a part, still working
@example(batches=TOPPED_UP, journaled='every batch but the newest', by_hand=THE_OLDEST_BY_HAND)   # the 60 were typed
@example(batches=TOPPED_UP, journaled='only the newest batch', by_hand=THE_NEWEST_BY_HAND)        # the 40 were typed
@given(batches=sleeves_of_batches, journaled=journaled_batches, by_hand=typed_by_hand)
def test_p12_a_sleeve_of_several_batches_is_behind_when_any_one_of_them_is_and_then_nothing_is_created(
        batches, journaled, by_hand, targets_file, next_decision_file):
    """Whichever batch the missing execution is of, however much the other batches' journal rows hold
    of the same name, and whatever a batch is told apart by - a batch stamp included: a proposal typed
    into the sleeve's group carries none and is the sleeve's like any other."""
    history = SleeveOfBatches(batches, journaled, by_hand=by_hand)
    event('behind' if history.behind() else 'current' if history.exact() and history.settled() else 'neither')
    _nothing_is_planned_while_any_batch_is_behind(history, targets_file, next_decision_file)


@pytest.mark.parametrize('batches, journaled, by_hand, short', [
    (TOPPED_UP, 'every batch but the newest', NONE_BY_HAND, {'AAA': 40.0}),
    (TOPPED_UP, 'only the newest batch', NONE_BY_HAND, {'AAA': 60.0}),
    (TOPPED_UP, 'no batch', NONE_BY_HAND, {'AAA': 100.0}),
    (THREE_MONTHS, 'every batch but the oldest', NONE_BY_HAND, {'BBB': 25.0}),
    (THREE_MONTHS, 'every batch but the newest', NONE_BY_HAND, {'AAA': 40.0}),
    (ROTATED, 'every batch but the newest', NONE_BY_HAND, {'BBB': 25.0}),
    (PARTS, [True, False], NONE_BY_HAND, {'CCC': 12.5}),
    (TOPPED_UP, 'every batch but the newest', THE_OLDEST_BY_HAND, {'AAA': 40.0}),
    (TOPPED_UP, 'only the newest batch', THE_NEWEST_BY_HAND, {'AAA': 60.0}),
    (TOPPED_UP, 'only the newest batch', THE_OLDEST_BY_HAND, {'AAA': 60.0}),
], ids=['60 journaled last month, 40 filled this morning', 'the newest batch journaled, last month never',
        'two batches, nothing journaled', 'a fill of three months ago', 'the third month on top of two',
        'a rotation after a month', 'the part of a working order',
        '60 typed by hand and journaled, 40 filled this morning', '60 journaled never, 40 typed by hand since',
        '60 typed by hand and never journaled'])
def test_p12_pinned_a_batch_that_is_behind_is_not_hidden_by_the_batches_that_are_not(
        batches, journaled, by_hand, short, targets_file, next_decision_file):
    """Each of these is a sleeve in its second month or later with one batch's executions missing. A
    check that looks only at the newest batch, only at the oldest, only at the last few weeks, only at
    proposals that carry a batch stamp, or that sets one batch's fills against the journal of all of
    them, lets at least one through."""
    history = SleeveOfBatches(batches, journaled, by_hand=by_hand)
    assert history.behind() == short                         # the case is the one it is named for
    _nothing_is_planned_while_any_batch_is_behind(history, targets_file, next_decision_file)


def test_a_batch_typed_by_hand_is_in_the_sleeves_group_and_carries_no_batch_stamp():
    """The fixture: what "by hand" puts into a history."""
    history = SleeveOfBatches(TOPPED_UP, 'every batch but the newest', by_hand=THE_OLDEST_BY_HAND)
    typed, decided = history.gateway.proposals
    assert (typed.status, typed.quantity, typed.symbol, typed.group, typed.source) == (
        'EXECUTED', 60.0, 'AAA', 'sleeve_s2p', 'manual')
    assert 'rebalance' not in typed.metadata and typed.created_at == dt.datetime(2026, 9, 1, 10, 5)
    assert (decided.source, decided.metadata['rebalance']['as_of']) == ('rebalance:s2p:2026-09-28', '2026-09-28')
    assert typed.id != decided.id and history.behind() == {'AAA': 40.0}


def _month_ends(months: int) -> list:
    """The last weekday of each of the ``months`` months up to September 2026."""
    ends = []
    for back in range(months - 1, -1, -1):
        year, month = divmod(2026 * 12 + 8 - back, 12)                    # month: 0 = January
        first_of_the_next = dt.date(year + (month == 11), (month + 1) % 12 + 1, 1)
        day = first_of_the_next - dt.timedelta(days=1)
        while day.weekday() >= 5:
            day -= dt.timedelta(days=1)
        ends.append(day)
    return ends


def test_p12_pinned_a_fill_of_the_first_month_is_still_missing_after_eighteen(targets_file, next_decision_file):
    """Eighteen monthly decisions of three orders each: fifty-four EXECUTED proposals, every one filled,
    and the journal holds all but the very first batch. "The evidence request grows with history" is
    true, and is not a reason to stop asking about its beginning: a check that reads the newest fifty
    proposals, or the last year, finds nothing missing."""
    decisions = _month_ends(18)
    assert (decisions[0], decisions[-1], len(set(decisions))) == (dt.date(2025, 4, 30), dt.date(2026, 9, 30), 18)
    one_month = [('AAA', 'BUY', 7.0, 'filled'), ('BBB', 'BUY', 25.0, 'filled'), ('CCC', 'BUY', 40.0, 'filled')]
    history = SleeveOfBatches([one_month] * 18, 'every batch but the oldest', decisions=decisions)
    assert len(history.gateway.proposals) == 54 and len(history.gateway.recorded) == 51
    assert (history.executed('AAA'), history.journal('AAA')) == (126.0, 119.0)
    assert history.behind() == {'AAA': 7.0, 'BBB': 25.0, 'CCC': 40.0}
    _nothing_is_planned_while_any_batch_is_behind(history, targets_file, next_decision_file)
    reconcile_sleeve('s2p', history.gateway, now=NOW)
    assert history.behind() == {} and history.exact()
    assert not _refuses(lambda: check_journal_current('s2p', history.gateway, now=NOW))


@settings(max_examples=150, deadline=None)
# an order of LAST MONTH's batch that the evidence no longer settles - with everything journaled, and not
@example(batches=TOPPED_UP, journaled='every batch', by_hand=NONE_BY_HAND, defect='the fill quantity is unknown',
         victim=0)
@example(batches=TOPPED_UP, journaled='every batch but the newest', by_hand=NONE_BY_HAND,
         defect='a receipt is missing', victim=0)
@example(batches=THREE_MONTHS, journaled='every batch', by_hand=NONE_BY_HAND,
         defect='no evidence at all for one order', victim=0)
@example(batches=THREE_MONTHS, journaled='no batch', by_hand=NONE_BY_HAND, defect='the identity is ambiguous',
         victim=1)
@example(batches=ROTATED, journaled='every batch', by_hand=NONE_BY_HAND,
         defect='the observation is of the other side', victim=0)
@example(batches=TOPPED_UP, journaled='every batch', by_hand=THE_OLDEST_BY_HAND,
         defect='the fill quantity is unknown', victim=0)                         # ... of the batch typed by hand
@given(batches=sleeves_of_batches, journaled=journaled_batches, by_hand=typed_by_hand,
       defect=st.sampled_from(DEFECTS), victim=st.integers(0, 23))
def test_p12_p13_evidence_that_does_not_settle_an_order_of_any_batch_plans_nothing_and_journals_nothing(
        batches, journaled, by_hand, defect, victim, targets_file):
    """An order is the sleeve's for as long as the sleeve exists: last month's is asked about with this
    month's, and what the broker cannot settle about it stops the plan and the journal alike."""
    history = SleeveOfBatches(batches, journaled, by_hand=by_hand)
    broken = _break(history, defect, victim)
    assume(broken is not None)
    _nothing_is_planned_and_nothing_is_journaled(history, broken, defect, targets_file)


@settings(max_examples=30, deadline=None)
@example(batches=TOPPED_UP, journaled='every batch but the newest', by_hand=NONE_BY_HAND, shuffle=3)
@example(batches=TOPPED_UP, journaled='no batch', by_hand=NONE_BY_HAND, shuffle=0)       # both batches are journaled
@example(batches=THREE_MONTHS, journaled='only the newest batch', by_hand=NONE_BY_HAND, shuffle=5)
@example(batches=ROTATED, journaled='every batch but the newest', by_hand=NONE_BY_HAND, shuffle=7)
@example(batches=PARTS, journaled='every batch', by_hand=NONE_BY_HAND, shuffle=1)        # nothing new: nothing written
@example(batches=TOPPED_UP, journaled='no batch', by_hand=THE_OLDEST_BY_HAND, shuffle=2)
@given(batches=sleeves_of_batches, journaled=journaled_batches, by_hand=typed_by_hand, shuffle=st.integers(0, 1_000))
def test_p13_the_production_journal_holds_each_execution_of_every_batch_once_whichever_batch_it_is_of(
        batches, journaled, by_hand, shuffle):
    """``SleeveFillsStore`` on a DuckDB file. One reconcile leaves the journal holding every execution of
    every batch once - last month's that were never journaled as much as this morning's - a second one
    changes nothing, and the sleeve is then current."""
    history = SleeveOfBatches(batches, journaled, by_hand=by_hand)
    with tempfile.TemporaryDirectory() as folder:
        gateway = history.with_evidence(history.evidence_in_some_order(shuffle),
                                        stored_in=Path(folder) / 'sleeve.duckdb')
        gateway.store.record([OF_ANOTHER_SLEEVE])
        first = reconcile_sleeve('s2p', gateway, now=NOW)
        rows = gateway.recorded
        assert first.inserted == len(history.receipts) - len(history.gateway.recorded)
        _every_execution_is_a_row_under_its_own_order(history, rows)
        for name in NAMES:                                  # the sums the next plan will read as the sleeve
            assert math.isclose(first.holdings.get(name, 0.0), history.executed(name), abs_tol=1e-9), name
        again = reconcile_sleeve('s2p', gateway, now=NOW + dt.timedelta(days=1))
        assert again.inserted == 0 and gateway.recorded == rows
        assert dict(again.holdings) == dict(first.holdings)
        if history.settled():
            assert not _refuses(lambda: check_journal_current('s2p', gateway, now=NOW))


class BatchesInAnAccount(SleeveInAnAccount):
    """A ``SleeveInAnAccount`` of several batches, each written as production writes one - in the one
    account and the one journal table it shares with the other sleeve."""

    def __init__(self, name: str, batches, account: Broker, gateway, journaled):
        self.name, self.broker, self.orders = name, account, []
        self.decision_of = _approved_and_executed(self, Operator(gateway), account, gateway, name, batches, None)
        self.receipts = [(order, receipt) for order in self.orders for receipt in order.receipts]
        rows = [dataclasses.replace(History.row(order, receipt), sleeve=name, trade_date=receipt.time.date())
                for order, receipt in self.receipts]
        gateway.store.record(_already_journaled(
            rows, [self.decision_of[order.proposal_id] for order, _ in self.receipts], journaled))


@settings(max_examples=15, deadline=None)
# one sleeve topped up this morning and not yet journaled, beside one whose two batches are both in
@example(names=('s2p_live', 's2p'), mine=TOPPED_UP, theirs=ROTATED, journaled='every batch but the newest',
         theirs_journaled='every batch')
# ... and the other way round: this sleeve is current, the OTHER is behind in its older batch
@example(names=('alpha', 'beta'), mine=THREE_MONTHS, theirs=TOPPED_UP, journaled='every batch',
         theirs_journaled='only the newest batch')
@example(names=('beta', 's2p'), mine=PARTS, theirs=[], journaled='no batch', theirs_journaled='no batch')
@given(names=st.permutations(SLEEVES).map(lambda shuffled: tuple(shuffled[:2])), mine=sleeves_of_batches,
       theirs=st.lists(batches_, max_size=3), journaled=journaled_batches, theirs_journaled=journaled_batches)
def test_p14_two_sleeves_of_several_batches_each_are_judged_and_reconciled_on_their_own_journals(
        names, mine, theirs, journaled, theirs_journaled):
    """P14 over sleeves that have each decided several times. Before anything is reconciled, each
    sleeve's journal check refuses exactly when ITS journal lacks an execution of ITS orders - of any
    of its batches, whatever the other sleeve's batches and journal hold - and then the statement of
    P14 itself, sleeve by sleeve."""
    with tempfile.TemporaryDirectory() as folder:
        account = Broker()
        gateway = StoredJournalBrokerGateway(account, duckdb_path=Path(folder) / 'sleeves.duckdb', prices=PRICES)
        one = BatchesInAnAccount(names[0], mine, account, gateway, journaled)
        other = BatchesInAnAccount(names[1], theirs, account, gateway, theirs_journaled)
        after = gateway.journals()
        for sleeve in (one, other):
            if sleeve.short_of(after.get(sleeve.name, [])):
                event('a sleeve is behind in some batch')
                assert _refuses(lambda: check_journal_current(sleeve.name, gateway, now=NOW)), sleeve.name
        assert gateway.journals() == after                   # asking wrote nothing
        for sleeve, neighbour in ((one, other), (other, one)):
            before = after
            report = reconcile_sleeve(sleeve.name, gateway, now=NOW)
            after = gateway.journals()
            _every_execution_of_the_sleeve_is_one_row_under_its_name(sleeve, after.get(sleeve.name, []))
            assert report.inserted == len(after.get(sleeve.name, [])) - len(before.get(sleeve.name, []))
            for ticker in NAMES:
                assert math.isclose(report.holdings.get(ticker, 0.0), sleeve.executed(ticker), abs_tol=1e-9), ticker
            assert ({name: rows for name, rows in after.items() if name != sleeve.name}
                    == {name: rows for name, rows in before.items() if name != sleeve.name}), (
                f'reconciling {sleeve.name} changed the journal of another sleeve')
            if sleeve.settled():
                assert not _refuses(lambda: check_journal_current(sleeve.name, gateway, now=NOW))
            if neighbour.short_of(after.get(neighbour.name, [])):
                assert _refuses(lambda: check_journal_current(neighbour.name, gateway, now=NOW))
        for sleeve in (one, other):
            assert reconcile_sleeve(sleeve.name, gateway, now=NOW + dt.timedelta(days=1)).inserted == 0
        assert gateway.journals() == after and set(after) <= {one.name, other.name}


# ---------------------------------------------------------------------------
# P12, continued - whatever is being planned: a decision in none of the names the journal is behind in
# ---------------------------------------------------------------------------
#
# Every `propose` above is typed for a targets file that weighs AAA, BBB and CCC - every name a history
# of this file can be behind in (verifier of the third review's follow-up). So a journal check that
# looks only at the names of the decision being planned found the name that was behind among them
# every time, and passed every property and every pinned case. It is wrong the day the strategy
# rotates: the name the sleeve bought yesterday and has not journaled is exactly the one that is no
# longer in today's targets. The sleeve then reads as flat in it - no sale is planned - and the whole
# capital is spent again in the new names.
#
# P12 is about the journal, not about the plan. The statement added to both P12 helpers above is: for
# ALL histories that are behind, the decision that weighs NONE of the names they are behind in (and
# one more name that no history trades, so that there is always something to buy) creates nothing.
# The pinned cases below say it of `plan` and `propose`, by name - and show, as their control, that
# the very same decision IS proposed once `reconcile` has run: what refused it was the journal, not
# the targets file, the prices or the calendar. They state the harm (nothing is created; the operator
# is told which names), not the words of one refusal: a history in which an order is still working
# may be refused for THAT first once BUG-09 is fixed, and a fix must not need this file revised.

import atexit                                                    # noqa: E402 - added with the cases below

from trader.rebalance.targets import load_targets                # noqa: E402

ELSEWHERE, PRICE_ELSEWHERE = 'DDD', 8.0          # a name no history of this file trades: never behind
_DECISIONS_ELSEWHERE = tempfile.TemporaryDirectory(prefix='rebalance-decisions-elsewhere-')
atexit.register(_DECISIONS_ELSEWHERE.cleanup)
_decisions_elsewhere: dict = {}                  # the names a decision weighs -> its targets file, written once


def _a_decision_in_none_of(behind) -> Path:
    """The sleeve's NEXT decision - as of 2026-09-29, typed that evening - in every name of this file
    that is NOT in ``behind``, and in ELSEWHERE: an eighth of the capital each, so that it always fits."""
    names = tuple(name for name in NAMES if name not in behind) + (ELSEWHERE,)
    if names not in _decisions_elsewhere:
        _decisions_elsewhere[names] = write_targets(
            Path(_DECISIONS_ELSEWHERE.name) / '-'.join(names), name='2026-09-29.json',
            doc=make_doc(as_of='2026-09-29', prices_as_of='2026-09-29', generated_at='2026-09-29T21:05:00Z',
                         weights={name: 0.125 for name in names}))
    return _decisions_elsewhere[names]


def _priced_elsewhere(gateway):
    """The same gateway with a price for ELSEWHERE: a plan in it can be sized, so that what refuses it
    is not a missing price."""
    gateway.prices.setdefault(ELSEWHERE, PRICE_ELSEWHERE)
    return gateway


def _propose_sells_only_as_of(gateway, path, today: str) -> tuple[int, list]:
    """`propose --sells-only`: (exit code, the proposals it created)."""
    already = len(gateway.proposals)
    code = main(['propose', str(path), '--today', today, '--band-pct', '0', '--sells-only'],
                gateway_factory=lambda: gateway, limits=PositionLimits(), out=io.StringIO())
    return code, gateway.proposals[already:]


def test_the_decision_in_none_of_the_names_weighs_none_of_them_whichever_they_are():
    """The fixture: for every set of names a history can be behind in."""
    for behind in ({'AAA': 40.0}, {'BBB': 0.5, 'CCC': 7.0}, {'AAA': 1.0, 'BBB': 1.0, 'CCC': 1.0}, {'CCC': 12.5}):
        targets = load_targets(_a_decision_in_none_of(behind))
        assert not set(targets.weights) & set(behind) and ELSEWHERE in targets.weights
        assert set(targets.weights) == set(NAMES) - set(behind) | {ELSEWHERE}
        assert (targets.sleeve, targets.as_of, targets.source) == ('s2p', dt.date(2026, 9, 29), 'rebalance:s2p:2026-09-29')
        assert sum(targets.weights.values()) <= 0.5 and ELSEWHERE not in NAMES + list(PRICES)


# BUY 40 CCC filled and was never journaled (the verifier's own case: half the sleeve in one name)
BOUGHT_CCC = [[('CCC', 'BUY', 40.0, 'filled')]]
# ... three names bought in one batch, none journaled: the next decision is in ELSEWHERE alone
BOUGHT_ALL_THREE = [[('AAA', 'BUY', 25.0, 'filled'), ('BBB', 'BUY', 7.0, 'filled'), ('CCC', 'BUY', 7.0, 'filled')]]
# what is behind -> (the batches, what was journaled, the names behind, what `propose` creates after reconcile)
ROTATES_OUT = {
    'forty CCC bought, nothing journaled; the next decision is in AAA, BBB and DDD': (
        BOUGHT_CCC, 'no batch', {'CCC': 40.0}, ['SELL 40 CCC', 'BUY 25 AAA', 'BUY 156 DDD', 'BUY 62 BBB']),
    'sixty AAA journaled, forty not; the next decision is in BBB, CCC and DDD': (
        TOPPED_UP, 'every batch but the newest', {'AAA': 40.0},
        ['SELL 100 AAA', 'BUY 10 CCC', 'BUY 156 DDD', 'BUY 62 BBB']),
    'a rotation into BBB that was not journaled; the next decision is in AAA, CCC and DDD': (
        ROTATED, 'every batch but the newest', {'BBB': 25.0},
        ['SELL 25 BBB', 'BUY 25 AAA', 'BUY 10 CCC', 'BUY 156 DDD']),
    'a fill of three months ago in BBB; the next decision is in AAA, CCC and DDD': (
        THREE_MONTHS, 'every batch but the oldest', {'BBB': 25.0},
        ['SELL 75 AAA', 'SELL 25 BBB', 'BUY 10 CCC', 'BUY 156 DDD']),
    'the part of a working order in CCC; the next decision is in AAA, BBB and DDD': (
        PARTS, [True, False], {'CCC': 12.5}, None),          # still working after reconcile: no control here
    'three names bought, none journaled; the next decision is in DDD alone': (
        BOUGHT_ALL_THREE, 'no batch', {'AAA': 25.0, 'BBB': 7.0, 'CCC': 7.0},
        ['SELL 25 AAA', 'SELL 7 CCC', 'SELL 7 BBB', 'BUY 156 DDD']),
}


def _typed(gateway, command: str, path, capsys) -> tuple[int, str]:
    """`python -m trader.rebalance <command> <targets file> --today 2026-09-29`: (exit code, what it
    printed on standard error)."""
    capsys.readouterr()
    code = main([command, str(path), '--today', '2026-09-29', '--band-pct', '0'], gateway_factory=lambda: gateway,
                limits=PositionLimits(), out=io.StringIO())
    return code, capsys.readouterr().err


@pytest.mark.parametrize('case', list(ROTATES_OUT))
def test_p12_pinned_a_decision_that_holds_none_of_the_names_that_are_behind_plans_nothing(case, capsys):
    """`plan` and `propose` are each refused (exit 1: a refusal, not a targets file that would not
    load) for executions in names the decision does not hold, and create nothing. Where no order of
    the sleeve is still working, what refuses is the journal, and it says for WHICH names: the operator
    is told what to reconcile. (With an order working - the fifth case - another refusal may come
    first: a fix of BUG-09 is free to refuse for the working order, and this case must not be in its
    way. The words and the quantities of the journal's refusal are pinned outside the spec, in
    tests/test_rebalance_machine.py.) Then the control: after `reconcile` the same decision is
    proposed - the sales of what the sleeve turned out to hold first, then the purchases."""
    batches, journaled, short, afterwards = ROTATES_OUT[case]
    history = SleeveOfBatches(batches, journaled)
    assert history.behind() == short                         # the case is the one it is named for
    decision = _a_decision_in_none_of(short)
    assert not set(load_targets(decision).weights) & set(short)
    gateway = _priced_elsewhere(history.gateway)
    before = _snapshot(gateway)
    for command in ('plan', 'propose'):
        code, said = _typed(gateway, command, decision, capsys)
        assert code == 1, f'{command}: planned in other names on a journal behind by {short}'
        assert _snapshot(gateway) == before and 'record_fills' not in gateway.method_names
        if history.settled():
            assert all(name in said for name in short), f'{command} did not say which names: {said}'
    if afterwards is None:
        return
    reconcile_sleeve('s2p', gateway, now=NOW)
    assert history.behind() == {} and history.exact() and history.settled()
    code, created = _propose_as_of(gateway, decision, '2026-09-29')
    assert code == 0 and [f'{record.action} {record.quantity:g} {record.symbol}' for record in created] == afterwards


def test_p12_pinned_a_fill_of_the_first_month_is_still_missing_after_forty(targets_file, next_decision_file):
    """The eighteen months of the case further up are fifty-four proposals: a check that reads the
    newest HUNDRED proposals, the newest SIXTY orders (one batch of a sixty-name sleeve) or the last TWO
    YEARS finds nothing missing in them, and passed everything (verifier of the follow-up). Forty
    monthly decisions of three orders each - 120 EXECUTED proposals over three years and four months,
    all filled, all journaled but the very first batch. A cap is only ever visible beyond it; this is
    where a sleeve of sixty names is after its second month."""
    decisions = _month_ends(40)
    assert (decisions[0], decisions[-1], len(set(decisions))) == (dt.date(2023, 6, 30), dt.date(2026, 9, 30), 40)
    one_month = [('AAA', 'BUY', 7.0, 'filled'), ('BBB', 'BUY', 25.0, 'filled'), ('CCC', 'BUY', 40.0, 'filled')]
    history = SleeveOfBatches([one_month] * 40, 'every batch but the oldest', decisions=decisions)
    assert len(history.gateway.proposals) == 120 == len(history.broker.orders) and len(history.gateway.recorded) == 117
    assert history.behind() == {'AAA': 7.0, 'BBB': 25.0, 'CCC': 40.0}
    oldest = min(history.gateway.proposals, key=lambda record: record.created_at)
    assert (NOW.replace(tzinfo=None) - oldest.created_at).days > 3 * 365
    _nothing_is_planned_while_any_batch_is_behind(history, targets_file, next_decision_file)
    asked = [call['order_ids'] for name, call in history.gateway.calls if name == 'execution_evidence']
    assert asked and all(ids == sorted(history.broker.orders) for ids in asked)       # every order, every time
    reconcile_sleeve('s2p', history.gateway, now=NOW)
    assert history.behind() == {} and history.exact()
    assert not _refuses(lambda: check_journal_current('s2p', history.gateway, now=NOW))


@pytest.mark.parametrize('sold_outside', [40.0, 25.0], ids=['all forty', 'twenty-five of the forty'])
def test_p12_pinned_the_name_that_is_behind_is_named_even_when_the_account_no_longer_shows_it(sold_outside, capsys):
    """Forty CCC were bought by the sleeve and never journaled; since then somebody sold CCC outside
    the sleeve, so the ACCOUNT shows none of it (or fifteen). The journal is behind by forty all the
    same - by what the sleeve's own orders executed, not by what the account holds today - and a
    decision in other names is refused for it: a check that looks only at names the account still
    holds, or only at names the decision weighs, would not."""
    history = SleeveOfBatches(BOUGHT_CCC, 'no batch')
    history.broker.trade_outside_the_sleeve('CCC', -sold_outside)
    assert history.broker.positions['CCC'] == 40.0 - sold_outside and history.behind() == {'CCC': 40.0}
    gateway = _priced_elsewhere(history.gateway)
    before = _snapshot(gateway)
    for command in ('plan', 'propose'):
        code, said = _typed(gateway, command, _a_decision_in_none_of({'CCC'}), capsys)
        assert code == 1 and 'CCC' in said, f'{command}: {said}'
        assert _snapshot(gateway) == before
