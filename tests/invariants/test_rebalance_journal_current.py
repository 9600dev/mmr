"""The sleeve's journal and the broker's executions: nothing is planned on a journal that is behind, and
the journal is exactly what the broker executed for the sleeve - or it is untouched.

Additions to the paper-sleeve spec (``test_rebalance_sleeve.py``, P1-P7), which is left exactly as it
is. A sleeve's inventory IS its ``sleeve_fills`` journal (clamped to IB), so the two harms here are the
two ways that inventory goes wrong (gap register G67):

  P12  plan and propose create nothing unless every execution of the sleeve is in the journal. For ALL
       histories of EXECUTED proposals, broker fills and journaled subsets: the journal check refuses
       when some NAME's executions exceed its journal sum - name by name, by any amount, however much
       surplus another name carries - and when the broker's evidence cannot settle what filled; and
       then no proposal and no journal row is created. A sell-funds-buy batch that was never
       journaled is short in one name and long in another: "short in total" lets it through and the
       buy side is proposed again.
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

  BUG-37 (strict xfail): executions under a FAILED proposal that carries order ids. ``approve`` ends a
       proposal FAILED with the reduction's order id when the reduction of a position-crossing order
       was placed and its opening remainder refused; the journal counts EXECUTED proposals only, so
       that sale is never journaled and the sleeve goes on counting shares it sold.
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
        """The journal holds every execution of every name: nothing is missing and nothing is extra."""
        return all(abs(self.executed(name) - self.journal(name)) <= 1e-9 for name in NAMES)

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
    elif history.exact() and history.settled():
        # Every order is finished and the journal holds exactly what executed: nothing to refuse for.
        # Deliberately not answered here: what a sleeve may do while orders are still WORKING (BUG-09,
        # pinned in tests/test_rebalance_machine.py), and whether a journal that is AHEAD of the broker -
        # an unjournaled sale - should refuse too (today it does not; WP16-F3 in the same file shows
        # that is not always harmless).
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
    remainder, and the SDK ends the proposal FAILED carrying order 901. The reduction fills; the account
    is flat in AAPL."""
    bought, bought_receipt = filled_order(900, 'AAPL', 'BUY', 25, 200.0, exec_id='b1')
    sold, sold_receipt = filled_order(901, 'AAPL', 'SELL', 15, 201.0, exec_id='s1')
    gateway = FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, order_ids=[900]),
                   executed(2, 'AAPL', 'SELL', 15 if status == 'EXECUTED' else 25, status=status, order_ids=[901],
                            source='rebalance:s2p:2026-09-28')],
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


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-37: executions under a FAILED proposal that carries order ids are never journaled '
                          '(only EXECUTED proposals are inventory evidence): the 15 shares the reduction sold '
                          'stay in the journal, which still says 25')
def test_bug_37_the_journal_does_not_keep_shares_a_failed_proposals_reduction_sold():
    """Either answer is right: journal the sale, or refuse to reconcile until it is dealt with."""
    gateway = _a_reduction_executed_under_a_failed_proposal()
    try:
        reconcile_sleeve('s2p', gateway, now=NOW)
    except Refusal:
        return
    assert gateway.journal['s2p']['AAPL'] == 10.0


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-37: ... so when 20 AAPL are later bought OUTSIDE the sleeve, the sleeve (journal 25, '
                          'IB 20) counts them as its own and plans SELL 20 - of which it owns 10')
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
