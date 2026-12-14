"""A broker quantity the sleeve could not read never becomes inventory - nor a reason to trade.

Additions to the paper-sleeve spec (``test_rebalance_sleeve.py``, P1-P7), which is left exactly as it
is. P3 and P4 there quantify over broker books of FINITE sizes; what a sleeve does with a size that is
not a number, with a book that is entirely empty, or with a book that shows a multiple of what it
bought was stated nowhere (gap register G39). Each property names a harm and is silent on mechanism:

  P8   a name whose broker size is not a finite number is never among the sleeve's holdings and no
       SELL is ever sized against it. ``min(25.0, nan)`` is 25.0 and ``nan <= 0`` is False: without a
       guard the sleeve holds the whole journal quantity of a position nobody could read and sells it.
       True today, and until now no test failed when the guard was deleted (S14-D12).
  P9   ... and it is never a reason to BUY. (BUG-18, fixed: the name was read as "IB shows none",
       treated as flat, and a targeted name was bought again. The plan is refused.)
  P10  a position read that was NOT COMPLETE is not a flat sleeve, however empty it came back: with
       the sleeve journaled, nothing is bought again on it - nor on a name reported without a size.
       (BUG-18, fixed: the production adapter read a failed read as an empty book and every name was
       re-planned. The AutoExecutor treats the same read as inconclusive, MMR_EMPTY_BROKER_GRACE_S.)
       A COMPLETE broker book that lists none of the journal's names IS planned as a flat sleeve,
       name by name with a warning (the owner's decision 44): no port of the package can make the
       journal agree with an account that was closed out by hand, so a refusal there has no release.
  P11  a RECORDED forward split is not outside shares: a sleeve that holds a name does not buy it
       again because the broker now shows twice the journal, and the plan says what it counted.
       (BUG-19, fixed - the owner's decision 44: each journaled fill is counted in today's shares,
       multiplied by the recorded splits executed after its trade date.) A broker position of twice
       the journal with NO split recorded is outside shares, planned as before: an account that holds
       25 shares of its own beside the sleeve's 25 shows exactly those numbers.

A refusal of the whole plan satisfies P9, P10 and P11.
"""
from __future__ import annotations

import datetime as dt
import io
import math
import tempfile
from pathlib import Path

import pandas as pd
import pytest
from hypothesis import event, example, given, settings, strategies as st

from rebalance_fakes import (
    TODAY, FakeGateway, evidence, executed, filled_order, journaled, make_doc, split, write_targets,
)
from test_rebalance_gateway import FakeMMR, _row, order_row, receipt_row, snapshot_reply
from trader.rebalance.__main__ import main
from trader.rebalance.fills import reconcile_sleeve
from trader.rebalance.plan import PositionLimits, Refusal, make_plan, reconcile_holdings
from trader.rebalance.sdk_gateway import SdkGateway
from trader.rebalance.targets import validate_targets

NAN, INF = float('nan'), float('inf')
POOL = ['AAA', 'BBB', 'CCC', 'DDD']
PRICES = {'AAA': 50.0, 'BBB': 20.0, 'CCC': 125.0, 'DDD': 8.0}

unreadable = st.sampled_from([NAN, INF, -INF])
readable = st.floats(-20.0, 800.0, allow_nan=False, allow_infinity=False)
# The D13 journal: per-ticker signed sums. IB's book: any size, readable or not, for any name.
journal_maps = st.dictionaries(st.sampled_from(POOL), st.floats(-50.0, 600.0, allow_nan=False, allow_infinity=False),
                               max_size=len(POOL))
ib_maps = st.dictionaries(st.sampled_from(POOL), st.one_of(readable, unreadable, unreadable), max_size=len(POOL))
weight_maps = st.dictionaries(st.sampled_from(POOL), st.sampled_from([0.05, 0.125, 0.2, 0.25]), min_size=1,
                              max_size=len(POOL))
capitals = st.sampled_from([2_000.0, 10_000.0, 60_000.0])
bands = st.sampled_from([0.0, 0.25, 3.0])


def _plan(weights, capital, journal, ib, band):
    """The plan through the ports, or None when it is refused (a refusal buys and sells nothing)."""
    targets = validate_targets(make_doc(weights=weights, capital_usd=capital), path='/targets/s2p/2026-09-28.json')
    gateway = FakeGateway(fills={'s2p': dict(journal)}, positions=dict(ib), prices=PRICES)
    try:
        return make_plan(targets, gateway, today=TODAY, band_pct=band)
    except Refusal:
        event('refused')
        return None


def _is_readable(size) -> bool:
    return isinstance(size, (int, float)) and math.isfinite(size)


# ---------------------------------------------------------------------------
# P8 - never inventory, never sold
# ---------------------------------------------------------------------------

@settings(max_examples=200, deadline=None)
@example(journal={'AAA': 25.0}, ib={'AAA': NAN})
@example(journal={'AAA': 25.0}, ib={'AAA': INF})
@example(journal={'AAA': 25.0}, ib={'AAA': -INF})
@example(journal={'AAA': 25.0, 'BBB': 7.0}, ib={'AAA': NAN, 'BBB': 7.0})
@given(journal=journal_maps, ib=ib_maps)
def test_p8_a_size_that_is_not_a_number_is_never_part_of_what_the_sleeve_holds(journal, ib):
    try:
        holdings, _ = reconcile_holdings(journal, ib)
    except ValueError:
        # The function's own refusal - what it raises today for a journal quantity that is not a number,
        # and what the planner turns into a refused plan. A book it will not reconcile holds nothing.
        event('refused')
        return
    for name, shares in holdings.items():
        assert _is_readable(ib.get(name)), (name, ib.get(name), shares)
        assert isinstance(shares, int) and 1 <= shares <= journal[name] and shares <= ib[name]
    for name, size in ib.items():
        if not _is_readable(size):
            assert name not in holdings


@settings(max_examples=150, deadline=None)
@example(weights={'BBB': 0.25}, capital=10_000.0, journal={'AAA': 25.0}, ib={'AAA': NAN}, band=0.0)
@example(weights={'BBB': 0.25}, capital=10_000.0, journal={'AAA': 25.0}, ib={'AAA': INF}, band=0.0)
@example(weights={'AAA': 0.05}, capital=10_000.0, journal={'AAA': 25.0}, ib={'AAA': NAN}, band=0.0)
@example(weights={'AAA': 0.05}, capital=10_000.0, journal={'AAA': 25.0}, ib={'AAA': INF}, band=0.0)
@given(weights=weight_maps, capital=capitals, journal=journal_maps, ib=ib_maps, band=bands)
def test_p8_no_sell_is_ever_sized_against_a_broker_size_nobody_could_read(weights, capital, journal, ib, band):
    """Whether the name left the targets (a full exit) or is only above its target (a trim)."""
    plan = _plan(weights, capital, journal, ib, band)
    if plan is None:
        return
    for order in plan.sells:
        size = ib.get(order.symbol)
        assert _is_readable(size), (order, size)
        assert order.quantity <= size and order.quantity <= journal.get(order.symbol, 0.0)
        assert order.held_before == plan.holdings.get(order.symbol, 0)
    for name, size in ib.items():
        if not _is_readable(size):
            assert name not in plan.holdings, (name, size, plan.holdings)


# ---------------------------------------------------------------------------
# P9 - never a reason to buy (BUG-18)
# ---------------------------------------------------------------------------

@settings(max_examples=150, deadline=None, report_multiple_bugs=False)
@example(weights={'AAA': 0.25}, capital=10_000.0, journal={'AAA': 50.0}, ib={'AAA': NAN}, band=0.0)
@example(weights={'AAA': 0.25}, capital=10_000.0, journal={'AAA': 50.0}, ib={'AAA': INF}, band=0.0)
@example(weights={'AAA': 0.25}, capital=10_000.0, journal={'AAA': 50.0}, ib={'AAA': -INF}, band=0.0)
@given(weights=weight_maps, capital=capitals, journal=journal_maps, ib=ib_maps, band=bands)
def test_p9_a_size_that_is_not_a_number_is_never_a_reason_to_buy(weights, capital, journal, ib, band):
    """A name the journal holds, whose broker size could not be read: the plan refuses, or buys none of it."""
    plan = _plan(weights, capital, journal, ib, band)
    if plan is None:
        return
    for order in plan.buys:
        held_per_journal = journal.get(order.symbol, 0.0) >= 1.0
        assert not (held_per_journal and order.symbol in ib and not _is_readable(ib[order.symbol])), (
            f'{order.action} {order.quantity} {order.symbol}: the journal holds {journal[order.symbol]:g} and '
            f'IB reports a size of {ib[order.symbol]!r}')


def test_p9_control_the_same_name_with_a_readable_size_is_on_target_and_nothing_is_bought():
    plan = _plan({'AAA': 0.25}, 10_000.0, {'AAA': 50.0}, {'AAA': 50.0}, 0.0)
    assert plan is not None and plan.holdings == {'AAA': 50} and plan.orders == ()


# ---------------------------------------------------------------------------
# P10 - a position read that was not complete is not a flat sleeve (BUG-18)
# ---------------------------------------------------------------------------

def _propose(gateway, doc=None) -> tuple[int, list]:
    with tempfile.TemporaryDirectory() as tmp:
        path = write_targets(Path(tmp), doc or make_doc())
        code = main(['propose', str(path), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                    limits=PositionLimits(), out=io.StringIO())
    return code, [(call['action'], call['quantity'], call['symbol']) for call in gateway.propose_calls]


def _the_whole_sleeve_journaled(positions) -> FakeGateway:
    """Last month's batch (25 AAPL, 7 MSFT) filled and is journaled; the targets have not changed."""
    aapl, aapl_receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    return FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25), executed(2, 'MSFT', 'BUY', 7)],
                       evidence=evidence([aapl, msft], [aapl_receipt, msft_receipt]),
                       rows=[journaled('x1', 'AAPL', 25.0), journaled('x2', 'MSFT', 7.0)], positions=positions,
                       prices={'AAPL': 200.0, 'MSFT': 400.0})


def test_p10_control_with_the_broker_showing_the_sleeve_there_is_nothing_to_propose():
    code, created = _propose(_the_whole_sleeve_journaled({'AAPL': 25.0, 'MSFT': 7.0}))
    assert (code, created) == (1, [])                        # NOTHING_TO_DO


class _TraderWhoseReadCameBackEmpty(FakeMMR):
    """trader.sdk.MMR as the production adapter sees it, in the state of BUG-18: the trader's position
    read came back with no row. ``positions()`` answers the empty frame such a read gave the adapter
    before the fix and ``execution_snapshot()`` the reply the runtime gives for it - with what it says
    of whether that read was COMPLETE - so that one test states the property for both adapters."""

    def __init__(self, duckdb_path):
        rows = [_row(1, 'AAPL', 'BUY', 25, 'EXECUTED', meta={'submission_quantity': 25.0}, order_ids=[901]),
                _row(2, 'MSFT', 'BUY', 7, 'EXECUTED', meta={'submission_quantity': 7.0}, order_ids=[902])]
        reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', filled=25.0), order_row(902, 'MSFT', 'BUY', filled=7.0)],
                               executions=[receipt_row('x1', 901, 25.0, 200.0), receipt_row('x2', 902, 7.0, 400.0)],
                               positions=[], positions_complete=True)
        super().__init__(rows, pd.DataFrame(), {'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}},
                         duckdb_path=duckdb_path, exec_snapshot=reply)
        self.created: list[tuple] = []

    def says_of_its_position_read(self, complete) -> None:
        if complete is _NOT_SAID:
            del self._exec_snapshot['positions_complete']
        else:
            self._exec_snapshot['positions_complete'] = complete

    def positions(self):
        return pd.DataFrame()

    def execution_snapshot(self, intent_id='', order_ids=None, client_intent_id=''):
        return dict(self._exec_snapshot)

    def propose(self, **kw):
        self.created.append((kw['action'], kw['quantity'], kw['symbol']))
        return (100 + len(self.created), None, None)


_NOT_SAID = object()


def _propose_through_the_production_adapter(tmp_path, capsys, complete) -> tuple[list, str]:
    """Last month's batch (25 AAPL, 7 MSFT) filled and is journaled in a real database; the targets have
    not changed; the trader's position read comes back empty and says ``complete`` of itself. What
    `propose` creates through trader.rebalance.sdk_gateway.SdkGateway, and what it says on stderr."""
    sdk = _TraderWhoseReadCameBackEmpty(str(tmp_path / 'main.duckdb'))
    gateway = SdkGateway(sdk)
    assert reconcile_sleeve('s2p', gateway).inserted == 2                 # the journal, from the receipts
    assert gateway.sleeve_holdings('s2p') == {'AAPL': 25.0, 'MSFT': 7.0}
    sdk.says_of_its_position_read(complete)
    path = write_targets(tmp_path, make_doc())
    capsys.readouterr()
    main(['propose', str(path), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
         limits=PositionLimits(), out=io.StringIO())
    return sorted(sdk.created), capsys.readouterr().err


@pytest.mark.parametrize('complete', [False, None, _NOT_SAID],
                         ids=['the reply says the read was not complete', 'it says nothing', 'the key is missing'])
def test_p10_a_position_read_that_was_not_complete_does_not_make_the_sleeve_buy_itself_again(
        tmp_path, capsys, complete):
    """IB disconnected, the trading account not confirmed, the positions request failed or timed out:
    the runtime answers `positions_complete: False` and no rows. Before the fix the adapter read the
    empty frame of such a read as a flat book, and BUY 25 AAPL and BUY 7 MSFT were created again."""
    created, refusal = _propose_through_the_production_adapter(tmp_path, capsys, complete)
    assert created == []
    assert 'IB_UNREADABLE' in refusal


def test_p10_a_port_that_cannot_read_the_book_does_not_make_the_sleeve_buy_itself_again():
    gateway = _the_whole_sleeve_journaled({})
    gateway.fail_positions = True
    assert _propose(gateway) == (1, [])


def test_p10_a_complete_book_that_lists_none_of_the_sleeve_is_planned_as_flat_name_by_name_and_says_so(
        tmp_path, capsys):
    """The owner's decision 44: "a COMPLETE empty book keeps the pinned single-name rule". An account
    that was closed out by hand is planned again - as PENDING proposals, each name with its warning."""
    created, _ = _propose_through_the_production_adapter(tmp_path, capsys, True)
    assert created == [('BUY', 7.0, 'MSFT'), ('BUY', 25.0, 'AAPL')]
    targets = validate_targets(make_doc(), path='/targets/s2p/2026-09-28.json')
    plan = make_plan(targets, FakeGateway(fills={'s2p': {'AAPL': 25.0, 'MSFT': 7.0}}, positions={},
                                          prices={'AAPL': 200.0, 'MSFT': 400.0}), today=TODAY)
    assert [(o.action, o.quantity, o.symbol) for o in plan.buys] == [('BUY', 25, 'AAPL'), ('BUY', 7, 'MSFT')]
    assert list(plan.warnings) == ['AAPL: journal holds 25 but IB shows none — treated as flat',
                                   'MSFT: journal holds 7 but IB shows none — treated as flat']


def test_p10_a_name_reported_without_a_size_is_not_bought_again():
    code, created = _propose(_the_whole_sleeve_journaled({'AAPL': NAN, 'MSFT': 7.0}))
    assert created == []


# ---------------------------------------------------------------------------
# P11 - a recorded forward split is not outside shares (BUG-19)
# ---------------------------------------------------------------------------

def _twice_the_journal(recorded: bool):
    """The sleeve bought 25 AAPL at $200 for a $5,000 target on 2026-09-01 (one journal row of 25). IB
    shows 50 at $100. ``recorded``: the split history holds a 2-for-1 split of AAPL executed 2026-09-15
    - the sleeve holds its $5,000 and the journal still says 25 shares. Not recorded: nothing says the
    other 25 are the sleeve's."""
    targets = validate_targets(make_doc(weights={'AAPL': 0.5}), path='/targets/s2p/2026-09-28.json')
    splits = {'AAPL': [split('AAPL', dt.date(2026, 9, 15), 2, 1)]} if recorded else {}
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', 25.0)], splits=splits, positions={'AAPL': 50.0},
                          prices={'AAPL': 100.0})
    try:
        return make_plan(targets, gateway, today=TODAY)
    except Refusal:
        return None


def test_p11_a_sleeve_does_not_buy_again_a_name_it_holds_because_the_name_split():
    """It planned BUY 25: the account at 75 shares, $7,500 against a $5,000 target."""
    plan = _twice_the_journal(recorded=True)
    assert plan is None or [(o.action, o.symbol) for o in plan.buys] == []


def test_p11_a_broker_position_of_twice_the_journal_is_at_least_reported():
    plan = _twice_the_journal(recorded=True)
    assert plan is None or any('AAPL' in warning for warning in plan.warnings)


@pytest.mark.parametrize('journal, split_to, split_from, shares', [
    (45, 7, 5, 63),            # 45 x (7 / 5) in doubles is 62.99999999999999: 62 held, the 63rd bought again
    (5, 7, 5, 7), (25, 14, 5, 70), (100, 23, 20, 115),
    (100, 1.15, 1, 115),       # a 15% stock dividend as some vendors state it: 114.99999999999999
    (25, 2, 1, 50), (30, 3, 2, 45),
])
def test_p11_a_recorded_forward_split_never_buys_the_name_again_whatever_its_ratio(
        journal, split_to, split_from, shares):
    """P11 for every ratio, not the ones a double holds exactly. The sleeve bought ``journal`` shares;
    the recorded split makes them ``shares`` - a whole number - and IB shows exactly that, on target.
    Counted one ulp under ``shares`` and floored, the sleeve held one fewer and planned BUY 1."""
    targets = validate_targets(make_doc(weights={'AAPL': 0.5}, capital_usd=shares * 200.0),
                               path='/targets/s2p/2026-09-28.json')
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', float(journal))], positions={'AAPL': float(shares)},
                          splits={'AAPL': [split('AAPL', dt.date(2026, 9, 15), split_to, split_from)]},
                          prices={'AAPL': 100.0})
    try:
        plan = make_plan(targets, gateway, today=TODAY)
    except Refusal:
        return
    assert [(o.action, o.quantity, o.symbol) for o in plan.buys] == []
    assert plan.holdings == {'AAPL': shares}


def test_p11_twice_the_journal_with_no_split_recorded_is_outside_shares():
    """Never a refusal, and never "do not buy", on the bare numbers: that would stop a sleeve beside
    any outside holding of twice its size."""
    plan = _twice_the_journal(recorded=False)
    assert plan is not None and plan.holdings == {'AAPL': 25}
    assert [(o.action, o.quantity, o.symbol) for o in plan.buys] == [('BUY', 25, 'AAPL')]


def test_p11_control_before_the_split_the_same_sleeve_is_on_target():
    targets = validate_targets(make_doc(weights={'AAPL': 0.5}), path='/targets/s2p/2026-09-28.json')
    gateway = FakeGateway(fills={'s2p': {'AAPL': 25.0}}, positions={'AAPL': 25.0}, prices={'AAPL': 200.0})
    plan = make_plan(targets, gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 25} and plan.orders == () and plan.warnings == ()


# ---------------------------------------------------------------------------
# The paper ledger's D13 check has the same hole (G39, skeptic's extra finding 3 for S14)
# ---------------------------------------------------------------------------

def _ledger_accepts(broker) -> bool:
    from trader.lowfreq_live import ledger
    try:
        ledger.reconcile_holdings({'AAA': 500.0}, broker)
    except ledger.ReconciliationError:
        return False
    return True


def test_the_paper_ledger_refuses_a_journal_that_holds_more_than_ib_shows():
    """trader.lowfreq_live.ledger.reconcile_holdings: "a sleeve may never own more than IB shows"."""
    assert _ledger_accepts({'AAA': 500.0}) and _ledger_accepts({'AAA': 650.0, 'ZZZ': 3.0})
    assert not _ledger_accepts({'AAA': 499.0}) and not _ledger_accepts({}) and not _ledger_accepts({'AAA': -INF})


@pytest.mark.parametrize('size', [NAN, INF])
def test_the_paper_ledger_does_not_take_an_unreadable_broker_size_as_enough(size):
    assert not _ledger_accepts({'AAA': size})
