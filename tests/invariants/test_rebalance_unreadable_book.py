"""A broker quantity the sleeve could not read never becomes inventory - nor a reason to trade.

Additions to the paper-sleeve spec (``test_rebalance_sleeve.py``, P1-P7), which is left exactly as it
is. P3 and P4 there quantify over broker books of FINITE sizes; what a sleeve does with a size that is
not a number, with a book that is entirely empty, or with a book that shows a multiple of what it
bought was stated nowhere (gap register G39). Each property names a harm and is silent on mechanism:

  P8   a name whose broker size is not a finite number is never among the sleeve's holdings and no
       SELL is ever sized against it. ``min(25.0, nan)`` is 25.0 and ``nan <= 0`` is False: without a
       guard the sleeve holds the whole journal quantity of a position nobody could read and sells it.
       True today, and until now no test failed when the guard was deleted (S14-D12).
  P9   ... and it is never a reason to BUY. NOT true today (BUG-18): the name is read as "IB shows
       none", treated as flat, and a targeted name is bought again.
  P10  a broker book that is entirely empty while the journal holds the sleeve is not a flat sleeve.
       NOT true today (BUG-18): every name is re-planned. The AutoExecutor treats the same read as
       inconclusive (MMR_EMPTY_BROKER_GRACE_S).
  P11  a forward split is not outside shares: a sleeve that holds a name does not buy it again
       because the broker now shows twice the journal. NOT true today (BUG-19).

P9-P11 are strict xfails: they state the behaviour the sleeve must have and expire loudly when it does.
A refusal of the whole plan satisfies every one of them; P10 and P11 as a refusal need the owner's
revision of the P3 / P4 helpers above, which allow no refusal but GROSS_EXPOSURE_EXCEEDS_CAPITAL.
"""
from __future__ import annotations

import io
import math
import tempfile
from pathlib import Path

import pytest
from hypothesis import event, example, given, settings, strategies as st

from rebalance_fakes import TODAY, FakeGateway, evidence, executed, filled_order, make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.plan import PositionLimits, Refusal, make_plan, reconcile_holdings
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

@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-18: a broker size that is not a number is read as "IB shows none", the journaled '
                          'name is treated as flat with a warning, and a targeted name is planned as a BUY again')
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
# P10 - an empty book is not a flat sleeve (BUG-18)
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
                       fills={'s2p': {'AAPL': 25.0, 'MSFT': 7.0}}, positions=positions,
                       prices={'AAPL': 200.0, 'MSFT': 400.0})


def test_p10_control_with_the_broker_showing_the_sleeve_there_is_nothing_to_propose():
    code, created = _propose(_the_whole_sleeve_journaled({'AAPL': 25.0, 'MSFT': 7.0}))
    assert (code, created) == (1, [])                        # NOTHING_TO_DO


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-18: an entirely empty IB positions read (trader_service before its first '
                          'positions sync answers [] rather than raising) is a flat book: both journaled '
                          'names are treated as flat and propose creates BUY 25 AAPL and BUY 7 MSFT again')
def test_p10_an_entirely_empty_broker_book_does_not_make_the_sleeve_buy_itself_again():
    code, created = _propose(_the_whole_sleeve_journaled({}))
    assert created == []


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-18: one name of a journaled sleeve reported without a size (NaN) is treated as '
                          'flat and propose creates BUY 25 AAPL again')
def test_p10_a_name_reported_without_a_size_is_not_bought_again():
    code, created = _propose(_the_whole_sleeve_journaled({'AAPL': NAN, 'MSFT': 7.0}))
    assert created == []


# ---------------------------------------------------------------------------
# P11 - a forward split is not outside shares (BUG-19)
# ---------------------------------------------------------------------------

def _after_a_two_for_one_split():
    """The sleeve bought 25 AAPL at $200 for a $5,000 target (journal 25). AAPL splits 2-for-1: IB shows 50
    at $100. The sleeve holds its $5,000; the journal still says 25 shares."""
    targets = validate_targets(make_doc(weights={'AAPL': 0.5}), path='/targets/s2p/2026-09-28.json')
    gateway = FakeGateway(fills={'s2p': {'AAPL': 25.0}}, positions={'AAPL': 50.0}, prices={'AAPL': 100.0})
    try:
        return make_plan(targets, gateway, today=TODAY)
    except Refusal:
        return None


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-19: a forward split is read as outside shares - holdings are min(journal, IB) in '
                          'shares, so the sleeve counts 25 of its 50 post-split shares and plans BUY 25: the '
                          'account ends at 75 shares, $7,500 against a $5,000 target')
def test_p11_a_sleeve_does_not_buy_again_a_name_it_holds_because_the_name_split():
    plan = _after_a_two_for_one_split()
    assert plan is None or [(o.action, o.symbol) for o in plan.buys] == []


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-19: ... and silently - a warning exists only when IB shows LESS than the journal; '
                          'IB at twice the journal for a sleeve name is not reported at all')
def test_p11_a_broker_position_of_twice_the_journal_is_at_least_reported():
    plan = _after_a_two_for_one_split()
    assert plan is None or any('AAPL' in warning for warning in plan.warnings)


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


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='WP16-F4 (G39 / S14 extra 3; the register gives this defect no BUG id): the paper '
                          "ledger's D13 check accepts a broker size of NaN or +inf - `nan + 1e-9 < q` is False - "
                          'so a journal of 500 shares passes against a position nobody could read')
@pytest.mark.parametrize('size', [NAN, INF])
def test_the_paper_ledger_does_not_take_an_unreadable_broker_size_as_enough(size):
    assert not _ledger_accepts({'AAA': size})
