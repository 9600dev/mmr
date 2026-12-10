"""The order-rate limit and the per-strategy turnover cap, through both order paths.

Both limits count ``ORDER_SUBMITTED`` rows per OWNER. Two pieces of code have to
agree on who the owner is: the audit writer, which stamps each row, and the
gate call site, which names the bucket to count. Until now no test reached
either limit through an order path at all — an order-rate refusal existed only
in four gate unit tests — so the expressive path (approve, the AutoExecutor)
could ask for the dead bucket ``'proposal'`` for every strategy, or for ``''``,
and nothing failed: no strategy would have had an hourly limit.

Per-owner counting is SPECIFIED (docs/SAFETY_ROADMAP.md, "counted per-source";
tests/invariants/test_gate_properties.py) and these tests pin it, not change it.

Real stack: review harness, RPC handler, real chokepoint writer. The clock is
injected (``GateClock``), so "within the hour" is a statement about the test's
own instants, not about how fast the machine ran it.

HARM: a runaway owner places more opening orders in an hour, or more opening
notional in a day, than the limit it was given.
"""

from __future__ import annotations

import asyncio
import datetime as dt

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from gate_harness import (PATHS, GateClock, audit, gate_trader, opening_submissions, place, placed,
                          shut_down, submissions)
from trader.trading.risk_gate import RiskLimits

NOON = dt.datetime(2026, 3, 4, 12, 0, 0)

# Owner names as strategies and operators really carry them: no blanks, no
# padding — and in whatever case they were written, which is part of the name.
LABELS = ['orb_googl', 'momentum-12_1', 'vwap.reclaim', 'manual', 'proposal', 'global', 'A',
          'ORB_Googl']

# What each path stamps when the caller names no owner.
DEFAULT_OWNER = {'expressive': 'proposal', 'direct': 'global'}


@pytest.fixture(autouse=True)
def _every_test_runs_at_noon(monkeypatch):
    """The gate and the audit writer read this clock in every test of the file,
    including the ones that never move it: an hour or a day that ended while a
    test was running (a slow machine, a clock change) must not be an outcome."""
    return GateClock(NOON).install(monkeypatch)


async def _opens(trader, path, label, count, clock=None, minutes_apart=0):
    outcomes = []
    for _ in range(count):
        outcomes.append(await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label))
        if clock is not None and minutes_apart:
            clock.advance(minutes=minutes_apart)
    return outcomes


def _accepted(outcomes):
    return [outcome.is_success() for outcome in outcomes]


@settings(max_examples=12, deadline=None, suppress_health_check=list(HealthCheck))
@example(path='expressive', label='orb_googl', limit=2)      # the review's own counterexample
@example(path='direct', label='orb_googl', limit=2)
@given(path=st.sampled_from(PATHS), label=st.sampled_from(LABELS), limit=st.integers(1, 4))
def test_after_n_opens_under_one_owner_within_the_hour_the_next_is_refused(
        monkeypatch, path, label, limit):
    """For ALL owners and limits N on BOTH paths: N opens are accepted, the
    next two are refused for the order rate, exactly N reach the broker, and
    the audit trail holds exactly N opening rows stamped with that owner."""
    clock = GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=limit))
    try:
        outcomes = asyncio.run(_opens(trader, path, label, limit + 2, clock, minutes_apart=3))
    finally:
        shut_down(trader)
    assert _accepted(outcomes) == [True] * limit + [False, False]
    for refused in outcomes[limit:]:
        assert f'order rate limit exceeded: {limit} >= {limit}/hour' in refused.error
    assert len(placed(trader)) == limit
    rows = opening_submissions(trader.event_store.events)
    assert [row.strategy_name for row in rows] == [label] * limit


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_order_that_names_no_owner_is_counted_under_the_paths_default_owner(path):
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = await _opens(trader, path, None, 3)
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False]
    assert {row.strategy_name for row in submissions(trader.event_store.events)} == {DEFAULT_OWNER[path]}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_each_owner_has_its_own_hourly_budget(path):
    """Specified behaviour, pinned so that neither path collapses every owner
    into one bucket (which refuses the second strategy for the first one's
    orders) nor into none."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    first = await _opens(trader, path, 'orb_googl', 3)
    second = await _opens(trader, path, 'vwap.reclaim', 3)
    shut_down(trader)
    assert _accepted(first) == [True, True, False]
    assert _accepted(second) == [True, True, False]
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [
        'orb_googl', 'orb_googl', 'vwap.reclaim', 'vwap.reclaim']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_hour_is_the_last_sixty_minutes_to_the_instant(monkeypatch, path):
    """Two opens at 12:00:00 under a limit of two. At 13:00:00 exactly both are
    still inside the hour; one microsecond later neither is."""
    clock = GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    assert _accepted(await _opens(trader, path, 'orb_googl', 2)) == [True, True]
    clock.set(NOON + dt.timedelta(minutes=59, seconds=59))
    assert _accepted(await _opens(trader, path, 'orb_googl', 1)) == [False]
    clock.set(NOON + dt.timedelta(hours=1))
    assert _accepted(await _opens(trader, path, 'orb_googl', 1)) == [False]
    clock.set(NOON + dt.timedelta(hours=1, microseconds=1))
    assert _accepted(await _opens(trader, path, 'orb_googl', 1)) == [True]
    shut_down(trader)
    assert len(placed(trader)) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_exits_neither_consume_the_hourly_budget_nor_are_refused_by_it(path):
    """Held 500. After three closes the owner still has its whole budget of two
    opens (each adds to the long); with the budget spent, a fourth close still
    goes out."""
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    books.hold(audit(), 500)
    for _ in range(3):
        close = await place(trader, path, audit(), 'SELL', 10, limit=10.0, algo_name='orb_googl')
        assert close.is_success(), close.error
    assert _accepted(await _opens(trader, path, 'orb_googl', 3)) == [True, True, False]
    late_close = await place(trader, path, audit(), 'SELL', 10, limit=10.0, algo_name='orb_googl')
    shut_down(trader)
    assert late_close.is_success(), late_close.error
    rows = submissions(trader.event_store.events)
    assert [bool(row.metadata.get('exit_class')) for row in rows] == [True, True, True, False, False, True]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_per_strategy_turnover_cap_is_charged_to_the_owner_that_opened(monkeypatch, path):
    """Cap 3,000 CAD per strategy per day. BUY 100 at 10.00 USD is 1,420 CAD:
    two fit, the third does not; another owner has its own 3,000."""
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_daily_open_notional_per_strategy=3_000.0))

    async def buys(label):
        return [await place(trader, path, audit(), 'BUY', 100, limit=10.0, algo_name=label)
                for _ in range(3)]

    first = await buys('orb_googl')
    second = await buys('vwap.reclaim')
    # An owner is its name as written. 'ORB_Googl' is not 'orb_googl': it has
    # its own 3,000, and what it opens is charged to it and found again under
    # that spelling (a day's total kept under a normalised name would be read
    # back as nothing, and this owner would never be refused).
    third = await buys('ORB_Googl')
    shut_down(trader)
    assert _accepted(first) == [True, True, False]
    assert 'daily turnover cap for orb_googl: $2,840 opened today + $1,420 this order > $3,000' in first[2].error
    assert _accepted(second) == [True, True, False]
    assert 'daily turnover cap for vwap.reclaim' in second[2].error
    assert _accepted(third) == [True, True, False]
    assert 'daily turnover cap for ORB_Googl: $2,840 opened today + $1,420 this order > $3,000' in third[2].error
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [
        'orb_googl', 'orb_googl', 'vwap.reclaim', 'vwap.reclaim', 'ORB_Googl', 'ORB_Googl']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_owners_that_differ_only_by_case_have_separate_hourly_budgets(path):
    """The same rule for the order rate, on both paths: two opens each."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    lower = await _opens(trader, path, 'orb_googl', 3)
    mixed = await _opens(trader, path, 'ORB_Googl', 3)
    shut_down(trader)
    assert _accepted(lower) == [True, True, False]
    assert _accepted(mixed) == [True, True, False]
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [
        'orb_googl', 'orb_googl', 'ORB_Googl', 'ORB_Googl']


@pytest.mark.asyncio
@pytest.mark.parametrize('label', ['', '   ', ' strat '])
async def test_a_blank_or_padded_owner_on_the_direct_path_is_counted_under_what_the_audit_trail_wrote(label):
    """The direct path normalises the owner the same way on both sides (blank
    is 'manual', padding is stripped), so the limit binds."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = await _opens(trader, 'direct', label, 4)
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert {row.strategy_name for row in submissions(trader.event_store.events)} == {label.strip() or 'manual'}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_under_a_durable_intent_the_hourly_limit_counts_the_same_owner(tmp_path, path):
    """On the branch production takes, the order's reference gains the intent
    id (``orb_googl|mmr:<intent>``) before the audit row is written. The row is
    still stamped with the owner alone, and the limit still finds it."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2), durable_dir=tmp_path)
    outcomes = await _opens(trader, path, 'orb_googl', 4)
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert all(trade.order.orderRef.startswith('orb_googl|mmr:') for trade in trader.placed)
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == ['orb_googl'] * 2


# --------------------------------------------------------------------------
# BUG-26
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'BUG-26: on place_expressive_order the gate counts the bucket named by algo_name verbatim '
    "while the audit row is stamped with the stripped order-ref prefix (blank -> 'manual'), so a "
    'blank or padded owner never sees its own submissions and is never rate-limited'))
@pytest.mark.asyncio
@pytest.mark.parametrize('label', ['', '   ', ' strat '])
async def test_the_gate_counts_what_the_audit_trail_wrote_for_a_blank_or_padded_owner(label):
    """However an owner labels its orders, no more than the configured number
    reach the broker in an hour. Limit 2, four opens: two at most."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = await _opens(trader, 'expressive', label, 4)
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert len(placed(trader)) == 2


@pytest.mark.xfail(strict=True, reason=(
    'BUG-26: the per-strategy turnover cap reads the same mismatched bucket: a padded owner on '
    'place_expressive_order is charged nothing for its own opens'))
@pytest.mark.asyncio
async def test_the_per_strategy_turnover_cap_binds_a_padded_owner(monkeypatch):
    GateClock(NOON).install(monkeypatch)
    trader, _ = gate_trader(limits=RiskLimits(max_daily_open_notional_per_strategy=3_000.0))
    outcomes = [await place(trader, 'expressive', audit(), 'BUY', 100, limit=10.0, algo_name=' strat ')
                for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
