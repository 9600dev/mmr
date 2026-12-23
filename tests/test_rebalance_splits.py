"""A journaled fill is counted in today's shares (decision 44, 10 c; BUG-19).

The ``sleeve_fills`` journal holds executions as executed and IB's position is in today's shares.
After a 2-for-1 split ``min(25, 50)`` said the sleeve held 25 of its 50 shares and the next plan
bought 25 more. Each journaled fill is now multiplied by the recorded splits (``corporate_splits``)
of its ticker executed strictly AFTER its trade date and on or before the plan's THROUGH date, before
the clamp to IB. The rules, each with the test that holds it:

  1. quantity x K per ROW, K over splits with ``trade date < execution date <= through``; the through
     date is the US trade date of now (``trade_date_of``), not ``dt.date.today()``;
  2. holdings are that quantity clamped to IB and floored, as before;
  3. one warning per name a split changed;
  4. ``SPLITS_UNREADABLE`` / ``SPLIT_UNAPPLIED``: refused, nothing priced, nothing created;
  5. the journal is not rewritten, and a split AT HAND (within one session of the through date,
     before or after) is refused ``SPLIT_AT_HAND``;
  6. ``status`` shows the same holdings; an empty sleeve (``plan --offline``) asks for no split.

IB at a multiple of the journal with NO split recorded is outside shares, planned as before.
"""
from __future__ import annotations

import datetime as dt
import io
import math
from fractions import Fraction
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from hypothesis import example, given, settings, strategies as st

from rebalance_fakes import (
    TODAY, FakeGateway, evidence, executed, filled_order, history_database, journaled, make_doc, split, write_targets,
)
from test_rebalance_gateway import FakeMMR
from trader.rebalance import plan as plan_module
from trader.rebalance.__main__ import main
from trader.rebalance.fills import SleeveFillsStore, SplitHistoryStore, check_journal_current
from trader.rebalance.offline import OfflineEmptySleeve
from trader.rebalance.plan import PositionLimits, Refusal, make_plan, sleeve_state, through_date
from trader.rebalance.sdk_gateway import SdkGateway
from trader.rebalance.splits import MAX_FACTOR, MIN_FACTOR, split_adjusted_holdings, split_dates, unusable_split
from trader.rebalance.status import sleeve_status
from trader.rebalance.targets import validate_targets

BOUGHT = dt.date(2026, 9, 1)             # the trade date of rebalance_fakes.journaled()
SPLIT_DAY = dt.date(2026, 9, 15)         # ten sessions before TODAY (2026-09-29): well outside "at hand"
NEW_YORK = ZoneInfo('America/New_York')


def _targets(**over):
    return validate_targets(make_doc(**over), path='/targets/s2p/2026-09-28.json')


def _bought_25_then(*splits_of_aapl, ib, price, weights=None) -> tuple[FakeGateway, object]:
    """The sleeve bought 25 AAPL at $200 for a $5,000 target on 2026-09-01; then ``splits_of_aapl``."""
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', 25.0)], splits={'AAPL': list(splits_of_aapl)},
                          positions={'AAPL': ib}, prices={'AAPL': price, 'MSFT': 400.0})
    return gateway, _targets(weights=weights or {'AAPL': 0.5})


# ---------------------------------------------------------------------------
# Rules 1 to 3, through the planner
# ---------------------------------------------------------------------------

def test_after_a_recorded_two_for_one_split_the_sleeve_holds_its_fifty_and_buys_nothing():
    """BUG-19's case. It planned BUY 25: the account at 75 shares, $7,500 against a $5,000 target."""
    gateway, targets = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0)
    plan = make_plan(targets, gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 50} and plan.orders == ()
    assert list(plan.warnings) == ['AAPL: 25 journaled shares count as 50 after the 2-for-1 split of 2026-09-15']


def test_after_a_recorded_one_for_ten_reverse_split_the_sleeve_holds_the_two_ib_shows():
    """25 x 0.1 = 2.5 journaled shares in today's terms; IB shows 2 (the half share was paid in cash)."""
    gateway, targets = _bought_25_then(split('AAPL', SPLIT_DAY, 1, 10), ib=2.0, price=2_000.0, weights={'AAPL': 0.4})
    plan = make_plan(targets, gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 2} and plan.orders == ()
    assert plan.warnings[0] == 'AAPL: 25 journaled shares count as 2.5 after the 1-for-10 split of 2026-09-15'


def test_a_name_that_left_the_targets_after_a_split_is_proposed_for_sale_in_full():
    """50, not the 25 that would leave half the position behind as "outside shares" for ever."""
    gateway, targets = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0, weights={'MSFT': 0.3})
    plan = make_plan(targets, gateway, today=TODAY)
    assert [(o.action, o.quantity, o.symbol) for o in plan.sells] == [('SELL', 50, 'AAPL')]


def test_ib_at_twice_the_journal_with_no_split_recorded_is_outside_shares_as_before():
    """Not a refusal on the bare numbers, and not a warning: an account that holds 25 shares of its own
    beside the sleeve's 25 looks exactly like this."""
    gateway, targets = _bought_25_then(ib=50.0, price=100.0)
    plan = make_plan(targets, gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 25} and plan.warnings == ()
    assert [(o.action, o.quantity, o.symbol) for o in plan.orders] == [('BUY', 25, 'AAPL')]


def test_a_whole_number_of_todays_shares_is_counted_as_that_number_whatever_the_ratio():
    """45 x 7-for-5 is 63 shares. In binary floating point 7 / 5 is 1.4 minus a hair, 45 x 1.4 was
    62.99999999999999 and floored to 62: holdings 62 of the 63 IB shows, and the plan bought the 63rd
    again - BUG-19 for one share - beside its own warning that 45 journaled shares "count as 63"."""
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', 45.0)], splits={'AAPL': [split('AAPL', SPLIT_DAY, 7, 5)]},
                          positions={'AAPL': 63.0}, prices={'AAPL': 100.0, 'MSFT': 400.0})
    plan = make_plan(_targets(weights={'AAPL': 0.63}, capital_usd=10_000.0), gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 63} and plan.orders == ()
    assert list(plan.warnings) == ['AAPL: 45 journaled shares count as 63 after the 7-for-5 split of 2026-09-15']
    gone = make_plan(_targets(weights={'MSFT': 0.3}, capital_usd=10_000.0), gateway, today=TODAY)
    assert [(o.action, o.quantity, o.symbol) for o in gone.sells] == [('SELL', 63, 'AAPL')]      # it was 62


def test_after_a_one_for_forty_nine_reverse_split_the_sleeve_sells_both_shares_it_holds():
    """98 / 49 is 2 shares. Counted as 98 x (1 / 49) = 1.9999999999999998 it floored to 1: SELL 1 where
    the code before any split was read planned SELL 2 (min(98, 2)), and the last share was never sold."""
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', 98.0)], splits={'AAPL': [split('AAPL', SPLIT_DAY, 1, 49)]},
                          positions={'AAPL': 2.0}, prices={'AAPL': 9_800.0, 'MSFT': 400.0})
    plan = make_plan(_targets(weights={'MSFT': 0.3}), gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 2}
    assert [(o.action, o.quantity, o.symbol) for o in plan.sells] == [('SELL', 2, 'AAPL')]


def test_the_state_carries_the_rows_own_sums_beside_the_sums_in_todays_shares():
    gateway, _ = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0)
    state = sleeve_state('s2p', gateway, TODAY)
    assert state.journal == {'AAPL': 50.0} and state.journal_raw == {'AAPL': 25.0}


def test_status_shows_the_same_holdings(tmp_path):
    gateway, _ = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0)
    status = sleeve_status('s2p', gateway, targets_dir=str(tmp_path), today=TODAY)
    assert [(line.symbol, line.shares) for line in status.holdings] == [('AAPL', 50)]
    assert status.warnings == ('AAPL: 25 journaled shares count as 50 after the 2-for-1 split of 2026-09-15',)


def test_status_counts_fills_through_the_date_it_is_given_not_through_the_date_of_now(tmp_path, monkeypatch):
    """``sleeve_status(today=...)`` reaches the split adjustment. A week before the split the 25 are 25
    (and the 50 IB shows are outside shares, with no warning); from the split on they are 50. Dropped
    on the way to ``sleeve_state``, the date is the trade date of now - past any split of this file -
    and the status of a past day would show today's shares."""
    monkeypatch.setattr(plan_module, 'through_date', lambda now=None: TODAY)       # "now", for a date not given
    gateway, _ = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0)
    before = sleeve_status('s2p', gateway, targets_dir=str(tmp_path), today=SPLIT_DAY - dt.timedelta(days=7))
    assert [(line.symbol, line.shares) for line in before.holdings] == [('AAPL', 25)] and before.warnings == ()
    after = sleeve_status('s2p', gateway, targets_dir=str(tmp_path), today=TODAY)
    assert [(line.symbol, line.shares) for line in after.holdings] == [('AAPL', 50)]
    assert after.warnings == ('AAPL: 25 journaled shares count as 50 after the 2-for-1 split of 2026-09-15',)


# ---------------------------------------------------------------------------
# Rule 1, the pure function: per row, strictly after the trade date, on or before `through`
# ---------------------------------------------------------------------------

def _rows(*fills):
    return [journaled(f'x{i}', ticker, quantity, trade_date=day) for i, (ticker, quantity, day) in enumerate(fills)]


def _counted(rows, splits, through=TODAY):
    assert unusable_split(rows, splits, through) is None
    return split_adjusted_holdings(rows, splits, through)[0]


def test_a_split_executed_on_a_fills_trade_date_is_not_applied_to_it_and_one_the_day_after_is():
    """Sleeve orders are regular-session orders: a fill on the execution date came after the split."""
    splits = {'AAPL': [split('AAPL', SPLIT_DAY, 2, 1)]}
    assert _counted(_rows(('AAPL', 25, SPLIT_DAY)), splits) == {'AAPL': 25.0}
    assert _counted(_rows(('AAPL', 25, SPLIT_DAY - dt.timedelta(days=1))), splits) == {'AAPL': 50.0}
    assert _counted(_rows(('AAPL', 25, SPLIT_DAY + dt.timedelta(days=1))), splits) == {'AAPL': 25.0}


def test_the_factor_is_applied_to_each_fill_not_to_the_tickers_sum():
    """25 bought before the split and 10 after it are 60 of today's shares - not 70, and not 35."""
    rows = _rows(('AAPL', 25, BOUGHT), ('AAPL', 10, SPLIT_DAY + dt.timedelta(days=3)))
    quantities, warnings = split_adjusted_holdings(rows, {'AAPL': [split('AAPL', SPLIT_DAY, 2, 1)]}, TODAY)
    assert quantities == {'AAPL': 60.0}
    assert warnings == ['AAPL: 35 journaled shares count as 60 after the 2-for-1 split of 2026-09-15']


def test_a_sale_after_the_split_is_in_the_new_shares_already():
    """Bought 25, split 2-for-1, sold all 50: flat - where the rows' own sum says net short 25."""
    rows = _rows(('AAPL', 25, BOUGHT), ('AAPL', -50, SPLIT_DAY + dt.timedelta(days=3)))
    assert _counted(rows, {'AAPL': [split('AAPL', SPLIT_DAY, 2, 1)]}) == {'AAPL': 0.0}


def test_a_split_executed_after_the_through_date_is_not_applied():
    splits = {'AAPL': [split('AAPL', SPLIT_DAY, 2, 1)]}
    rows = _rows(('AAPL', 25, BOUGHT))
    assert _counted(rows, splits, through=SPLIT_DAY - dt.timedelta(days=1)) == {'AAPL': 25.0}
    assert _counted(rows, splits, through=SPLIT_DAY) == {'AAPL': 50.0}


def test_several_splits_multiply_and_another_tickers_split_is_not_this_ones():
    splits = {'AAPL': [split('AAPL', SPLIT_DAY, 2, 1), split('AAPL', SPLIT_DAY + dt.timedelta(days=5), 3, 1)],
              'MSFT': [split('MSFT', SPLIT_DAY, 1, 10)]}
    rows = _rows(('AAPL', 25, BOUGHT), ('NVDA', 7, BOUGHT))
    quantities, warnings = split_adjusted_holdings(rows, splits, TODAY)
    assert quantities == {'AAPL': 150.0, 'NVDA': 7.0}
    assert warnings == ['AAPL: 25 journaled shares count as 150 after the 2-for-1 split of 2026-09-15 and the '
                        '3-for-1 split of 2026-09-20']


def test_a_ratio_of_exactly_one_is_no_split_and_a_lower_case_record_is_this_tickers():
    rows = _rows(('AAPL', 25, BOUGHT))
    assert _counted(rows, {'AAPL': [split('AAPL', None, 5, 5)]}) == {'AAPL': 25.0}
    assert _counted(rows, {'aapl': [split('aapl', SPLIT_DAY.isoformat(), 2, 1)]}) == {'AAPL': 50.0}


@pytest.mark.parametrize('quantity, to, frm, counted', [
    (45, 7, 5, 63), (5, 7, 5, 7), (25, 14, 5, 70), (100, 23, 20, 115), (100, 1.15, 1, 115), (20, 1.15, 1.0, 23),
    (98, 1, 49, 2), (49, 1, 49, 1), (196, 1, 98, 2), (309, 1, 103, 3), (-45, 7, 5, -63), (-98, 1, 49, -2),
    (45.0, '7', '5', 63), (30, 0.1, 1, 3), (7, 3, 0.7, 30),
    (220, 1.15, 1, 253),          # read as the double nearest 1.15, however exactly: 252.99999999999997
])
def test_a_fill_whose_exact_count_is_whole_is_counted_as_exactly_that_many_shares(quantity, to, frm, counted):
    """The ratio is read as the rational the record states (1.15 is 23 / 20) and the count converted
    once: ``quantity * (split_to / split_from)`` in doubles put each of these one ulp off - 45 x 1.4 =
    62.99999999999999, 98 x (1 / 49) = 1.9999999999999998, 100 x 1.15 = 114.99999999999999."""
    result = _counted(_rows(('AAPL', quantity, BOUGHT)), {'AAPL': [split('AAPL', SPLIT_DAY, to, frm)]})['AAPL']
    assert result == counted and math.floor(result) == counted and math.ceil(result) == counted


def test_whole_counts_stay_whole_across_several_fills_and_several_splits():
    """7-for-5 then 1-for-49 after one fill, 7-for-5 alone after the next, none after the last."""
    splits = {'AAPL': [split('AAPL', SPLIT_DAY, 7, 5), split('AAPL', SPLIT_DAY + dt.timedelta(days=6), 1, 49)]}
    rows = _rows(('AAPL', 35, BOUGHT), ('AAPL', 49, SPLIT_DAY + dt.timedelta(days=2)),
                 ('AAPL', 4, SPLIT_DAY + dt.timedelta(days=8)))
    assert _counted(rows, splits) == {'AAPL': 6.0}                    # 35 x 7/5 / 49 = 1, 49 / 49 = 1, and 4
    assert _counted(rows, splits, through=SPLIT_DAY + dt.timedelta(days=5)) == {'AAPL': 102.0}     # 49 + 49 + 4
    # The SUM is converted once, not each fill: a third of a share three times over is no whole share
    # in doubles (1/3 + 4/3 + 1/3 = 1.9999999999999998), and neither is 7/5 + 14/5 + 14/5.
    thirds = _rows(('AAPL', 1, BOUGHT), ('AAPL', 4, BOUGHT), ('AAPL', 1, BOUGHT))
    assert _counted(thirds, {'AAPL': [split('AAPL', SPLIT_DAY, 1, 3)]}) == {'AAPL': 2.0}
    fifths = _rows(('AAPL', 1, BOUGHT), ('AAPL', 2, BOUGHT), ('AAPL', 2, BOUGHT))
    assert _counted(fifths, {'AAPL': [split('AAPL', SPLIT_DAY, 7, 5)]}) == {'AAPL': 7.0}


def test_a_split_and_its_inverse_leave_the_plain_sum_bit_for_bit_and_a_huge_journal_is_not_a_crash():
    there_and_back = {'AAPL': [split('AAPL', SPLIT_DAY, 7, 5), split('AAPL', SPLIT_DAY + dt.timedelta(days=1), 5, 7)]}
    rows = _rows(('AAPL', 0.1, BOUGHT), ('AAPL', 0.2, BOUGHT))
    quantities, warnings = split_adjusted_holdings(rows, there_and_back, TODAY)
    assert quantities == {'AAPL': 0.1 + 0.2} and warnings == []                  # 0.30000000000000004, as summed
    huge = _rows(('AAPL', 1.7e308, BOUGHT))
    assert _counted(huge, {'AAPL': [split('AAPL', SPLIT_DAY, 1000, 1)]}) == {'AAPL': math.inf}
    assert _counted(_rows(('AAPL', -1.7e308, BOUGHT)), {'AAPL': [split('AAPL', SPLIT_DAY, 10, 1)]}) == {
        'AAPL': -math.inf}


_DAYS = [BOUGHT + dt.timedelta(days=n) for n in range(0, 40, 3)]
_fills = st.lists(st.tuples(st.sampled_from(['AAA', 'BBB', 'CCC']), st.integers(-400, 400), st.sampled_from(_DAYS)),
                  max_size=12)
# Ratios whose double is BELOW the ratio are among them (7-for-5, 14-for-5, 23-for-20, 1-for-49,
# 1-for-98, 1-for-103): a whole number of shares times one of those lands one ulp under itself.
_split_rows = st.lists(st.tuples(st.sampled_from(['AAA', 'BBB', 'ZZZ']), st.sampled_from(_DAYS),
                                 st.sampled_from([1, 2, 3, 4, 7, 10, 14, 23]),
                                 st.sampled_from([1, 2, 5, 10, 20, 49, 98, 103])), max_size=5)


@settings(max_examples=300, deadline=None)
@given(fills=_fills, records=_split_rows, through=st.sampled_from(_DAYS))
@example(fills=[('AAA', 0, _DAYS[0])], through=_DAYS[1],
         records=[('AAA', _DAYS[1], 1, 98), ('AAA', _DAYS[1], 1, 103), ('AAA', _DAYS[1], 1, 103)])
def test_the_counted_quantity_is_the_exact_rational_sum_and_untouched_tickers_sum_bit_for_bit(fills, records, through):
    rows = _rows(*fills)
    splits: dict = {}
    for ticker, day, to, frm in records:
        splits.setdefault(ticker, []).append(split(ticker, day, to, frm))
    # A run of splits can multiply to less than the bound the module applies: 1-for-98 and twice 1-for-103
    # is 9.6e-07. Such a journal is refused, whatever the quantity, and no other is.
    factors = [math.prod((Fraction(to, frm) for name, day, to, frm in records if name == ticker and traded < day <= through),
                         start=Fraction(1)) for ticker, _, traded in fills]
    refused = unusable_split(rows, splits, through)
    if any(not Fraction(1, 10**6) <= factor <= 10**6 for factor in factors):
        assert refused is not None and 'cannot be applied' in refused
        return
    assert refused is None
    quantities, warnings = split_adjusted_holdings(rows, splits, through)
    assert set(quantities) == {ticker for ticker, _, _ in fills}
    for ticker in quantities:
        exact, touched = Fraction(0), False
        for name, quantity, traded in fills:
            if name != ticker:
                continue
            factor = Fraction(1)
            for split_ticker, day, to, frm in records:
                if split_ticker == ticker and traded < day <= through and to != frm:
                    factor *= Fraction(to, frm)
                    touched = True
            exact += quantity * factor
        # Correctly rounded, not merely close: a count that is a whole number of shares IS that number
        # (one ulp under it is one share fewer once floored), and no count is ever under its exact sum's
        # whole shares.
        assert quantities[ticker] == float(exact), (ticker, exact, quantities[ticker])
        if exact.denominator == 1:
            assert quantities[ticker] == exact and math.floor(quantities[ticker]) == exact
        assert math.floor(quantities[ticker]) >= math.floor(exact)
        plain = sum(float(quantity) for name, quantity, _ in fills if name == ticker)
        if not touched:
            assert quantities[ticker] == plain                         # as it summed before, bit for bit
        assert (quantities[ticker] != plain) == any(w.startswith(f'{ticker}: ') for w in warnings)


@settings(max_examples=400, deadline=None)
@given(to=st.integers(1, 250), frm=st.integers(1, 250), lots=st.integers(-400, 400), ib_extra=st.integers(0, 3))
def test_any_whole_lot_of_any_ratio_is_counted_whole_and_a_reverse_split_sells_what_ib_shows(to, frm, lots, ib_extra):
    """``lots x frm`` shares after a ``to``-for-``frm`` split are ``lots x to`` shares, exactly - for every
    ratio, not the ones a double happens to hold. And through the planner, for a name that left the
    targets: with IB at the new basis the sleeve sells every one of its shares - after a reverse split
    that is the ``min(journal, IB)`` it sold before splits were read, never one share fewer."""
    rows = _rows(('AAPL', lots * frm, BOUGHT))
    counted = _counted(rows, {'AAPL': [split('AAPL', SPLIT_DAY, to, frm)]})['AAPL']
    assert counted == lots * to and math.floor(counted) == lots * to
    if lots < 1:
        return
    gateway = FakeGateway(rows=rows, splits={'AAPL': [split('AAPL', SPLIT_DAY, to, frm)]},
                          positions={'AAPL': float(lots * to + ib_extra)}, prices={'AAPL': 10.0, 'MSFT': 400.0})
    plan = make_plan(_targets(weights={'MSFT': 0.3}), gateway, today=TODAY)
    assert [(o.action, o.quantity, o.symbol) for o in plan.sells] == [('SELL', lots * to, 'AAPL')]
    if to < frm and ib_extra == 0:
        assert plan.sells[0].quantity == min(lots * frm, lots * to + ib_extra)          # as before the unit


# ---------------------------------------------------------------------------
# Rule 1: the through date is the US trade date of now
# ---------------------------------------------------------------------------

def test_the_through_date_is_the_trade_date_of_now_rolling_at_eight_in_the_evening_new_york():
    assert through_date(dt.datetime(2026, 10, 1, 19, 59, tzinfo=NEW_YORK)) == dt.date(2026, 10, 1)
    assert through_date(dt.datetime(2026, 10, 1, 20, 0, tzinfo=NEW_YORK)) == dt.date(2026, 10, 2)
    assert through_date(dt.datetime(2026, 10, 2, 21, 0, tzinfo=NEW_YORK)) == dt.date(2026, 10, 5)     # Friday -> Monday
    assert through_date().weekday() < 5


def test_a_plan_that_is_given_no_date_counts_through_the_trade_date_of_now_not_the_hosts_calendar_day(monkeypatch):
    """The clock says three sessions BEFORE the split: nothing is scaled. Read off ``dt.date.today()``
    - the day of whatever zone the process runs in, months later here - the fill would be doubled."""
    monkeypatch.setattr(plan_module, 'through_date', lambda now=None: SPLIT_DAY - dt.timedelta(days=5))
    gateway, _ = _bought_25_then(split('AAPL', SPLIT_DAY, 2, 1), ib=50.0, price=100.0)
    assert sleeve_state('s2p', gateway).journal == {'AAPL': 25.0}
    assert sleeve_status('s2p', gateway, targets_dir='/nowhere').holdings[0].shares == 25
    monkeypatch.setattr(plan_module, 'through_date', lambda now=None: TODAY)
    assert sleeve_state('s2p', gateway).journal == {'AAPL': 50.0}


# ---------------------------------------------------------------------------
# Rule 4: the two refusals, each with nothing priced and nothing created
# ---------------------------------------------------------------------------

def _propose(gateway, tmp_path, capsys, doc=None) -> tuple[int, str]:
    path = write_targets(tmp_path, doc or make_doc(weights={'AAPL': 0.5}))
    capsys.readouterr()
    code = main(['propose', str(path), '--today', TODAY.isoformat()], gateway_factory=lambda: gateway,
                limits=PositionLimits(), out=io.StringIO())
    return code, capsys.readouterr().err


def _nothing_priced_nothing_created(gateway) -> bool:
    return not ({'price', 'propose', 'ensure_group', 'record_fills'} & gateway.method_names)


def test_a_split_history_that_cannot_be_read_is_refused_not_read_as_no_splits(tmp_path, capsys):
    gateway, _ = _bought_25_then(ib=50.0, price=100.0)
    gateway.fail_splits = True
    code, said = _propose(gateway, tmp_path, capsys)
    assert code == 1 and 'refused (SPLITS_UNREADABLE)' in said and 'history database not found' in said
    assert _nothing_priced_nothing_created(gateway)


@pytest.mark.parametrize('record, names', [
    (split('AAPL', SPLIT_DAY, 0, 1), '2026-09-15'),                     # a ratio of zero
    (split('AAPL', SPLIT_DAY, -2, 1), '2026-09-15'),
    (split('AAPL', SPLIT_DAY, 2, 0), '2026-09-15'),
    (split('AAPL', SPLIT_DAY, float('nan'), 1), '2026-09-15'),
    (split('AAPL', SPLIT_DAY, float('inf'), 1), '2026-09-15'),
    (split('AAPL', SPLIT_DAY, None, 1), '2026-09-15'),                  # split_to missing
    (split('AAPL', SPLIT_DAY, 2, None), '2026-09-15'),
    (split('AAPL', SPLIT_DAY, 'two', 1), '2026-09-15'),
    (split('AAPL', None, 2, 1), 'no execution date'),
    (split('AAPL', 'soon', 2, 1), 'no execution date'),
    (split('AAPL', SPLIT_DAY, 10_000_000, 1), '2026-09-15'),            # outside a millionth .. a million
    ('2-for-1', 'not a row'),
], ids=lambda value: str(value)[:60])
def test_a_recorded_split_of_a_journaled_name_that_cannot_be_applied_is_refused(tmp_path, capsys, record, names):
    gateway, _ = _bought_25_then(record, ib=50.0, price=100.0)
    code, said = _propose(gateway, tmp_path, capsys)
    assert code == 1 and 'refused (SPLIT_UNAPPLIED): AAPL: ' in said and names in said
    assert _nothing_priced_nothing_created(gateway)


def test_splits_that_multiply_out_of_bounds_for_a_fill_are_refused_and_a_split_of_another_name_is_not_looked_at():
    rows = _rows(('AAPL', 25, BOUGHT))
    thousand = [split('AAPL', SPLIT_DAY + dt.timedelta(days=n), 1000, 1) for n in range(3)]
    assert 'multiply to 1e+09' in unusable_split(rows, {'AAPL': thousand}, TODAY)
    assert unusable_split(rows, {'AAPL': thousand[:2]}, TODAY) is None and MIN_FACTOR == 1 / MAX_FACTOR == 1e-6
    assert unusable_split(rows, {'MSFT': [split('MSFT', None, 0, 0)]}, TODAY) is None
    assert unusable_split([], {'AAPL': [split('AAPL', None, 0, 0)]}, TODAY) is None


def test_an_empty_journal_asks_for_no_split_and_neither_does_the_offline_dry_run(tmp_path):
    gateway = FakeGateway(positions={'AAPL': 50.0}, prices={'AAPL': 100.0}, fail_splits=True)
    plan = make_plan(_targets(weights={'AAPL': 0.5}), gateway, today=TODAY)
    assert 'splits_for' not in gateway.method_names and [o.quantity for o in plan.buys] == [50]

    import duckdb
    bars = tmp_path / 'bars.duckdb'
    con = duckdb.connect(str(bars))
    con.execute('CREATE TABLE pit_daily_bars (ticker VARCHAR, day DATE, close DOUBLE)')
    con.execute("INSERT INTO pit_daily_bars VALUES ('AAPL', DATE '2026-09-28', 100.0)")
    con.close()

    class Offline(OfflineEmptySleeve):
        def splits_for(self, tickers):
            raise AssertionError('the offline dry run asked for the split history')
    offline = Offline(str(bars), dt.date(2026, 9, 28))
    assert [o.quantity for o in make_plan(_targets(weights={'AAPL': 0.5}), offline, today=TODAY).buys] == [50]
    assert OfflineEmptySleeve(str(bars), dt.date(2026, 9, 28)).splits_for(['AAPL']) == {}


# ---------------------------------------------------------------------------
# Rule 4 through the production adapter: corporate_splits in the history database
# ---------------------------------------------------------------------------

def _production(tmp_path, history) -> SdkGateway:
    """trader.rebalance.sdk_gateway.SdkGateway over a real journal (25 AAPL bought 2026-09-01) and the
    history database at ``history`` (None: not configured); IB shows 50 AAPL at $100."""
    main_db = str(tmp_path / 'main.duckdb')
    SleeveFillsStore(main_db).record([journaled('x1', 'AAPL', 25.0)])
    sdk = FakeMMR([], pd.DataFrame([{'symbol': 'AAPL', 'position': 50.0}]), {'AAPL': {'last': 100.0}},
                  duckdb_path=main_db, history_duckdb_path='' if history is None else str(history))
    return SdkGateway(sdk)


def test_the_production_adapter_reads_the_recorded_splits_of_the_journaled_tickers_only(tmp_path):
    history = history_database(tmp_path / 'history.duckdb', [
        split('AAPL', SPLIT_DAY, 2, 1), split('AAPL', dt.date(2020, 8, 31), 4, 1), split('MSFT', SPLIT_DAY, 3, 1)])
    gateway = _production(tmp_path, history)
    assert gateway.splits_for(['aapl', 'NVDA']) == {'AAPL': [
        {'ticker': 'AAPL', 'execution_date': dt.date(2020, 8, 31), 'split_from': 1.0, 'split_to': 4.0},
        {'ticker': 'AAPL', 'execution_date': SPLIT_DAY, 'split_from': 1.0, 'split_to': 2.0}]}
    assert gateway.splits_for([]) == {}
    plan = make_plan(_targets(weights={'AAPL': 0.5}), gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 50} and plan.orders == ()          # 2020's split came before the fill


@pytest.mark.parametrize('state', ['no history database', 'no corporate_splits table', 'not configured'])
def test_through_the_production_adapter_a_history_that_cannot_be_read_refuses_and_creates_no_database(
        tmp_path, state):
    """A missing table is not "no splits": read as that, BUG-19 would stand, silently, on exactly the
    installation whose split fetch has never run."""
    history = tmp_path / 'history.duckdb'
    if state == 'no corporate_splits table':
        history_database(history, table=False)
    gateway = _production(tmp_path, None if state == 'not configured' else history)
    with pytest.raises(Refusal) as refused:
        make_plan(_targets(weights={'AAPL': 0.5}), gateway, today=TODAY)
    assert refused.value.code == 'SPLITS_UNREADABLE'
    assert history.exists() == (state == 'no corporate_splits table')    # asking never creates the database
    with pytest.raises(FileNotFoundError):
        SplitHistoryStore(str(tmp_path / 'nowhere.duckdb'))


# ---------------------------------------------------------------------------
# Rule 5: the journal is not rewritten; the exact journal check compares execution ids, not shares
# ---------------------------------------------------------------------------

def test_the_journal_is_left_as_executed_and_the_exact_journal_check_still_passes_after_a_split(tmp_path, capsys):
    order, receipt = filled_order(901, 'AAPL', 'BUY', 25, 200.0, exec_id='x1')
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25)], evidence=evidence([order], [receipt]),
                          rows=[journaled('x1', 'AAPL', 25.0)], splits={'AAPL': [split('AAPL', SPLIT_DAY, 2, 1)]},
                          positions={'AAPL': 50.0}, prices={'AAPL': 100.0})
    before = list(gateway.sleeve_fills('s2p'))
    check_journal_current('s2p', gateway)                                 # 25 executed, 25 journaled: current
    code, said = _propose(gateway, tmp_path, capsys)
    assert (code, gateway.propose_calls) == (1, []) and 'NOTHING_TO_DO' in said     # it holds its 50
    assert list(gateway.sleeve_fills('s2p')) == before and 'record_fills' not in gateway.method_names
    assert gateway.sleeve_holdings('s2p') == {'AAPL': 25.0}               # the sums reconcile reports: raw


# ---------------------------------------------------------------------------
# Rule 5: a split AT HAND - within one session of the through date, before or after
# ---------------------------------------------------------------------------

AT_HAND_SPLIT = dt.date(2026, 9, 29)                  # a Tuesday
FRI, MON, TUE, WED, THU = (dt.date(2026, 9, 25), dt.date(2026, 9, 28), dt.date(2026, 9, 29),
                           dt.date(2026, 9, 30), dt.date(2026, 10, 1))
# The sleeve bought 20 shares at $100 for a $2,000 target. (split_to, split_from) -> the new basis.
BASIS = {'forward': {'old': (20.0, 100.0), 'new': (40.0, 50.0), 'ratio': (2, 1)},
         'reverse': {'old': (20.0, 100.0), 'new': (2.0, 1_000.0), 'ratio': (1, 10)}}


def _plan_around_the_split(kind, ib_basis, day):
    ib, price = BASIS[kind][ib_basis]
    gateway = FakeGateway(rows=[journaled('x1', 'XYZ', 20.0)], positions={'XYZ': ib}, prices={'XYZ': price},
                          splits={'XYZ': [split('XYZ', AT_HAND_SPLIT, *BASIS[kind]['ratio'])]})
    targets = _targets(weights={'XYZ': 0.2}, as_of='2026-09-24', prices_as_of='2026-09-24')
    return gateway, lambda: make_plan(targets, gateway, today=day)


@pytest.mark.parametrize('kind', ['forward', 'reverse'])
@pytest.mark.parametrize('ib_basis', ['old', 'new'])
@pytest.mark.parametrize('day', [MON, TUE, WED], ids=['the session before', 'the session of', 'the session after'])
def test_a_plan_within_one_session_of_a_recorded_split_is_refused_whichever_basis_ib_shows(kind, ib_basis, day):
    """Nothing establishes at which instant IB's position and the quote change basis. The session of a
    1-for-10 reverse split with IB still on the old basis: 20 x 0.1 = 2 journaled, IB 20 at the old
    price - BUY 18 of a name the sleeve holds in full, an order the code before this did not plan."""
    gateway, plan = _plan_around_the_split(kind, ib_basis, day)
    with pytest.raises(Refusal) as refused:
        plan()
    assert refused.value.code == 'SPLIT_AT_HAND' and 'XYZ' in refused.value.message
    assert '2026-09-29' in refused.value.message and _nothing_priced_nothing_created(gateway)


@pytest.mark.parametrize('kind', ['forward', 'reverse'])
def test_outside_that_window_the_fill_is_scaled_after_the_split_and_not_before_it(kind):
    _, before = _plan_around_the_split(kind, 'old', FRI)                  # two sessions before: the old basis
    plan = before()
    assert plan.holdings == {'XYZ': 20} and plan.orders == () and plan.warnings == ()
    _, after = _plan_around_the_split(kind, 'new', THU)                   # two sessions after: the new basis
    plan = after()
    assert plan.holdings == {'XYZ': int(BASIS[kind]['new'][0])} and plan.orders == ()
    assert len(plan.warnings) == 1 and plan.warnings[0].startswith('XYZ: 20 journaled shares count as ')


def test_a_split_long_past_or_far_ahead_is_not_at_hand_and_one_the_calendar_cannot_place_is(monkeypatch):
    rows = _rows(('XYZ', 20, BOUGHT))
    assert split_dates(rows, {'XYZ': [split('XYZ', AT_HAND_SPLIT, 2, 1), split('XYZ', BOUGHT, 3, 3)],
                              'ABC': [split('ABC', AT_HAND_SPLIT, 2, 1)]}) == [('XYZ', AT_HAND_SPLIT)]
    assert not plan_module._at_hand(dt.date(2020, 8, 31), TUE) and not plan_module._at_hand(dt.date(2027, 3, 1), TUE)
    assert plan_module._at_hand(dt.date(2026, 9, 26), FRI)                # a Saturday record, planned on Friday

    def no_calendar(*_):
        raise RuntimeError('calendar unavailable')
    monkeypatch.setattr(plan_module, 'sessions_after', no_calendar)
    assert plan_module._at_hand(THU, FRI)                                 # cannot be told apart: refused
    assert not plan_module._at_hand(dt.date(2020, 8, 31), TUE)            # far away needs no calendar


# ---------------------------------------------------------------------------
# P1 to P4 with recorded splits, through the planner
# ---------------------------------------------------------------------------

_POOL = ['AAA', 'BBB', 'CCC']
_PRICES = {'AAA': 50.0, 'BBB': 20.0, 'CCC': 125.0}


@settings(max_examples=150, deadline=None)
@given(fills=st.lists(st.tuples(st.sampled_from(_POOL), st.integers(-60, 300),
                                st.sampled_from([BOUGHT, BOUGHT + dt.timedelta(days=7)])), max_size=6),
       records=st.lists(st.tuples(st.sampled_from(_POOL), st.sampled_from([BOUGHT + dt.timedelta(days=3), SPLIT_DAY]),
                                  st.sampled_from([(2, 1), (3, 1), (1, 4), (1, 10), (3, 2)])), max_size=3),
       ib=st.dictionaries(st.sampled_from(_POOL), st.floats(-20.0, 900.0, allow_nan=False), max_size=3),
       weights=st.dictionaries(st.sampled_from(_POOL), st.sampled_from([0.05, 0.125, 0.25]), min_size=1, max_size=3))
def test_with_recorded_splits_holdings_stay_within_the_counted_journal_and_ib_and_every_sell_is_a_reduction(
        fills, records, ib, weights):
    rows = _rows(*fills)
    splits: dict = {}
    for ticker, day, (to, frm) in records:
        splits.setdefault(ticker, []).append(split(ticker, day, to, frm))
    gateway = FakeGateway(rows=rows, splits=splits, positions=dict(ib), prices=_PRICES)
    try:
        plan = make_plan(_targets(weights=weights, capital_usd=60_000.0), gateway, today=TODAY, band_pct=0.0)
    except Refusal as refusal:
        assert refusal.code == 'GROSS_EXPOSURE_EXCEEDS_CAPITAL', refusal
        return
    counted = split_adjusted_holdings(rows, splits, TODAY)[0]
    for name, held in plan.holdings.items():
        assert 1 <= held <= counted[name] + 1e-9 and held <= ib[name], (name, held, counted, ib)
    for order in plan.sells:
        assert order.quantity <= plan.holdings[order.symbol] <= ib[order.symbol]
    assert gateway.method_names <= {'proposals_in_group', 'sleeve_fills', 'splits_for', 'stock_positions', 'price'}
