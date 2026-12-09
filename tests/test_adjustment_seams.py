"""A fetch that would lay new-basis bars beside old-basis ones is caught at the
junction (``trader/data/adjustment_seams.py``).

Six stored daily series had a split-sized jump on 2026-12-09 where an
incremental refresh had appended bars adjusted for a split to bars fetched
before it. Each was repaired by hand. These tests pin the rule that makes the
repair automatic for daily bars and refuses to write the junction for intraday
ones.
"""

from __future__ import annotations

import datetime as dt
import math

import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from trader.data import adjustment_seams as seams
from trader.data.adjustment_seams import (
    DIFFERENT, REBASED, SAME, UNKNOWN, AdjustmentSeam, BasisVerdict, basis_verdict, fetch_consistent,
)

NY = 'America/New_York'
UTC = dt.timezone.utc


# ---------------------------------------------------------------------------
# the verdict
# ---------------------------------------------------------------------------

class TestBasisVerdict:
    def test_equal_closes_are_the_same_basis(self):
        assert basis_verdict([10.0, 11.0, 12.0], [10.0, 11.0, 12.0]) == BasisVerdict(SAME, None, 3)

    def test_one_equal_bar_is_enough_to_say_same(self):
        assert basis_verdict([10.0], [10.0]).basis == SAME

    def test_a_close_inside_the_tolerance_is_the_same_bar(self):
        nudge = math.exp(seams.TOLERANCE * 0.99)
        assert basis_verdict([10.0 * nudge, 11.0, 12.0], [10.0, 11.0, 12.0]).basis == SAME

    def test_a_constant_ratio_is_a_rebase(self):
        # MNST, 2:1 executed 2026-08-11: stored 97.74 where the source now says 48.87
        verdict = basis_verdict([97.74, 96.30, 95.10], [48.87, 48.15, 47.55])
        assert verdict.basis == REBASED and verdict.compared == 3
        assert verdict.ratio == pytest.approx(2.0, rel=1e-9)

    def test_a_reverse_split_is_a_rebase_the_other_way(self):
        verdict = basis_verdict([1.0, 1.1, 1.2, 1.3], [10.0, 11.0, 12.0, 13.0])
        assert verdict.basis == REBASED and verdict.ratio == pytest.approx(0.1)

    def test_a_small_stock_dividend_is_a_rebase(self):
        stored = [100.0, 101.0, 102.0, 103.0]
        verdict = basis_verdict(stored, [x / 1.02 for x in stored])
        assert verdict.basis == REBASED and verdict.ratio == pytest.approx(1.02)

    def test_a_constant_ratio_too_close_to_one_is_not_called_a_rebase(self):
        stored = [100.0, 101.0, 102.0, 103.0]
        ratio = math.exp(seams.REBASE_MINIMUM * 0.9)
        assert basis_verdict(stored, [x / ratio for x in stored]).basis == DIFFERENT

    def test_the_smallest_rebase_is_just_past_the_minimum(self):
        stored = [100.0, 101.0, 102.0, 103.0]
        ratio = math.exp(seams.REBASE_MINIMUM * 1.01)
        assert basis_verdict(stored, [x / ratio for x in stored]).basis == REBASED

    def test_two_bars_cannot_tell_a_rebase_from_two_odd_days(self):
        assert basis_verdict([200.0, 202.0], [100.0, 101.0]) == BasisVerdict(UNKNOWN, None, 2)

    def test_bars_that_disagree_without_a_pattern_are_different(self):
        assert basis_verdict([100.0, 202.0, 150.0], [100.0, 101.0, 102.0]) == BasisVerdict(DIFFERENT, None, 3)

    def test_after_hours_closes_beside_official_ones_are_not_a_rebase(self):
        # an extended-hours close differs from the official one by a different amount each day
        official = [344.17, 340.02, 351.40, 348.75, 352.10]
        after_hours = [343.25, 341.10, 351.00, 350.30, 349.95]
        assert basis_verdict(after_hours, official).basis == DIFFERENT

    def test_one_revised_close_in_five_does_not_hide_a_rebase(self):
        stored = [200.0, 202.0, 204.0, 206.0, 208.0]
        source = [100.0, 101.0, 102.0, 103.0, 107.0]          # the last one revised
        verdict = basis_verdict(stored, source)
        assert verdict.basis == REBASED and verdict.ratio == pytest.approx(2.0)

    def test_one_revised_close_in_five_does_not_make_a_series_different(self):
        # QQQ: one stored day 0.45% from the source in a year of equal ones
        stored = [100.0, 101.0, 102.0, 103.0, 104.0]
        source = [100.0, 101.0, 102.0, 103.0, 104.47]
        assert basis_verdict(stored, source).basis == SAME

    def test_with_four_bars_none_may_disagree(self):
        assert basis_verdict([200.0, 202.0, 204.0, 300.0], [100.0, 101.0, 102.0, 103.0]).basis == DIFFERENT
        assert basis_verdict([100.0, 101.0, 102.0, 110.0], [100.0, 101.0, 102.0, 103.0]).basis == DIFFERENT

    def test_two_in_five_is_too_many(self):
        stored = [200.0, 202.0, 204.0, 250.0, 260.0]
        assert basis_verdict(stored, [100.0, 101.0, 102.0, 103.0, 104.0]).basis == DIFFERENT

    def test_an_even_number_of_bars_takes_the_middle_pair(self):
        stored = [300.0, 303.0, 306.0, 309.0, 312.0, 315.0]
        verdict = basis_verdict(stored, [x / 3 for x in stored])
        assert verdict.basis == REBASED and verdict.ratio == pytest.approx(3.0)

    @pytest.mark.parametrize('bad', [float('nan'), float('inf'), 0.0, -5.0])
    def test_a_close_that_is_not_a_price_is_not_compared(self, bad):
        assert basis_verdict([bad, 10.0], [10.0, 10.0]) == BasisVerdict(SAME, None, 1)
        assert basis_verdict([10.0, 10.0], [bad, 10.0]) == BasisVerdict(SAME, None, 1)
        assert basis_verdict([bad], [10.0]) == BasisVerdict(UNKNOWN, None, 0)

    def test_a_quotient_that_underflows_or_overflows_is_not_compared(self):
        assert basis_verdict([1e-308, 5.0], [1e308, 5.0]) == BasisVerdict(SAME, None, 1)
        assert basis_verdict([1e308, 5.0], [1e-308, 5.0]) == BasisVerdict(SAME, None, 1)

    def test_nothing_to_compare_is_unknown(self):
        assert basis_verdict([], []) == BasisVerdict(UNKNOWN, None, 0)

    def test_the_two_sequences_must_be_the_same_bars(self):
        import deal
        with pytest.raises(deal.PreContractError):
            basis_verdict([1.0, 2.0], [1.0])

    @settings(max_examples=300, deadline=None)
    @given(closes=st.lists(st.floats(min_value=0.01, max_value=1e6), min_size=3, max_size=40),
           ratio=st.floats(min_value=0.02, max_value=50.0))
    def test_any_history_times_one_ratio_is_a_rebase_or_the_same(self, closes, ratio):
        verdict = basis_verdict([close * ratio for close in closes], closes)
        if abs(math.log(ratio)) <= seams.TOLERANCE * 0.999:
            assert verdict.basis == SAME
        elif abs(math.log(ratio)) >= seams.REBASE_MINIMUM * 1.001:
            assert verdict.basis == REBASED
            assert verdict.ratio == pytest.approx(ratio, rel=1e-6)
        else:
            assert verdict.basis in (SAME, DIFFERENT, REBASED)

    @settings(max_examples=300, deadline=None)
    @given(pairs=st.lists(st.tuples(st.floats(allow_nan=True, allow_infinity=True),
                                    st.floats(allow_nan=True, allow_infinity=True)), max_size=30))
    def test_it_answers_for_any_numbers(self, pairs):
        verdict = basis_verdict([a for a, _ in pairs], [b for _, b in pairs])
        assert verdict.basis in (SAME, REBASED, DIFFERENT, UNKNOWN)
        assert (verdict.ratio is not None) == (verdict.basis == REBASED)
        assert 0 <= verdict.compared <= len(pairs)


# ---------------------------------------------------------------------------
# the fetch
# ---------------------------------------------------------------------------

def _daily(first, last, price=100.0, step=0.5, scale=1.0, tz=NY, skip=()):
    """Weekday daily bars keyed at the venue's midnight; close ramps so every
    day is its own value."""
    days = [day for day in pd.bdate_range(first, last) if str(day.date()) not in skip]
    index = pd.DatetimeIndex([pd.Timestamp(day.date(), tz=tz) for day in days], name='date')
    base = pd.Series([price + step * (day.toordinal() - pd.Timestamp(first).toordinal()) for day in days],
                     index=index) * scale
    return pd.DataFrame({'open': base, 'high': base * 1.01, 'low': base * 0.99, 'close': base,
                         'volume': 1e6}, index=index)


def _at(day, hour=0, tz=NY):
    return pd.Timestamp(f'{day} {hour:02d}:00', tz=tz).to_pydatetime()


class _World:
    """A store and a source. ``source`` is the history the vendor serves today
    (one basis throughout); ``stored`` is what earlier runs wrote."""

    def __init__(self, stored, source):
        self.stored, self.source = stored, source
        self.requests = []

    def fetch(self, start, end):
        self.requests.append((pd.Timestamp(start), pd.Timestamp(end)))
        index = self.source.index
        return self.source.loc[(index >= pd.Timestamp(start)) & (index <= pd.Timestamp(end))]

    def read_stored(self, start, end):
        index = self.stored.index
        return self.stored.loc[(index >= pd.Timestamp(start)) & (index <= pd.Timestamp(end))]

    def first_stored(self):
        return self.stored.index.min().to_pydatetime() if len(self.stored) else None

    def run(self, start, end, *, intraday=False, now=None, repair_command=''):
        return fetch_consistent(
            fetch=self.fetch, read_stored=self.read_stored, first_stored=self.first_stored,
            start=_at(start), end=_at(end, 23), now=now or _at(end, 23),
            intraday=intraday, label='MNST (1 day)', repair_command=repair_command)


FIRST, LAST_STORED, NEW_FROM, NEW_TO = '2026-06-01', '2026-08-07', '2026-08-10', '2026-08-12'


class TestAnOrdinaryIncrementalFetch:
    def _world(self):
        source = _daily(FIRST, NEW_TO)
        return _World(source.loc[:pd.Timestamp(LAST_STORED, tz=NY)], source)

    def test_only_the_missing_sessions_are_returned(self):
        world = self._world()
        got = world.run(NEW_FROM, NEW_TO)
        assert [str(stamp.date()) for stamp in got.frame.index] == ['2026-08-10', '2026-08-11', '2026-08-12']
        assert got.verdict.basis == SAME and not got.rebuilt and got.note == ''

    def test_the_request_reaches_back_over_stored_sessions_and_is_one_request(self):
        world = self._world()
        got = world.run(NEW_FROM, NEW_TO)
        assert len(world.requests) == 1
        start, end = world.requests[0]
        assert start == pd.Timestamp(_at(NEW_FROM)) - pd.Timedelta(days=seams.OVERLAP_DAYS)
        assert end == pd.Timestamp(_at(NEW_TO, 23))                      # nothing stored after: not widened
        assert got.verdict.compared == 6                                 # 07-31 .. 08-07

    def test_a_first_download_asks_for_exactly_the_window(self):
        source = _daily(FIRST, NEW_TO)
        world = _World(source.iloc[0:0], source)
        got = world.run(FIRST, NEW_TO)
        assert world.requests == [(pd.Timestamp(_at(FIRST)), pd.Timestamp(_at(NEW_TO, 23)))]
        assert len(got.frame) == len(source) and got.verdict == BasisVerdict(UNKNOWN, None, 0)

    def test_a_gap_is_checked_against_the_bars_on_both_sides(self):
        source = _daily(FIRST, '2026-09-30')
        stored = source.drop(source.loc[pd.Timestamp('2026-08-10', tz=NY):pd.Timestamp('2026-08-12', tz=NY)].index)
        world = _World(stored, source)
        got = world.run(NEW_FROM, NEW_TO, now=_at('2026-10-01'))
        start, end = world.requests[0]
        assert start == pd.Timestamp(_at(NEW_FROM)) - pd.Timedelta(days=10)
        assert end == pd.Timestamp(_at(NEW_TO, 23)) + pd.Timedelta(days=10)
        assert len(got.frame) == 3 and got.verdict.basis == SAME
        assert got.verdict.compared == 6 + 7

    def test_the_request_is_never_widened_past_now(self):
        source = _daily(FIRST, '2026-09-30')
        stored = source.drop(source.loc[pd.Timestamp('2026-08-10', tz=NY):pd.Timestamp('2026-08-12', tz=NY)].index)
        world = _World(stored, source)
        world.run(NEW_FROM, NEW_TO, now=_at('2026-08-14', 12))
        assert world.requests[0][1] == pd.Timestamp(_at('2026-08-14', 12))

    def test_no_data_markers_are_not_compared(self):
        world = self._world()
        world.stored = world.stored.copy()
        world.stored.loc[pd.Timestamp('2026-08-06', tz=NY), ['open', 'high', 'low', 'close']] = float('nan')
        got = world.run(NEW_FROM, NEW_TO)
        assert got.verdict == BasisVerdict(SAME, None, 5)

    def test_an_empty_answer_is_an_empty_frame(self):
        world = self._world()
        world.source = world.source.iloc[0:0]
        got = world.run(NEW_FROM, NEW_TO)
        assert len(got.frame) == 0 and got.verdict.basis == UNKNOWN

    def test_a_window_the_source_has_nothing_for_yet_is_empty_not_the_overlap(self):
        # the nightly case: the newest session is not published; the overlap rows are not for writing
        source = _daily(FIRST, LAST_STORED)
        world = _World(source, source)
        got = world.run(NEW_FROM, NEW_TO)
        assert len(got.frame) == 0 and got.verdict.basis == SAME

    def test_an_error_from_the_source_is_the_callers(self):
        world = self._world()

        def broken(start, end):
            raise RuntimeError('429 rate limited')

        world.fetch = broken
        with pytest.raises(RuntimeError, match='429'):
            world.run(NEW_FROM, NEW_TO)

    def test_naive_instants_are_refused(self):
        world = self._world()
        with pytest.raises(ValueError, match='timezone-aware'):
            fetch_consistent(fetch=world.fetch, read_stored=world.read_stored, first_stored=world.first_stored,
                             start=dt.datetime(2026, 8, 10), end=_at(NEW_TO), now=_at(NEW_TO),
                             intraday=False, label='x')


class TestBarsThatDisagreeWithoutAPattern:
    def _world(self):
        source = _daily(FIRST, NEW_TO)
        stored = source.loc[:pd.Timestamp(LAST_STORED, tz=NY)].copy()
        noise = [1.004, 0.991, 1.012, 0.997, 1.008, 0.985]
        stored.iloc[-6:, stored.columns.get_loc('close')] = stored['close'].iloc[-6:].to_numpy() * noise
        return _World(stored, source)

    def test_the_new_sessions_are_written_and_the_disagreement_is_said(self):
        got = self._world().run(NEW_FROM, NEW_TO)
        assert len(got.frame) == 3 and not got.rebuilt
        assert got.verdict.basis == DIFFERENT
        assert got.note == ('MNST (1 day): 6 stored bars beside this window differ from the source, '
                            'not by one ratio (a revised close, or bars from another source)')


class TestAStoredHistoryOnAnotherBasis:
    """The store holds June..7 August fetched BEFORE a 2:1 split; the source
    now serves the whole history halved."""

    def _world(self, **stored_kw):
        source = _daily(FIRST, NEW_TO)
        stored = _daily(FIRST, LAST_STORED, scale=2.0, **stored_kw)
        return _World(stored, source)

    def test_the_whole_stored_range_is_fetched_again(self):
        world = self._world()
        got = world.run(NEW_FROM, NEW_TO)
        assert got.rebuilt and got.verdict.basis == REBASED
        assert got.verdict.ratio == pytest.approx(2.0)
        assert got.frame.index.min() == pd.Timestamp(FIRST, tz=NY)
        assert got.frame.index.max() == pd.Timestamp(NEW_TO, tz=NY)
        assert len(got.frame) == len(world.source)

    def test_written_over_the_store_it_leaves_one_basis(self):
        world = self._world()
        got = world.run(NEW_FROM, NEW_TO)
        after = got.frame.combine_first(world.stored)            # the store replaces incoming keys
        moves = after['close'].pct_change().abs().dropna()
        assert moves.max() < 0.05
        assert after['close'].equals(world.source['close'])

    def test_it_says_what_it_found_and_did(self):
        got = self._world().run(NEW_FROM, NEW_TO)
        assert got.note == (
            'MNST (1 day): the stored history is on another basis than the source '
            '(stored / source = 2 on 6 bars beside this window): re-downloaded the whole stored range, '
            f'{len(got.frame)} bars from 2026-06-01')

    def test_the_second_request_starts_before_the_first_stored_bar(self):
        world = self._world()
        world.run(NEW_FROM, NEW_TO)
        assert len(world.requests) == 2
        assert world.requests[1][0] == pd.Timestamp(FIRST, tz=NY) - pd.Timedelta(days=1)
        assert world.requests[1][1] == pd.Timestamp(_at(NEW_TO, 23))

    def test_a_store_that_cannot_say_where_it_starts_is_not_rebuilt_from_the_overlap(self):
        # that would leave June and July on the old basis and move the seam
        world = self._world()
        world.first_stored = lambda: None
        with pytest.raises(AdjustmentSeam, match='could not say where its history starts. Nothing written.'):
            world.run(NEW_FROM, NEW_TO)
        assert len(world.requests) == 1

    def test_a_source_whose_history_starts_later_than_the_store_stops_it(self):
        world = self._world()
        world.source = world.source.loc[pd.Timestamp('2026-07-01', tz=NY):]
        with pytest.raises(AdjustmentSeam, match=r'22 stored bar\(s\) the source no longer returns would stay '
                                                 r'on the old basis \(first 2026-06-01, last 2026-06-30\)'):
            world.run(NEW_FROM, NEW_TO)

    def test_a_backfill_before_old_basis_bars_is_caught_too(self):
        # the store holds only August, on the old basis; a longer window now fills June and July
        source = _daily(FIRST, '2026-08-31')
        stored = _daily('2026-08-03', '2026-08-31', scale=2.0)
        stored.index = source.loc[pd.Timestamp('2026-08-03', tz=NY):].index
        stored['close'] = source['close'].loc[stored.index].to_numpy() * 2.0
        world = _World(stored, source)
        got = world.run(FIRST, '2026-07-31', now=_at('2026-09-01'))
        assert got.rebuilt and got.verdict.ratio == pytest.approx(2.0)
        assert got.frame.index.max() >= pd.Timestamp('2026-08-10', tz=NY)

    def test_a_stored_day_the_source_lacks_in_the_old_stretch_stops_it(self):
        world = self._world()
        world.source = world.source.drop(pd.Timestamp('2026-07-03', tz=NY))      # the vendor has no such day
        with pytest.raises(AdjustmentSeam) as refused:
            world.run(NEW_FROM, NEW_TO)
        assert str(refused.value) == (
            'MNST (1 day): the stored history is on another basis than the source '
            '(stored / source = 2 on 6 bars beside this window); 1 stored bar(s) the source no longer '
            'returns would stay on the old basis (first 2026-07-03, last 2026-07-03). Nothing written.')

    def test_a_stored_day_the_source_lacks_on_the_current_basis_does_not(self):
        # MNST 2026-08-10: TwelveData returns no bar; the stored one came from a later fetch
        source = _daily(FIRST, '2026-09-30')
        old = _daily(FIRST, '2026-07-28', scale=2.0)
        current = source.loc[pd.Timestamp('2026-07-29', tz=NY):pd.Timestamp('2026-09-25', tz=NY)]
        stored = pd.concat([old, current])
        world = _World(stored, source.drop(pd.Timestamp('2026-08-10', tz=NY)))
        # a gap in the OLD stretch is fetched: the bars beside it are on the old basis
        world.stored = stored.drop(stored.loc[pd.Timestamp('2026-07-01', tz=NY):pd.Timestamp('2026-07-02', tz=NY)].index)
        got = world.run('2026-07-01', '2026-07-02', now=_at('2026-10-01'))
        assert got.rebuilt
        assert pd.Timestamp('2026-08-10', tz=NY) not in got.frame.index

    def test_a_source_that_returns_nothing_for_the_stored_range_stops_it(self):
        world = self._world()
        real = world.fetch
        calls = []

        def second_is_empty(start, end):
            calls.append(start)
            return real(start, end) if len(calls) == 1 else world.source.iloc[0:0]

        world.fetch = second_is_empty
        with pytest.raises(AdjustmentSeam, match='returned nothing usable for the stored range from 2026-05-31'):
            world.run(NEW_FROM, NEW_TO)

    def test_a_failure_of_the_second_request_is_the_callers_and_nothing_is_returned(self):
        world = self._world()
        real = world.fetch
        calls = []

        def second_fails(start, end):
            calls.append(start)
            if len(calls) == 2:
                raise TimeoutError('vendor timed out')
            return real(start, end)

        world.fetch = second_fails
        with pytest.raises(TimeoutError):
            world.run(NEW_FROM, NEW_TO)


class TestIntradayBarsAreRefusedNotRebuilt:
    def _minutes(self, days, scale=1.0):
        parts = [pd.date_range(f'{day} 09:30', f'{day} 16:00', freq='1min', inclusive='left', tz=NY)
                 for day in days]
        index = parts[0].append(parts[1:])
        close = (100.0 + pd.Series(range(len(index)), index=index) * 0.001) * scale
        return pd.DataFrame({'open': close, 'high': close, 'low': close, 'close': close, 'volume': 1e3},
                            index=index)

    DAYS = ['2026-08-06', '2026-08-07', '2026-08-10', '2026-08-11']

    def test_a_rebased_intraday_history_writes_nothing_and_names_the_repair(self):
        source = self._minutes(self.DAYS)
        stored = self._minutes(self.DAYS[:2], scale=2.0)
        world = _World(stored, source)
        with pytest.raises(AdjustmentSeam) as refused:
            world.run('2026-08-10', '2026-08-11', intraday=True,
                      repair_command='mmr history twelvedata --symbol MNST --bar_size "1 min" --prev_days {days} --force')
        # the stored range starts 2026-08-06 09:30; the run is at 2026-08-11 23:00
        assert str(refused.value) == (
            'MNST (1 day): the stored history is on another basis than the source '
            '(stored / source = 2 on 780 bars beside this window). Nothing written. Re-download the '
            'stored range: mmr history twelvedata --symbol MNST --bar_size "1 min" --prev_days 7 --force')
        assert len(world.requests) == 1

    def test_the_intraday_overlap_is_short(self):
        source = self._minutes(self.DAYS)
        world = _World(self._minutes(self.DAYS[:2]), source)
        got = world.run('2026-08-10', '2026-08-11', intraday=True)
        assert world.requests[0][0] == pd.Timestamp(_at('2026-08-10')) - pd.Timedelta(days=seams.INTRADAY_OVERLAP_DAYS)
        assert got.verdict.basis == SAME and len(got.frame) == 780

    def test_without_a_command_it_still_says_what_to_do(self):
        world = _World(self._minutes(self.DAYS[:2], scale=2.0), self._minutes(self.DAYS))
        with pytest.raises(AdjustmentSeam, match='the history command for this source with --force, '
                                                 'over the whole stored range'):
            world.run('2026-08-10', '2026-08-11', intraday=True)

    def test_a_store_that_cannot_say_where_it_starts_gets_no_made_up_day_count(self):
        world = _World(self._minutes(self.DAYS[:2], scale=2.0), self._minutes(self.DAYS))
        world.first_stored = lambda: None
        with pytest.raises(AdjustmentSeam) as refused:
            world.run('2026-08-10', '2026-08-11', intraday=True, repair_command='mmr history x --prev_days {days}')
        assert '{days}' not in str(refused.value) and 'over the whole stored range' in str(refused.value)


class TestWhatIsStoredInsideTheWindowIsNotEvidence:
    """A forced re-download replaces the window; so does a window fetched whole
    for want of a calendar. Only bars that will REMAIN can be left on another
    basis."""

    def test_a_forced_download_of_the_whole_stored_range_goes_through(self):
        # this is the repair itself: it must not be refused for what it repairs
        source = _daily(FIRST, NEW_TO)
        world = _World(_daily(FIRST, LAST_STORED, scale=2.0), source)
        got = world.run('2026-05-25', NEW_TO)
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0) and not got.rebuilt
        assert len(got.frame) == len(source) and len(world.requests) == 1

    def test_a_forced_download_of_a_shorter_window_is_caught(self):
        # "a shorter window only moves the seam": July is replaced, June would stay
        source = _daily(FIRST, NEW_TO)
        world = _World(_daily(FIRST, LAST_STORED, scale=2.0), source)
        got = world.run('2026-07-01', NEW_TO)
        assert got.rebuilt and got.frame.index.min() == pd.Timestamp(FIRST, tz=NY)

    def test_old_basis_bars_inside_the_window_with_current_ones_beside_it_are_just_replaced(self):
        source = _daily(FIRST, NEW_TO)
        stored = source.loc[:pd.Timestamp(LAST_STORED, tz=NY)].copy()
        inside = stored.loc[pd.Timestamp('2026-07-06', tz=NY):pd.Timestamp('2026-07-10', tz=NY)].index
        stored.loc[inside, 'close'] = stored.loc[inside, 'close'] * 2.0
        world = _World(stored, source)
        got = world.run('2026-07-06', '2026-07-10', now=_at(NEW_TO))
        assert got.verdict.basis == SAME and len(got.frame) == 5


class TestStoreReaders:
    class _Tick:
        def __init__(self, frame, first):
            self.frame, self.first, self.asked = frame, first, []

        def read(self, contract, date_range=None):
            self.asked.append((contract, date_range.start, date_range.end))
            return self.frame

        def date_summary(self, contract):
            if isinstance(self.first, Exception):
                raise self.first
            return self.first, None

    def test_it_reads_the_series_it_was_given(self):
        frame = _daily(FIRST, LAST_STORED)
        tick = self._Tick(frame, _at(FIRST))
        read_stored, first_stored = seams.store_readers(tick, 4391)
        assert read_stored(_at(FIRST), _at(LAST_STORED)) is frame
        assert tick.asked == [(4391, _at(FIRST), _at(LAST_STORED))]
        assert first_stored() == _at(FIRST)

    def test_a_first_bar_with_no_timezone_is_read_as_utc(self):
        _, first_stored = seams.store_readers(self._Tick(None, dt.datetime(2026, 6, 1)), 1)
        assert first_stored() == dt.datetime(2026, 6, 1, tzinfo=UTC)

    @pytest.mark.parametrize('first', [None, dt.datetime(1970, 1, 1, tzinfo=UTC), RuntimeError('locked')])
    def test_a_store_that_cannot_say_answers_none(self, first):
        _, first_stored = seams.store_readers(self._Tick(None, first), 1)
        assert first_stored() is None

    def test_which_bar_sizes_are_instants(self):
        from trader.objects import BarSize
        assert [seams.is_intraday(size) for size in (BarSize.Mins1, BarSize.Hours1, BarSize.Hours8)] == [True] * 3
        assert [seams.is_intraday(size) for size in (BarSize.Days1, BarSize.Weeks1, BarSize.Months1)] == [False] * 3


class TestFramesThatCannotBeLinedUp:
    def test_a_source_frame_with_no_timezone_is_fetched_as_asked_and_not_judged(self):
        source = _daily(FIRST, NEW_TO)
        world = _World(source.loc[:pd.Timestamp(LAST_STORED, tz=NY)], source)
        real = world.fetch

        def naive(start, end):
            frame = real(start, end)
            return frame.set_axis(frame.index.tz_localize(None))

        world.fetch = naive
        got = world.run(NEW_FROM, NEW_TO)
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0)
        assert len(world.requests) == 2 and world.requests[1][0] == pd.Timestamp(_at(NEW_FROM))
        assert len(got.frame) == 3

    def test_a_store_with_no_timezone_is_not_judged(self):
        source = _daily(FIRST, NEW_TO)
        stored = source.loc[:pd.Timestamp(LAST_STORED, tz=NY)]
        world = _World(stored.set_axis(stored.index.tz_localize(None)), source)
        world.read_stored = lambda start, end: world.stored
        got = world.run(NEW_FROM, NEW_TO)
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0) and len(got.frame) == 3
        assert world.requests == [(pd.Timestamp(_at(NEW_FROM)), pd.Timestamp(_at(NEW_TO, 23)))]

    def test_a_frame_without_closes_has_nothing_to_compare(self):
        source = _daily(FIRST, NEW_TO)
        world = _World(source.loc[:pd.Timestamp(LAST_STORED, tz=NY)].drop(columns=['close']), source)
        got = world.run(NEW_FROM, NEW_TO)
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0) and len(got.frame) == 3
