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

    def stored_span(self):
        if not len(self.stored):
            return None
        return self.stored.index.min().to_pydatetime(), self.stored.index.max().to_pydatetime()

    def run(self, start, end, *, intraday=False, now=None, repair_command=''):
        return self.run_between(_at(start), _at(end, 23), intraday=intraday, now=now or _at(end, 23),
                                repair_command=repair_command)

    def run_between(self, start, end, *, intraday=False, now=None, repair_command=''):
        return fetch_consistent(
            fetch=self.fetch, read_stored=self.read_stored, stored_span=self.stored_span,
            start=start, end=end, now=now or max(end, _at(NEW_TO, 23)),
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

    @pytest.mark.parametrize('naive', ['start', 'end', 'now'])
    def test_an_instant_with_no_timezone_is_refused(self, naive):
        world = self._world()
        instants = {'start': _at(NEW_FROM), 'end': _at(NEW_TO, 23), 'now': _at(NEW_TO, 23)}
        instants[naive] = instants[naive].replace(tzinfo=None)
        with pytest.raises(ValueError, match='^fetch_consistent needs timezone-aware instants$'):
            fetch_consistent(fetch=world.fetch, read_stored=world.read_stored, stored_span=world.stored_span,
                             intraday=False, label='x', **instants)
        assert world.requests == []

    def test_one_stored_bar_beside_the_window_is_already_something_to_compare(self):
        source = _daily(FIRST, NEW_TO)
        world = _World(source.loc[pd.Timestamp(LAST_STORED, tz=NY):pd.Timestamp(LAST_STORED, tz=NY)], source)
        got = world.run(NEW_FROM, NEW_TO)
        assert got.verdict == BasisVerdict(SAME, None, 1) and len(got.frame) == 3
        assert world.requests[0][0] == pd.Timestamp(_at(NEW_FROM)) - pd.Timedelta(days=seams.OVERLAP_DAYS)

    def test_a_source_that_answers_none_is_an_empty_frame(self):
        world = self._world()
        world.fetch = lambda start, end: None
        got = world.run(NEW_FROM, NEW_TO)
        assert isinstance(got.frame, pd.DataFrame) and len(got.frame) == 0
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0)

    def test_a_single_bar_that_is_only_overlap_is_not_returned_for_writing(self):
        # the source has one bar in the widened range, and it is a day the store already has
        source = _daily(FIRST, NEW_TO)
        world = _World(source.loc[:pd.Timestamp(LAST_STORED, tz=NY)],
                       source.loc[pd.Timestamp(LAST_STORED, tz=NY):pd.Timestamp(LAST_STORED, tz=NY)])
        got = world.run(NEW_FROM, NEW_TO)
        assert len(got.frame) == 0 and got.verdict == BasisVerdict(SAME, None, 1)

    def test_an_empty_answer_has_compared_nothing(self):
        world = self._world()
        world.source = world.source.iloc[0:0]
        assert world.run(NEW_FROM, NEW_TO).verdict == BasisVerdict(UNKNOWN, None, 0)

    def test_a_bar_stamped_exactly_at_the_end_of_the_window_is_part_of_it(self):
        world = self._world()
        got = world.run_between(_at(NEW_FROM), _at(NEW_TO, 0))          # midnight: the key of the last daily bar
        assert [str(stamp.date()) for stamp in got.frame.index] == ['2026-08-10', '2026-08-11', '2026-08-12']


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
        world.stored_span = lambda: None
        with pytest.raises(AdjustmentSeam,
                           match='could not say where its history starts and ends. Nothing written.'):
            world.run(NEW_FROM, NEW_TO)
        assert len(world.requests) == 1

    def test_a_gap_in_the_middle_is_rebuilt_to_the_last_stored_bar_not_to_the_overlap(self):
        # Found by a mutation pass, not by a test: the rebuild stopped ten days after the window,
        # so a gap in early July left 13 July .. 7 August on the old basis - a seam, moved.
        source = _daily(FIRST, NEW_TO)
        stored = _daily(FIRST, LAST_STORED, scale=2.0)
        stored = stored.drop(stored.loc[pd.Timestamp('2026-07-01', tz=NY):pd.Timestamp('2026-07-02', tz=NY)].index)
        world = _World(stored, source)
        got = world.run('2026-07-01', '2026-07-02', now=_at('2026-08-13'))
        assert got.rebuilt
        assert got.frame.index.min() == pd.Timestamp(FIRST, tz=NY)
        assert got.frame.index.max() >= pd.Timestamp(LAST_STORED, tz=NY)
        after = got.frame.combine_first(world.stored)
        assert after['close'].pct_change().abs().max() < 0.05
        assert after.loc[:pd.Timestamp(LAST_STORED, tz=NY), 'close'].equals(
            source.loc[:pd.Timestamp(LAST_STORED, tz=NY), 'close'])

    def test_the_rebuild_never_asks_for_the_future(self):
        world = self._world()
        world.run(NEW_FROM, NEW_TO, now=_at(NEW_TO, 23))
        assert world.requests[1][1] == pd.Timestamp(_at(NEW_TO, 23))

    def test_a_stored_day_the_source_lacks_after_the_window_in_the_old_stretch_stops_it(self):
        source = _daily(FIRST, NEW_TO)
        stored = _daily(FIRST, LAST_STORED, scale=2.0)
        stored = stored.drop(stored.loc[pd.Timestamp('2026-07-01', tz=NY):pd.Timestamp('2026-07-02', tz=NY)].index)
        world = _World(stored, source.drop(pd.Timestamp('2026-07-30', tz=NY)))
        with pytest.raises(AdjustmentSeam, match=r'1 stored bar\(s\) the source no longer returns would stay on '
                                                 r'the old basis \(first 2026-07-30, last 2026-07-30\)'):
            world.run('2026-07-01', '2026-07-02', now=_at('2026-08-13'))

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
        assert got.frame.index.max() == pd.Timestamp('2026-08-31', tz=NY)       # the last stored bar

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
        # the rebuild reached past the orphan (so it WAS examined) and does not contain it
        assert got.frame.index.max() >= pd.Timestamp('2026-09-25', tz=NY)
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

    @pytest.mark.parametrize('second', ['none', 'naive'])
    def test_a_second_answer_that_cannot_be_lined_up_stops_it(self, second):
        world = self._world()
        real = world.fetch
        calls = []

        def odd(start, end):
            calls.append(start)
            frame = real(start, end)
            if len(calls) == 1:
                return frame
            return None if second == 'none' else frame.set_axis(frame.index.tz_localize(None))

        world.fetch = odd
        with pytest.raises(AdjustmentSeam, match='returned nothing usable for the stored range'):
            world.run(NEW_FROM, NEW_TO)

    def test_a_second_answer_of_one_bar_is_judged_like_any_other(self):
        # one bar is "usable"; what stops it is everything that bar leaves behind
        world = self._world()
        real = world.fetch
        calls = []

        def one_bar(start, end):
            calls.append(start)
            frame = real(start, end)
            return frame if len(calls) == 1 else frame.iloc[-1:]

        world.fetch = one_bar
        with pytest.raises(AdjustmentSeam, match='would stay on the old basis'):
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
        with pytest.raises(AdjustmentSeam) as refused:
            world.run('2026-08-10', '2026-08-11', intraday=True)
        assert str(refused.value).endswith('Nothing written. Re-download the stored range: the history command '
                                           'for this source with --force, over the whole stored range')

    def test_a_store_that_cannot_say_where_it_starts_gets_no_made_up_day_count(self):
        world = _World(self._minutes(self.DAYS[:2], scale=2.0), self._minutes(self.DAYS))
        world.stored_span = lambda: None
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

    def test_a_stored_bar_stamped_exactly_at_either_edge_is_inside_the_window(self):
        # a daily bar is keyed at midnight, which is where a window starts
        source = _daily(FIRST, NEW_TO)
        stored = _daily(FIRST, LAST_STORED, scale=2.0)
        world = _World(stored, source)
        start = pd.Timestamp(FIRST, tz=NY).to_pydatetime()
        end = pd.Timestamp(LAST_STORED, tz=NY).to_pydatetime()
        got = world.run_between(start, end)
        assert got.verdict == BasisVerdict(UNKNOWN, None, 0) and not got.rebuilt
        assert world.requests == [(pd.Timestamp(start), pd.Timestamp(end))]
        assert len(got.frame) == len(stored)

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
        def __init__(self, frame, span):
            self.frame, self.span, self.asked = frame, span, []

        def read(self, contract, date_range=None):
            self.asked.append((contract, date_range.start, date_range.end))
            return self.frame

        def date_summary(self, contract):
            if isinstance(self.span, Exception):
                raise self.span
            return self.span

    def test_it_reads_the_series_it_was_given(self):
        frame = _daily(FIRST, LAST_STORED)
        tick = self._Tick(frame, (_at(FIRST), _at(LAST_STORED)))
        read_stored, stored_span = seams.store_readers(tick, 4391)
        assert read_stored(_at(FIRST), _at(LAST_STORED)) is frame
        assert tick.asked == [(4391, _at(FIRST), _at(LAST_STORED))]
        assert stored_span() == (_at(FIRST), _at(LAST_STORED))

    def test_instants_with_no_timezone_are_read_as_utc(self):
        _, stored_span = seams.store_readers(
            self._Tick(None, (dt.datetime(2026, 6, 1), dt.datetime(2026, 8, 7))), 1)
        assert stored_span() == (dt.datetime(2026, 6, 1, tzinfo=UTC), dt.datetime(2026, 8, 7, tzinfo=UTC))

    @pytest.mark.parametrize('span', [
        (None, None), (_at(FIRST), None), (None, _at(LAST_STORED)),
        (dt.datetime(1970, 1, 1, tzinfo=UTC), dt.datetime(1970, 1, 1, tzinfo=UTC)),
        RuntimeError('locked'),
    ])
    def test_a_store_that_cannot_say_answers_none(self, span):
        _, stored_span = seams.store_readers(self._Tick(None, span), 1)
        assert stored_span() is None

    def test_a_history_that_starts_in_1971_is_a_history(self):
        span = (dt.datetime(1971, 1, 4, tzinfo=UTC), dt.datetime(2026, 8, 7, tzinfo=UTC))
        _, stored_span = seams.store_readers(self._Tick(None, span), 1)
        assert stored_span() == span

    def test_which_bar_sizes_are_instants(self):
        from trader.objects import BarSize
        assert [seams.is_intraday(size) for size in (BarSize.Mins1, BarSize.Hours1, BarSize.Hours8)] == [True] * 3
        assert [seams.is_intraday(size) for size in (BarSize.Days1, BarSize.Weeks1, BarSize.Months1)] == [False] * 3


class TestTheMiddleOfTheAgreeingBars:
    """A rebase is reported with the MEDIAN ratio. Which bar that is matters
    only in the last digits - and those are the digits a reader compares."""

    def _verdict(self, logs):
        source = [100.0 + n for n in range(len(logs))]
        return basis_verdict([value * math.exp(log) for value, log in zip(source, logs)], source)

    @pytest.mark.parametrize(('logs', 'middle'), [
        ([0.6920, 0.6925, 0.6930, 0.6936, 0.6940], 0.6930),                                    # five: the third
        ([0.6920, 0.6924, 0.6927, 0.6930, 0.6933, 0.6937, 0.6940, 0.6943, 0.6946], 0.6933),    # nine: the fifth
        ([0.6920, 0.6925, 0.6931, 0.6938], (0.6925 + 0.6931) / 2),                             # four: the middle pair
        ([0.6920, 0.6923, 0.6926, 0.6932, 0.6935, 0.6938], (0.6926 + 0.6932) / 2),             # six: the middle pair
    ])
    def test_it_is_the_median(self, logs, middle):
        verdict = self._verdict(list(reversed(logs)))                # not handed over in order
        assert verdict.basis == REBASED
        assert math.log(verdict.ratio) == pytest.approx(middle, abs=1e-9)


class TestWhatIsAVerdict:
    """The contract's own predicate. A contract that accepts anything checks
    nothing."""

    @pytest.mark.parametrize('verdict', [
        BasisVerdict(SAME, None, 3), BasisVerdict(UNKNOWN, None, 0), BasisVerdict(DIFFERENT, None, 7),
        BasisVerdict(REBASED, 2.0, 3), BasisVerdict(REBASED, 0.5, 40),
        BasisVerdict(REBASED, math.exp(seams.REBASE_MINIMUM), 3),
    ])
    def test_these_are(self, verdict):
        assert seams._is_a_verdict(verdict) is True

    @pytest.mark.parametrize('verdict', [
        BasisVerdict('maybe', None, 3),
        BasisVerdict('maybe', None, -1),
        BasisVerdict(SAME, None, -1),
        BasisVerdict(SAME, 2.0, 3),                       # a ratio on a verdict that is not a rebase
        BasisVerdict(REBASED, None, 3),
        BasisVerdict(REBASED, 2.0, seams.MIN_BARS - 1),   # too few bars to say so
        BasisVerdict(REBASED, 1.001, 3),                  # too close to one to be a rebase
        BasisVerdict(REBASED, math.exp(seams.REBASE_MINIMUM * 0.99), 3),
    ])
    def test_these_are_not(self, verdict):
        assert seams._is_a_verdict(verdict) is False


class TestBarsTheSourceNoLongerReturns:
    """``_left_on_the_old_basis``: which stored bars a rebuild would leave
    behind with their old values."""

    DAYS = pd.DatetimeIndex([pd.Timestamp(f'2026-07-{day:02d}', tz='UTC') for day in range(1, 11)])

    def _series(self, values):
        return pd.Series({self.DAYS[position]: value for position, value in values.items()}).sort_index()

    def _left(self, stored, source):
        return seams._left_on_the_old_basis(self._series(stored), self._series(source))

    def test_nothing_missing_nothing_left(self):
        assert self._left({0: 200.0, 1: 202.0}, {0: 100.0, 1: 101.0}) == []

    def test_with_nothing_in_common_every_missing_bar_is_left(self):
        assert self._left({0: 200.0, 1: 202.0}, {5: 100.0}) == [dt.date(2026, 7, 1), dt.date(2026, 7, 2)]

    def test_a_missing_bar_after_a_current_basis_bar_may_stay(self):
        assert self._left({0: 100.0, 1: 100.5}, {0: 100.0}) == []

    def test_a_missing_bar_after_an_old_basis_bar_is_left(self):
        assert self._left({0: 200.0, 1: 201.0}, {0: 100.0}) == [dt.date(2026, 7, 2)]

    def test_it_is_judged_by_the_nearest_earlier_bar(self):
        # old, current, then the orphan: its neighbour is the current one
        assert self._left({0: 200.0, 1: 101.0, 2: 101.5}, {0: 100.0, 1: 101.0}) == []
        # current, old, then the orphan: its neighbour is the old one
        assert self._left({0: 100.0, 1: 202.0, 2: 203.0}, {0: 100.0, 1: 101.0}) == [dt.date(2026, 7, 3)]

    def test_with_no_earlier_bar_it_is_judged_by_the_first_later_one(self):
        assert self._left({0: 200.5, 1: 202.0, 2: 102.0}, {1: 101.0, 2: 102.0}) == [dt.date(2026, 7, 1)]
        assert self._left({0: 100.5, 1: 101.0, 2: 204.0}, {1: 101.0, 2: 102.0}) == []

    def test_a_neighbour_that_is_not_a_price_vouches_for_nothing(self):
        assert self._left({0: 0.0, 1: 100.5}, {0: 100.0}) == [dt.date(2026, 7, 2)]
        assert self._left({0: 100.0, 1: 100.5}, {0: float('inf')}) == [dt.date(2026, 7, 2)]

    def test_every_missing_bar_gets_its_own_neighbour(self):
        stored = {0: 200.0, 1: 201.0, 2: 202.0, 5: 105.0, 6: 105.5}
        source = {0: 100.0, 2: 101.0, 5: 105.0}
        assert self._left(stored, source) == [dt.date(2026, 7, 2)]


class TestReadingClosesOutOfAFrame:
    def _frame(self, values, index=None):
        index = index if index is not None else pd.date_range('2026-07-01', periods=len(values), freq='D', tz=NY)
        return pd.DataFrame({'close': values}, index=index)

    def test_no_frame_is_no_closes(self):
        closes = seams._closes(None)
        assert len(closes) == 0 and str(closes.dtype) == 'float64' and str(closes.index.tz) == 'UTC'

    def test_one_bar_is_one_close(self):
        closes = seams._closes(self._frame([10.0]))
        assert closes.tolist() == [10.0]
        assert closes.index[0] == pd.Timestamp('2026-07-01', tz=NY)

    def test_a_close_that_is_not_a_number_is_left_out(self):
        assert seams._closes(self._frame([10.0, 'n/a', None, 12.0])).tolist() == [10.0, 12.0]

    def test_two_rows_at_one_instant_are_one_bar_and_the_later_row(self):
        stamp = pd.Timestamp('2026-07-01', tz=NY)
        closes = seams._closes(self._frame([10.0, 11.0, 12.0], pd.DatetimeIndex([stamp, stamp, stamp + pd.Timedelta(days=1)])))
        assert closes.tolist() == [11.0, 12.0]

    def test_a_frame_with_no_timezone_cannot_be_compared(self):
        assert seams._closes(self._frame([10.0], pd.DatetimeIndex(['2026-07-01']))) is None
        assert seams._closes(self._frame([10.0], pd.RangeIndex(1))) is None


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
