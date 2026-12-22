"""TwelveData writes the day's running total into single one-minute bars.

F 2026-12-21, 10:55: 13,403,242 shares; the minutes since 09:30 add up to
13,295,663. The rule is ``trader/data/running_total.py``; the TwelveData worker
applies it to the one-minute bars it returns.
"""

from __future__ import annotations

import datetime as dt
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from trader.data.running_total import CLOSE, FEWEST_TRADED_MINUTES, OPEN, is_running_total, own_volume, own_volumes
from trader.listeners.twelvedata_history import TwelveDataHistoryWorker
from trader.objects import BarSize

NY = 'America/New_York'


class TestTheRule:
    # symbol, minute's bar, sum of the minutes before it, usual minute: the vendor's own figures,
    # each compared with another vendor's bar of the same minute
    TOTALS = [
        ('DIS 2026-12-04 10:00', 851_046, 843_330, 12_006), ('F 2026-12-21 10:55', 13_403_242, 13_295_663, 90_000),
        ('XLB 2026-11-12 14:35', 6_058_803, 6_050_518, 11_007), ('FPS 2026-12-21 14:17', 4_226_385, 4_204_184, 8_818),
        ('NUE 2026-10-28 12:19', 566_467, 567_426, 2_783), ('UPS 2026-11-16 10:26', 1_179_957, 1_188_148, 6_851),
    ]
    TRADES = [
        ('KR 2026-09-29 09:37', 565_930, 462_492, 10_980), ('MTB 2026-08-25 09:41', 32_968, 26_202, 851),
        ('CCJ 2026-12-04 12:22', 1_001_234, 872_767, 2_902), ('DASH 2026-12-04 09:36', 287_300, 66_416, 2_789),
        ('OPEN 2026-11-11 15:07', 8_799_714, 14_287_494, 19_281), ('GWW 2026-10-20 09:57', 4_597, 5_619, 215),
    ]

    @pytest.mark.parametrize('what, volume, before, usual', TOTALS, ids=[row[0] for row in TOTALS])
    def test_the_measured_totals(self, what, volume, before, usual):
        assert is_running_total(volume, before, usual, False)

    @pytest.mark.parametrize('what, volume, before, usual', TRADES, ids=[row[0] for row in TRADES])
    def test_a_large_trade_another_vendor_has_too_is_kept(self, what, volume, before, usual):
        assert not is_running_total(volume, before, usual, False)

    def test_the_bar_after_the_close_holds_the_closing_auction_as_well(self):
        assert is_running_total(12_801_034, 6_611_550, 10_774, True)           # ACN 2026-12-18 16:00
        assert not is_running_total(12_801_034, 6_611_550, 10_774, False)
        assert not is_running_total(6_189_484, 6_611_550, 10_774, True)        # an auction by itself

    def test_the_first_minutes_are_never_judged(self):
        assert not is_running_total(500_000, 480_000, 30_000, False)
        assert not is_running_total(500_000, 0, 1_000, True)

    def test_the_edges(self):
        assert is_running_total(100_500, 100_000, 100, False)
        assert not is_running_total(100_501, 100_000, 100, False)
        assert is_running_total(99_000, 100_000, 100, False)
        assert not is_running_total(98_999, 100_000, 100, False)
        assert is_running_total(2_000, 2_000, 100, False)
        assert not is_running_total(1_999, 1_999, 100, False)
        assert not is_running_total(5, 5, 0, False)

    def test_own_volume(self):
        assert own_volume(851_046, 843_330) == 7_716
        assert own_volume(566_467, 567_426) == 0


def _day(seed: int, size: int = 390) -> list:
    return [float(v) for v in np.random.default_rng(seed).integers(500, 1_500, size)]


class TestADay:
    MINUTES = list(range(OPEN, CLOSE))

    @settings(max_examples=60, deadline=None)
    @given(seed=st.integers(0, 10_000), places=st.sets(st.integers(45, 389), max_size=12))
    def test_totals_written_into_a_day_are_taken_out_again(self, seed, places):
        true = _day(seed)
        reported = [sum(true[:i + 1]) if i in places else v for i, v in enumerate(true)]
        found = own_volumes(self.MINUTES, reported)
        assert set(found) == places
        assert all(found[i] == pytest.approx(true[i]) for i in places)

    @settings(max_examples=60, deadline=None)
    @given(seed=st.integers(0, 10_000))
    def test_a_day_without_one_is_left_alone(self, seed):
        assert own_volumes(self.MINUTES, _day(seed)) == {}

    def test_what_came_before_the_open_is_not_part_of_the_total(self):
        true = _day(1)
        reported = [9_000.0] * 30 + true
        reported[30 + 200] = sum(true[:201])
        found = own_volumes(list(range(OPEN - 30, CLOSE)), reported)
        assert found == {230: pytest.approx(true[200])}

    def test_the_total_after_the_close(self):
        true = _day(2)
        found = own_volumes(self.MINUTES + [CLOSE + 2, CLOSE + 3], true + [sum(true) + 80_000, 200.0])
        assert found == {390: pytest.approx(80_000)}

    def test_a_day_with_few_trades_is_not_judged(self):
        true = _day(3, FEWEST_TRADED_MINUTES - 2) + [0.0] * 50
        assert own_volumes(self.MINUTES[:len(true) + 1], true + [sum(true)]) == {}

    def test_a_missing_volume_is_nothing_traded(self):
        true = _day(4)
        reported = list(true)
        reported[60], reported[300] = float('nan'), sum(true[:301]) - true[60]
        assert own_volumes(self.MINUTES, reported) == {300: pytest.approx(true[300])}


def _bars(volumes, start='2026-12-21 09:30', freq='1min'):
    index = pd.date_range(start, periods=len(volumes), freq=freq, tz=NY, name='datetime')
    return pd.DataFrame({'open': 12.0, 'high': 12.1, 'low': 11.9, 'close': 12.0, 'volume': volumes}, index=index)


def _download(frame, bar_size=BarSize.Mins1):
    worker = TwelveDataHistoryWorker(twelvedata_api_key='test')
    worker.client = MagicMock()

    def time_series(**asked):
        start, end = (pd.Timestamp(asked[key]).tz_localize(NY) for key in ('start_date', 'end_date'))
        return MagicMock(as_pandas=lambda: frame[(frame.index >= start) & (frame.index <= end)])

    worker.client.time_series.side_effect = time_series
    return worker.get_history('F', bar_size, dt.datetime(2026, 12, 21), dt.datetime(2026, 12, 23), timezone=NY)


class TestTheWorker:
    def test_each_day_is_judged_by_itself(self):
        first, second = _day(5), _day(6)
        reported = [list(first), list(second)]
        reported[0][85], reported[0][166] = sum(first[:86]), sum(first[:167])
        reported[1][100] = sum(second[:101])
        got = _download(pd.concat([_bars(reported[0]), _bars(reported[1], '2026-12-22 09:30')]))
        assert got['volume'].tolist() == pytest.approx(first + second)
        assert (got['close'] == 12.0).all()

    def test_a_day_that_is_right_comes_back_as_it_was(self):
        assert _download(_bars(_day(7)))['volume'].tolist() == _day(7)

    def test_other_bar_sizes_are_not_judged(self):
        volumes = _day(8, 120)
        volumes[60] = sum(volumes[:61])
        assert _download(_bars(volumes, freq='5min'), BarSize.Mins5)['volume'].tolist() == volumes

    def test_bars_without_a_volume(self):
        got = _download(_bars(_day(9)).drop(columns='volume'))
        assert len(got) == 390
