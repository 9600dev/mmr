"""TwelveData divides the pre-market bars of a split day by the split twice.

They were traded after the split and need no adjustment; the vendor returns
them divided by the factor once more (and their volume multiplied by it), from 04:00
to 09:29 New York, at every bar size that carries extended hours. Measured 2026-12-23
against Massive's bars of the same minutes: exactly the factor, on ten splits;
the same on 37 further splits, forward and reverse, 1.061 to 200.

The rule is ``trader/data/split_morning.py``; the worker applies it to what it
returns, so every download path gets it.
"""

from __future__ import annotations

import datetime as dt
import json
import math
from unittest.mock import MagicMock

import pandas as pd
import pytest
from hypothesis import example, given, settings, strategies as st

from trader.data.adjustment_seams import IncompleteHistoryError
from trader.data.split_morning import SMALLEST_JUMP, divided_twice, opens_apart
from trader.listeners.twelvedata_history import TwelveDataHistoryWorker
from trader.objects import BarSize

NY = 'America/New_York'
PRICES = ['open', 'high', 'low', 'close']


# ---------------------------------------------------------------------------
# the rule
# ---------------------------------------------------------------------------

class TestTheRule:
    # (symbol, last close before 09:30, first open after it, factor): the vendor's own figures
    MEASURED = [
        ('MNST', 23.22, 46.37, 2.0), ('KLAC', 23.87, 237.416, 10.0), ('CVNA', 16.171, 81.03, 5.0),
        ('BKNG', 6.6304, 166.25, 25.0), ('NFLX', 11.08, 110.78, 10.0), ('CRWD', 47.9975, 191.255, 4.0),
        ('SNDK', 11.2562, 89.91, 8.0), ('APH', 40.7, 80.82, 2.0), ('CTVA', 2.111, 14.44, 6.665),
        ('XLY', 59.635, 119.18, 2.0),
    ]

    @pytest.mark.parametrize('symbol, last, first, factor', MEASURED, ids=[row[0] for row in MEASURED])
    def test_the_measured_mornings_were_divided_twice(self, symbol, last, first, factor):
        assert opens_apart(last, first) and divided_twice(last, first, factor)

    @pytest.mark.parametrize('symbol, last, first, factor', MEASURED, ids=[row[0] for row in MEASURED])
    def test_the_same_mornings_multiplied_back_were_not(self, symbol, last, first, factor):
        """What the vendor will return if it ever repairs this: left alone."""
        assert not divided_twice(last * factor, first, factor)

    def test_a_reverse_split_is_divided_twice_the_other_way(self):
        assert divided_twice(1000.0, 200.0, 1 / 5)            # 1-for-5: five times too high
        assert not divided_twice(200.0, 200.0, 1 / 5)

    def test_a_spin_off_of_six_percent_is_recognised(self):
        assert divided_twice(100.0 / 1.061, 100.1, 1.061)      # HON 2025-10-30

    def test_a_real_gap_on_the_day_of_a_large_split_is_not_the_split(self):
        assert opens_apart(100.0, 125.0) and not divided_twice(100.0, 125.0, 2.0)

    def test_a_gap_the_other_way_is_not_the_split(self):
        assert not divided_twice(100.0, 50.0, 2.0)

    def test_an_opening_as_quiet_as_most_is_not_asked_about(self):
        assert not opens_apart(100.0, 100.0 * math.exp(SMALLEST_JUMP * 0.99))
        assert opens_apart(100.0, 100.0 * math.exp(SMALLEST_JUMP * 1.01))
        assert opens_apart(100.0, 100.0 * math.exp(-SMALLEST_JUMP * 1.01))

    def test_a_split_of_one_changes_nothing(self):
        assert not divided_twice(100.0, 200.0, 1.0)

    @settings(max_examples=300, deadline=None)
    @example(price=1.0, factor=1.009765625, gap=0.009765625)   # an ordinary gap as wide as a tiny split
    @given(price=st.floats(0.01, 1e5), factor=st.floats(0.004, 250.0), gap=st.floats(-0.01, 0.01))
    def test_a_right_morning_is_never_touched_and_a_wrong_one_comes_nearer(self, price, factor, gap):
        """Both questions, as the worker asks them: the second alone takes a gap of 1% for a split of 1%."""
        first = price * math.exp(gap)
        assert not (opens_apart(price, first) and divided_twice(price, first, factor))
        last = price / factor
        if opens_apart(last, first) and divided_twice(last, first, factor):
            assert abs(math.log(first / (last * factor))) < abs(math.log(first / last))
        else:
            assert abs(math.log(factor)) < SMALLEST_JUMP + 0.01 + 1e-9      # only a split this small is missed


# ---------------------------------------------------------------------------
# the worker
# ---------------------------------------------------------------------------

def _bars(rows):
    """``(New York time, price)`` as the vendor's frame: open a little under the close."""
    index = pd.DatetimeIndex([pd.Timestamp(when) for when, _ in rows], name='datetime').tz_localize(NY)
    price = pd.Series([value for _, value in rows], index=index, dtype=float)
    return pd.DataFrame({'open': price * 0.999, 'high': price * 1.002, 'low': price * 0.998,
                         'close': price, 'volume': 700.0}, index=index)


# MNST around its 2-for-1 of 2026-08-11, and an ordinary day on each side.
AROUND_THE_SPLIT = [
    ('2026-08-10 08:00', 45.4), ('2026-08-10 09:29', 45.5), ('2026-08-10 09:30', 45.6), ('2026-08-10 19:59', 45.7),
    ('2026-08-11 04:00', 23.27), ('2026-08-11 09:29', 23.22),
    ('2026-08-11 09:30', 46.4), ('2026-08-11 15:59', 45.56), ('2026-08-11 16:30', 45.53),
    ('2026-08-12 08:00', 45.2), ('2026-08-12 09:30', 45.3),
]
TWO_FOR_ONE = {'date': '2026-08-11', 'description': '2-for-1 split', 'ratio': 0.5, 'from_factor': 2, 'to_factor': 1}


class _Vendor:
    """Serves ``rows`` by window like the API (both ends included), and ``splits`` with an EXCLUSIVE end:
    asked for one day from that day to itself it answers an empty list, as measured."""

    def __init__(self, rows, splits=(), split_error=None, refused=()):
        self.frame, self.splits, self.split_error = _bars(rows), list(splits), split_error
        self.refused, self.bar_requests, self.split_requests = set(refused), [], []

    def time_series(self, **asked):
        self.bar_requests.append(asked)
        if len(self.bar_requests) - 1 in self.refused:
            raise RuntimeError('You have run out of API credits for the current minute.')
        start, end = (pd.Timestamp(asked[key]).tz_localize(NY) for key in ('start_date', 'end_date'))
        answer = MagicMock()
        answer.as_pandas.return_value = self.frame[(self.frame.index >= start) & (self.frame.index <= end)]
        return answer

    def get_splits(self, **asked):
        self.split_requests.append(asked)
        if self.split_error is not None:
            raise self.split_error
        answer = MagicMock()
        answer.as_json.return_value = [row for row in self.splits
                                       if asked['start_date'] <= row['date'] < asked['end_date']]
        return answer


def _download(vendor, bar_size=BarSize.Mins1, start='2026-08-10', end='2026-08-12 23:59', ticker='MNST', **options):
    worker = TwelveDataHistoryWorker(twelvedata_api_key='test', **options)
    worker.client = vendor
    return worker.get_history(ticker, bar_size, pd.Timestamp(start).to_pydatetime(),
                              pd.Timestamp(end).to_pydatetime(), timezone=NY)


def _raw(vendor):
    return vendor.frame[PRICES]


MORNING = slice('2026-08-11 04:00', '2026-08-11 09:29')


class TestTheWorker:
    @pytest.mark.parametrize('bar_size', [BarSize.Mins1, BarSize.Mins5, BarSize.Mins15, BarSize.Mins30], ids=str)
    def test_the_morning_of_a_split_is_put_back(self, bar_size):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE])
        got = _download(vendor, bar_size)[PRICES]
        expected = _raw(vendor).copy()
        expected.loc[MORNING] *= 2
        assert expected['close'].max() < 50                    # one price scale from end to end
        pd.testing.assert_frame_equal(got, expected, check_names=False, check_freq=False)

    def test_the_volume_was_multiplied_twice_and_is_put_back(self):
        got = _download(_Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE]))['volume']
        assert got.loc[MORNING].tolist() == [350.0, 350.0]
        assert (got.drop(got.loc[MORNING].index) == 700.0).all()

    def test_figures_that_arrive_as_text_are_put_back(self):
        """As the vendor sends them: whole volumes become an integer column, which takes no fraction."""
        vendor = _Vendor(AROUND_THE_SPLIT, [{**TWO_FOR_ONE, 'from_factor': 6665, 'to_factor': 1000}])
        vendor.frame = pd.DataFrame({name: ['{:.0f}'.format(value) for value in column]
                                     for name, column in vendor.frame.items()}, index=vendor.frame.index)
        vendor.frame.loc[AROUND_THE_SPLIT[5][0], PRICES] = '7'
        got = _download(vendor).loc[MORNING]
        assert got['volume'].tolist() == pytest.approx([700 / 6.665] * 2)
        assert got['close'].tolist() == pytest.approx([23 * 6.665, 7 * 6.665])

    def test_bars_that_carry_no_volume_are_put_back(self):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE])
        vendor.frame = vendor.frame.drop(columns='volume')
        assert _download(vendor).loc[MORNING, 'close'].tolist() == pytest.approx([46.54, 46.44])

    def test_a_reverse_split(self):
        rows = [('2025-11-19 15:59', 70.0), ('2025-11-20 09:29', 350.5), ('2025-11-20 09:30', 70.2)]
        vendor = _Vendor(rows, [{'date': '2025-11-20', 'from_factor': 1, 'to_factor': 5}])
        got = _download(vendor, start='2025-11-19', end='2025-11-20 23:59', ticker='SQQQ')
        assert got['close'].tolist() == pytest.approx([70.0, 70.1, 70.2])

    def test_a_morning_that_is_right_is_not_asked_about(self):
        rows = [(when, price * 2 if '2026-08-11 0' in when and '09:30' not in when else price)
                for when, price in AROUND_THE_SPLIT]
        vendor = _Vendor(rows, [TWO_FOR_ONE])
        pd.testing.assert_frame_equal(_download(vendor)[PRICES], _raw(vendor), check_names=False, check_freq=False)
        assert vendor.split_requests == []                     # 20 credits of 610 a minute each

    def test_a_real_gap_at_the_open_is_kept(self):
        rows = [('2026-06-01 09:29', 100.0), ('2026-06-01 09:30', 131.0), ('2026-06-01 10:00', 130.0)]
        vendor = _Vendor(rows)
        got = _download(vendor, start='2026-06-01', end='2026-06-01 23:59')
        assert got['close'].tolist() == [100.0, 131.0, 130.0]
        assert len(vendor.split_requests) == 1

    def test_one_question_covers_every_day_that_opened_apart(self):
        rows = AROUND_THE_SPLIT + [('2026-10-05 09:29', 50.0), ('2026-10-05 09:30', 60.0)]
        vendor = _Vendor(rows, [TWO_FOR_ONE])
        got = _download(vendor, end='2026-10-06')
        assert [(ask['symbol'], ask['start_date'], ask['end_date']) for ask in vendor.split_requests] \
            == [('MNST', '2026-08-11', '2026-10-06')]          # the vendor's end is exclusive
        assert got.loc[MORNING, 'close'].tolist() == pytest.approx([46.54, 46.44])
        assert got.at[pd.Timestamp('2026-10-05 09:29', tz=NY), 'close'] == 50.0

    def test_the_vendors_spelling_of_the_ticker_is_asked(self):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE])
        _download(vendor, ticker='BRK B')
        assert vendor.split_requests[0]['symbol'] == 'BRK.B'

    def test_a_day_with_no_regular_session_bar_is_not_judged(self):
        """Nothing after 09:30 to compare with: an evening bar is not the open."""
        vendor = _Vendor([('2026-08-11 09:29', 23.22), ('2026-08-11 16:30', 45.5)], [TWO_FOR_ONE])
        assert _download(vendor)['close'].tolist() == [23.22, 45.5]
        assert vendor.split_requests == []

    def test_a_frame_in_another_timezone_is_judged_by_new_york_time(self):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE])
        worker = TwelveDataHistoryWorker(twelvedata_api_key='test')
        worker.client = vendor
        got = worker.get_history('MNST', BarSize.Mins1, dt.datetime(2026, 8, 10), dt.datetime(2026, 8, 13),
                                 timezone='America/Chicago')
        assert got.tz_convert(NY).loc[MORNING, 'close'].tolist() == pytest.approx([46.54, 46.44])

    @pytest.mark.parametrize('bar_size', [BarSize.Hours1, BarSize.Days1], ids=str)
    def test_bars_without_a_morning_are_never_asked_about(self, bar_size):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE])
        _download(vendor, bar_size)
        assert vendor.split_requests == []


    def test_a_listed_split_that_does_not_explain_the_gap_is_said_and_nothing_is_changed(self, caplog):
        rows = [('2026-08-11 09:29', 100.0), ('2026-08-11 09:30', 120.0)]
        vendor = _Vendor(rows, [TWO_FOR_ONE])
        with caplog.at_level('WARNING', logger='twelvedata_history'):
            got = _download(vendor)
        assert got['close'].tolist() == [100.0, 120.0]
        assert 'a split of 2 is listed for this day' in caplog.text

    @pytest.mark.parametrize('nothing', [float('nan'), 0.0], ids=str)
    def test_a_bar_without_a_price_is_not_the_last_one(self, nothing):
        rows = AROUND_THE_SPLIT[:5] + [('2026-08-11 09:20', 23.22), ('2026-08-11 09:29', nothing)] + AROUND_THE_SPLIT[6:]
        got = _download(_Vendor(rows, [TWO_FOR_ONE]))
        assert got.at[pd.Timestamp('2026-08-11 09:20', tz=NY), 'close'] == pytest.approx(46.44)


class TestWhenTheSplitsCannotBeRead:
    """A morning that may be wrong is not stored as if it were right, and its day stays MISSING: the next refresh
    asks for it again. The other days are here, as with a request for bars that failed."""

    REFUSAL = RuntimeError('You have run out of API credits for the current minute.')

    def test_the_days_in_question_are_left_out_and_named(self):
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE], split_error=self.REFUSAL)
        with pytest.raises(IncompleteHistoryError) as raised:
            _download(vendor)
        assert str(raised.value) == (
            'the splits of MNST could not be read, so the days that opened far from their pre-market are left out '
            '(2026-08-11): You have run out of API credits for the current minute.')
        days = sorted({str(stamp.date()) for stamp in raised.value.frame.index})
        assert days == ['2026-08-10', '2026-08-12'] and len(raised.value.frame) == 6

    @pytest.mark.parametrize('answer', [{'status': 'error', 'message': 'no'}, {}, '', None, 'x',
                                        [{'date': '2026-08-11'}],
                                        [{**TWO_FOR_ONE, 'to_factor': 0}],
                                        [{**TWO_FOR_ONE, 'from_factor': -2}],
                                        [{**TWO_FOR_ONE, 'from_factor': 'many'}],
                                        [{**TWO_FOR_ONE, 'from_factor': float('nan')}]], ids=json.dumps)
    def test_an_answer_that_is_not_a_split_list_is_not_no_splits(self, answer):
        vendor = _Vendor(AROUND_THE_SPLIT)
        vendor.get_splits = lambda **asked: MagicMock(as_json=lambda: answer)
        with pytest.raises(IncompleteHistoryError, match='the splits of MNST could not be read'):
            _download(vendor)

    def test_a_failed_request_for_bars_is_named_beside_it(self):
        vendor = _Vendor(AROUND_THE_SPLIT + [('2026-08-20 09:30', 45.0)], [TWO_FOR_ONE],
                         split_error=self.REFUSAL, refused={1})
        with pytest.raises(IncompleteHistoryError) as raised:
            _download(vendor, end='2026-08-24')
        assert '1 of 3 requests for MNST failed (2026-08-15 to 2026-08-20)' in str(raised.value)
        assert 'the splits of MNST could not be read' in str(raised.value)

    def test_the_bars_a_failed_download_carries_are_put_back_too(self):
        """They are stored by a refresh: what is wrong in them would stay."""
        vendor = _Vendor(AROUND_THE_SPLIT, [TWO_FOR_ONE], refused={1})
        with pytest.raises(IncompleteHistoryError) as raised:
            _download(vendor, end='2026-08-24')
        assert raised.value.frame.loc[MORNING, 'close'].tolist() == pytest.approx([46.54, 46.44])
