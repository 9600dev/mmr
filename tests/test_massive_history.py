import datetime as dt
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from trader.objects import BarSize


# ---------------------------------------------------------------------------
# TestBarSizeMapping
# ---------------------------------------------------------------------------

class TestBarSizeMapping:
    def test_all_bar_sizes_have_mapping(self):
        for bar_size in BarSize:
            mult, timespan = BarSize.to_massive_timespan(bar_size)
            assert isinstance(mult, int)
            assert mult > 0
            assert timespan in ('second', 'minute', 'hour', 'day', 'week', 'month')

    def test_specific_mappings(self):
        assert BarSize.to_massive_timespan(BarSize.Mins1) == (1, 'minute')
        assert BarSize.to_massive_timespan(BarSize.Days1) == (1, 'day')
        assert BarSize.to_massive_timespan(BarSize.Hours1) == (1, 'hour')
        assert BarSize.to_massive_timespan(BarSize.Secs5) == (5, 'second')
        assert BarSize.to_massive_timespan(BarSize.Weeks1) == (1, 'week')
        assert BarSize.to_massive_timespan(BarSize.Months1) == (1, 'month')
        assert BarSize.to_massive_timespan(BarSize.Mins30) == (30, 'minute')
        assert BarSize.to_massive_timespan(BarSize.Hours4) == (4, 'hour')


# ---------------------------------------------------------------------------
# TestMassiveHistoryWorker
# ---------------------------------------------------------------------------

class TestMassiveHistoryWorker:
    def _make_agg(self, ts_ms, o=100.0, h=101.0, l=99.0, c=100.5, v=1000.0, vw=100.3, n=50):
        agg = MagicMock()
        agg.timestamp = ts_ms
        agg.open = o
        agg.high = h
        agg.low = l
        agg.close = c
        agg.volume = v
        agg.vwap = vw
        agg.transactions = n
        return agg

    @patch('trader.listeners.massive_history.RESTClient')
    def test_get_history_returns_dataframe(self, mock_rest_cls):
        from trader.listeners.massive_history import MassiveHistoryWorker

        # Two aggs 1 minute apart
        base_ts = int(dt.datetime(2024, 6, 1, 14, 30, tzinfo=dt.timezone.utc).timestamp() * 1000)
        agg1 = self._make_agg(base_ts)
        agg2 = self._make_agg(base_ts + 60_000, o=100.5, h=101.5, l=99.5, c=101.0, v=2000.0)

        mock_client = MagicMock()
        mock_client.list_aggs.return_value = [agg1, agg2]
        mock_rest_cls.return_value = mock_client

        worker = MassiveHistoryWorker(massive_api_key='test_key')
        df = worker.get_history(
            ticker='AAPL',
            bar_size=BarSize.Mins1,
            start_date=dt.datetime(2024, 6, 1),
            end_date=dt.datetime(2024, 6, 1),
            timezone='US/Eastern',
        )

        assert isinstance(df, pd.DataFrame)
        assert len(df) == 2
        assert 'open' in df.columns
        assert 'high' in df.columns
        assert 'low' in df.columns
        assert 'close' in df.columns
        assert 'volume' in df.columns
        assert 'average' in df.columns
        assert 'bar_count' in df.columns
        assert 'bar_size' in df.columns
        assert 'what_to_show' in df.columns
        assert df.index.name == 'date'

        # Verify data
        assert df['open'].iloc[0] == 100.0
        assert df['close'].iloc[1] == 101.0
        assert df['average'].iloc[0] == 100.3

    @patch('trader.listeners.massive_history.RESTClient')
    def test_get_history_empty_result(self, mock_rest_cls):
        from trader.listeners.massive_history import MassiveHistoryWorker

        mock_client = MagicMock()
        mock_client.list_aggs.return_value = []
        mock_rest_cls.return_value = mock_client

        worker = MassiveHistoryWorker(massive_api_key='test_key')
        df = worker.get_history(
            ticker='AAPL',
            bar_size=BarSize.Days1,
            start_date=dt.datetime(2024, 6, 1),
            end_date=dt.datetime(2024, 6, 1),
        )

        assert isinstance(df, pd.DataFrame)
        assert len(df) == 0

    @patch('trader.listeners.massive_history.RESTClient')
    def test_get_history_skips_null_timestamps(self, mock_rest_cls):
        from trader.listeners.massive_history import MassiveHistoryWorker

        base_ts = int(dt.datetime(2024, 6, 1, 14, 30, tzinfo=dt.timezone.utc).timestamp() * 1000)
        agg_good = self._make_agg(base_ts)
        agg_bad = self._make_agg(None)

        mock_client = MagicMock()
        mock_client.list_aggs.return_value = [agg_good, agg_bad]
        mock_rest_cls.return_value = mock_client

        worker = MassiveHistoryWorker(massive_api_key='test_key')
        df = worker.get_history(
            ticker='AAPL',
            bar_size=BarSize.Mins1,
            start_date=dt.datetime(2024, 6, 1),
            end_date=dt.datetime(2024, 6, 1),
        )

        assert len(df) == 1

    def _history(self, mock_rest_cls, bar_size, *stamps, timezone='US/Eastern'):
        """The worker's frame for bars stamped at these UTC instants; bar n closes at 100 + n."""
        from trader.listeners.massive_history import MassiveHistoryWorker

        mock_rest_cls.return_value.list_aggs.return_value = [
            self._make_agg(int(pd.Timestamp(stamp, tz='UTC').timestamp() * 1000), c=100.0 + n)
            for n, stamp in enumerate(stamps)]
        return MassiveHistoryWorker(massive_api_key='test_key').get_history(
            ticker='SNDK', bar_size=bar_size, start_date=dt.datetime(2026, 12, 9),
            end_date=dt.datetime(2026, 12, 14), timezone=timezone)

    @patch('trader.listeners.massive_history.RESTClient')
    def test_a_daily_bar_is_filed_under_its_own_session_whichever_hour_it_is_stamped(self, mock_rest_cls):
        """Midnight New York (05:00 UTC in winter) and 02:00 UTC are both stamps of the
        session of that UTC date. 02:00 UTC is 21:00 New York the evening before: Thursday's
        close was filed under Wednesday, and Monday's under Sunday."""
        frame = self._history(mock_rest_cls, BarSize.Days1,
                              '2026-12-09 05:00', '2026-12-10 02:00', '2026-12-11 02:00', '2026-12-14 02:00')
        assert [(str(stamp), close) for stamp, close in frame['close'].items()] == [
            ('2026-12-09 00:00:00-05:00', 100.0), ('2026-12-10 00:00:00-05:00', 101.0),
            ('2026-12-11 00:00:00-05:00', 102.0), ('2026-12-14 00:00:00-05:00', 103.0)]

    @pytest.mark.parametrize('bar_size, stamp, key', [
        (BarSize.Weeks1, '2026-12-14 02:00', '2026-12-14 00:00:00-05:00'),
        (BarSize.Months1, '2026-12-01 02:00', '2026-12-01 00:00:00-05:00'),
        (BarSize.Days1, '2026-07-01 04:00', '2026-07-01 00:00:00-04:00'),       # midnight New York in summer
    ])
    @patch('trader.listeners.massive_history.RESTClient')
    def test_week_month_and_summer_bars_are_keyed_at_the_venues_midnight(self, mock_rest_cls, bar_size, stamp, key):
        assert [str(at) for at in self._history(mock_rest_cls, bar_size, stamp).index] == [key]

    @pytest.mark.parametrize('bar_size', [BarSize.Mins1, BarSize.Hours4])
    @patch('trader.listeners.massive_history.RESTClient')
    def test_an_intraday_bar_stays_the_instant_it_is(self, mock_rest_cls, bar_size):
        assert [str(at) for at in self._history(mock_rest_cls, bar_size, '2026-12-10 02:00').index] \
            == ['2026-12-09 21:00:00-05:00']


def test_the_etf_fetch_files_a_bar_under_its_own_session():
    """scripts/fetch_etf_daily.py reads the same stamps and had the same conversion."""
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace

    path = Path(__file__).resolve().parents[1] / 'scripts' / 'fetch_etf_daily.py'
    spec = importlib.util.spec_from_file_location('fetch_etf_daily', path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)

    def bar(stamp, close):
        return SimpleNamespace(timestamp=int(pd.Timestamp(stamp, tz='UTC').timestamp() * 1000),
                               open=close, high=close, low=close, close=close, volume=1e6)
    client = MagicMock()
    client.list_aggs.return_value = [bar('2026-12-09 05:00', 100.0), bar('2026-12-10 02:00', 101.0),
                                     bar('2026-12-14 02:00', 102.0)]
    client.list_splits.return_value = client.list_dividends.return_value = []
    frame = script.fetch_massive(client, 'SPY', '2026-12-09', '2026-12-14')
    assert {str(day): close for day, close in frame['close'].items()} \
        == {'2026-12-09': 100.0, '2026-12-10': 101.0, '2026-12-14': 102.0}


# ---------------------------------------------------------------------------
# TestDataServiceInit
# ---------------------------------------------------------------------------

class TestDataServiceInit:
    def test_data_service_init(self, tmp_duckdb_path):
        from trader.data_service import DataService

        service = DataService(
            massive_api_key='test_key',
            duckdb_path=tmp_duckdb_path,
        )
        assert service.massive_api_key == 'test_key'
        assert service.duckdb_path == tmp_duckdb_path
