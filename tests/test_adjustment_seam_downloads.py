"""Both download paths, against a real store, when the source has adjusted its
history for a split since the stored bars were fetched.

``tests/test_adjustment_seams.py`` pins the rule; these pin that the nightly
refresh path (``mmr data refresh`` / ``data download``) and the ``mmr history``
path (``DataService``) apply it, with the vendor replaced by a fake that - like
the real ones - serves ONE basis for whatever range it is asked.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
from types import SimpleNamespace

import exchange_calendars
import pandas as pd
import pytest
from ib_async import Contract, ContractDetails

import trader.mmr_cli as cli
from trader.data import adjustment_seams
from trader.data.data_access import SecurityDefinition, TickStorage
from trader.data.store import DateRange
from trader.objects import BarSize

NY = 'America/New_York'
UTC = dt.timezone.utc
TODAY = dt.datetime.now(UTC).date()


def _sessions(first: dt.date, last: dt.date):
    calendar = exchange_calendars.get_calendar('XNYS')
    return [stamp.date() for stamp in calendar.sessions_in_range(pd.Timestamp(first), pd.Timestamp(last))]


# The store was last refreshed three weeks ago; the source has everything up
# to four days ago (so no bar here is of a session that could still be open).
ALL = _sessions(TODAY - dt.timedelta(days=150), TODAY - dt.timedelta(days=4))
STORED = [day for day in ALL if day <= TODAY - dt.timedelta(days=21)]
NEW = [day for day in ALL if day > TODAY - dt.timedelta(days=21)]


def _definition(conid=265598, symbol='AAPL'):
    return SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=conid, exchange='SMART', primaryExchange='NASDAQ', secType='STK',
        symbol=symbol, currency='USD'), timeZoneId='US/Eastern'))


def _daily(days, scale=1.0):
    index = pd.DatetimeIndex([pd.Timestamp(day, tz=NY) for day in days], name='date')
    close = pd.Series([(100.0 + 0.25 * (day - ALL[0]).days) * scale for day in days], index=index)
    return pd.DataFrame({'open': close * 0.999, 'high': close * 1.01, 'low': close * 0.99, 'close': close,
                         'volume': 30e6 / scale, 'average': close, 'bar_count': 1000,
                         'bar_size': '1 day', 'what_to_show': 1}, index=index)


def _minutes(days, scale=1.0):
    parts = [pd.date_range(f'{day} 09:30', f'{day} 16:00', freq='1min', inclusive='left', tz=NY) for day in days]
    index = parts[0].append(parts[1:]).rename('date')
    close = pd.Series([(100.0 + 0.001 * n) * scale for n in range(len(index))], index=index)
    return pd.DataFrame({'open': close, 'high': close * 1.001, 'low': close * 0.999, 'close': close,
                         'volume': 1e4, 'average': close, 'bar_count': 10,
                         'bar_size': '1 min', 'what_to_show': 1}, index=index)


class _Source:
    """Serves one history, whatever range is asked - as a vendor does."""

    frame: pd.DataFrame = pd.DataFrame()
    requests: list = []

    def __init__(self, *args, **kwargs):
        pass

    def get_history(self, ticker, bar_size, start_date, end_date, timezone='US/Eastern'):
        type(self).requests.append((pd.Timestamp(start_date), pd.Timestamp(end_date)))
        index = type(self).frame.index
        return type(self).frame.loc[(index >= pd.Timestamp(start_date)) & (index <= pd.Timestamp(end_date))].copy()


class _Refusing(_Source):
    """A source that could not be read for one day of what it was asked."""

    refused: dt.date = dt.date.min

    def get_history(self, *args, **kwargs):
        frame = super().get_history(*args, **kwargs)
        whole = frame[[stamp.date() != self.refused for stamp in frame.index]]
        if len(whole) == len(frame):
            return frame
        raise adjustment_seams.IncompleteHistoryError(f'1 of 3 requests failed ({self.refused})', whole)


@pytest.fixture
def source():
    _Source.frame, _Source.requests = _daily(ALL), []
    return _Source


def _closes(path, bar_size=BarSize.Days1, conid=265598):
    frame = TickStorage(path).get_tickdata(bar_size).read(
        conid, date_range=DateRange(dt.datetime(2020, 1, 1, tzinfo=UTC), dt.datetime.now(UTC)))
    return frame['close'].dropna()


def _same_series(stored: pd.Series, expected: pd.Series) -> bool:
    stored = stored.set_axis(stored.index.tz_convert('UTC'))
    expected = expected.set_axis(expected.index.tz_convert('UTC'))
    return bool(stored.index.equals(expected.index)
                and (stored.to_numpy() == pytest.approx(expected.to_numpy(), rel=1e-12)))


@pytest.fixture
def store(tmp_path):
    return str(tmp_path / 'history.duckdb')


def _seed(path, frame, bar_size=BarSize.Days1):
    TickStorage(path).get_tickdata(bar_size).write(_definition(), frame)


# ---------------------------------------------------------------------------
# `mmr history ...` (DataService)
# ---------------------------------------------------------------------------

class TestTheHistoryCommandPath:
    @pytest.fixture
    def service(self, tmp_path, store, source, monkeypatch):
        import trader.data_service as ds
        monkeypatch.setattr(ds, 'TwelveDataHistoryWorker', source)
        monkeypatch.setattr(ds, 'MassiveHistoryWorker', source)
        return ds.DataService(massive_api_key='k', twelvedata_api_key='k',
                              duckdb_path=str(tmp_path / 'main.duckdb'), history_duckdb_path=store)

    def _pull(self, service, store, method='_download_twelvedata_one', bar_size=BarSize.Days1,
              first=None, last=None):
        tick = TickStorage(store).get_tickdata(bar_size)
        date_range = DateRange(first or NEW[0], last or NEW[-1])
        return asyncio.run(getattr(service, method)(asyncio.Semaphore(1), _definition(), date_range, bar_size, tick))

    @pytest.mark.parametrize('method', ['_download_twelvedata_one', '_download_massive_one'])
    def test_a_history_on_the_sources_basis_gets_only_its_missing_sessions(self, service, store, method):
        _seed(store, _daily(STORED))
        result = self._pull(service, store, method)
        assert result['ok'] and result['fetched'] == len(NEW) and result['rows'] == len(NEW)
        assert 'rebuilt' not in result and 'note' not in result
        assert _same_series(_closes(store), _daily(ALL)['close'])

    @pytest.mark.parametrize('method', ['_download_twelvedata_one', '_download_massive_one'])
    def test_a_history_stored_before_a_split_is_downloaded_again_whole(self, service, store, method):
        _seed(store, _daily(STORED, scale=2.0))
        result = self._pull(service, store, method)
        assert result['ok'] and result['rebuilt'] is True
        assert result['rows'] == len(ALL)
        assert 'the stored history is on another basis than the source (stored / source = 2 on' in result['note']
        # one basis throughout: no split-sized jump where the two fetches met
        stored = _closes(store)
        assert _same_series(stored, _daily(ALL)['close'])
        assert stored.pct_change().abs().max() < 0.05

    def test_a_gap_in_the_middle_of_an_old_basis_history_rebuilds_all_of_it(self, service, store):
        # found by a mutation pass: the rebuild used to stop ten days after the window
        gap = STORED[20:22]
        _seed(store, _daily([day for day in STORED if day not in gap], scale=2.0))
        result = self._pull(service, store, first=gap[0], last=gap[-1])
        assert result['ok'] and result['rebuilt'] is True
        stored = _closes(store)
        assert stored.pct_change().abs().max() < 0.05
        expected = _daily(ALL)['close']
        assert _same_series(stored, expected.loc[:stored.index.max()])
        assert stored.index.max().tz_convert(NY).date() >= STORED[-1]

    def test_without_the_check_the_same_run_would_have_stored_a_seam(self, store, source):
        # the control: what the store looked like on 2026-12-09 for six series
        _seed(store, _daily(STORED, scale=2.0))
        _seed(store, _daily(NEW))
        assert _closes(store).pct_change().abs().max() == pytest.approx(0.5, abs=0.02)

    def test_a_rebased_intraday_history_is_refused_and_nothing_is_written(self, service, store, source):
        days = ALL[-6:]
        source.frame = _minutes(days)
        _seed(store, _minutes(days[:3], scale=2.0), BarSize.Mins1)
        before = _closes(store, BarSize.Mins1)
        result = self._pull(service, store, bar_size=BarSize.Mins1, first=days[3], last=days[-1])
        assert result['ok'] is False
        assert 'Nothing written. Re-download the stored range: mmr history twelvedata --symbol AAPL ' \
               '--bar_size "1 min" --prev_days ' in result['error']
        assert result['error'].endswith('--force')
        assert _closes(store, BarSize.Mins1).equals(before)

    def test_an_intraday_history_on_the_sources_basis_is_extended(self, service, store, source):
        days = ALL[-6:]
        source.frame = _minutes(days)
        _seed(store, _minutes(days[:3]), BarSize.Mins1)
        result = self._pull(service, store, bar_size=BarSize.Mins1, first=days[3], last=days[-1])
        assert result['ok'] and result['rows'] == 3 * 390 and 'rebuilt' not in result
        assert len(_closes(store, BarSize.Mins1)) == 6 * 390

    def test_a_stored_day_the_source_lacks_in_the_old_stretch_fails_the_task(self, service, store, source):
        _seed(store, _daily(STORED, scale=2.0))
        source.frame = _daily([day for day in ALL if day != STORED[5]])
        before = _closes(store)
        result = self._pull(service, store)
        assert result['ok'] is False
        assert '1 stored bar(s) the source no longer returns would stay on the old basis' in result['error']
        assert _closes(store).equals(before)

    # --- a source that could be read for a part of the window only ---------

    @pytest.fixture
    def refusing(self, monkeypatch, source):
        import trader.data_service as ds
        days = ALL[-6:]
        _Refusing.frame, _Refusing.requests, _Refusing.refused = _minutes(days), [], days[4]
        monkeypatch.setattr(ds, 'TwelveDataHistoryWorker', _Refusing)
        return days

    def test_what_could_be_read_is_stored_and_the_task_has_failed(self, service, store, refusing):
        _seed(store, _minutes(refusing[:3]), BarSize.Mins1)
        result = self._pull(service, store, bar_size=BarSize.Mins1, first=refusing[3], last=refusing[-1])
        assert result['ok'] is False
        assert result['error'] == f'1 of 3 requests failed ({refusing[4]}); 780 rows of the rest were stored'
        assert _same_series(_closes(store, BarSize.Mins1),
                            _minutes(refusing)['close'][lambda bars: bars.index.date != refusing[4]])

    def test_a_forced_download_that_could_not_be_read_whole_writes_nothing(self, service, store, refusing,
                                                                           monkeypatch):
        """The repair of a series on an old split basis: the day that failed kept
        its old bars in the middle of the new ones, and the task said ok."""
        _seed(store, _minutes(refusing, scale=2.0), BarSize.Mins1)
        before = _closes(store, BarSize.Mins1)
        monkeypatch.setattr(service, '_resolve_request', lambda *asked: ([_definition()], []))
        summary = asyncio.run(service.pull_twelvedata(symbols=['AAPL'], bar_size='1 min', prev_days=30, force=True))
        assert summary['failed'] == 1 and summary['completed'] == 0
        assert summary['errors'] == [f'1 of 3 requests failed ({refusing[4]})']
        assert _closes(store, BarSize.Mins1).equals(before)

    def test_the_ib_path_is_checked_too(self, service, store, source, monkeypatch):
        import trader.data_service as ds

        class FakeIB:
            def __init__(self, *args, **kwargs):
                pass

            async def connect_async(self):
                return self

            async def get_contract_history(self, *, start_date, end_date, **kwargs):
                return source().get_history('AAPL', BarSize.Days1, start_date, end_date)

            def shutdown(self):
                pass

        monkeypatch.setattr(ds, 'IBHistoryWorker', FakeIB)
        _seed(store, _daily(STORED, scale=2.0))
        tick = TickStorage(store).get_tickdata(BarSize.Days1)
        result = asyncio.run(service._download_ib_one(
            asyncio.Semaphore(1), _definition(), DateRange(NEW[0], NEW[-1]), BarSize.Days1, tick, 10))
        assert result['ok'] and result['rebuilt'] is True
        assert _same_series(_closes(store), _daily(ALL)['close'])


# ---------------------------------------------------------------------------
# `mmr data download` / `mmr data refresh` (the nightly path)
# ---------------------------------------------------------------------------

class TestTheRefreshPath:
    @pytest.fixture
    def download(self, tmp_path, store, source, monkeypatch, capsys):
        from trader.container import Container
        import trader.listeners.twelvedata_history as twelvedata
        import trader.sdk as sdk

        config = {'duckdb_path': str(tmp_path / 'main.duckdb'), 'history_duckdb_path': store,
                  'twelvedata_api_key': 'k', 'universe_library': 'Universes',
                  'zmq_rpc_server_address': 'tcp://127.0.0.1', 'zmq_rpc_server_port': 1}
        monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
        monkeypatch.setattr(twelvedata, 'TwelveDataHistoryWorker', source)

        class NoService:
            def __init__(self, *args, **kwargs):
                raise ConnectionError('no trader_service in a unit test')

        monkeypatch.setattr(sdk, 'MMR', NoService)
        monkeypatch.setattr(cli, '_json_mode', True)

        def run(bar_size='1 day', days=60, force=False):
            args = argparse.Namespace(symbols=[], security_definitions=[_definition()], source='twelvedata',
                                      bar_size=bar_size, days=days, force=force, exchange='', currency='')
            capsys.readouterr()
            summary = cli._handle_data_download(args)
            # the console log handler shares stdout in the test environment
            document = [line for line in capsys.readouterr().out.splitlines() if line.startswith('{"success"')]
            return summary, json.loads(document[-1])

        return run

    def test_a_history_on_the_sources_basis_gets_only_its_missing_sessions(self, download, store):
        _seed(store, _daily(STORED))
        summary, printed = download()
        assert summary['failed'] == 0 and summary['rebuilt'] == [] and summary['seams'] == []
        assert summary['rows_written'] == len(NEW)
        assert printed['success'] is True and printed['rebuilt'] == []
        assert _same_series(_closes(store), _daily(ALL)['close'])

    def test_a_history_stored_before_a_split_is_downloaded_again_whole(self, download, store):
        _seed(store, _daily(STORED, scale=2.0))
        summary, printed = download()
        assert summary['failed'] == 0 and summary['rebuilt'] == ['AAPL'] and summary['seams'] == []
        assert printed['rebuilt'] == ['AAPL']
        stored = _closes(store)
        assert _same_series(stored, _daily(ALL)['close'])
        assert stored.pct_change().abs().max() < 0.05

    def test_a_rebuild_reaches_bars_older_than_the_jobs_window(self, download, store):
        # the job looks back 60 days; the stored history starts 150 days back
        _seed(store, _daily(STORED, scale=2.0))
        download(days=60)
        assert _closes(store).index.min().tz_convert(NY).date() == ALL[0]
        assert _same_series(_closes(store), _daily(ALL)['close'])

    def test_a_forced_window_shorter_than_the_history_is_caught_too(self, download, store):
        # "a shorter window only moves the seam"
        _seed(store, _daily(STORED, scale=2.0))
        summary, _ = download(days=40, force=True)
        assert summary['rebuilt'] == ['AAPL']
        assert _same_series(_closes(store), _daily(ALL)['close'])

    def test_a_rebased_intraday_history_fails_the_symbol_and_writes_nothing(self, download, store, source):
        days = ALL[-6:]
        source.frame = _minutes(days)
        _seed(store, _minutes(days[:3], scale=2.0), BarSize.Mins1)
        before = _closes(store, BarSize.Mins1)
        summary, printed = download(bar_size='1 min', days=20)
        assert summary['failed'] == 1 and summary['rows_written'] == 0 and summary['rebuilt'] == []
        assert len(summary['seams']) == 1
        assert summary['seams'][0].startswith('AAPL (1 min): the stored history is on another basis than the source')
        assert 'mmr history twelvedata --symbol AAPL --bar_size "1 min" --prev_days ' in summary['seams'][0]
        assert printed['success'] is False and printed['seams'] == summary['seams']
        assert _closes(store, BarSize.Mins1).equals(before)

    def test_the_refusal_repeats_until_the_series_is_repaired(self, download, store, source):
        days = ALL[-6:]
        source.frame = _minutes(days)
        _seed(store, _minutes(days[:3], scale=2.0), BarSize.Mins1)
        first, _ = download(bar_size='1 min', days=20)
        second, _ = download(bar_size='1 min', days=20)
        assert first['seams'] == second['seams'] and second['failed'] == 1
        # the repair it names: the whole stored range, forced
        repaired, _ = download(bar_size='1 min', days=20, force=True)
        assert repaired['failed'] == 0 and repaired['seams'] == []
        assert _same_series(_closes(store, BarSize.Mins1), _minutes(days)['close'])

    @pytest.mark.parametrize('force', [False, True])
    def test_a_symbol_that_could_not_be_read_whole_has_failed(self, download, store, monkeypatch, force):
        import trader.listeners.twelvedata_history as twelvedata
        days = ALL[-6:]
        _Refusing.frame, _Refusing.requests, _Refusing.refused = _minutes(days), [], days[4]
        monkeypatch.setattr(twelvedata, 'TwelveDataHistoryWorker', _Refusing)
        _seed(store, _minutes(days[:3]), BarSize.Mins1)
        summary, printed = download(bar_size='1 min', days=20, force=force)
        assert summary['failed'] == 1 and summary['completed'] == 0 and summary['no_data'] == 0
        assert printed['success'] is False
        # a refresh keeps what it could read and asks for the rest next time; a replacement writes nothing
        assert (summary['rows_written'] == 0) is force
        assert len(_closes(store, BarSize.Mins1)) == (3 if force else 5) * 390

    def test_a_refresh_job_reports_what_was_rebuilt_and_what_was_refused(self, monkeypatch):
        # the per-job result carries both lists through to the batch summary
        import inspect
        text = inspect.getsource(cli._handle_data_refresh)
        assert "summary['rebuilt']" in text and "summary['seams']" in text
