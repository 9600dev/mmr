"""Tests for IB history worker error classification (§3).

Verifies that IB error codes are correctly categorized into:
- IBConnectivityError (retryable after reconnect)
- IBNoDataError (skip and continue)
- Info codes (silently ignored)
"""

import asyncio
import datetime as dt

import pytest
from ib_async import Contract, ContractDetails
from ib_async.objects import BarData

from tests.ib3_harness import make_ready
from trader.objects import BarSize, WhatToShow
from trader.listeners.ib_history_worker import (
    IB_INFO_CODES,
    IB_CONNECTIVITY_CODES,
    IBConnectivityError,
    IBNoDataError,
    _162_NO_DATA_SUBSTRINGS,
    _162_FATAL_SUBSTRINGS,
    IBHistoryWorker,
)


class TestErrorClassificationConstants:
    """Verify the error code sets contain the expected codes."""

    def test_info_codes(self):
        assert IB_INFO_CODES == {2104, 2106, 2107, 2158}

    def test_connectivity_codes(self):
        assert IB_CONNECTIVITY_CODES == {1100, 1101, 1102, 504}

    def test_no_data_substrings(self):
        assert 'HMDS query returned no data' in _162_NO_DATA_SUBSTRINGS
        assert 'No market data permissions' in _162_NO_DATA_SUBSTRINGS

    def test_fatal_substrings(self):
        assert 'connected from a different IP address' in _162_FATAL_SUBSTRINGS
        assert 'API client has been unsubscribed' in _162_FATAL_SUBSTRINGS


class TestExceptionTypes:
    """Verify the custom exception classes."""

    def test_connectivity_error_is_exception(self):
        assert issubclass(IBConnectivityError, Exception)

    def test_no_data_error_is_exception(self):
        assert issubclass(IBNoDataError, Exception)

    def test_connectivity_error_message(self):
        err = IBConnectivityError('error_code: 1100, error_string: lost')
        assert '1100' in str(err)

    def test_no_data_error_message(self):
        err = IBNoDataError('error_code: 162, error_string: no data')
        assert '162' in str(err)

    def test_errors_are_distinct(self):
        """IBConnectivityError and IBNoDataError should not be caught by each other."""
        with pytest.raises(IBConnectivityError):
            raise IBConnectivityError('test')

        with pytest.raises(IBNoDataError):
            raise IBNoDataError('test')

        # IBNoDataError should NOT be caught by IBConnectivityError
        with pytest.raises(IBNoDataError):
            try:
                raise IBNoDataError('test')
            except IBConnectivityError:
                pytest.fail('IBNoDataError should not be caught by IBConnectivityError')


class TestHandleError:
    """Test the __handle_error method's error classification."""

    def _make_worker(self):
        """Create a worker without connecting."""
        worker = IBHistoryWorker.__new__(IBHistoryWorker)
        worker.error_code = 0
        worker.error_string = ''
        worker.error_contract = None
        worker.connected = True
        worker.unanswered = set()
        return worker

    def test_info_code_clears_error(self):
        worker = self._make_worker()
        worker.error_code = 999
        worker.error_string = 'some previous error'
        # Call the private method directly
        worker._IBHistoryWorker__handle_error(-1, 2104, 'Market data farm OK', None)
        assert worker.error_code == 0
        assert worker.error_string == ''
        assert worker.connected is True

    def test_info_code_2158_clears_error(self):
        worker = self._make_worker()
        worker._IBHistoryWorker__handle_error(-1, 2158, 'Sec-def farm OK', None)
        assert worker.error_code == 0

    def test_info_code_2106_clears_error(self):
        worker = self._make_worker()
        worker._IBHistoryWorker__handle_error(-1, 2106, 'HMDS farm OK', None)
        assert worker.error_code == 0

    def test_connectivity_code_sets_disconnected(self):
        worker = self._make_worker()
        assert worker.connected is True
        worker._IBHistoryWorker__handle_error(-1, 1100, 'connectivity lost', None)
        assert worker.connected is False
        assert worker.error_code == 1100

    def test_connectivity_code_504(self):
        worker = self._make_worker()
        worker._IBHistoryWorker__handle_error(-1, 504, 'not connected', None)
        assert worker.connected is False

    def test_regular_error_preserves_connected(self):
        worker = self._make_worker()
        worker._IBHistoryWorker__handle_error(1, 200, 'some error', None)
        assert worker.connected is True
        assert worker.error_code == 200


class TestErrorDispatchInFetch:
    """Test that get_contract_history raises the right exception types.

    We simulate errors by setting error_code/error_string on the worker
    before calling the dispatch logic.
    """

    def test_connectivity_code_raises_connectivity_error(self):
        """Error codes in IB_CONNECTIVITY_CODES should raise IBConnectivityError."""
        for code in [1100, 1101, 1102, 504]:
            worker = IBHistoryWorker.__new__(IBHistoryWorker)
            worker.error_code = code
            worker.error_string = f'test error for {code}'
            worker.error_contract = None
            # Simulate the dispatch logic from get_contract_history
            with pytest.raises(IBConnectivityError):
                _dispatch_error(worker)

    def test_162_no_data_raises_no_data_error(self):
        """Error 162 with 'no data' substrings should raise IBNoDataError."""
        for substring in _162_NO_DATA_SUBSTRINGS:
            worker = IBHistoryWorker.__new__(IBHistoryWorker)
            worker.error_code = 162
            worker.error_string = f'Historical Market Data error: {substring}'
            worker.error_contract = None
            with pytest.raises(IBNoDataError):
                _dispatch_error(worker)

    def test_162_fatal_raises_connectivity_error(self):
        """Error 162 with fatal substrings should raise IBConnectivityError."""
        for substring in _162_FATAL_SUBSTRINGS:
            worker = IBHistoryWorker.__new__(IBHistoryWorker)
            worker.error_code = 162
            worker.error_string = substring
            worker.error_contract = None
            with pytest.raises(IBConnectivityError):
                _dispatch_error(worker)

    def test_other_error_raises_generic(self):
        """Non-connectivity, non-162 errors raise generic Exception."""
        worker = IBHistoryWorker.__new__(IBHistoryWorker)
        worker.error_code = 321
        worker.error_string = 'please enter exchange'
        worker.error_contract = None
        with pytest.raises(Exception, match='error_code: 321'):
            _dispatch_error(worker)

    def test_zero_error_does_not_raise(self):
        """No error (code 0) should not raise."""
        worker = IBHistoryWorker.__new__(IBHistoryWorker)
        worker.error_code = 0
        worker.error_string = ''
        worker.error_contract = None
        # Should not raise
        _dispatch_error(worker)


def _dispatch_error(worker):
    """Reproduce the error dispatch logic from get_contract_history."""
    if worker.error_code > 0:
        code = worker.error_code
        msg = worker.error_string
        worker.error_code = 0
        worker.error_string = ''
        worker.error_contract = None

        if code in IB_CONNECTIVITY_CODES:
            raise IBConnectivityError(
                'error_code: {}, error_string: {}'.format(code, msg))

        if code == 162:
            if any(s in msg for s in _162_FATAL_SUBSTRINGS):
                raise IBConnectivityError(
                    'error_code: {}, error_string: {}'.format(code, msg))
            if any(s in msg for s in _162_NO_DATA_SUBSTRINGS):
                raise IBNoDataError(
                    'error_code: {}, error_string: {}'.format(code, msg))

        raise Exception('error_code: {}, error_string: {}'.format(code, msg))


UTC = dt.timezone.utc
BHP = Contract(conId=4036812, symbol='BHP', secType='STK', exchange='ASX', currency='AUD')
HMDS = 'Historical Market Data Service error message:'


class _Gateway:
    """The real worker on a real ib_async ``IB``; only the socket is replaced.

    ``answers`` holds what the gateway does with the first, the second, ...
    history request; it is silent on every one after the last.
    """

    def __init__(self, *answers):
        self.worker = IBHistoryWorker('127.0.0.1', 1, 7)
        self.ib = self.worker.ib_client
        self.answers = list(answers)
        self.requests = []

    async def fetch(self, start='2026-11-30', end='2026-12-04'):
        make_ready(self.ib)
        self.worker.connected = True
        self.ib.isConnected = self.ib.client.isConnected = lambda: True
        self.ib.client.reqHistoricalData = self._asked
        real = self.ib.reqHistoricalDataAsync

        async def soon(*args, **kwargs):
            return await real(*args, **{**kwargs, 'timeout': 0.02})     # ib_async's own default is 60 s
        self.ib.reqHistoricalDataAsync = soon
        try:
            return await self._history(start, end)
        finally:
            self.ib.reqHistoricalDataAsync = real

    async def _history(self, start, end):
        return await self.worker.get_contract_history(
            security=BHP, what_to_show=WhatToShow.TRADES, bar_size=BarSize.Days1, tz_info='Australia/Sydney',
            start_date=dt.datetime.fromisoformat(start).replace(tzinfo=UTC),
            end_date=dt.datetime.fromisoformat(end).replace(tzinfo=UTC))

    def _asked(self, reqId, *args):
        self.requests.append(reqId)
        if len(self.requests) <= len(self.answers):
            answer = self.answers[len(self.requests) - 1]
            asyncio.get_running_loop().call_soon(answer, self.ib.wrapper, reqId)


def _says(text):
    return lambda wrapper, reqId: wrapper.error(reqId, 162, HMDS + text, '')


def _bars(*days):
    def answer(wrapper, reqId):
        for day in days:
            wrapper.historicalData(reqId, BarData(date=day, open=50.0, high=51.0, low=49.0, close=50.5,
                                                  volume=1000.0, average=50.2, barCount=9))
        wrapper.historicalDataEnd(reqId, '', '')
    return answer


class TestAnAnswerThatNeverCame:
    """ib_async ends a history request nobody answered after 60 s with an EMPTY
    list and no error. It was read as "nothing traded", day after day: a no-data
    marker for each, a strategy primed on nothing, and with --force real bars
    replaced by the markers."""

    def test_a_request_ib_never_answers_is_a_failure_and_not_a_day_without_data(self):
        gateway = _Gateway()
        with pytest.raises(TimeoutError, match=r'IB did not answer .* conId 4036812'):
            asyncio.run(gateway.fetch())
        assert len(gateway.requests) == 1

    def test_the_same_when_an_earlier_part_of_the_window_was_answered(self):
        gateway = _Gateway(_bars('20261203', '20261204'))
        with pytest.raises(TimeoutError):
            asyncio.run(gateway.fetch())
        assert len(gateway.requests) == 2

    def test_a_window_ib_says_is_empty_still_gets_its_markers(self):
        gateway = _Gateway(*[_bars()] * 20)
        frame = asyncio.run(gateway.fetch())
        assert len(frame) and frame['close'].isna().all()

    @pytest.mark.parametrize('text', ['API historical data query cancelled: 5',
                                      'Historical data request pacing violation',
                                      'some completely new 162 error we have never seen'])
    def test_a_162_that_does_not_say_no_data_is_a_failure(self, text):
        """It was taken for "no data", which counts an instrument as primed."""
        with pytest.raises(Exception, match='error_code: 162') as raised:
            asyncio.run(_Gateway(_says(text)).fetch())
        assert not isinstance(raised.value, (IBNoDataError, IBConnectivityError))

    @pytest.mark.parametrize('text', _162_NO_DATA_SUBSTRINGS)
    def test_a_162_that_says_no_data_is_still_no_data(self, text):
        with pytest.raises(IBNoDataError):
            asyncio.run(_Gateway(_says(text)).fetch())

    def test_the_late_answer_to_a_request_given_up_on_is_not_the_next_instruments_error(self):
        """IB answers the cancel of the abandoned request with a 162 of its own,
        when the next instrument's request may be the one waiting."""
        async def two():
            gateway = _Gateway()
            with pytest.raises(TimeoutError):
                await gateway.fetch()
            given_up = gateway.requests[-1]

            def answered(wrapper, reqId):
                _says(f'API historical data query cancelled: {given_up}')(wrapper, given_up)
                _bars('20261201', '20261202', '20261203', '20261204')(wrapper, reqId)
            gateway.requests, gateway.answers = [], [answered] + [_bars()] * 5
            return await gateway.fetch()
        frame = asyncio.run(two())
        assert int(frame['close'].notna().sum()) == 4

    def test_a_new_connection_starts_with_nothing_unanswered(self, monkeypatch):
        """It numbers its requests from the start again, so a number given up on
        before it would condemn an answered request."""
        gateway = _Gateway()
        with pytest.raises(TimeoutError):
            asyncio.run(gateway.fetch())
        assert gateway.worker.unanswered == set(gateway.requests)

        async def connected(**asked):
            return None
        monkeypatch.setattr(gateway.ib, 'connectAsync', connected)
        gateway.worker.connected = False
        asyncio.run(gateway.worker.connect_async())
        assert gateway.worker.unanswered == set()

    def test_a_strategys_history_nobody_answered_for_is_not_counted_as_primed(self, tmp_duckdb_path):
        from types import SimpleNamespace

        from trader.data.data_access import SecurityDefinition, TickStorage
        from trader.strategy.strategy_runtime import StrategyRuntime

        gateway = _Gateway()
        security = SecurityDefinition.from_contract_details(
            ContractDetails(contract=BHP, timeZoneId='Australia/Sydney'))
        strategy = SimpleNamespace(name='orb_bhp', bar_size=BarSize.Mins1, historical_days_prior=10)
        runtime = object.__new__(StrategyRuntime)
        runtime.storage = TickStorage(tmp_duckdb_path)
        runtime.historical_data_client = SimpleNamespace(
            get_contract_history=lambda **asked: gateway.fetch())
        runtime._backfill_targets = lambda strategies=None: [(strategy, 4036812, security)]
        asyncio.run(runtime.get_historical_data())
        pending, failures, done = runtime._backfill_state()
        assert not done and not pending
        assert failures[(4036812, BarSize.Mins1)]['attempts'] == 1      # the reconcile loop asks again
