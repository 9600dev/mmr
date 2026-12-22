"""The frame a strategy is handed is the one it was handed before; only the work to make it is less.

Every completed minute the whole history of every instrument was judged against
the session calendar again - 64,000 rows for 95 days - for strategies that are
switched off too. ``Before`` holds that code verbatim (664a768f plus the gap rule
of STRAT-1); each scenario feeds the same readings to both runtimes and compares
the frames after every one of them.
"""
import datetime as dt

import numpy as np
import pandas as pd
import pytest

from ib_async import Contract
from trader.common.ib_compat import new_ticker
from trader.data import market_session
from trader.data.market_data import NORMALIZED_COLUMNS
from trader.objects import BarSize
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Strategy, StrategyContext, StrategyState

VENUES = {
    'NYSE': ('America/New_York', dict(exchange='SMART', primaryExchange='NYSE', currency='USD', secType='STK')),
    'ASX': ('Australia/Sydney', dict(exchange='ASX', primaryExchange='ASX', currency='AUD', secType='STK')),
    'SEHK': ('Asia/Hong_Kong', dict(exchange='SEHK', primaryExchange='SEHK', currency='HKD', secType='STK')),
    'pair': ('UTC', dict(exchange='IDEALPRO', primaryExchange='', currency='USD', secType='CASH')),
    'unmapped': ('UTC', dict(exchange='NOWHERE', primaryExchange='', currency='USD', secType='STK')),
}


class Before(StrategyRuntime):
    def _filter_session_frame(self, conId, bar_size, frame, observed):
        contract = getattr(self, '_contracts', {}).get(conId)
        if contract is None or frame.empty:
            return frame
        from trader.data.market_session import calendar_name_for, session_intervals
        name = calendar_name_for(contract.exchange, contract.primaryExchange)
        duration = pd.Timedelta(BarSize.to_pandas_freq(bar_size))
        if name is None or contract.secType in ('CASH', 'CRYPTO'):
            return frame.loc[frame.index + duration <= observed] if duration >= pd.Timedelta(days=1) else frame
        index = frame.index
        keep = pd.Series(False, index=index)
        if duration >= pd.Timedelta(days=1):
            import pandas_market_calendars as mcal
            timezone = mcal.get_calendar(name).tz
            for stamp in index:
                day = (stamp.date() if stamp == stamp.normalize()
                       else stamp.tz_convert(timezone).date())
                lookup = session_intervals(name, day)
                keep.loc[stamp] = (not lookup.evaluable or
                                   (lookup.window is not None and lookup.window[1] <= observed))
        else:
            from trader.data.market_session import session_bar_mask
            keep = pd.Series(session_bar_mask(index, name), index=index)
        refused = frame.index[~keep.to_numpy()]
        if len(refused):
            self._note_out_of_session(conId, refused[-1])
        return frame.loc[keep.to_numpy()]

    def _strategy_frame(self, conId, bar_size):
        from trader.strategy.live_bars import LiveBarBuffer, DailySessionBuckets
        key = (conId, bar_size)
        freq = BarSize.to_pandas_freq(bar_size)
        daily = pd.Timedelta(freq) >= pd.Timedelta(days=1)
        ticks = self.streams.get(conId)
        if key not in self._live_bar_buffers:
            daily_sessions = None
            contract = getattr(self, '_contracts', {}).get(conId)
            if daily and contract is not None and contract.secType not in ('CASH', 'CRYPTO'):
                from trader.data.market_session import calendar_name_for
                name = calendar_name_for(contract.exchange, contract.primaryExchange)
                if name:
                    daily_sessions = DailySessionBuckets(name)
            if ticks is not None and not ticks.empty:
                ticks = ticks.copy()
                ticks.index = self._utc_index(ticks.index)
            self._live_bar_buffers[key] = LiveBarBuffer(
                ticks, freq, self._tick_retention_days, daily_sessions=daily_sessions,
                feed_resumed=self._feed_gaps().resumed)
        buffer = self._live_bar_buffers[key]
        observed = buffer.last_tick if buffer.last_tick is not None else pd.Timestamp.now(tz='UTC')
        forming = observed.floor(freq)
        hist = self._hist_bars.get(key)
        revision = (id(hist), buffer.revision, observed.floor('min') if daily else forming)
        cached = self._frame_cache.get(key)
        if cached is not None and cached[0] == revision:
            return cached[1]
        live = buffer.completed
        if daily and buffer.current is not None:
            candidate = pd.DataFrame([buffer.current], index=pd.DatetimeIndex([buffer.bucket], name='date'))
            live = candidate if live.empty else pd.concat([live, candidate])
        frames = [frame for frame in (hist, live) if frame is not None and not frame.empty]
        if not frames:
            return None
        combined = pd.concat(frames) if len(frames) > 1 else frames[0].copy()
        combined.index = self._utc_index(combined.index)
        if buffer.daily_sessions is not None:
            combined.index = buffer.daily_sessions.historical_labels(combined.index)
        combined = combined[~combined.index.duplicated(keep='last')].sort_index()
        if not daily:
            combined = combined.loc[combined.index < forming]
        elif getattr(self, '_contracts', {}).get(conId) is None:
            combined = combined.loc[combined.index + pd.Timedelta(freq) <= observed]
        combined = self._filter_session_frame(conId, bar_size, combined, observed)
        self._frame_cache[key] = (revision, combined)
        return combined

    def _off_and_holding_nothing(self, *_):
        return False                    # a frame was built for every strategy


class Executor:
    """Holds what it is told to hold, and keeps the bars it is asked to manage."""

    def __init__(self):
        self.entry, self.bars = {}, []

    def open_entry_bar(self, name, conid):
        return self.entry.get((name, conid))

    def submit_bar(self, name, conid, bar_ts, held, **_):
        self.bars.append((name, conid, bar_ts, held))
        return True

    def managed_positions(self):
        return []


def _runtime(kind, venue, history, *, bar_size=BarSize.Mins1, state=StrategyState.RUNNING):
    runtime = kind(
        ib_server_address='x', ib_server_port=1, strategy_runtime_ib_client_id=1, duckdb_path='',
        universe_library='u', zmq_pubsub_server_address='x', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='x', zmq_rpc_server_port=1, zmq_strategy_rpc_server_address='x',
        zmq_strategy_rpc_server_port=1, zmq_messagebus_server_address='x', zmq_messagebus_server_port=1,
        strategies_directory='.', strategy_config_file='x')
    runtime.auto_executor, runtime._isolate_callbacks = Executor(), False
    runtime._hist_bars[(1, bar_size)] = history
    strategy = Strategy()
    strategy.install(StrategyContext(
        name='s', bar_size=bar_size, conids=[1], universe=None, historical_days_prior=0, paper_only=False,
        storage=None, universe_accessor=None, logger=None, params={}))
    strategy.state, strategy.seen = state, []
    strategy.on_prices = lambda frame: strategy.seen.append(frame)
    runtime.strategies[1] = [strategy]
    runtime.contract = Contract(conId=1, symbol='S', **VENUES[venue][1])
    return runtime, strategy


def _history(tz, start, end, freq='1min', *, seed=0):
    index = pd.date_range(pd.Timestamp(start, tz=tz), pd.Timestamp(end, tz=tz), freq=freq).tz_convert('UTC')
    price = 100 + np.cumsum(np.random.default_rng(seed).normal(0, .01, len(index)))
    frame = pd.DataFrame({name: price for name in NORMALIZED_COLUMNS}, index=pd.DatetimeIndex(index, name='date'))
    frame['volume'] = np.arange(len(frame))             # whole numbers: the live half is not
    frame[['bid', 'ask', 'last_size']] = np.nan
    return frame


def _readings(tz, *spans, every=20):
    """Seconds between readings, over spans of local time."""
    for start, end in spans:
        yield from pd.date_range(pd.Timestamp(start, tz=tz), pd.Timestamp(end, tz=tz), freq=f'{every}s')


def _same(new, old):
    if old is None:
        assert new is None
        return
    pd.testing.assert_frame_equal(new, old, check_exact=True, check_freq=True, check_index_type='exact',
                                  check_column_type='exact')
    assert type(new.index) is type(old.index) and new.index.dtype == old.index.dtype
    assert new.index.name == old.index.name and new.index.freq == old.index.freq
    assert list(new.dtypes) == list(old.dtypes) and list(new.columns) == list(old.columns)


def _feed(pair, readings, *, between=None):
    """The same readings to both; the frames, what was handed over and what was refused must agree throughout."""
    compared = 0
    for n, when in enumerate(readings):
        for runtime, _ in pair:
            if between is not None:
                between(runtime, n, when)
            runtime.on_ticker_next(new_ticker(
                runtime.contract, time=when.tz_convert('UTC').to_pydatetime(), bid=99.9, ask=100.1,
                last=100 + n % 7 / 100, lastSize=100.0, volume=1000.0 + 13 * n))
        (new, seen), (old, saw) = pair
        key = next(iter(old._live_bar_buffers))
        _same(new._strategy_frame(*key), old._strategy_frame(*key))
        assert new._oos_bars == old._oos_bars and new._oos_last == old._oos_last
        assert len(seen.seen) == len(saw.seen)
        compared += 1
    for got, had in zip(seen.seen, saw.seen):
        _same(got, had)
    assert seen.seen and compared
    return compared


def _pair(venue, history, **more):
    return (_runtime(StrategyRuntime, venue, history.copy(), **more),
            _runtime(Before, venue, history.copy(), **more))


def test_new_york_over_the_end_of_summer_time():
    """Clocks go back on Sunday 1 November 2026. History around the clock, nights and the weekend included; live
    from before the session opens at 04:00, over its end at 20:00, through the night into the next one."""
    tz = 'America/New_York'
    pair = _pair('NYSE', _history(tz, '2026-10-29 00:00', '2026-11-02 03:58'))
    assert _feed(pair, _readings(
        tz, ('2026-11-02 03:50', '2026-11-02 04:12'), ('2026-11-02 19:52', '2026-11-02 20:06'),
        ('2026-11-02 23:58', '2026-11-03 00:03'), ('2026-11-03 03:55', '2026-11-03 04:06'))) > 150
    (_, seen), (before, _) = pair
    assert before._oos_bars[1] > 10
    minutes = seen.seen[-1].index.tz_convert(tz)
    assert {str(x.time())[:5] for x in minutes} == {f'{m // 60:02d}:{m % 60:02d}' for m in range(240, 1201)}


def test_sydney_over_the_start_of_summer_time_and_midnight_utc():
    """Clocks go forward on Sunday 4 October 2026: the session then straddles midnight UTC."""
    tz = 'Australia/Sydney'
    history = _history(tz, '2026-10-01 00:00', '2026-10-05 09:57')
    _feed(_pair('ASX', history), _readings(
        tz, ('2026-10-05 09:55', '2026-10-05 10:08'), ('2026-10-05 10:56', '2026-10-05 11:04'),
        ('2026-10-05 16:06', '2026-10-05 16:14'), ('2026-10-06 09:57', '2026-10-06 10:05')))


def test_hong_kong_over_its_lunch_break_and_new_york_over_an_early_close():
    tz = 'Asia/Hong_Kong'
    _feed(_pair('SEHK', _history(tz, '2026-12-16 08:00', '2026-12-17 11:50')),
          _readings(tz, ('2026-12-17 11:55', '2026-12-17 12:05'), ('2026-12-17 12:56', '2026-12-17 13:06')))
    tz = 'America/New_York'
    _feed(_pair('NYSE', _history(tz, '2026-11-25 12:00', '2026-11-27 12:55')),
          _readings(tz, ('2026-11-27 12:56', '2026-11-27 13:05'), ('2026-11-27 16:58', '2026-11-27 17:04')))


@pytest.mark.parametrize('venue', ['pair', 'unmapped'])
def test_an_instrument_without_a_session(venue):
    _feed(_pair(venue, _history('UTC', '2026-12-19 00:00', '2026-12-20 12:00')),
          _readings('UTC', ('2026-12-20 12:01', '2026-12-20 12:09')))


def _awkward(kind):
    tz = 'America/New_York'
    usual = _history(tz, '2026-12-17 00:00', '2026-12-21 09:33')
    return {
        'no history': usual.iloc[:0],
        'nothing in session': _history(tz, '2026-12-19 00:00', '2026-12-20 12:00'),
        'only in session': _history(tz, '2026-12-21 05:00', '2026-12-21 09:29'),
        'written twice and out of order': pd.concat([usual, usual.iloc[-700:-20] + 1]).sample(frac=1, random_state=3),
        'a column of its own': usual.assign(note='x', bar_count=7),
        'ends in the running minute and after it': _history(tz, '2026-12-21 08:00', '2026-12-21 09:50'),
        'all of it after the running minute': _history(tz, '2026-12-21 10:30', '2026-12-21 10:50'),
    }[kind]


@pytest.mark.parametrize('kind', ['no history', 'nothing in session', 'only in session',
                                  'written twice and out of order', 'a column of its own',
                                  'ends in the running minute and after it', 'all of it after the running minute'])
@pytest.mark.filterwarnings('ignore:The behavior of DataFrame concatenation')
def test_history_that_is_not_as_usual(kind):
    _feed(_pair('NYSE', _awkward(kind)),
          _readings('America/New_York', ('2026-12-21 09:31', '2026-12-21 09:41'),
                    ('2026-12-21 19:57', '2026-12-21 20:04')))


def test_a_new_snapshot_is_judged_again():
    first, second = (_history('America/New_York', '2026-12-18 00:00', end) for end in ('2026-12-21 09:20', '2026-12-21 09:33'))

    def between(runtime, n, _):
        if n == 14:
            runtime._hist_bars[(1, BarSize.Mins1)] = second.copy()
    _feed(_pair('NYSE', first), _readings('America/New_York', ('2026-12-21 09:31', '2026-12-21 09:41')), between=between)


def test_a_calendar_that_could_not_be_read_is_asked_again(monkeypatch):
    """A day whose calendar cannot be read keeps its bars, and only until it can be."""
    real, down = market_session.session_intervals, [True]
    bad = dt.date(2026, 12, 19)                         # a Saturday: every one of its bars goes once it is known

    def intervals(name, day):
        if day == bad and down[0]:
            return market_session.SessionLookup(None, False)
        return real(name, day)
    monkeypatch.setattr(market_session, 'session_intervals', intervals)
    sizes = []

    def between(runtime, n, _):
        down[0] = n < 15
        if n in (13, 29) and type(runtime) is StrategyRuntime:
            sizes.append(len(runtime._strategy_frame(1, BarSize.Mins1)))
    _feed(_pair('NYSE', _history('America/New_York', '2026-12-18 00:00', '2026-12-21 09:29')),
          _readings('America/New_York', ('2026-12-21 09:31', '2026-12-21 09:41')), between=between)
    assert sizes[0] - sizes[1] > 1000


def test_daily_bars():
    history = _history('America/New_York', '2026-11-20 00:00', '2026-12-18 00:00', freq='1D')
    _feed(_pair('NYSE', history, bar_size=BarSize.Days1), _readings(
        'America/New_York', ('2026-12-21 15:58', '2026-12-21 16:02'), ('2026-12-22 09:29', '2026-12-22 09:32')))


# --- the work ----------------------------------------------------------------

def test_only_new_bars_are_judged(monkeypatch):
    judged = []
    real = market_session.session_bar_mask
    monkeypatch.setattr(market_session, 'session_bar_mask', lambda index, name: judged.append(len(index)) or real(index, name))
    history = _history('America/New_York', '2026-12-01 00:00', '2026-12-21 09:29')
    runtime, strategy = _runtime(StrategyRuntime, 'NYSE', history)
    for n, when in enumerate(_readings('America/New_York', ('2026-12-21 09:30', '2026-12-21 09:50'))):
        runtime.on_ticker_next(new_ticker(runtime.contract, time=when.tz_convert('UTC').to_pydatetime(),
                                          bid=99.9, ask=100.1, last=100.0, volume=1000.0 + n))
    assert len(strategy.seen) == 1 + 20             # the history's last bar, then one a minute
    assert sorted(judged)[-1] >= len(history) and sorted(judged)[-2] <= 21, 'the history once, then what is live'


@pytest.mark.parametrize('state', [StrategyState.DISABLED, StrategyState.ERROR, StrategyState.INSTALLED])
def test_no_frame_is_built_for_a_strategy_that_is_off(state, monkeypatch):
    runtime, strategy = _runtime(StrategyRuntime, 'NYSE', _history('America/New_York', '2026-12-18 00:00', '2026-12-21 09:29'),
                                 state=state)
    built = []
    real = runtime._strategy_frame
    monkeypatch.setattr(runtime, '_strategy_frame', lambda *key: built.append(key) or real(*key))
    readings = list(_readings('America/New_York', ('2026-12-21 09:30', '2026-12-21 10:10')))
    for n, when in enumerate(readings):
        if n == 90:                             # switched on: the bars made meanwhile are there
            assert built == [] and not runtime._frame_cache
            strategy.state = StrategyState.RUNNING
        runtime.on_ticker_next(new_ticker(runtime.contract, time=when.tz_convert('UTC').to_pydatetime(),
                                          bid=99.9, ask=100.1, last=100.0, volume=1000.0 + n))
    first = strategy.seen[0].index
    assert first[-1] == pd.Timestamp('2026-12-21 09:59', tz='America/New_York') and first.is_unique
    assert len(first[first >= pd.Timestamp('2026-12-21 09:30', tz='America/New_York')]) == 30


@pytest.mark.parametrize('opens_at', [0, 31, 33, 61])
def test_a_holding_of_a_strategy_that_is_off_is_managed_on_the_same_bars(opens_at):
    """Its time exit is reported bar by bar as before, also when the holding appears in the middle of a minute
    (a BUY sent just before the strategy was switched off)."""
    pair = _pair('NYSE', _history('America/New_York', '2026-12-18 00:00', '2026-12-21 09:29'),
                 state=StrategyState.DISABLED)
    for n, when in enumerate(_readings('America/New_York', ('2026-12-21 09:30', '2026-12-21 10:00'))):
        for runtime, _ in pair:
            if n == opens_at:
                runtime.auto_executor.entry[('s', 1)] = (when - pd.Timedelta(minutes=1)).tz_convert('UTC').floor('min').tz_localize(None)
            runtime.on_ticker_next(new_ticker(runtime.contract, time=when.tz_convert('UTC').to_pydatetime(),
                                              bid=99.9, ask=100.1, last=100.0, volume=1000.0 + n))
    new, old = (runtime.auto_executor.bars for runtime, _ in pair)
    assert new == old and len(old) >= 9
