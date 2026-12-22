"""The first bar after the feed was silent, and what a strategy may do with it.

IB reports volume as a counter for the day. A one-minute bar's volume is the
counter now less the counter when the bar began - and after an outage "when the
bar began" was the last reading before it, so everything traded while nothing
arrived was one minute's volume. ORB asks for a bar above 1.5 times the mean of
twenty: any price that had crossed the range meanwhile was "confirmed".

These tests run the real runtime and the real ORB. The EXITS were recorded on
the tree before the change (664a768f); none may be missing, late or different.
"""
import importlib.util
import logging
import pathlib

import pandas as pd
import pytest

from ib_async import Contract
from trader.common.ib_compat import new_ticker
from trader.objects import Action, BarSize
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, StrategyContext, StrategyState

ORB_FILE = pathlib.Path(__file__).parents[1] / 'strategies' / 'opening_range_breakout.py'
NY = 'America/New_York'
SHARES_PER_READING = 100.0          # every ten seconds, all day: no volume event anywhere


def _orb():
    spec = importlib.util.spec_from_file_location('orb_for_the_feed_gap', ORB_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.OpeningRangeBreakout()


def _contract(conid):
    return Contract(conId=conid, symbol=f'S{conid}', secType='STK', exchange='SMART',
                    primaryExchange='NYSE', currency='USD')


class NoHoldings:
    def open_entry_bar(self, *_):
        return None

    def managed_positions(self):
        return []


class Desk:
    """The runtime with its tick intake, and a strategy whose signals are kept."""

    def __init__(self, strategy=None, conids=(1, 2)):
        self.runtime = StrategyRuntime(
            ib_server_address='x', ib_server_port=1, strategy_runtime_ib_client_id=1, duckdb_path='',
            universe_library='u', zmq_pubsub_server_address='x', zmq_pubsub_server_port=1,
            zmq_rpc_server_address='x', zmq_rpc_server_port=1, zmq_strategy_rpc_server_address='x',
            zmq_strategy_rpc_server_port=1, zmq_messagebus_server_address='x', zmq_messagebus_server_port=1,
            strategies_directory='.', strategy_config_file='x')
        self.runtime.auto_executor = NoHoldings()
        self.runtime._isolate_callbacks = False
        self.contracts = {conid: _contract(conid) for conid in conids}
        for conid in conids:
            self.runtime._hist_bars[(conid, BarSize.Mins1)] = pd.DataFrame()
        self.strategy = strategy if strategy is not None else _orb()
        self.strategy.install(StrategyContext(
            name='orb', bar_size=BarSize.Mins1, conids=[1], universe=None, historical_days_prior=0,
            paper_only=False, storage=None, universe_accessor=None, logger=logging.getLogger('x'), params={}))
        self.strategy.state = StrategyState.RUNNING
        self.runtime.strategies[1] = [self.strategy]
        self.sent = []              # what reaches the executor: (minute, action)
        self.runtime._submit_auto_execution = self._submitted
        self.frames = {}
        asked = self.strategy.on_prices

        def on_prices(frame):
            self.frames[frame.index[-1]] = frame
            return asked(frame)
        self.strategy.on_prices = on_prices

    def _submitted(self, strategy, conid, signal, bar_ts):
        self.sent.append((bar_ts.tz_convert(NY).strftime('%H:%M'), signal.action.name))

    def tick(self, conid, when, price, volume):
        self.runtime.on_ticker_next(new_ticker(
            self.contracts[conid], time=when.tz_convert('UTC').to_pydatetime(),
            bid=price - .01, ask=price + .01, last=price, lastSize=100.0, volume=volume))

    def volume_of(self, minute):
        """That minute's volume in the newest frame handed to the strategy."""
        newest = self.frames[max(self.frames)]
        return float(newest['volume'].loc[pd.Timestamp(f'2026-12-21 {minute}', tz=NY).tz_convert('UTC')])


def worker_result(conid, bar, signal):
    from trader.strategy.callback_worker import CallbackResult
    return CallbackResult(conid, bar, None, signal)


def _price(minute, low=False):
    """Opening range 99.8-100.2, then a slow drift out of it: through its high
    at 10:52, or through its low."""
    if minute < 32:
        return 100.0 + (0.2 if minute % 2 else -0.2)
    return 100.0 + (-1 if low else 1) * 0.004 * (minute - 32)


def a_morning(desk, *, dark=(), quiet=(), low=False, heavy=(), minutes=110, other=True):
    """09:29 to 11:19 in ten-second readings. ``dark``: minutes in which NOTHING
    arrives for anyone. ``quiet``: minutes in which only instrument 1 is silent.
    ``heavy``: minutes that really trade five times the usual."""
    start, volume = pd.Timestamp('2026-12-21 09:29', tz=NY), 0.0
    for second in range(0, minutes * 60, 10):
        minute, when = second // 60, start + pd.Timedelta(seconds=second)
        volume += SHARES_PER_READING * (5 if minute in heavy else 1)
        if minute in dark:
            continue
        if other:
            desk.tick(2, when, 50.0, 7.0 * second)
        if minute not in quiet:
            desk.tick(1, when, _price(minute, low), volume)
    return desk


# --- the false entry -------------------------------------------------------

def test_without_a_gap_the_drift_is_no_breakout():
    assert a_morning(Desk()).sent == []


@pytest.mark.parametrize('dark', [range(65, 87), range(82, 84), range(83, 84)],
                         ids=['22 minutes', '2 minutes', '1 minute'])
def test_what_traded_while_the_feed_was_silent_confirms_no_entry(dark):
    assert a_morning(Desk(), dark=dark).sent == []


def test_the_first_bar_after_the_gap_keeps_only_what_was_seen_in_it():
    desk = a_morning(Desk(), dark=range(65, 87))
    assert desk.volume_of('10:33') == 600.0
    assert desk.volume_of('10:56') == 500.0       # six readings; the first is the new base
    assert desk.volume_of('10:57') == 600.0


def test_a_real_breakout_after_the_gap_is_still_bought():
    # Crosses the range high at 10:52, on five times the usual volume, half an hour after the feed came back.
    assert a_morning(Desk(), dark=range(40, 52), heavy=(83,)).sent == [('10:52', 'BUY')]


def test_an_entry_that_is_not_sent_says_why(caplog):
    with caplog.at_level(logging.WARNING):
        a_morning(Desk(), dark=range(65, 87))
    said = [r.getMessage() for r in caplog.records if 'BUY from orb' in r.getMessage()]
    assert len(said) == 1 and 'conId 1' in said[0] and 'silent' in said[0]


def test_a_signal_that_comes_back_from_the_strategys_process_is_judged_the_same():
    desk = a_morning(Desk(), dark=range(65, 87), minutes=89)
    bar = max(desk.frames)
    assert bar.tz_convert(NY).strftime('%H:%M') == '10:56'
    for action in (Action.BUY, Action.SELL):
        signal = Signal(source_name='orb', action=action, probability=.6, risk=.4)
        desk.runtime._callback_result(desk.strategy, worker_result(1, bar, signal))
    assert desk.sent == [('10:56', 'SELL')]


# --- what is not a gap -----------------------------------------------------

def test_one_quiet_instrument_while_another_ticks_is_not_a_gap():
    """A thin name's first trade after a pause is real volume and stays."""
    desk = a_morning(Desk(), quiet=range(65, 87))
    assert desk.volume_of('10:56') == 13_800.0
    assert desk.sent == [('10:56', 'BUY')]


def test_an_instrument_alone_on_the_feed_is_never_judged_silent():
    """Nothing tells its pause from the feed's, so nothing changes for it."""
    assert a_morning(Desk(), dark=range(65, 87), other=False).sent == [('10:56', 'BUY')]


def test_a_slow_feed_is_not_a_silent_one():
    """Two names that tick every fifteen seconds between them: a pause of forty is their pace, not an outage."""
    desk, start = Desk(), pd.Timestamp('2026-12-21 11:00', tz=NY)
    for n in range(40):
        desk.tick(1 + n % 2, start + pd.Timedelta(seconds=15 * n), 100.0, 1000.0 + n)
    later = start + pd.Timedelta(seconds=15 * 39 + 40)
    desk.tick(1, later, 100.0, 5000.0)
    desk.tick(1, later + pd.Timedelta(minutes=1), 100.0, 5000.0)
    assert float(desk.frames[max(desk.frames)]['volume'].iloc[-1]) == 5000.0 - 1038.0


def test_a_feed_that_slows_down_is_learned():
    """The session is over: from five readings a second to one every fifteen. A few pauses are taken for
    gaps, then fifteen seconds is the pace; and an outage does not teach the rule to miss the next one."""
    from trader.strategy.live_bars import FeedGaps
    gaps, now = FeedGaps(), pd.Timestamp('2026-12-21 21:00', tz='UTC')
    for n in range(300):
        now += pd.Timedelta(milliseconds=200)
        gaps.note(n % 5, now)
    for _ in range(3):                                      # three outages, two seconds apart
        now += pd.Timedelta(seconds=12)
        gaps.note(0, now)
        for n in range(10):
            now += pd.Timedelta(milliseconds=200)
            gaps.note(n % 5, now)
    assert len(gaps.resumed) == 3
    for n in range(120):
        now += pd.Timedelta(seconds=15)
        gaps.note(n % 5, now)
    assert len(gaps.resumed) < 3 + 15 and gaps.resumed[-1] < now - pd.Timedelta(minutes=20)


def test_a_gap_inside_one_minute_takes_nothing_from_that_minute():
    desk, start = Desk(), pd.Timestamp('2026-12-21 11:00', tz=NY)
    for second in list(range(0, 65)) + list(range(100, 200)):        # silent 11:01:05 to 11:01:40
        desk.tick(1, start + pd.Timedelta(seconds=second), 100.0, 10.0 * second)
        desk.tick(2, start + pd.Timedelta(seconds=second), 50.0, 10.0 * second)
    newest = desk.frames[max(desk.frames)]
    assert list(newest['volume']) == [590.0, 600.0, 600.0]


def test_a_second_gap_right_after_the_first_is_seen_too():
    desk = a_morning(Desk(), dark=[*range(65, 80), *range(81, 87)])
    assert desk.volume_of('10:49') == 500.0 and desk.volume_of('10:56') == 500.0
    assert desk.sent == []


def test_the_volume_that_arrives_after_the_first_quote_is_still_the_gaps():
    """A stream asked for again sends its quote first and its counter a moment later."""
    desk = a_morning(Desk(), minutes=65)
    back, counter = pd.Timestamp('2026-12-21 10:56', tz=NY), 65 * 600.0
    for second in range(0, 190, 10):
        when, silent = back + pd.Timedelta(seconds=second), 22 * 600.0
        desk.tick(2, when, 50.0, 1e6 + second)
        desk.tick(1, when, 100.22, float('nan') if second < 70 else counter + silent + 10 * second)
    assert desk.sent == []
    assert desk.volume_of('10:57') == 400.0


def test_a_bar_buffer_built_later_from_the_kept_ticks_knows_the_gap():
    """A strategy deployed after the outage reads bars made from the retained ticks."""
    desk = Desk()
    del desk.runtime.strategies[1]
    a_morning(desk, dark=range(65, 87), minutes=95)
    desk.runtime.strategies[1] = [desk.strategy]
    when = pd.Timestamp('2026-12-21 11:04', tz=NY)
    desk.tick(1, when, 100.3, 95 * 600.0 + 100.0)
    assert desk.volume_of('10:33') == 600.0
    assert desk.volume_of('10:56') == 500.0


# --- exits: recorded before the change --------------------------------------

EXITS_BEFORE = {
    'no gap': (dict(low=True, heavy=(83,)), [('10:52', 'SELL')]),
    'broken during a gap of 22 minutes': (dict(low=True, dark=range(65, 87)), [('10:56', 'SELL')]),
    'broken during a gap of one minute': (dict(low=True, dark=range(83, 84)), [('10:53', 'SELL')]),
    'one quiet instrument': (dict(low=True, quiet=range(65, 87)), [('10:56', 'SELL')]),
    'alone on the feed': (dict(low=True, dark=range(65, 87), other=False), [('10:56', 'SELL')]),
    'a while after a gap': (dict(low=True, dark=range(30, 40), heavy=(83,)), [('10:52', 'SELL')]),
}


@pytest.mark.parametrize('name', EXITS_BEFORE)
def test_every_exit_sent_before_is_sent_on_the_same_bar(name):
    how, sold = EXITS_BEFORE[name]
    assert [x for x in a_morning(Desk(), **how).sent if x[1] == 'SELL'] == sold


def test_an_exit_the_gaps_volume_used_to_hold_back_goes_out():
    """The gap's volume stayed in the mean of twenty, so a real break of the low
    ten minutes later, on twice the usual volume, was not confirmed."""
    def low_break(desk):
        start, volume = pd.Timestamp('2026-12-21 09:29', tz=NY), 0.0
        for second in range(0, 110 * 60, 10):
            minute, when = second // 60, start + pd.Timedelta(seconds=second)
            volume += SHARES_PER_READING * (2 if minute == 97 else 1)
            if 65 <= minute < 87:
                continue
            desk.tick(2, when, 50.0, 7.0 * second)
            desk.tick(1, when, 99.0 if minute >= 97 else _price(minute) if minute < 32 else 100.0, volume)
        return desk
    assert low_break(Desk()).sent == [('11:06', 'SELL')]


# --- daily bars ------------------------------------------------------------

def test_a_daily_bar_still_reports_the_days_counter():
    from trader.strategy.live_bars import DailySessionBuckets, LiveBarBuffer
    from trader.data.market_data import normalize_ticker

    def reading(when, volume):
        return normalize_ticker(new_ticker(_contract(1), time=pd.Timestamp(when, tz=NY).tz_convert('UTC').to_pydatetime(),
                                           bid=9.0, ask=9.2, last=9.1, volume=volume))
    buffer = LiveBarBuffer(None, '1D', daily_sessions=DailySessionBuckets('NYSE'))
    buffer.append(reading('2026-12-21 10:00', 1_000.0))
    buffer.append(reading('2026-12-21 11:00', 90_000.0), after_gap=True)
    assert buffer.current['volume'] == 90_000.0 and not buffer.gap_volume
