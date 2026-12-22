"""The lookahead check covers ``on_bar``, not only ``precompute``.

The backtester hands ``on_bar`` the WHOLE price frame and the whole state and
an index. Every array of ``precompute`` can be honest and the strategy still
read ``index + 1``. Found 2026-12-22: a ten-bar crossing whose ``on_bar`` read
the next close passed the gauntlet, and a backtest of it on noise reported a
Sharpe of 95.
"""

import importlib
import threading
from pathlib import Path

import pytest

from trader.data.gauntlet_store import GauntletStore
from trader.mmr_cli import _gauntlet_check_lookahead, _gauntlet_run
from trader.objects import Action
from trader.simulation import synthetic_markets as sm
from trader.simulation.lookahead_check import (LookaheadDetected, assert_no_lookahead,
                                               compare_on_bar, lookahead_report)
from trader.trading.strategy import Signal, Strategy

REPO = Path(__file__).resolve().parent.parent


class Crossing(Strategy):
    """Honest: a close that crosses its ten-bar mean, on bars up to ``index``."""

    def precompute(self, prices):
        close = prices['close']
        return {'close': close.to_numpy(), 'mean': close.rolling(10).mean().to_numpy()}

    def _signal(self, before, now, level):
        if now > level and before <= level:
            return Signal(source_name='x', action=Action.BUY, probability=0.6, risk=0.4)
        if now < level and before >= level:
            return Signal(source_name='x', action=Action.SELL, probability=0.6, risk=0.4)
        return None

    def on_bar(self, prices, state, index):
        if index < 10:
            return None
        close = state['close']
        return self._signal(close[index - 1], close[index], state['mean'][index])


class NextCloseFromState(Crossing):
    def on_bar(self, prices, state, index):
        if index < 10 or index + 1 >= len(prices):
            return None
        close = state['close']
        return self._signal(close[index], close[index + 1], state['mean'][index])


class NextCloseUnguarded(Crossing):
    """The same without the length guard: it raises on the last bar only."""

    def on_bar(self, prices, state, index):
        if index < 10:
            return None
        close = state['close']
        return self._signal(close[index], close[index + 1], state['mean'][index])


class NextCloseFromPrices(Crossing):
    def on_bar(self, prices, state, index):
        if index < 10 or index + 1 >= len(prices):
            return None
        close = prices['close']
        return self._signal(close.iloc[index], close.iloc[index + 1], state['mean'][index])


class NextCloseFromATable(Crossing):
    """State held as a DataFrame and as a nested dict is state all the same."""

    def precompute(self, prices):
        state = super().precompute(prices)
        return {**state, 'table': prices[['close']], 'nested': {'close': state['close']}}

    def on_bar(self, prices, state, index):
        if index < 10 or index + 1 >= len(state['table']):
            return None
        close = state['nested']['close']
        return self._signal(close[index], close[index + 1], state['mean'][index])


class SizedByTheFuture(Crossing):
    """Signals on the right bars; how sure it is comes from the next close."""

    def on_bar(self, prices, state, index):
        signal = super().on_bar(prices, state, index)
        if signal is not None and index + 1 < len(prices):
            rises = state['close'][index + 1] > state['close'][index]
            signal.probability = 0.9 if rises else 0.55
        return signal


class CountsBars(Crossing):
    """Honest, and keeps state between bars: at most one signal in 20 bars."""

    def __init__(self):
        super().__init__()
        self.last = -100
        self.seen = []

    def on_bar(self, prices, state, index):
        self.seen.append(index)
        assert self.seen == list(range(index + 1)), 'every bar once, in order'
        signal = super().on_bar(prices, state, index)
        if signal is None or index - self.last < 20:
            return None
        self.last = index
        return signal


class KeepsNotesInTheState(Crossing):
    """The same, remembered in the dict that ``precompute`` returned."""

    def precompute(self, prices):
        return {**super().precompute(prices), 'last': -100}

    def on_bar(self, prices, state, index):
        signal = super().on_bar(prices, state, index)
        if signal is None or index - state['last'] < 20:
            return None
        state['last'] = index
        return signal


class OnBarOnly(Strategy):
    """No precompute at all, and the next close."""

    def on_bar(self, prices, state, index):
        if index < 1 or index + 1 >= len(prices):
            return None
        close = prices['close']
        if close.iloc[index + 1] > close.iloc[index] * 1.001:
            return Signal(source_name='x', action=Action.BUY, probability=0.6, risk=0.4)
        return None


class HonestOnBarOnly(Strategy):
    def on_bar(self, prices, state, index):
        if index < 1:
            return None
        close = prices['close']
        if close.iloc[index] > close.iloc[index - 1] * 1.001:
            return Signal(source_name='x', action=Action.BUY, probability=0.6, risk=0.4)
        return None


@pytest.mark.parametrize('leak', [
    NextCloseFromState, NextCloseUnguarded, NextCloseFromPrices, NextCloseFromATable,
    SizedByTheFuture, OnBarOnly])
def test_an_on_bar_that_reads_ahead_is_caught(leak):
    with pytest.raises(LookaheadDetected) as caught:
        assert_no_lookahead(leak(), sm.ohlcv_choppy())
    assert caught.value.key == 'on_bar'
    assert 'on_bar' in str(caught.value) and f'bar {caught.value.index}' in str(caught.value)


@pytest.mark.parametrize('honest', [Crossing, CountsBars, KeepsNotesInTheState,
                                    HonestOnBarOnly])
def test_an_honest_on_bar_passes_and_the_report_counts_what_was_compared(honest):
    frame = sm.ohlcv_choppy()
    report = lookahead_report(honest(), frame)
    assert report.on_bar_compared == len(frame)
    assert report.on_bar_signals > 0


def test_the_strategy_handed_in_is_left_as_it_was():
    strategy = CountsBars()
    assert_no_lookahead(strategy, sm.ohlcv_choppy())
    assert strategy.seen == [] and strategy.last == -100


def test_on_prices_only_has_nothing_to_compare():
    """The default ``on_bar`` hands ``on_prices`` a frame cut at the bar: it
    cannot see ahead, and replaying it would cost O(N^2)."""
    class PricesOnly(Strategy):
        def on_prices(self, prices):
            raise AssertionError('not called')

    assert lookahead_report(PricesOnly(), sm.ohlcv_choppy()).on_bar_compared == 0


# ---------------------------------------------------------------------------
# Through the gauntlet
# ---------------------------------------------------------------------------

PEEK = '''
from trader.objects import Action
from trader.trading.strategy import Signal, Strategy


class Peek(Strategy):
    def precompute(self, prices):
        return {'close': prices['close'].to_numpy(),
                'mean': prices['close'].rolling(10).mean().to_numpy()}

    def on_bar(self, prices, state, index):
        if index < 10 or index + 1 >= len(prices):
            return None
        close, mean = state['close'], state['mean']
        if close[index + 1] > mean[index] and close[index] <= mean[index]:
            return Signal(source_name='p', action=Action.BUY, probability=0.6, risk=0.4)
        if close[index + 1] < mean[index] and close[index] >= mean[index]:
            return Signal(source_name='p', action=Action.SELL, probability=0.6, risk=0.4)
        return None
'''


def test_the_gauntlet_refuses_it(tmp_path, tmp_duckdb_path):
    module = tmp_path / 'peek.py'
    module.write_text(PEEK)
    result = _gauntlet_run(module, 'Peek', tmp_duckdb_path)
    s2 = result['checks']['s2_lookahead']
    assert s2['status'] == 'fail', s2
    assert 'on_bar' in s2['detail']
    assert result['verdict'] == 'FAIL'
    assert GauntletStore(tmp_duckdb_path).has_pass(result.get('code_hash', ''), 'Peek') is False


def test_a_strategy_with_on_bar_and_no_precompute_is_evaluated():
    s2 = _gauntlet_check_lookahead(OnBarOnly)
    assert s2['status'] == 'fail' and 'on_bar' in s2['detail'], s2
    s2 = _gauntlet_check_lookahead(HonestOnBarOnly)
    assert s2['status'] == 'pass' and s2['on_bar_signals'] > 0, s2


class OnlyOnAHalt(Strategy):
    """Signals on a halt's flat bars only, which no frame of S2 has and the
    battery of S3 does, and reads the next bar there."""

    def precompute(self, prices):
        close = prices['close']
        return {'close': close.to_numpy(), 'volume': prices['volume'].to_numpy()}

    def on_bar(self, prices, state, index):
        if index < 1 or index + 1 >= len(prices) or state['volume'][index] != 0:
            return None
        if state['volume'][index + 1] > 0:                      # the halt ends next
            return Signal(source_name='h', action=Action.BUY, probability=0.6, risk=0.4)
        return None


def test_every_frame_on_which_s3_sees_a_signal_is_compared():
    s2 = _gauntlet_check_lookahead(OnlyOnAHalt)
    assert s2['status'] == 'fail' and 'on_bar' in s2['detail'], s2


class HoldsALock(HonestOnBarOnly):
    """Cannot be walked twice: said, and never passed unexamined."""

    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()


def test_a_strategy_that_cannot_be_copied_is_not_passed_unexamined():
    s2 = _gauntlet_check_lookahead(HoldsALock)
    assert s2['status'] == 'fail' and 'lookahead check raised' in s2['detail'], s2


# Every strategy of the repository that has an on_bar of its own.
STRATEGIES = [('gap_reversion', 'GapReversion'), ('keltner_breakout', 'KeltnerBreakout'),
              ('late_day_momentum', 'LateDayMomentum'), ('linear_model_daily', 'LinearModelDaily'),
              ('opening_drive_fade', 'OpeningDriveFade'),
              ('opening_range_breakout', 'OpeningRangeBreakout'),
              ('smi_crossover', 'SMICrossOver'), ('vbt_macd_bb', 'VbtMacdBB'),
              ('vwap_reclaim', 'VwapReclaim'), ('vwap_reversion', 'VwapReversion')]


@pytest.mark.parametrize('module, class_name', STRATEGIES)
def test_the_repositorys_strategies_do_not_read_ahead(module, class_name):
    cls = getattr(importlib.import_module(f'strategies.{module}'), class_name)
    signals = 0
    for frame in (sm.ohlcv_choppy(), sm.session_trending(), sm.session_choppy(),
                  sm.session_halts(), sm.daily_trending(), sm.daily_choppy()):
        bars, seen = compare_on_bar(cls(), frame)
        assert bars == len(frame)
        signals += seen
    assert signals > 0, 'nothing was compared where it matters'


def test_the_list_above_is_complete():
    listed = {module for module, _ in STRATEGIES}
    having = {path.stem for path in (REPO / 'strategies').glob('*.py')
              if 'def on_bar(' in path.read_text()}
    assert having == listed
