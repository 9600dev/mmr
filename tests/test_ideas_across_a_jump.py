"""An average across a payout, a merger or a split says nothing of the price after it.

SLTE paid out 108.246 dollars a share on 2026-12-15, with a split of 1 for 30 that the vendor had put into its closes:
116.10 the day before, 10.40 on the day. On 2026-12-30 `ideas mean-reversion` had it first of all, with an RSI of 7 and
7.26 dollars against an average of 57.17.
"""
from unittest.mock import MagicMock

import pandas as pd
import pytest

from trader.tools import idea_scanner as scanner

BEFORE = [116.0 + (at % 3) * 0.4 for at in range(40)]
AFTER = [10.40, 10.65, 10.29, 10.04, 8.34, 8.18, 8.22, 7.52, 7.63, 7.85, 7.26]
NAMES = ['rsi', 'sma_20', 'sma_50']


def test_what_lies_before_a_jump_is_in_no_indicator_and_the_reason_is_told():
    values, why = scanner.indicators_of(BEFORE + AFTER, NAMES)
    assert values == {'rsi': None, 'sma_20': None, 'sma_50': None}
    assert why == ('scored without rsi, sma_20, sma_50: its close went from 116 to 10.4 in one session, 11 session(s) ago (a payout, a merger, '
                   'a split or a crash), and what is before that says nothing of it now')


def test_an_indicator_that_the_closes_since_then_are_enough_for_is_told():
    since = AFTER + [7.3, 7.4, 7.2, 7.1, 7.5]
    values, why = scanner.indicators_of(BEFORE + since, ['rsi', 'ema_9'])
    assert why is None and values == {'rsi': scanner.compute_rsi(since), 'ema_9': scanner.compute_ema(since, 9)}


@pytest.mark.parametrize('falls_to, is_one', [(0.41, False), (0.39, True), (2.4, False), (2.6, True)])
def test_a_bad_day_is_no_jump(falls_to, is_one):
    closes = BEFORE + [BEFORE[-1] * falls_to] * 20
    assert (scanner.since_the_last_jump(closes)[1] is not None) is is_one
    values, why = scanner.indicators_of(closes, NAMES)
    assert (why is not None) is is_one and (values['sma_50'] is None) is is_one


def test_only_the_last_jump_counts_and_a_price_that_moves_on_is_none():
    assert scanner.since_the_last_jump([100.0, 10.0, 1.0, 1.1]) [0] == [1.0, 1.1]
    assert scanner.since_the_last_jump(BEFORE) == (BEFORE, None) and scanner.since_the_last_jump([]) == ([], None)
    assert scanner.indicators_of(BEFORE[:10], NAMES) == ({'rsi': None, 'sma_20': None, 'sma_50': None}, None), 'a young share is no jump'


def test_the_scan_of_twelvedata_names_it():
    client = MagicMock()
    closes = {'SLTE': BEFORE + AFTER, 'ABC': BEFORE + BEFORE[:11]}
    client.time_series.side_effect = lambda symbol, **_: MagicMock(as_pandas=lambda: pd.DataFrame(
        {'close': closes[symbol][::-1]}, index=pd.bdate_range(end='2026-12-30', periods=51)[::-1]))
    scan = scanner.TwelveDataIdeaScanner.__new__(scanner.TwelveDataIdeaScanner)
    scan._client, scan.incomplete = client, []
    told = scan._fetch_indicators(['SLTE', 'ABC'], NAMES)
    assert told['SLTE'] == {'rsi': None, 'sma_20': None, 'sma_50': None} and None not in told['ABC'].values()
    (row,) = scan.incomplete
    assert row['ticker'] == 'SLTE' and row['reason'].startswith('scored without rsi, sma_20, sma_50: its close went from 116 to 10.4')
