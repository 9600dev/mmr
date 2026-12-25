"""An IB scan scores every name it was given.

History was fetched for the first ``top_n * 2`` names in the order they stood
in, and every other name was scored as if its change, its gap and its relative
volume were zero: in a universe of 50 the best mover was missing from the
fifteen rows returned when it stood fortieth.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from trader.tools.idea_scanner import IBIdeaScanner, TwelveDataIdeaScanner, apply_filters, PRESETS

STAR = 'S40'


class Ib:
    """Every name is up 3% on average volume; the star is up 9% on five times it."""

    def __init__(self, no_history=(), no_close=(), no_snapshot=(), unknown=()):
        self.no_history, self.no_close = set(no_history), set(no_close)
        self.no_snapshot, self.unknown = set(no_snapshot), set(unknown)
        self.histories = []

    def rpc(self, return_type=None):
        return self

    def resolve_contract(self, contract):
        if contract.symbol in self.unknown:
            return []
        return [{'conId': 1, 'symbol': contract.symbol, 'currency': 'AUD', 'primaryExchange': 'ASX'}]

    def get_snapshots_batch(self, contracts, delayed):
        rows = []
        for c in contracts:
            if c.symbol in self.no_snapshot:
                continue
            last = 10.9 if c.symbol == STAR else 10.3
            rows.append({'symbol': c.symbol, 'conId': 1, 'exchange': 'ASX', 'currency': 'AUD',
                         'last': last, 'open': 10.1, 'high': last, 'low': 10.0,
                         'close': float('nan') if c.symbol in self.no_close else 10.0,
                         'volume': 5_000_000 if c.symbol == STAR else 1_000_000,
                         'bid': last - 0.01, 'ask': last + 0.01})
        return rows

    def get_history_bars(self, contract, duration, bar_size):
        self.histories.append(contract.symbol)
        if contract.symbol in self.no_history:
            raise RuntimeError('pacing violation')
        return ([{'close': 9 + 0.02 * i, 'volume': 1_000_000} for i in range(58)]
                + [{'close': 10.0, 'volume': 1_000_000}, {'close': 10.3, 'volume': 1_000_000}])


@pytest.fixture(autouse=True)
def _plain_answers(monkeypatch):
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)


def _scan(ib, names, top_n=15, **kwargs):
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=top_n, etp_mode='none',
                      tickers=[f'S{i:02d}' for i in range(names)], **kwargs)
    reasons = {}
    for row in getattr(scanner, 'incomplete', []):
        reasons.setdefault(row['ticker'], []).append(row['reason'])
    return df, reasons


def test_the_best_mover_is_found_wherever_it_stands_in_the_list():
    ib = Ib()
    df, reasons = _scan(ib, 50)
    assert len(ib.histories) == 50 and reasons == {}
    assert df.iloc[0].ticker == STAR and df.iloc[0].change_pct == pytest.approx(9.0)


def test_a_list_too_long_for_ibs_history_is_cut_by_score_and_says_so():
    ib = Ib()
    df, reasons = _scan(ib, 100)
    assert len(ib.histories) == 60 and STAR in ib.histories
    assert df.iloc[0].ticker == STAR
    assert len(reasons) == 40 and STAR not in reasons
    assert all('60 of 100' in reason for given in reasons.values() for reason in given)


def test_a_name_the_filters_drop_takes_no_place_in_the_cut():
    ib = Ib()
    df, reasons = _scan(ib, 100, custom_filters={'min_volume': 2_000_000})
    assert ib.histories == [STAR] and list(df.ticker) == [STAR] and reasons == {}


def test_a_name_without_history_keeps_what_its_snapshot_says():
    df, reasons = _scan(Ib(no_history=[STAR]), 50, top_n=50)
    star = df[df.ticker == STAR].iloc[0]
    assert star.change_pct == pytest.approx(9.0) and star.gap_pct == pytest.approx(1.0)
    assert pd.isna(star.rel_vol)                        # not zero: unknown
    assert 'without' in reasons[STAR][0] and 'pacing violation' in reasons[STAR][0]


def test_a_change_nobody_stated_is_unknown_and_not_zero():
    ib = Ib(no_history=[STAR], no_close=[STAR])
    df, _ = _scan(ib, 50, top_n=50)
    star = df[df.ticker == STAR].iloc[0]
    assert pd.isna(star.change_pct) and pd.isna(star.gap_pct)
    kept, _ = _scan(ib, 50, top_n=50, custom_filters={'min_change_pct': -50.0})
    assert STAR not in set(kept.ticker)                 # it cannot be shown to pass


@pytest.mark.parametrize('preset', sorted(PRESETS))
def test_every_preset_can_score_an_unknown_change(preset):
    ib = Ib(no_history=[STAR], no_close=[STAR])
    df = IBIdeaScanner(ib).scan(preset, 'STK.AU.ASX', top_n=50, etp_mode='none', tickers=['S01', STAR])
    assert set(df.ticker) == {'S01', STAR}


def test_a_name_ib_does_not_answer_for_is_named():
    _, reasons = _scan(Ib(unknown=['S03'], no_snapshot=['S04']), 10)
    assert set(reasons) == {'S03', 'S04'}
    assert 'not resolved at STK.AU.ASX' in reasons['S03'][0] and 'no price' in reasons['S04'][0]


def test_a_vendor_scan_that_cuts_a_universe_says_so_too():
    """The indicator cap of the TwelveData path was by score already, and silent."""
    names = [f'AA{i}' for i in range(80)]
    client = MagicMock()
    client.quote.side_effect = lambda symbol: SimpleNamespace(as_json=lambda: {
        s: {'symbol': s, 'close': '10.3', 'open': '10.1', 'high': '10.4', 'low': '10',
            'previous_close': '10', 'volume': '2000000', 'average_volume': '1000000',
            'percent_change': '3'} for s in symbol.split(',')})
    client.time_series.return_value = SimpleNamespace(as_pandas=lambda: pd.DataFrame(
        {'close': range(100, 160)}, index=pd.bdate_range('2026-01-01', periods=60)))
    scanner = TwelveDataIdeaScanner(client)
    scanner.scan('momentum', 'universe', universe_symbols=names, etp_mode='none')
    assert len(scanner.incomplete) == 35 and '45 of 80' in scanner.incomplete[0]['reason']


def test_the_filter_treats_an_unknown_change_as_failing_a_bound_and_no_other():
    row = {'ticker': 'A', 'price': 10.0, 'volume': 1_000_000, 'change_pct': None}
    filters = PRESETS['volatile'].filters
    assert apply_filters([row], filters) == [row]
    assert apply_filters([row], PRESETS['momentum'].filters) == []
    assert apply_filters([row], PRESETS['mean-reversion'].filters) == []


# ── a day on which nothing has been traded yet ───────────────────────────────

class Closed(Ib):
    """Sydney on 2026-12-25: IB's snapshot is NaN and -1, its volume 0 and its "close" that of the session before the last one."""

    def __init__(self, traded=(), **kwargs):
        super().__init__(**kwargs)
        self.traded = traded

    def get_snapshots_batch(self, contracts, delayed):
        nan = float('nan')
        return [row if row['symbol'] in self.traded else {**row, 'last': nan, 'open': nan, 'high': nan, 'low': nan, 'bid': -1, 'ask': -1, 'close': 10.0, 'volume': 0.0}
                for row in super().get_snapshots_batch(contracts, delayed)]

    def get_history_bars(self, contract, duration, bar_size):
        bars = [dict(bar, open=bar['close'], high=bar['close'] + .2, low=bar['close'] - .1, date=f'2026-10-{day:02d}') for day, bar in enumerate(super().get_history_bars(contract, duration, bar_size)[-28:], 1)]
        bars[-2].update(close=10.0, date='2026-12-23')
        bars[-1].update(open=10.4, high=10.7, low=10.3, close=10.6, volume=2_000_000, date='2026-12-24')
        return bars


def test_a_closed_market_is_told_as_its_last_session_was():
    """Every name of Sydney fell as "price below 5" on a holiday: -1 is IB's word for no bid (paper, 2026-12-24)."""
    ib = Closed()
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01', 'S02'])
    assert scanner.session == '2026-12-24' and scanner.removed == {} and sorted(ib.histories) == ['S01', 'S02']            # one history of each
    row = df[df.ticker == 'S01'].iloc[0]
    assert (row.price, row.change_pct, row.gap_pct, row.volume, row.rel_vol) == (10.6, 6.0, 4.0, 2_000_000, 2.0)


@pytest.mark.parametrize('stated, change', [(9.98, 6.21), (10.62, 6.0)])
def test_the_change_of_the_last_session_is_from_ibs_own_close_where_it_is_that_days(monkeypatch, stated, change):
    """A daily bar ends before the auction. On the holiday IB still states the close of the 23rd, and before the open of an ordinary day that of the last session."""
    ib = Closed()
    quotes = ib.get_snapshots_batch
    monkeypatch.setattr(ib, 'get_snapshots_batch', lambda contracts, delayed: [{**row, 'close': stated} for row in quotes(contracts, delayed)])
    df = IBIdeaScanner(ib).scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01'])
    assert df.iloc[0].change_pct == change and df.iloc[0].price == 10.6


def test_a_name_that_has_traded_today_is_told_as_it_is_beside_one_that_has_not():
    scanner = IBIdeaScanner(Closed(traded=[STAR]))
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=[STAR, 'S02']).set_index('ticker')
    assert (df.price[STAR], df.volume[STAR], df.price['S02'], df.volume['S02']) == (10.9, 5_000_000, 10.6, 2_000_000)


def test_in_the_night_after_a_session_the_volume_is_that_of_the_session(monkeypatch):
    """IB clears it of what nobody streams, and leaves the last price: every name but the streamed ones fell to the volume floor (2026-12-24, 19:40 in New York)."""
    ib = Closed(traded=['S01', 'S02'])
    quotes = ib.get_snapshots_batch
    monkeypatch.setattr(ib, 'get_snapshots_batch', lambda contracts, delayed: [{**row, 'volume': 0.0} if row['symbol'] == 'S02' else row for row in quotes(contracts, delayed)])
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01', 'S02']).set_index('ticker')
    assert (df.volume['S01'], df.volume['S02'], df.price['S02']) == (1_000_000, 2_000_000, 10.6) and scanner.session == '2026-12-24'


def test_a_quiet_name_without_history_has_the_close_and_never_minus_one():
    scanner = IBIdeaScanner(Closed(no_history=['S02']))
    scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01', 'S02'])
    assert scanner.removed == {'volume below 500,000': 1} and not any('price below' in why for why in scanner.removed)


@pytest.mark.parametrize('snap, price', [
    ({'last': 5.0, 'close': 4.0}, 5.0), ({'last': float('nan'), 'close': 4.0, 'bid': -1}, 4.0), ({'last': -1, 'close': None, 'bid': 3.0, 'ask': 3.1}, 3.0),
    ({'last': float('nan'), 'close': float('nan'), 'bid': -1, 'ask': 3.1}, 3.1), ({'last': float('nan'), 'close': 0.0, 'bid': -1, 'ask': -1}, None), ({}, None)])
def test_what_is_no_price_is_not_taken_for_one(snap, price):
    rows = IBIdeaScanner._build_candidates([{'symbol': 'X', 'volume': 0, **snap}], {})
    assert [row['price'] for row in rows] == ([] if price is None else [price])
