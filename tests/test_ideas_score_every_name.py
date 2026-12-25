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

from trader.tools.idea_scanner import IBIdeaScanner, IdeaScannerError, TwelveDataIdeaScanner, apply_filters, PRESETS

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
    assert (df.volume['S01'], df.volume['S02'], df.price['S02']) == (1_000_000, 2_000_000, 10.6) and scanner.session is None and df.session['S02'] == '2026-12-24'


def _reasons(scanner):
    return {row['ticker']: row['reason'] for row in scanner.incomplete}


def test_a_quiet_name_without_its_last_session_is_named_and_not_dropped_as_thin():
    """The strongest mover of 61, 25 million shares, was "volume below 500,000" when it stood last in the list (the critic, 2026-12-24)."""
    scanner = IBIdeaScanner(Closed(no_history=['S02']))
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01', 'S02'])
    assert list(df.ticker) == ['S01'] and scanner.removed == {} and 'its daily history could not be read: pacing violation' in _reasons(scanner)['S02']
    ib = Closed()
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=100, etp_mode='none', tickers=[f'S{i:02d}' for i in range(62)])
    assert len(df) == len(ib.histories) == IBIdeaScanner.HISTORY_FETCHES == 60 and set(_reasons(scanner)) == {'S60', 'S61'} and 'for 60 names at most: name fewer' in _reasons(scanner)['S60']
    with pytest.raises(IdeaScannerError, match='IB has no volume of today for it, and its daily history could not be read'):
        IBIdeaScanner(Closed(no_history=['S01'])).scan('momentum', 'STK.AU.ASX', etp_mode='none', tickers=['S01'])


def test_the_day_is_said_of_the_row_where_the_list_has_two():
    """A live AAPL beside a quiet KO of the 23rd: the whole list was called the session of the 23rd (the critic)."""
    scanner = IBIdeaScanner(Closed(traded=[STAR]))
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=[STAR, 'S02']).set_index('ticker')
    assert scanner.session is None and df.session['S02'] == '2026-12-24' and pd.isna(df.session[STAR])
    scanner.scan('momentum', 'STK.AU.ASX', top_n=1, etp_mode='none', tickers=['S02'])
    assert scanner.session == '2026-12-24'
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=1, etp_mode='none', tickers=[STAR])                  # the same scanner again: nothing is left of the scan before
    assert scanner.session is None and 'session' not in df.columns


def test_a_spread_that_nobody_quotes_is_unknown():
    df = IBIdeaScanner(Closed(traded=[STAR])).scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=[STAR, 'S02']).set_index('ticker')
    assert df.spread_pct[STAR] > 0 and pd.isna(df.spread_pct['S02'])


@pytest.mark.parametrize('snap, price', [
    ({'last': 5.0, 'close': 4.0}, 5.0), ({'last': float('nan'), 'close': 4.0, 'bid': -1}, None), ({'last': -1, 'close': None, 'bid': 3.0, 'ask': 3.2}, 3.0),
    ({'last': float('nan'), 'close': 200.0, 'bid': 217.9, 'ask': 218.1}, 217.9),
    ({'last': float('nan'), 'close': float('nan'), 'bid': -1, 'ask': 3.1}, 3.1), ({'last': float('nan'), 'close': 0.0, 'bid': -1, 'ask': -1}, None), ({}, None)])
def test_what_is_no_price_is_not_taken_for_one(snap, price):
    rows = IBIdeaScanner._build_candidates([{'symbol': 'X', 'volume': 0, **snap}], {})
    assert [row['price'] for row in rows] == ([] if price is None else [price])


def test_a_name_without_a_last_price_is_measured_from_its_quote_and_never_from_the_close_before():
    """200 the day before, 217.90 to 218.10 now: it read 200 and 0%, and passed --max-price 205 (the critic)."""
    quoted, silent = ({'symbol': name, 'volume': 5_000, 'last': float('nan'), 'close': 200.0, **more} for name, more in (('Q', {'bid': 217.9, 'ask': 218.1}), ('S', {'bid': -1, 'ask': -1})))
    assert {row['ticker']: (row['price'], row['change_pct']) for row in IBIdeaScanner._build_candidates([quoted, silent], {})} == {'Q': (217.9, 8.95)}


@pytest.mark.parametrize('volume', [float('nan'), -1, 0, None])
def test_a_daily_bar_without_a_volume_is_no_session_to_tell(monkeypatch, volume):
    ib = Closed()
    bars = ib.get_history_bars
    monkeypatch.setattr(ib, 'get_history_bars', lambda *asked: [*bars(*asked)[:-1], {**bars(*asked)[-1], 'volume': volume}] if asked[0].symbol == 'S02' else bars(*asked))
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01', 'S02'], custom_filters={'min_volume': 0})
    assert list(df.ticker) == ['S01'] and 'no price or no volume for one of its last two sessions' in _reasons(scanner)['S02']


def test_the_spread_of_now_does_not_judge_the_price_of_then(monkeypatch):
    """A close of 71 and a bid and an ask of 78.10 and 81.90 before the open: left out for a spread above 5% (the critic)."""
    ib = Closed()
    quotes = ib.get_snapshots_batch
    monkeypatch.setattr(ib, 'get_snapshots_batch', lambda contracts, delayed: [{**row, 'bid': 11.0, 'ask': 12.5} for row in quotes(contracts, delayed)])
    df = IBIdeaScanner(ib).scan('momentum', 'STK.AU.ASX', top_n=5, etp_mode='none', tickers=['S01'])
    assert list(df.ticker) == ['S01'] and df.iloc[0].spread_pct is None and df.iloc[0].price == 10.6


def test_a_name_whose_history_is_there_takes_no_place_in_the_cut():
    """Sixty quiet names and a live one: 61 histories were fetched, and S59 was left out because "history was fetched for 60 only" (the critic)."""
    ib = Closed(traded=['S60'])
    scanner = IBIdeaScanner(ib)
    df = scanner.scan('momentum', 'STK.AU.ASX', top_n=15, etp_mode='none', tickers=[f'S{i:02d}' for i in range(61)])
    assert len(ib.histories) == 61 and scanner.incomplete == [] and len(df) == 15


def test_a_change_that_nobody_knows_is_none_on_the_screen_and_in_the_filter(monkeypatch, capsys):
    from trader import mmr_cli as cli
    from trader.tools.idea_scanner import to_dataframe
    row, = IBIdeaScanner._build_candidates([{'symbol': 'S', 'volume': 5_000_000, 'last': 200.0, 'close': float('nan'), 'bid': -1, 'ask': -1}], {})
    removed: dict = {}
    assert apply_filters([row], PRESETS['momentum'].filters, removed=removed) == [] and removed == {'change not known': 1}
    df = to_dataframe([{**row, 'score': 1.0, 'signal': 'WATCH'}])
    df.attrs['looked_at'] = {'names': 1, 'removed': {}}
    sdk = MagicMock()
    sdk.scan_ideas.return_value = df
    monkeypatch.setattr(cli, '_json_mode', False)
    cli.dispatch(sdk, cli.build_parser().parse_args(['ideas', 'momentum', '--location', 'STK.AU.ASX']))
    said = capsys.readouterr().out
    assert 'change n/a' in said and '0.00%' not in said


@pytest.mark.parametrize('answer, says', [(SimpleNamespace(last=218.0, bid=217.9, ask=218.1), 'it has a price now, asked for by itself: look again'), (SimpleNamespace(last=float('nan'), bid=-1, ask=None), ''), (None, '')])
def test_a_name_that_answers_when_it_is_asked_again_is_not_said_to_have_no_price(answer, says):
    from trader.tools.idea_scanner import why_no_quote
    client = MagicMock()
    client.rpc.return_value.get_snapshot.return_value = answer
    assert why_no_quote(client, object(), True) == says


def test_every_reason_is_told_where_no_name_is_left(monkeypatch):
    """KO without a history hid that AAPL has a price when it is asked again (the critic)."""
    ib = Closed(no_history=['S01'])
    quotes = ib.get_snapshots_batch
    monkeypatch.setattr(ib, 'get_snapshots_batch', lambda contracts, delayed: [row if row['symbol'] == 'S01' else {**row, 'volume': 5e6} for row in quotes(contracts, delayed)])
    monkeypatch.setattr(ib, 'get_snapshot', lambda contract, delayed: SimpleNamespace(last=218.0, bid=None, ask=None), raising=False)
    with pytest.raises(IdeaScannerError) as refused:
        IBIdeaScanner(ib).scan('momentum', 'STK.AU.ASX', etp_mode='none', tickers=['S01', 'S02', 'S03'])
    said = str(refused.value)
    assert 'S01: not scored: IB has no volume of today' in said and 'S02: not scored: IB gave no price for it in the list - it has a price now' in said and 'S03: not scored: IB gave no price for it in the list' in said
