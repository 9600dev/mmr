"""`mmr ideas` while the market is open (TwelveData, the default source).

2026-12-22, 14:00 New York, a day with movers of 40%: `ideas momentum` and
`ideas gap-up` answered nothing and did not say why. The vendor's volume
during the session is one venue's (AMD 414,847 shares where IB had 14.96
million), below every preset's floor; 22 of the 25 movers it gave cost less
than the presets' 5 dollars; and a mover's record has no open, so no gap.
"""

import time
from types import SimpleNamespace

import pandas as pd
import pytest

from trader.tools.idea_scanner import (
    IBIdeaScanner, IdeaScanner, IdeaScannerError, PRESETS, TwelveDataIdeaScanner, apply_filters,
)


class Vendor:
    def __init__(self, open_now=True, volume=40_000, average=9_000_000, names=('MP', 'USAR'), refused=False, last=None):
        self.open_now, self.volume, self.average, self.names, self.refused = open_now, volume, average, names, refused
        self.last = last                                   # seconds since the session's last tick
        self.movers, self.quoted = [], []

    def get_market_movers(self, **asked):
        self.movers.append(asked)
        change = 9.0 if asked['direction'] == 'gainers' else -9.0
        return SimpleNamespace(as_json=lambda: {'values': [
            {'symbol': f'{name}{"" if change > 0 else "D"}', 'name': name, 'exchange': 'NYSE', 'last': 41.96,
             'high': 42.5, 'low': 39.0, 'volume': self.volume, 'change': 3.4, 'percent_change': change}
            for name in self.names]})

    def quote(self, symbol):
        self.quoted += symbol.split(',')
        if self.refused:
            raise RuntimeError('You have run out of API credits')
        return SimpleNamespace(as_json=lambda: {name: {
            'symbol': name, 'close': '41.96', 'open': '40.00', 'high': '42.5', 'low': '39.0', 'previous_close': '38.50',
            'percent_change': '9.0' if not name.endswith('D') else '-9.0', 'volume': str(self.volume), 'currency': 'USD',
            'average_volume': str(self.average), 'is_market_open': self.open_now,
            'last_quote_at': None if self.last is None else int(time.time() - self.last)} for name in symbol.split(',')})

    def time_series(self, **asked):
        return SimpleNamespace(as_pandas=lambda: pd.DataFrame(
            {'close': range(100, 160)}, index=pd.bdate_range('2026-01-01', periods=60)))


def _scan(vendor, preset='momentum', **kwargs):
    scanner = TwelveDataIdeaScanner(vendor)
    return scanner, scanner.scan(preset, etp_mode='none', **kwargs)


def test_in_session_the_average_day_answers_for_the_volume():
    _, found = _scan(Vendor())
    assert sorted(found.ticker) == ['MP', 'USAR']
    assert found.avg_volume.tolist() == [9_000_000] * 2 and found.volume_partial.all()
    assert found.rel_vol.isna().all()                       # one venue against the whole market says nothing


def test_a_name_that_trades_little_on_an_average_day_is_still_left_out():
    scanner, found = _scan(Vendor(average=120_000))
    assert found.empty and scanner.looked_at == 2 and scanner.removed == {'volume below 500,000': 2}


def test_a_busy_day_in_a_quiet_name_passes_on_what_has_traded():
    _, found = _scan(Vendor(volume=2_500_000, average=376_000))
    assert len(found) == 2


def test_after_the_session_the_days_volume_is_judged_as_before():
    scanner, found = _scan(Vendor(open_now=False, volume=300_000))
    assert found.empty and scanner.removed == {'volume below 500,000': 2}
    _, found = _scan(Vendor(open_now=False, volume=18_000_000))
    assert found.rel_vol.tolist() == [2.0, 2.0] and not found.volume_partial.any()


@pytest.mark.parametrize('last, partial', [(0, True), (12 * 60, True), (89 * 60, True), (91 * 60, False),
                                           (17 * 3600, False), (None, False)])
def test_the_first_90_minutes_after_the_close_are_judged_like_the_session(last, partial):
    # 2026-12-22: AMD's volume was one venue's at 16:30 and half too high at 16:55, `is_market_open` false since 16:03.
    scanner, found = _scan(Vendor(open_now=False, last=last))
    if partial:
        assert len(found) == 2 and found.volume_partial.all() and found.rel_vol.isna().all()
    else:
        assert found.empty and scanner.removed == {'volume below 500,000': 2}


def test_a_mover_has_a_gap():
    _, found = _scan(Vendor(), 'gap-up')
    assert found.gap_pct.tolist() == [3.9, 3.9]


@pytest.mark.parametrize('preset, directions', [
    ('momentum', ['gainers']), ('gap-up', ['gainers']), ('breakout', ['gainers']),
    ('gap-down', ['losers']), ('mean-reversion', ['losers']), ('volatile', ['gainers', 'losers'])])
def test_only_the_lists_a_preset_can_use_are_asked_for(preset, directions):
    vendor = Vendor()
    _scan(vendor, preset)
    assert [asked['direction'] for asked in vendor.movers] == directions
    floor = PRESETS[preset].filters.min_price
    assert all(asked['outputsize'] == 50 and float(asked['price_greater_than']) == floor for asked in vendor.movers)


def test_a_change_filter_of_the_callers_decides_the_lists_too():
    vendor = Vendor()
    _scan(vendor, custom_filters={'min_change_pct': -20.0, 'min_price': 12.0})
    assert [asked['direction'] for asked in vendor.movers] == ['gainers', 'losers']
    assert vendor.movers[0]['price_greater_than'] == '12.0'


def test_only_a_mover_that_passes_on_price_and_change_is_quoted():
    vendor = Vendor()
    scanner, found = _scan(vendor, custom_filters={'min_change_pct': 10.0})
    assert found.empty and vendor.quoted == [] and scanner.removed == {'change below 10%': 2}


def test_movers_that_cannot_be_quoted_are_an_error_and_not_no_ideas():
    with pytest.raises(IdeaScannerError, match='none of the 2 movers could be quoted: .*out of API credits'):
        _scan(Vendor(refused=True))


@pytest.mark.parametrize('ticker, kept', [
    ('NWS', True), ('NWSA', True), ('NOW', True), ('LAWS', True), ('GOEVW', False), ('ABCWS', False), ('ABC.WS', False),
    ('SBXE.WT', False), ('BACC.R', False)])
def test_a_warrant_is_told_from_a_company_whose_ticker_ends_the_same(ticker, kept):
    rows = TwelveDataIdeaScanner(None)._build_candidates([{'symbol': ticker, 'close': '30'}])
    assert [row['ticker'] for row in rows] == ([ticker] if kept else [])


def test_the_filter_names_what_it_took_out():
    row = {'ticker': 'A', 'price': 10.0, 'volume': 1_000_000, 'change_pct': 3.0, 'spread_pct': 9.0}
    removed = {}
    kept = apply_filters([row, {**row, 'price': 2.0}, {**row, 'price': 3.0}, {**row, 'spread_pct': None}],
                         PRESETS['momentum'].filters, removed=removed)
    assert len(kept) == 1 and removed == {'price below 5': 2, 'spread above 5%': 1}


def test_ib_states_no_vwap_and_none_is_shown():
    row = IBIdeaScanner(None)._build_candidates([{'symbol': 'BHP', 'last': 40.0, 'close': 39.0, 'volume': 5}], {})[0]
    assert row['vwap'] is None


class TestWhatTheCommandSays:
    def _run(self, monkeypatch, capsys, *argv, as_json=False):
        import trader.mmr_cli as cli
        from trader.sdk import MMR
        mmr = MMR.__new__(MMR)
        mmr._td_client = None
        monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: Vendor(average=1_000)))
        monkeypatch.setattr(cli, '_json_mode', as_json)
        cli._handle_ideas(mmr, cli.build_parser().parse_args(
            ['ideas', 'momentum', '--source', 'twelvedata', '--include-etp', *argv]))
        return capsys.readouterr()

    def test_an_empty_answer_says_what_was_looked_at(self, monkeypatch, capsys):
        said = self._run(monkeypatch, capsys)
        assert '2 name(s) looked at: 2 volume below 500,000' in said.out + said.err

    def test_and_so_does_the_document(self, monkeypatch, capsys):
        import json
        document = json.loads(self._run(monkeypatch, capsys, as_json=True).out)
        assert document['data'] == []
        assert document['looked_at'] == {'names': 2, 'removed': {'volume below 500,000': 2}}
