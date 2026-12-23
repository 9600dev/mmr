"""`mmr ideas` and `mmr movers` before the regular session opens.

2026-12-23, 07:40 New York. `--source massive` answered "12443 name(s) looked at: 12443 price
below 5" for every preset: until 09:30 the snapshot's bar of the day is all zeros, and it was read
as the price. The default source has no pre-market; its gaps of the day before were shown as if
they were this morning's.
"""
import datetime as dt
import json
from types import SimpleNamespace

import pytest

from test_idea_scanner import _make_snapshot
from test_ideas_in_session import Vendor
from trader import mmr_cli as cli
from trader.sdk import MMR
from trader.tools.idea_scanner import IdeaScanner, PRESETS, traded_before_the_open, TwelveDataIdeaScanner


def _before_the_open(ticker, last=43.41, before=40.83, so_far=1_686_064, day_before=34_352_452, minute=True):
    """As the vendor sent it on 2026-12-23: zeros for the day, a last trade, a last minute."""
    snap = _make_snapshot(ticker, prev_close=before, prev_volume=day_before, change_pct=(last / before - 1) * 100,
                          bid=last - 0.01, ask=last + 0.01)
    snap.day = SimpleNamespace(open=0, high=0, low=0, close=0, volume=0, vwap=0)
    snap.last_trade = SimpleNamespace(price=last)
    snap.min = SimpleNamespace(close=last, accumulated_volume=so_far) if minute else None
    return snap


class Massive:
    def __init__(self, movers, market=()):
        self.movers, self.market, self.asked = movers, market, []

    def get_snapshot_direction(self, market_type, direction):
        self.asked.append(direction)
        return self.movers if direction == 'gainers' else []

    def get_snapshot_all(self, market_type, tickers=None):
        self.asked.append(tickers or 'market')
        return self.market


def _scan(vendor, preset, monkeypatch, **kwargs):
    scanner = IdeaScanner(vendor)
    monkeypatch.setattr(scanner, '_fetch_indicators', lambda tickers, indicators: {})
    return scanner, scanner.scan(preset, etp_mode='none', **kwargs)


def test_the_gap_before_the_open_is_the_one_so_far(monkeypatch):
    _, found = _scan(Massive([], [_before_the_open('MP')]), 'gap-up', monkeypatch, source='tickers', tickers=['MP'])
    (row,) = found.to_dict('records')
    assert (row['price'], row['volume'], row['gap_pct'], row['avg_volume']) == (43.41, 1_686_064, 6.32, 34_352_452)
    assert row['before_open'] and row['volume_partial']
    assert row['rel_vol'] is None and row['range_pct'] is None and row['vwap'] is None      # nothing to say yet


@pytest.mark.parametrize('preset', list(PRESETS))
def test_every_preset_scores_a_name_that_has_not_opened(preset, monkeypatch):
    last = 38.0 if PRESETS[preset].filters.max_change_pct is not None else 43.41
    _, found = _scan(Massive([], [_before_the_open('MP', last=last)]), preset, monkeypatch, source='tickers', tickers=['MP'])
    assert found.ticker.tolist() == ['MP']


def test_the_whole_market_is_looked_at_when_the_movers_have_not_opened(monkeypatch):
    """Before the open the vendor's movers are warrants of a few cents."""
    vendor = Massive([_before_the_open('NXGLW', last=0.0077, before=0.0017)], [_before_the_open('MP'), _before_the_open('USAR', 6.05, 5.58)])
    _, found = _scan(vendor, 'gap-up', monkeypatch)
    assert sorted(found.ticker) == ['MP', 'USAR'] and vendor.asked[-1] == 'market'


def test_in_session_the_movers_are_looked_at_as_before(monkeypatch):
    vendor = Massive([_make_snapshot('MP', price=43.41, prev_close=40.83)])
    _, found = _scan(vendor, 'momentum', monkeypatch)
    assert found.ticker.tolist() == ['MP'] and vendor.asked == ['gainers', 'losers'] and 'before_open' not in found


def test_one_mover_that_has_not_opened_yet_does_not_change_what_a_session_looks_at(monkeypatch):
    vendor = Massive([_make_snapshot('MP', price=43.41, prev_close=40.83), _before_the_open('HALT')])
    _, found = _scan(vendor, 'momentum', monkeypatch)
    assert sorted(found.ticker) == ['HALT', 'MP'] and vendor.asked == ['gainers', 'losers']


def test_a_thin_name_is_judged_by_the_day_before(monkeypatch):
    scanner, found = _scan(Massive([], [_before_the_open('THIN', day_before=9_000, so_far=300)]), 'gap-up', monkeypatch,
                           source='tickers', tickers=['THIN'])
    assert found.empty and scanner.removed == {'volume below 300,000': 1}


@pytest.mark.parametrize('snap, expected', [
    (_make_snapshot('A', price=50.0), None), (_before_the_open('A'), (43.41, 1_686_064)),
    (_before_the_open('A', minute=False), (43.41, 0)), (SimpleNamespace(day=None, min=None, last_trade=None), None),
    (SimpleNamespace(day=SimpleNamespace(close=0)), None)])
def test_what_has_traded_before_the_open(snap, expected):
    assert traded_before_the_open(snap) == expected


@pytest.mark.parametrize('detail', [False, True])
def test_movers_before_the_open_have_a_price(detail, monkeypatch):
    mmr = MMR.__new__(MMR)
    monkeypatch.setattr(MMR, '_massive_client', property(lambda self: Massive([_before_the_open('HTCR', 2.52, 1.10, 26_415_465)])))
    (row,) = mmr.movers_detail(num=1) if detail else mmr.movers().to_dict('records')
    assert (row['close'], row['volume']) == (2.52, 26_415_465) and row.get('open') is None


class Dated(Vendor):
    day = '2026-12-22'

    def quote(self, symbol):
        asked = super().quote(symbol).as_json()
        return SimpleNamespace(as_json=lambda: {name: {**row, 'datetime': self.day} for name, row in asked.items()})


@pytest.mark.parametrize('days_ago, said', [(1, True), (0, False)])
def test_a_scan_of_the_last_session_says_so(days_ago, said, monkeypatch, capsys):
    from zoneinfo import ZoneInfo
    day = f"{dt.datetime.now(ZoneInfo('America/New_York')) - dt.timedelta(days=days_ago):%Y-%m-%d}"
    monkeypatch.setattr(Dated, 'day', day)
    monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: Dated()))
    asked = cli.build_parser().parse_args(['ideas', 'gap-up', '--source', 'twelvedata', '--include-etp'])
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_ideas(MMR.__new__(MMR), asked)
    out = capsys.readouterr()
    assert (f'those of the session of {day}' in ' '.join((out.out + out.err).split())) is said
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_ideas(MMR.__new__(MMR), asked)
    assert json.loads(capsys.readouterr().out)['looked_at']['session'] == day


def test_a_vendor_that_dates_nothing_is_not_quoted_as_dated():
    scanner = TwelveDataIdeaScanner(None)
    scanner._build_candidates([{'symbol': 'A', 'close': '30'}])
    assert scanner.session is None
