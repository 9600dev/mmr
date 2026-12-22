"""`mmr ideas --universe` scores the instruments that are IN the universe.

The US data vendors were asked for the bare tickers of a universe and answer
with the US listing: the ASX member CSL came back as "Carlisle Companies Inc",
scored on that company's prices, with nothing in the row to say so.
"""

import dataclasses
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from trader import mmr_cli as cli
from trader.data.data_access import SecurityDefinition
from trader.data.universe import UniverseAccessor
from trader.sdk import MMR
from trader.tools.idea_scanner import IdeaScannerError


def _definition(symbol, conid, exchange, currency, sec_type='STK'):
    fields = {f.name: '' if f.type in (str, 'str') else 0
              for f in dataclasses.fields(SecurityDefinition)}
    fields.update(symbol=symbol, conId=conid, exchange='SMART', primaryExchange=exchange,
                  currency=currency, secType=sec_type)
    return SecurityDefinition(**fields)


AMD, BRK_B = _definition('AMD', 4391, 'NASDAQ', 'USD'), _definition('BRK B', 72063691, 'NYSE', 'USD')
CSL_ASX = _definition('CSL', 4036818, 'ASX', 'AUD')
WES_ASX = _definition('WES', 4037041, 'ASX', 'AUD')
F_OPTION = _definition('F', 777, 'CBOE', 'USD', 'OPT')


class Vendor:
    """TwelveData as it answers: a mapping by ticker, each the US listing."""

    def __init__(self):
        self.asked = []

    def quote(self, symbol):
        self.asked += symbol.split(',')
        rows = {s: {'symbol': s, 'name': f'{s} Inc', 'exchange': 'NYSE', 'currency': 'USD',
                    'close': '110', 'open': '104', 'high': '112', 'low': '103',
                    'previous_close': '100', 'volume': '9000000', 'average_volume': '3000000',
                    'percent_change': '10'} for s in symbol.split(',')}
        return SimpleNamespace(as_json=lambda: rows if len(rows) > 1 else rows[symbol])

    def time_series(self, **kwargs):
        import pandas as pd
        return SimpleNamespace(as_pandas=lambda: pd.DataFrame(
            {'close': [100.0 + i for i in range(60)]}, index=pd.bdate_range('2026-01-01', periods=60)))


class Ib:
    """trader_service: every ticker resolves on the exchange it is asked for on."""

    def __init__(self):
        self.asked = []

    def rpc(self, return_type=None):
        return self

    def resolve_contract(self, contract):
        self.asked.append((contract.symbol, contract.exchange))
        return [{'conId': 1, 'symbol': contract.symbol, 'currency': 'AUD', 'primaryExchange': 'ASX'}]

    def get_snapshots_batch(self, contracts, delayed):
        return [{'symbol': c.symbol, 'conId': c.conId, 'exchange': c.primaryExchange,
                 'currency': c.currency, 'last': 110.0, 'open': 104.0, 'high': 112.0, 'low': 103.0,
                 'close': 100.0, 'volume': 9_000_000, 'bid': 109.9, 'ask': 110.1} for c in contracts]

    def get_history_bars(self, contract, duration, bar_size):
        return [{'close': 100.0 + i / 10, 'volume': 3_000_000} for i in range(60)]


@pytest.fixture
def mmr(tmp_path, monkeypatch):
    path = str(tmp_path / 'main.duckdb')
    accessor = UniverseAccessor(path, 'Universes')
    for name, members in {'mixed': (AMD, CSL_ASX, BRK_B, F_OPTION), 'sydney': (CSL_ASX, WES_ASX)}.items():
        for definition in members:
            accessor.insert(name, definition)
    vendor, ib = Vendor(), Ib()
    monkeypatch.setattr(MMR, '_twelvedata_client', vendor, raising=False)
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)
    one = object.__new__(MMR)
    one._container = SimpleNamespace(config=lambda: {'duckdb_path': path, 'universe_library': 'Universes'})
    one._client = ib
    monkeypatch.setattr(MMR, '_rpc', ib, raising=False)
    return SimpleNamespace(scan=one.scan_ideas, vendor=vendor, ib=ib)


def test_a_foreign_member_is_not_scored_on_the_us_company_of_that_ticker(mmr):
    df = mmr.scan('momentum', 'universe', universe='mixed', data_source='twelvedata', etp_mode='none')
    assert mmr.vendor.asked == ['AMD', 'BRK.B']               # the vendor's spelling of a class share
    assert sorted(df.ticker) == ['AMD', 'BRK.B']
    left_out = {row['ticker']: row['reason'] for row in df.attrs['incomplete']}
    assert set(left_out) == {'CSL', 'F'}
    assert 'ASX/AUD' in left_out['CSL'] and '4036818' in left_out['CSL'] and '--location' in left_out['CSL']
    assert 'OPT' in left_out['F']


@pytest.mark.parametrize('source', ['twelvedata', 'massive'])
def test_a_universe_with_no_us_listing_is_refused_by_name(mmr, monkeypatch, source):
    massive = MagicMock()
    monkeypatch.setattr(MMR, '_massive_client', massive, raising=False)
    with pytest.raises(IdeaScannerError) as refused:
        mmr.scan('momentum', 'universe', universe='sydney', data_source=source, etp_mode='none')
    for word in ('CSL', 'WES', 'ASX/AUD', '--location', source):
        assert word in str(refused.value)
    assert mmr.vendor.asked == [] and not massive.method_calls


def test_the_ib_path_does_not_look_for_a_us_member_on_another_exchange(mmr):
    """The same mistake the other way round: AMD asked for on the ASX is
    whatever company trades there under that ticker."""
    df = mmr.scan('momentum', 'universe', universe='mixed', location='STK.AU.ASX', etp_mode='none')
    assert mmr.ib.asked == [('CSL', 'ASX')]
    assert list(df.ticker) == ['CSL']
    assert {row['ticker'] for row in df.attrs['incomplete']} == {'AMD', 'BRK B', 'F'}


def test_every_row_names_its_listing(mmr):
    us = mmr.scan('momentum', 'tickers', tickers=['CSL', 'AMD'], data_source='twelvedata', etp_mode='none')
    assert set(zip(us.exchange, us.currency)) == {('NYSE', 'USD')}
    asx = mmr.scan('momentum', 'universe', universe='sydney', location='STK.AU.ASX', etp_mode='none')
    assert set(zip(asx.exchange, asx.currency)) == {('ASX', 'AUD')}


@pytest.fixture
def command(mmr, monkeypatch, capsys):
    monkeypatch.setattr('trader.tools.idea_scanner.default_etp_cache_path', lambda: '')

    def run(*argv, as_json):
        monkeypatch.setattr(cli, '_json_mode', as_json)
        cli._handle_ideas(SimpleNamespace(scan_ideas=mmr.scan), cli.build_parser().parse_args(
            ['ideas', 'momentum', '--include-etp', *argv]))
        out = capsys.readouterr().out
        return json.loads(out[out.index('{"data"'):]) if as_json else ' '.join(out.split())
    return run


def test_the_json_names_the_listing_and_what_was_left_out(command):
    reply = command('--universe', 'mixed', '--source', 'twelvedata', as_json=True)
    assert {(r['ticker'], r['exchange'], r['currency']) for r in reply['data']} == {
        ('AMD', 'NYSE', 'USD'), ('BRK.B', 'NYSE', 'USD')}
    assert {r['ticker'] for r in reply['incomplete']} == {'CSL', 'F'}


def test_the_table_names_the_listing_and_what_was_left_out(command):
    out = command('--universe', 'mixed', '--source', 'twelvedata', as_json=False)
    assert 'AMD AMD Inc NYSE USD $110.00' in out
    assert 'CSL' in out and 'ASX/AUD listing' in out
    out = command('--universe', 'sydney', '--location', 'STK.AU.ASX', as_json=False)
    assert 'CSL ASX AUD 110.00' in out
