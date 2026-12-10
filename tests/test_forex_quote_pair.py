"""`forex snapshot` / `forex quote` on the IB source: the pair quoted is the pair named (G101).

Both functions label their answer with the pair the caller wrote. Neither IB
path was executed by any test at a46ee8a (the vendor paths were). For a pair
quoted in USD they are right, and that is pinned here. For any other quote
currency they resolve the BASE currency alone, which the resolver completes
with USD - so `forex snapshot EURGBP` returns the EUR.USD quote under the label
EUR/GBP, and `forex snapshot USDJPY` asks for USD.USD and fails. Those cases
are ``xfail(strict)`` naming BUG-95: a quote, not an order, but shown under
another pair's name.

Stack: real SDK, real service methods, IDEALPRO scripted to answer for exactly
the pair asked (``catalogue_harness.idealpro``); the quote itself is a real
ib_async Ticker with bid != ask != last.
"""
from __future__ import annotations

import pytest

from catalogue_harness import (
    IDEALPRO_PAIRS, LIBRARY, Service, catalogue_config, idealpro, json_cli, sdk_for,
)
from trader.data.universe import UniverseAccessor

_BUG_95 = pytest.mark.xfail(strict=True, reason=(
    'BUG-95: forex_snapshot / forex_quote resolve the base currency alone, so the quote currency is dropped '
    'and completed with USD (EUR.USD is quoted under the label EUR/GBP; USDJPY asks for USD.USD and fails)'))

# (pair as typed, base, quote). The first three are quoted in USD and are right today.
PAIRS = [
    pytest.param('EURUSD', 'EUR', 'USD'),
    pytest.param('GBP/USD', 'GBP', 'USD'),
    pytest.param('C:AUDUSD', 'AUD', 'USD'),
    pytest.param('EURGBP', 'EUR', 'GBP', marks=_BUG_95),
    pytest.param('EUR/GBP', 'EUR', 'GBP', marks=_BUG_95),
    pytest.param('GBPJPY', 'GBP', 'JPY', marks=_BUG_95),
    pytest.param('USDJPY', 'USD', 'JPY', marks=_BUG_95),
    pytest.param('AUDJPY', 'AUD', 'JPY', marks=_BUG_95),
]


@pytest.fixture
def service(tmp_path):
    return Service(UniverseAccessor(str(tmp_path / 'catalogue.duckdb'), LIBRARY), ib=idealpro)


def quoted(service):
    """The contract the quote was fetched for."""
    contract, = service.snapshots
    return contract.symbol, contract.currency, contract.conId, contract.secType, contract.exchange


@pytest.mark.parametrize('pair,base,quote', PAIRS)
def test_forex_snapshot_quotes_the_pair_it_labels(service, pair, base, quote):
    snapshot = sdk_for(service).forex_snapshot(pair)
    assert snapshot['pair'] == f'{base}/{quote}'
    assert quoted(service) == (base, quote, IDEALPRO_PAIRS[(base, quote)], 'CASH', 'IDEALPRO')


@pytest.mark.parametrize('pair,base,quote', PAIRS)
def test_forex_quote_quotes_the_pair_it_labels(service, pair, base, quote):
    quote_answer = sdk_for(service).forex_quote(base.lower(), quote.lower())
    assert quote_answer['pair'] == f'{base}/{quote}'
    assert quoted(service) == (base, quote, IDEALPRO_PAIRS[(base, quote)], 'CASH', 'IDEALPRO')


def test_the_snapshot_is_the_tickers_own_numbers(service):
    """Bid, ask and last are three different numbers in the fixture: none is mistaken for
    another, and the sizes and the day's range come through."""
    snapshot = sdk_for(service).forex_snapshot('EURUSD')
    assert snapshot == {'pair': 'EUR/USD', 'bid': 1.0712, 'bidSize': 2_000_000.0, 'ask': 1.0716,
                        'askSize': 1_500_000.0, 'last': 1.0714, 'open': 1.0690, 'high': 1.0731,
                        'low': 1.0688, 'close': 1.0701, 'time': None}


def test_the_quote_is_the_tickers_own_numbers(service):
    assert sdk_for(service).forex_quote('EUR', 'USD') == {
        'pair': 'EUR/USD', 'bid': 1.0712, 'ask': 1.0716, 'last': 1.0714, 'time': None}


def test_a_pair_ib_does_not_list_is_refused_and_nothing_is_quoted(service):
    sdk = sdk_for(service)
    with pytest.raises(ValueError, match='Could not resolve symbol'):
        sdk.forex_snapshot('XXXUSD')
    with pytest.raises(ValueError, match='Could not resolve symbol'):
        sdk.forex_quote('XXX', 'USD')
    assert service.snapshots == []


# ---------------------------------------------------------------------------
# The same through the CLI
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('pair,base,quote', PAIRS)
def test_cli_forex_snapshot_source_ib(service, capsys, monkeypatch, tmp_path, pair, base, quote):
    """`mmr forex snapshot <pair> --source ib` (typed in lower case)."""
    catalogue_config(monkeypatch, str(tmp_path / 'catalogue.duckdb'))
    document = json_cli(sdk_for(service), capsys, 'forex', 'snapshot', pair.lower(), '--source', 'ib')
    assert document['data']['pair'] == f'{base}/{quote}'
    assert (document['data']['bid'], document['data']['ask'], document['data']['last']) == (1.0712, 1.0716, 1.0714)
    assert quoted(service)[:3] == (base, quote, IDEALPRO_PAIRS[(base, quote)])


@pytest.mark.parametrize('pair,base,quote', PAIRS)
def test_cli_forex_quote_source_ib(service, capsys, monkeypatch, tmp_path, pair, base, quote):
    """`mmr forex quote <base> <quote> --source ib`."""
    catalogue_config(monkeypatch, str(tmp_path / 'catalogue.duckdb'))
    document = json_cli(sdk_for(service), capsys, 'forex', 'quote', base.lower(), quote.lower(), '--source', 'ib')
    assert document['data']['pair'] == f'{base}/{quote}'
    assert document['title'] == f'Forex Quote: {base}/{quote} (ib)'
    assert quoted(service)[:3] == (base, quote, IDEALPRO_PAIRS[(base, quote)])
