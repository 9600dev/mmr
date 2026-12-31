"""`7203.T`, `7203 --exchange TYO` and `scan --location STK.JP.TSEJ` were refused with no word of what IB calls them (paper, 2026-12-24).

Only the refusal says more. Nothing is looked up under the other name: a ticker that MMR guessed is another instrument."""

import types
from unittest.mock import MagicMock

import pandas as pd
import pytest

from trader import mmr_cli
from trader.sdk import _MARKET_NAMES, _MARKETS_ELSEWHERE, MMR, market_in_words
from trader.tools.idea_scanner import _AT_THE_SCANNER, _LOCATION_EXCHANGE, IBIdeaScanner, IdeaScannerError, locations_in_words


@pytest.mark.parametrize('typed, exchange, says', [
    ('7203.T', '', 'if Tokyo is meant: 7203 --exchange TSEJ'), ('7203', 'tyo', 'if Tokyo is meant: 7203 --exchange TSEJ'), ('7203', 'TSE', 'if Tokyo is meant: 7203 --exchange TSEJ (TSE is Toronto)'),
    ('0700.HK', '', 'if Hong Kong is meant: 700 --exchange SEHK'), ('0005', 'HKEX', 'if Hong Kong is meant: 5 --exchange SEHK'), ('bhp.ax', '', 'if Sydney is meant: BHP --exchange ASX'),
    ('VOD.L', '', 'if London is meant: VOD --exchange LSE'), ('SHOP.TO', '', 'if Toronto is meant: SHOP --exchange TSE'), ('SAP', 'XETRA', 'if Xetra is meant: SAP --exchange IBIS'),
    ('7203.T', 'TYO', 'if Tokyo is meant: 7203 --exchange TSEJ'), ('7203.T', 'TSEJ', 'if Tokyo is meant: 7203 --exchange TSEJ'), ('0700.HK', 'HKEX', 'if Hong Kong is meant: 700 --exchange SEHK'), ('BRK.B', 'LON', 'if London is meant: BRK.B --exchange LSE'),
    ('SHOP', 'TSE', ''), ('7203', 'TSEJ', ''), ('BRK.B', 'ASX', ''), ('BHP', 'ASX', ''), ('7203', '', ''), ('T', '', ''), ('.T', '', ''), ('BRK.B', '', ''), ('AAPL', 'NASDAQ', ''), (265598, '', ''), (None, None, ''), ('', '', '')])
def test_what_ib_calls_it(typed, exchange, says):
    assert market_in_words(typed, exchange) == says


def test_no_name_belongs_to_two_markets_and_none_is_one_of_ibs():
    names = [name for theirs in _MARKETS_ELSEWHERE.values() for name in theirs]
    assert len(names) == len(set(names)) and not set(names) & set(_MARKETS_ELSEWHERE) and set(_MARKETS_ELSEWHERE) == set(_MARKET_NAMES)


def _mmr(answer) -> MMR:
    sdk = object.__new__(MMR)
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value.resolve_symbol = client.rpc.return_value.resolve_contract = answer
    sdk._client = client
    return sdk


@pytest.mark.parametrize('typed, exchange, says', [('7203.T', '', ' (if Tokyo is meant: 7203 --exchange TSEJ)'), ('7203', 'TYO', ' (if Tokyo is meant: 7203 --exchange TSEJ)'), ('NOSUCH', 'ASX', '')])
def test_the_refusal_says_it_and_asks_nothing_under_the_other_name(typed, exchange, says):
    asked = MagicMock(return_value=[])
    with pytest.raises(ValueError) as refused:
        _mmr(asked)._resolve_contract(typed, exchange=exchange)
    assert str(refused.value) == f'Could not resolve symbol: {typed}{says}'
    named = [getattr(value, 'symbol', value) for call in asked.call_args_list for value in (*call.args, *call.kwargs.values())]
    assert typed in named and (typed == '7203' or '7203' not in named) and 'TSEJ' not in str(asked.call_args_list)


def test_a_letter_that_can_be_a_market_or_a_share_class_is_told_as_both():
    assert mmr_cli._as_ib_spells_it('BAC.L') == 'if London is meant: BAC --exchange LSE; IB writes a share class with a space, "BAC L", and a preferred share as "BAC PRL"'
    assert mmr_cli._as_ib_spells_it('BRK.B').startswith('IB writes a share class') and mmr_cli._as_ib_spells_it('7203', 'STK', 'TYO') == 'if Tokyo is meant: 7203 --exchange TSEJ'


def test_a_conid_is_told_from_a_ticker():
    assert 'nothing is looked up by a conId here: name the symbol' in mmr_cli._as_ib_spells_it('265598') and mmr_cli._as_ib_spells_it('7203') == ''


def test_a_search_of_us_shares_refuses_a_ticker_from_abroad_before_it_asks_the_vendor(monkeypatch):
    """`ideas --tickers AAPL 7203.T`: the vendor refused the list for the one, in words about a missing parameter."""
    sdk, said = MagicMock(), []
    monkeypatch.setattr(mmr_cli, 'print_status', lambda text, *_, success=True, **__: said.append((success, text)))
    mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(['ideas', 'momentum', '--tickers', 'AAPL', 'BRK.B', '7203.T']))
    assert len(said) == 1 and said[0][0] is False and said[0][1].startswith('7203.T: if Tokyo is meant: 7203 --exchange TSEJ. Without --location') and not sdk.scan_ideas.called


def test_a_location_that_is_none_is_answered_with_those_that_are():
    said = locations_in_words('stk.jp.tsej')
    assert said.startswith('Whole markets: STK.US, ') and 'STK.JP.TSE,' in said and 'STK.AU.ASX' in said and not any(theirs in said for theirs in _AT_THE_SCANNER.values())
    assert [code for code in (*_LOCATION_EXCHANGE, 'stk.au.asx') if locations_in_words(code)] == []


REFUSED = 'IB refused the market scan (error 162): not configured [location STK.JP.TSEJ, scan TOP_PERC_GAIN, instrument STK]'


@pytest.mark.parametrize('location, said, more', [
    ('STK.JP.TSEJ', REFUSED, '. Whole markets: '), ('STK.HK.SEHK', REFUSED, ''), ('STK.JP.TSEJ', 'the market scan TOP_PERC_GAIN of STK.JP.TSEJ had no answer', '')])
def test_a_refused_scan_names_the_markets_only_when_the_location_was_none(location, said, more):
    sdk = _mmr(MagicMock())
    sdk._client.rpc.return_value.scanner_data.side_effect = RuntimeError(said)
    with pytest.raises(RuntimeError) as refused:
        sdk.scan(location_code=location)
    assert str(refused.value).startswith(said + more) and (more or str(refused.value) == said)


@pytest.mark.parametrize('location, more', [('STK.JP.TSEJ', '. Whole markets: '), ('STK.HK.SEHK', '. Try --tickers or --universe')])
def test_so_does_a_refused_search_for_ideas(location, more):
    client = MagicMock()
    client.rpc.return_value.scanner_data.side_effect = RuntimeError(REFUSED)
    with pytest.raises(IdeaScannerError) as refused:
        IBIdeaScanner(client).scan(preset='momentum', location=location)
    assert str(refused.value).startswith(REFUSED + more)


def test_a_search_says_what_the_scan_was_asked_for(monkeypatch, capsys):
    """Ten minutes before the open of Tokyo one name in fifty was looked at: the preset asks IB for the volume of today (2026-12-24)."""
    scanner = types.SimpleNamespace(incomplete=[], looked_at=1, removed={'change below 2%': 1}, scanned_for={'price_from': 1.0, 'volume_today_from': 500_000})
    df = MMR._with_incomplete([], scanner, pd.DataFrame())
    assert df.attrs['looked_at'] == {'names': 1, 'removed': {'change below 2%': 1}, 'scanned_for': {'price_from': 1.0, 'volume_today_from': 500_000}}
    sdk = MagicMock()
    sdk.scan_ideas.return_value = df
    mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(['ideas', 'momentum', '--location', 'STK.JP.TSE']))
    said = ' '.join(capsys.readouterr().out.split())
    assert '1 name(s) looked at: 1 change below 2%' in said and 'IB was asked for shares at 1 or more, 500,000 or more of them traded today' in said


def test_the_scan_that_is_asked_for_is_the_one_that_is_told(monkeypatch):
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)
    client = MagicMock()
    client.rpc.return_value.scanner_data.return_value = []
    scanner = IBIdeaScanner(client)
    with pytest.raises(IdeaScannerError, match='returned no results.*asked for shares at 5 or more, 500,000 or more of them traded today'):
        scanner.scan(preset='momentum', location='STK.JP.TSE')
    asked = client.rpc.return_value.scanner_data.call_args.kwargs
    assert scanner.scanned_for == {'price_from': asked['above_price'], 'volume_today_from': asked['above_volume']} and asked['above_volume'] > 0


def test_the_hours_of_a_city_are_among_those_of_every_market(monkeypatch):
    sdk = MagicMock()
    sdk.check_ib_upstream.return_value = None
    sdk.trading_hours.side_effect = ValueError('Could not resolve symbol: Tokyo')
    said = []
    monkeypatch.setattr(mmr_cli, 'print_status', lambda text, *_, **__: said.append(str(text)))
    mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(['market-hours', 'Tokyo']))
    assert any('market-hours --sessions' in text for text in said)
