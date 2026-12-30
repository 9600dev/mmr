"""A bid or an ask that is far from the last trade says so.

Without a subscription for Toronto IB sends the quotes of one small venue there, reported live: SHOP on 2026-12-30 had a
bid of 167.88 and no ask while it traded at 255.94. `propose SHOP SELL --market` showed the bid and said nothing of it.
"""
import json
import math
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from trader import mmr_cli
from trader.sdk import MMR, with_a_word_on_the_book

NAN = float('nan')
WHY = (': a thin book, or the quote of one small venue only (IB sends no more where this account has no subscription for the market). '
       'An order at the market can fill there: state a limit')


@pytest.mark.parametrize('bid, ask, last, note', [
    (167.88, NAN, 255.94, 'the bid of 167.88 is 34% below the last trade'),
    (99.0, 126.0, 100.0, 'the ask of 126 is 26% above the last trade'),
    (0.02, 0.05, 0.03, 'the bid of 0.02 is 33% below the last trade and the ask of 0.05 is 67% above the last trade'),
    (120.0, 121.0, 100.0, 'the bid of 120 is 20% above the last trade and the ask of 121 is 21% above the last trade'),
    (90.0, 110.0, 100.0, None), (264.12, 264.48, 264.6, None), (NAN, NAN, 100.0, None), (99.0, 101.0, NAN, None), (0.0, -1.0, 100.0, None), (None, None, None, None)])
def test_a_side_that_is_more_than_a_tenth_away_is_named(bid, ask, last, note):
    quote = {'symbol': 'SHOP', 'bid': bid, 'ask': ask, 'last': last}
    said = with_a_word_on_the_book(quote)
    assert said.get('quote_note') == (note and note + WHY)
    assert {name: value for name, value in said.items() if name != 'quote_note'} == quote


def _mmr(ticker, monkeypatch):
    sdk = MMR.__new__(MMR)
    monkeypatch.setattr(MMR, '_rpc', MagicMock())
    monkeypatch.setattr('trader.sdk.consume', lambda _asked: ticker)
    contract = SimpleNamespace(symbol='SHOP', conId=7, secType='STK', exchange='SMART', primaryExchange='TSE', currency='CAD')
    monkeypatch.setattr(sdk, '_resolve_contract', lambda *_a, **_k: contract, raising=False)
    monkeypatch.setattr(sdk, '_strip_own_quotes', lambda rows: rows, raising=False)
    return sdk


def test_the_snapshot_and_the_batch_say_it(monkeypatch):
    ticker = SimpleNamespace(contract=SimpleNamespace(symbol='SHOP', conId=7), bid=167.88, ask=-1.0, last=255.94, close=255.61, volume=21_923.0, marketDataType=1)
    said = _mmr(ticker, monkeypatch).snapshot('SHOP', source='ib', exchange='TSE', currency='CAD')
    assert said['bid'] == 167.88 and math.isnan(said['ask']) and said['quote_note'].startswith('the bid of 167.88 is 34% below the last trade: a thin book')
    rows = [{'symbol': 'SHOP', 'bid': 167.88, 'ask': -1, 'last': 255.94}, {'symbol': 'ENB', 'bid': 71.26, 'ask': 71.28, 'last': 71.26}]
    assert ['quote_note' in row for row in _mmr(rows, monkeypatch).snapshot_batch(['SHOP', 'ENB'])] == [True, False]


def test_what_our_own_order_stands_at_is_not_the_market_and_no_note(monkeypatch):
    ticker = SimpleNamespace(contract=SimpleNamespace(symbol='SHOP', conId=7), bid=167.88, ask=256.0, last=255.94, close=255.61, volume=21_923.0, marketDataType=1)
    sdk = _mmr(ticker, monkeypatch)
    monkeypatch.setattr(sdk, '_strip_own_quotes', lambda rows: [{**row, 'bid': NAN} for row in rows], raising=False)
    assert 'quote_note' not in sdk.snapshot('SHOP', source='ib')


@pytest.mark.parametrize('as_json', [True, False])
def test_propose_shows_it(as_json, monkeypatch, capsys):
    snapshot = with_a_word_on_the_book({'symbol': 'SHOP', 'bid': 167.88, 'ask': NAN, 'last': 255.94})
    sdk = MagicMock()
    sdk.propose.return_value = (207, {}, snapshot)
    sdk.proposal_detail.return_value = None
    mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args([*(['--json'] if as_json else []), 'propose', 'SHOP', 'SELL', '--market', '--quantity', '10', '--exchange', 'TSE', '--currency', 'CAD']))
    said = capsys.readouterr()
    if as_json:
        assert json.loads(said.out)['data']['snapshot']['quote_note'] == snapshot['quote_note']
    else:
        assert 'the bid of 167.88 is 34% below the last trade' in ' '.join((said.out + said.err).split())
