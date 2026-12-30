"""Snapshot fixes (2026-11-05 smoke test).

- IB '-1' no-data sentinels became real numbers (closed ASX: bid=-1/ask=-1)
- `close` meant previous close on IB but last price on twelvedata
- `snapshot BHP --exchange ASX` silently returned the NYSE ADR via twelvedata
- snapshot-batch over IB was hard-coded to delayed data
"""
import argparse
import math
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import trader.mmr_cli as cli
from trader.sdk import MMR, normalize_ib_quote


def test_ib_sentinels_become_nan():
    q = normalize_ib_quote({'bid': -1, 'bidSize': 0, 'ask': -1, 'askSize': 0, 'last': None,
                            'close': 59.0, 'volume': -1})
    assert math.isnan(q['bid']) and math.isnan(q['bidSize'])
    assert math.isnan(q['ask']) and math.isnan(q['last']) and math.isnan(q['volume'])
    assert q['close'] == 59.0 and q['previous_close'] == 59.0
    assert math.isnan(q['change']) and q['source'] == 'ib'


def test_ib_change_derived_from_previous_close():
    q = normalize_ib_quote({'bid': 344.22, 'ask': 344.32, 'last': 344.29, 'close': 349.51})
    assert q['change'] == pytest.approx(-5.22)
    assert q['change_pct'] == pytest.approx(-1.4935, abs=1e-3)


@pytest.fixture
def _td_mmr(monkeypatch):
    def make(payload):
        mmr = MMR.__new__(MMR)
        client = MagicMock()
        client.quote.return_value.as_json.return_value = payload
        monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: client), raising=False)
        return mmr
    return make


def test_twelvedata_close_means_previous_close(_td_mmr):
    mmr = _td_mmr({'symbol': 'AAPL', 'close': '343.77', 'previous_close': '349.51',
                   'open': '353.9', 'high': '355.38', 'low': '342.1', 'volume': '1',
                   'change': '-5.7', 'percent_change': '-1.6', 'datetime': '2026-11-05'})
    q = mmr.snapshot('AAPL', source='twelvedata')
    assert q['last'] == 343.77
    assert q['close'] == q['previous_close'] == 349.51
    assert q['source'] == 'twelvedata'


def test_twelvedata_refuses_exchange_hint(_td_mmr):
    mmr = _td_mmr({})
    with pytest.raises(ValueError, match='--source ib'):
        mmr.snapshot('BHP', exchange='ASX', currency='AUD', source='twelvedata')


@pytest.mark.parametrize('kw, expected', [
    (dict(source='twelvedata', exchange='', currency=''), 'twelvedata'),
    (dict(source='ib', exchange='', currency=''), 'ib'),
    (dict(source=None, exchange='ASX', currency=''), 'ib'),
    (dict(source=None, exchange='', currency='AUD'), 'ib'),
])
def test_effective_snapshot_source(kw, expected):
    assert cli._effective_snapshot_source(argparse.Namespace(**kw)) == expected


def test_batch_ib_path_is_live_by_default():
    mmr = MMR.__new__(MMR)
    calls = []
    client = MagicMock()
    client.is_setup = True
    def _batch(contracts, delayed):
        calls.append(delayed)
        return [{'symbol': 'AAPL', 'bid': 1.0, 'ask': 1.1, 'last': 1.05, 'close': 1.0}]
    client.rpc.return_value.get_snapshots_batch.side_effect = _batch
    mmr._client = client
    mmr._resolve_contract = lambda sym, **kw: SimpleNamespace(symbol=sym)
    rows = mmr.snapshot_batch(['AAPL'])
    assert calls == [False]
    assert rows[0]['source'] == 'ib' and rows[0]['previous_close'] == 1.0


# ── a name without a quote is said, and why (2026-12-29) ──
#
# `snapshot-batch 7203 9984 --exchange TSEJ --source ib` answered "No data" and exit 0: this account has no live prices of
# Tokyo, IB says so and that there are delayed ones, and the reason stood in the log of the service alone.

REFUSED = "reqId: 7, errorCode: 10167, errorString: Requested market data is not subscribed. Displaying delayed market data., contract: Contract(primaryExchange='TSEJ')"
SAID = 'this IB account has no market data subscription for TSEJ (IB error 10167); prices of 15 minutes ago it does have: --delayed'


def _asked_in_one(answers, why):
    """The rows of the real batch, of names whose quote is a number or an exception."""
    import asyncio
    from trader.listeners.ibreactive import IBAIORx
    rx = IBAIORx.__new__(IBAIORx)

    async def one(contract, delayed=False, **_):
        if isinstance(answers[contract.symbol], Exception):
            raise answers[contract.symbol]
        return answers[contract.symbol]
    rx.get_snapshot = one
    rx._quote_row = lambda contract, last: {'symbol': contract.symbol, 'conId': contract.conId, 'last': last}
    from ib_async import Stock
    contracts = [Stock(name, 'SMART', 'JPY', primaryExchange='TSEJ', conId=place) for place, name in enumerate(answers, 1)]
    return asyncio.run(rx.get_snapshots_batch(contracts, **({'why': True} if why else {})))


def test_the_batch_says_why_to_who_asks_and_leaves_the_name_out_for_the_others():
    answers = {'7203': RuntimeError(REFUSED), '9984': 4377.0, '6501': TimeoutError()}
    assert _asked_in_one(answers, why=False) == [{'symbol': '9984', 'conId': 2, 'last': 4377.0}]
    assert _asked_in_one(answers, why=True) == [
        {'symbol': '7203', 'conId': 1, 'exchange': 'TSEJ', 'currency': 'JPY', 'wrong': SAID}, {'symbol': '9984', 'conId': 2, 'last': 4377.0},
        {'symbol': '6501', 'conId': 3, 'exchange': 'TSEJ', 'currency': 'JPY', 'wrong': 'TimeoutError'}]


@pytest.mark.parametrize('some', [True, False], ids=['one has a price', 'none has'])
def test_the_command_names_what_it_has_no_price_of(capsys, monkeypatch, some):
    import json
    from command_harness import AMD, TOYOTA, Desk, run_cli, sdk_over
    monkeypatch.setattr(cli, '_exit_code', 0)
    asked = []
    desk = Desk()
    desk.get_working_trades = lambda: []
    refused = {'symbol': '7203', 'conId': TOYOTA.con_id, 'exchange': 'TSEJ', 'currency': 'JPY', 'wrong': SAID}
    priced = {'symbol': 'AMD', 'conId': AMD.con_id, 'last': 150.0, 'close': 148.0}
    desk.get_snapshots_batch = lambda contracts, delayed, quote_only, why: asked.append(why) or [refused, *([priced] if some else [])]
    codes = []
    monkeypatch.setattr(cli, '_set_exit_code', codes.append)
    names = ['snapshot-batch', 'AMD', 'SHOP', '--source', 'ib']
    run_cli(sdk_over(desk)[0], names)
    said = json.loads(capsys.readouterr().out)
    assert said['failed'] == [refused] and [row['symbol'] for row in said['data']] == (['AMD'] if some else []) and codes == ([] if some else [1])
    run_cli(sdk_over(desk)[0], names, json_mode=False)
    printed = capsys.readouterr()
    assert SAID in ' '.join((printed.out + printed.err).split()) and asked == [True, True]


def test_who_does_not_ask_gets_the_rows_he_got():
    from command_harness import AMD, Desk, sdk_over
    desk = Desk()
    desk.get_snapshots_batch = lambda contracts, delayed, quote_only, why: [] if why is False else pytest.fail('asked why')
    assert sdk_over(desk)[0].snapshot_batch(['AMD']) == []
