"""`options chain` and `options snapshot` where the Massive plan has no option quotes: IB is asked.

2026-12-23. A plan without options answered NOT_AUTHORIZED to both, so an option could be bought and
its price could not be seen - with IB quoting every one of them.
"""
import json
import math
from types import SimpleNamespace

import pandas as pd
import pytest

from trader import mmr_cli as cli
from trader.sdk import MMR


class BadResponse(Exception):
    """As the vendor's client names it."""


REFUSED = BadResponse('{"status":"NOT_AUTHORIZED","message":"You are not entitled to this data."}')
DAY = '2027-01-15'


def _listed(con_id, strike, right, **changed):
    return SimpleNamespace(**{**dict(conId=con_id, symbol='F', secType='OPT', exchange='SMART', primaryExchange='', currency='USD',
                                     multiplier='100', strike=strike, right=right, lastTradeDateOrContractMonth='20270115',
                                     validExchanges='SMART,CBOE'), **changed})


F = [_listed(1, 12.5, 'C'), _listed(2, 13.0, 'C'), _listed(3, 12.5, 'P'), _listed(4, 13.0, 'P'),
     _listed(5, 13.0, 'C', symbol='FX'), _listed(6, 13.0, 'C', lastTradeDateOrContractMonth='20270122')]
QUOTES = {1: dict(bid=0.43, ask=0.45, last=0.44, volume=84.0), 2: dict(bid=-1.0, ask=0.23, last=float('nan'), volume=0.0),
          3: dict(bid=0.33, ask=0.35, last=0.34, volume=57.0), 4: dict(bid=0.62, ask=0.64, last=0.61, volume=19.0)}


@pytest.fixture
def sdk(monkeypatch):
    mmr = MMR.__new__(MMR)
    mmr.listed, mmr.looked_up, mmr.quoted, mmr.refusal = list(F), [], [], REFUSED

    def refuse(*args, **kwargs):
        raise mmr.refusal

    def lookup(contract):
        mmr.looked_up.append(contract)
        return mmr.listed

    def batch(contracts, delayed):
        mmr.quoted.append(contracts)
        return [dict(QUOTES.get(c.conId, dict(bid=1.0, ask=1.1, last=1.0, volume=1.0)), conId=c.conId, symbol=c.symbol) for c in contracts]
    rpc = SimpleNamespace(rpc=lambda return_type=None: SimpleNamespace(resolve_contract=lookup, get_snapshots_batch=batch))
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: rpc))
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    monkeypatch.setattr(MMR, '_options_chain_of_massive', refuse)
    monkeypatch.setattr('massive.RESTClient', lambda **_: SimpleNamespace(get_snapshot_option=refuse))
    mmr._container = SimpleNamespace(config=lambda: {'massive_api_key': 'k'})
    monkeypatch.setattr(MMR, 'options_expirations', lambda self, symbol: [DAY, '2027-01-22'])
    return mmr


@pytest.mark.parametrize('now, day', [
    ('2026-12-24T17:59', '2026-12-24'), ('2026-12-24T18:00', '2026-12-28'),                        # 13:00 in New York, the end of a short day
    ('2026-12-28T20:59', '2026-12-28'), ('2026-12-28T21:00', '2026-12-30'), ('2026-12-26T12:00', '2026-12-28'), ('2026-12-29T03:00', '2026-12-30'), ('2027-06-01T12:00', '2026-12-24')])
def test_the_nearest_expiration_is_one_that_still_trades(now, day):
    """`options chain AAPL` in the evening of 2026-12-24 was of the options that had ended at 13:00 that day."""
    import datetime as dt
    from trader.tools.chain import nearest_open
    assert nearest_open(['2026-12-24', '2026-12-28', '2026-12-30'], dt.datetime.fromisoformat(now + '+00:00')) == day


def test_the_chain_is_ibs_when_the_plan_has_no_option_quotes(sdk):
    chain = sdk.options_chain('f')
    asked, = sdk.looked_up
    assert (asked.symbol, asked.secType, asked.lastTradeDateOrContractMonth, asked.currency) == ('F', 'OPT', '20270115', 'USD')
    # Another name and another day are not of this chain; the nearest expiration was taken.
    assert list(zip(chain.type, chain.strike, chain.conId)) == [('call', 12.5, 1), ('call', 13.0, 2), ('put', 12.5, 3), ('put', 13.0, 4)]
    first, second, third, _ = chain.to_dict('records')
    assert (first['ticker'], first['bid'], first['ask'], first['volume']) == ('O:F270115C00012500', 0.43, 0.45, 84.0)
    assert first['mid'] == pytest.approx(0.44) and first['break_even'] == pytest.approx(12.94)
    assert third['break_even'] == pytest.approx(12.5 - 0.34)
    assert math.isnan(second['bid']) and math.isnan(second['mid']) and math.isnan(second['break_even'])        # IB's -1 is no price
    assert chain.attrs['source'] == 'ib' and 'no open interest' in chain.attrs['note'] and chain.delta.isna().all()
    assert {(c.conId, c.multiplier, c.right, c.strike) for c in sdk.quoted[0]} == {(1, '100', 'C', 12.5), (2, '100', 'C', 13.0),
                                                                                   (3, '100', 'P', 12.5), (4, '100', 'P', 13.0)}


def test_only_what_was_asked_for_is_quoted(sdk):
    chain = sdk.options_chain('F', DAY, contract_type='put', strike_min=13)
    assert list(chain.conId) == [4] and [[c.conId for c in asked] for asked in sdk.quoted] == [[4]]


def test_the_refusal_of_the_plan_stands_where_ib_has_nothing(sdk):
    """How the skill tells the plan: a window with no strikes in it."""
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_chain('F', DAY, strike_min=10_000, strike_max=10_001)
    assert sdk.quoted == []


@pytest.mark.parametrize('day, says', [('2027-01-16', 'F has no options that expire on 2027-01-16: the nearest days are 2027-01-15, 2027-01-22 (all of them: options expirations F)'),
                                       ('20270116', 'F has no options that expire on 2027-01-16: '), (DAY, 'NOT_AUTHORIZED'), ('friday', 'NOT_AUTHORIZED')])
def test_a_day_on_which_nothing_expires_is_no_matter_of_the_plan(sdk, day, says):
    """`options chain AAPL -e 2027-01-14`, a Thursday, was answered 'your plan does not include this data' (2026-12-24)."""
    sdk.listed = []
    with pytest.raises((ValueError, BadResponse)) as refused:
        sdk.options_chain('f', day)
    assert says in str(refused.value) and sdk.quoted == []


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('day, says', [('2027-01-16', 'F has no options that expire on 2027-01-16'), (DAY, 'Could not resolve option contract')])
def test_an_order_of_such_a_day_says_so_too(sdk, monkeypatch, side, day, says):
    sent = []
    monkeypatch.setattr(MMR, f'{side}_option', lambda self, *order, **how: sent.append(order) or (_ for _ in ()).throw(ValueError('Could not resolve option contract: F')))
    args = cli.build_parser().parse_args(['options', side, 'F', '-e', day, '-s', '12.5', '-r', 'C', '-q', '1', '--limit', '0.4'])
    with pytest.raises(ValueError, match=says):
        cli._handle_options(sdk, args)
    assert len(sent) == 1


def test_the_expirations_that_cannot_be_read_leave_the_refusal(sdk, monkeypatch):
    sdk.listed = []
    monkeypatch.setattr(MMR, 'options_expirations', lambda self, symbol: (_ for _ in ()).throw(ConnectionError('no route')))
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_chain('F', '2027-01-16')


def test_the_strikes_of_an_index_are_chosen_by_the_price_of_the_index(sdk, monkeypatch):
    sdk.listed, asked = [_listed(100 + n, 5.0 + n / 2, 'C') for n in range(100)], []

    def snapshot(self, symbol, sec_type='STK', **words):
        asked.append(sec_type)
        if sec_type == 'STK':
            raise ValueError(f'Could not resolve symbol: {symbol}')
        return {'last': float('nan'), 'close': 30.0}
    monkeypatch.setattr(MMR, 'snapshot', snapshot)
    assert sdk.options_chain('F', DAY).attrs['note'].startswith('the 40 of 100 contracts nearest to 30; ') and asked == ['STK', 'IND']


@pytest.mark.parametrize('refusal', [BadResponse('unknown ticker'), TimeoutError('NOT_AUTHORIZED')])
def test_another_failure_of_the_vendor_is_its_own(sdk, refusal):
    sdk.refusal = refusal
    with pytest.raises(type(refusal), match=str(refusal)):
        sdk.options_chain('F', DAY)
    assert sdk.looked_up == []


def test_a_trader_that_cannot_be_asked_leaves_the_refusal(sdk, monkeypatch):
    def gone(contract):
        raise ConnectionError('trader_service is not there')
    monkeypatch.setattr(sdk, '_options_chain_of_ib', gone)
    monkeypatch.setattr(MMR, '_options_chain_of_ib', lambda self, *a: gone(None))
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_chain('F', DAY)
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_snapshot('O:F270115C00012500')


def test_a_long_chain_is_cut_to_the_strikes_around_the_price(sdk, monkeypatch):
    sdk.listed = [_listed(100 + n, 5.0 + n / 2, 'C') for n in range(100)]
    monkeypatch.setattr(MMR, 'snapshot', lambda self, symbol, **words: {'last': float('nan'), 'close': None})
    with pytest.raises(ValueError, match='100 contracts and IB is asked for 40 at most; the price of F to choose by is not known: narrow it with --type'):
        sdk.options_chain('F', DAY)
    monkeypatch.setattr(MMR, 'snapshot', lambda self, symbol, **words: {'last': 30.0, 'close': 1.0} if words == {
        'currency': 'USD', 'source': 'ib'} else {})
    chain = sdk.options_chain('F', DAY)
    assert len(chain) == MMR.IB_CHAIN_MOST == 40 and (chain.strike.min(), chain.strike.max()) in ((20.0, 39.5), (20.5, 40.0))
    assert chain.attrs['note'].startswith('the 40 of 100 contracts nearest to 30; ')


def test_one_contract_is_quoted_by_ib_as_well(sdk):
    quote = sdk.options_snapshot('O:F270115C00012500')
    assert (quote['source'], quote['conId'], quote['bid'], quote['ask'], quote['strike'], quote['right']) == ('ib', 1, 0.43, 0.45, 12.5, 'C')
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_snapshot('O:F270115C00099000')


def test_a_strike_is_written_whole():
    """int(32.3 * 1000) is 32299."""
    assert MMR._build_massive_option_ticker('F', DAY, 32.3, 'c') == 'O:F270115C00032300'


@pytest.mark.parametrize('as_json', [True, False])
def test_the_table_has_no_column_of_zeros_for_what_ib_does_not_say(sdk, as_json, monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', as_json)
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._handle_options(sdk, cli.build_parser().parse_args(['options', 'chain', 'F', '-e', DAY]))
    out = capsys.readouterr().out
    if as_json:
        document = json.loads(out)
        assert document['notes'] == ['quotes of IB: no open interest, implied volatility or greeks']
        assert (document['data'][1]['bid'], document['data'][1]['ask'], document['data'][1]['delta']) == (None, 0.23, None)
    else:
        assert 'break_even' in out and 'delta' not in out and 'OI' not in out and 'quotes of IB' in out and 'nan' not in out
