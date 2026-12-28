"""`options chain` and `options snapshot` where the Massive plan has no option quotes: IB is asked.

2026-12-23. A plan without options answered NOT_AUTHORIZED to both, so an option could be bought and
its price could not be seen - with IB quoting every one of them.
"""
import datetime as dt
import json
import math
from types import SimpleNamespace

import pandas as pd
import pytest

from trader import mmr_cli as cli
from trader.sdk import MMR
from trader.tools.chain import nearest_open, session_before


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
    mmr.listed, mmr.looked_up, mmr.quoted, mmr.refusal = list(F), [], [], BadResponse(str(REFUSED))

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


@pytest.mark.parametrize('symbol, now, day', [
    ('AAPL', '2026-12-24T17:59', '2026-12-24'), ('AAPL', '2026-12-24T18:00', '2026-12-28'),        # 13:00 in New York, the end of a short day
    ('AAPL', '2026-12-28T20:59', '2026-12-28'), ('AAPL', '2026-12-28T21:00', '2026-12-30'), ('AAPL', '2026-12-26T12:00', '2026-12-28'), ('AAPL', '2026-12-29T03:00', '2026-12-30'),
    ('vix', '2026-12-24T17:59', '2026-12-28'), ('VIX', '2026-12-24T18:00', '2026-12-30'), ('VIX', '2026-12-27T15:00', '2026-12-30'),         # those of the 28th traded for the last time on the 24th
    ('VIX', '2026-12-29T20:59', '2026-12-30'), ('vixw', '2026-12-28T15:00', '2026-12-30'), ('DJX', '2026-12-28T15:00', '2026-12-28')])
def test_the_nearest_expiration_is_one_that_still_trades(symbol, now, day):
    """`options chain AAPL` in the evening of 2026-12-24 was of the options that had ended at 13:00 that day."""
    assert nearest_open(symbol, ['2026-12-28', '2026-12-24', '2026-12-30'], dt.datetime.fromisoformat(now + '+00:00')) == day


def test_where_all_of_them_have_ended_that_is_said():
    with pytest.raises(ValueError, match='every expiration of AAPL that is listed has ended, the last on 2026-12-30'):
        nearest_open('AAPL', ['2026-12-28', '2026-12-30'], dt.datetime.fromisoformat('2027-06-01T12:00+00:00'))


def _index(con_id, strike, day, trading_class, symbol='SPX'):
    return _listed(con_id, strike, 'C', symbol=symbol, tradingClass=trading_class, lastTradeDateOrContractMonth=day)


def test_two_classes_of_an_index_are_two_contracts(sdk, monkeypatch, capsys):
    """SPX and SPXW of a third Friday are two contracts of one strike, and had one ticker between them (the critic, 2026-12-24).
    And IB calls SPX by the Thursday, its last trading day, on which SPXW of that Thursday trades as well."""
    sdk.listed = [_index(1, 6000.0, '20270114', 'SPX'), _index(2, 6000.0, '20270115', 'SPXW'), _index(3, 6005.0, '20270115', 'SPXW'), _index(4, 6000.0, '20270114', 'SPXW')]
    chain = sdk.options_chain('SPX', DAY)
    assert dict(zip(chain.conId, chain.ticker)) == {1: 'O:SPX270115C06000000', 2: 'O:SPXW270115C06000000', 3: 'O:SPXW270115C06005000'}
    assert list(chain.trading_class) == ['SPX', 'SPXW', 'SPXW'] and list(chain.last_trading_day) == ['2027-01-14', '2027-01-15', '2027-01-15'] and set(chain.expiration) == {DAY}
    assert [(contract.lastTradeDateOrContractMonth, contract.tradingClass) for contract in sdk.looked_up] == [('20270115', ''), ('20270114', 'SPX')]
    assert 'SPX of 2027-01-15: trades for the last time on 2027-01-14' in chain.attrs['note'] and '--expiration 2027-01-14 --trading-class SPX' in chain.attrs['note']
    assert [contract.lastTradeDateOrContractMonth for contract in sdk.quoted[-1]] == ['20270114', '20270115', '20270115']
    assert [sdk.options_snapshot(ticker)['conId'] for ticker in chain.ticker] == list(chain.conId) and {contract.symbol for contract in sdk.looked_up} == {'SPX'}
    sdk.looked_up.clear()
    assert list(sdk.options_chain('SPXW', DAY).conId) == [2, 3] and len(sdk.looked_up) == 1
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_options(sdk, cli.build_parser().parse_args(['options', 'chain', 'SPX', '-e', DAY]))
    said = capsys.readouterr().out
    assert said.count('│ call │ SPXW ') == 2 and said.count('│ call │ SPX ') == 1


def test_a_day_that_is_no_third_friday_is_one_question(sdk):
    sdk.listed = [_index(1, 6000.0, '20270122', 'SPXW')]
    assert list(sdk.options_chain('SPX', '2027-01-22').conId) == [1] and len(sdk.looked_up) == 1


def test_an_order_that_two_classes_answer_names_them(sdk):
    sdk.listed = [_index(1, 6000.0, '20270114', 'SPX'), _index(4, 6000.0, '20270114', 'SPXW')]
    with pytest.raises(ValueError, match='Nothing was sent. They are of the trading classes SPX, SPXW: `propose` takes one with --trading-class'):
        sdk._resolve_option_contract('SPX', '2027-01-14', 6000.0, 'C')


def test_the_options_of_vix_are_called_by_the_day_before(sdk, monkeypatch):
    """`options chain VIX` found nothing at IB: the vendor says Wednesday and IB Tuesday (2026-12-24)."""
    monkeypatch.setattr(MMR, 'options_expirations', lambda self, symbol: ['2026-12-30', '2027-01-06'])
    monkeypatch.setattr('trader.tools.chain.nearest_open', lambda symbol, dates: '2026-12-30')
    sdk.listed = [_index(1, 19.0, '20261229', 'VIX', 'VIX'), _index(2, 19.0, '20261230', 'VIX', 'VIX')]
    chain = sdk.options_chain('VIX')
    assert list(chain.conId) == [1] and list(chain.ticker) == ['O:VIX261230C00019000'] and '(-e 2026-12-29)' in chain.attrs['note']
    assert [contract.lastTradeDateOrContractMonth for contract in sdk.looked_up] == ['20261229']
    sdk.listed = []
    for day, says in (('2026-12-30', 'IB names the options of VIX that expire on 2026-12-30 by their last trading day: -e 2026-12-29'),
                      ('2026-12-29', 'Could not resolve option contract: VIX 2026-12-29 19.25'),                                         # the day is right, and there is no such strike
                      ('2026-12-28', 'VIX has no options that trade for the last time on 2026-12-28: the nearest days are 2026-12-29, 2027-01-05')):
        with pytest.raises(ValueError, match=says):
            cli._handle_options(sdk, cli.build_parser().parse_args(['options', 'buy', 'VIX', '-e', day, '-s', '19.25', '-r', 'C', '-q', '1', '--limit', '0.4']))
    with pytest.raises(ValueError, match='2026-12-29 is the last trading day of the options of VIX that expire on 2026-12-30: a chain is asked for by that day, -e 2026-12-30'):
        sdk.options_chain('VIX', '2026-12-29')


@pytest.mark.parametrize('day, con_id, asked', [('2027-01-14', 3, ['20270114', '20270113']), (DAY, 1, ['20270115', '20270114'])])
def test_the_daily_class_of_the_dow_ends_on_its_own_day(sdk, day, con_id, asked):
    """DJXW of every day beside the monthly DJX: an order that took the day of the note was for another contract (the critic)."""
    sdk.listed = [_index(1, 500.0, '20270114', 'DJX', 'DJX'), _index(2, 500.0, '20270113', 'DJXW', 'DJX'), _index(3, 500.0, '20270114', 'DJXW', 'DJX')]
    chain = sdk.options_chain('DJX', day)
    assert list(chain.conId) == [con_id] and [contract.lastTradeDateOrContractMonth for contract in sdk.looked_up] == asked
    assert chain.ticker[0] == {3: 'O:DJXW270114C00500000', 1: 'O:DJX270115C00500000'}[con_id] and ('-e' in chain.attrs['note'] or '--expiration' in chain.attrs['note']) is (con_id == 1)


def test_an_adjusted_option_is_read_back(sdk):
    sdk.listed = [_listed(1, 2.5, 'C', symbol='ENLV', tradingClass='ENLV'), _listed(2, 2.5, 'C', symbol='ENLV', tradingClass='ENLV1')]
    tickers = list(sdk.options_chain('ENLV', DAY).ticker)
    assert tickers == ['O:ENLV270115C00002500', 'O:ENLV1270115C00002500'] and [sdk.options_snapshot(ticker)['conId'] for ticker in tickers] == [1, 2]
    assert MMR._parse_massive_option_ticker(tickers[1]) == {'symbol': 'ENLV', 'trading_class': 'ENLV1', 'expiration': DAY, 'right': 'C', 'strike': 2.5}


def test_the_session_before_a_day():
    assert [session_before(day) for day in ('2026-12-30', '2026-12-28', '2027-01-19', '2027-01-15')] == ['2026-12-29', '2026-12-24', '2027-01-15', '2027-01-14']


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
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED') as refused:
        sdk.options_chain('F', DAY, strike_min=10_000, strike_max=10_001)
    assert sdk.quoted == [] and refused.value.__notes__ == ['IB lists 4 contracts of F 2027-01-15, with strikes from 12.5 to 13: none is what was asked for']


def test_the_command_says_which_strikes_there_are_before_it_says_the_plan(sdk, monkeypatch):
    said = []
    monkeypatch.setattr(cli, 'print_status', lambda text, *_, **__: said.append(text))
    cli.dispatch(sdk, cli.build_parser().parse_args(['options', 'chain', 'F', '-e', DAY, '--strike-min', '455']))
    assert len(said) == 1 and said[0].startswith('IB lists 4 contracts of F 2027-01-15, with strikes from 12.5 to 13: none is what was asked for. Massive.com: your plan') and 'NOT_AUTHORIZED' in said[0]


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


def test_strikes_that_nobody_lists_are_not_a_day_without_options(sdk, monkeypatch):
    """IB lists contracts of that day, and the vendor's list of days has left it out."""
    monkeypatch.setattr(MMR, 'options_expirations', lambda self, symbol: ['2027-01-22'])
    with pytest.raises(BadResponse, match='NOT_AUTHORIZED'):
        sdk.options_chain('F', DAY, strike_min=10_000)
    sdk.listed = []
    with pytest.raises(ValueError, match='no options that expire on 2027-01-15'):
        sdk.options_chain('F', DAY, strike_min=10_000)


def test_an_empty_answer_of_the_vendor_says_it_as_well(sdk, monkeypatch):
    monkeypatch.undo()
    monkeypatch.setattr(MMR, 'options_expirations', lambda self, symbol: ['2027-01-22'])
    call = SimpleNamespace(details=SimpleNamespace(strike_price=12.5, contract_type='call', ticker='O:F270115C00012500', expiration_date=DAY), last_quote=None, last_trade=None, day=None, greeks=None,
                           underlying_asset=None, open_interest=None, implied_volatility=None, break_even_price=None)
    monkeypatch.setattr('massive.RESTClient', lambda **_: SimpleNamespace(list_snapshot_options_chain=lambda underlying_asset, params: [call] if params['expiration_date'] == DAY else []))
    with pytest.raises(ValueError, match='no options that expire on 2027-01-16'):
        cli._handle_options(sdk, cli.build_parser().parse_args(['options', 'chain', 'F', '-e', '2027-01-16']))
    said = []
    monkeypatch.setattr(cli, 'print_status', lambda text, *_, **__: said.append(text))
    cli._handle_options(sdk, cli.build_parser().parse_args(['options', 'chain', 'F', '-e', DAY, '--strike-min', '9000']))
    assert said == ['No chain data for F: Massive.com lists 1 contracts of F 2027-01-15, with strikes from 12.5 to 12.5: none is what was asked for']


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


@pytest.mark.parametrize('withheld, silent', [((1, 2, 3, 4), 4), ((3,), 1), ((), 0)])
def test_a_contract_that_ib_gave_no_price_for_is_not_passed_over(sdk, monkeypatch, withheld, silent):
    """The first quotes of a session were refused (10197) and left out of the batch: three strikes and no word (2026-12-28)."""
    monkeypatch.setattr('trader.sdk.consume', lambda answer: [row for row in answer if not isinstance(row, dict) or row['conId'] not in withheld])
    note = sdk.options_chain('F', DAY).attrs['note']
    assert (f'IB gave no price for {silent} of these 4 just now' in note) is bool(silent) and ('gave no price' in note) is bool(silent)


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
