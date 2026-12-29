"""Futures, options, share classes and orders IB refuses, as they were met on the paper account.

2026-12-23. Five MES futures were listed as five identical lines and none could be named; `universe
add X MES` took the first; `protect` asked for a held option as a stock; and an order IB refused a
tenth of a second after it was sent was answered "success".
"""
import json
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Contract
from ib_async.objects import TradeLogEntry

from trader import mmr_cli as cli
from trader.common import first_word
from trader.sdk import MMR, _dashed, _option_contract_words


def _future(month, last_trade, con_id, exchange='CME', symbol='MES', multiplier='5', venues=''):
    return SimpleNamespace(symbol=symbol, secType='FUT', exchange=exchange, primaryExchange='', currency='USD', conId=con_id,
                           contractMonth=month, lastTradeDateOrContractMonth=last_trade, multiplier=multiplier, validExchanges=venues or exchange,
                           longName='Micro E-Mini S&P 500', strike=0.0, right='')


MES = [_future('202703', '20270319', 11), _future('202706', '20270617', 12)]


@pytest.fixture
def sdk(monkeypatch):
    """The real SDK; IB's answers to a contract lookup are `sdk.listed`."""
    mmr = MMR.__new__(MMR)
    mmr.listed, mmr.asked = list(MES), []

    def lookup(contract):
        mmr.asked.append(contract)
        return [row for row in mmr.listed if not contract.exchange or row.exchange == contract.exchange]
    rpc = SimpleNamespace(rpc=lambda return_type=None: SimpleNamespace(
        resolve_contract=lookup, resolve_symbol=lambda *a: [row for row in mmr.listed if row.conId == a[0]]))
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: rpc))
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    return mmr


# ── one future ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize('expiration, con_id', [('2027-03', 11), ('2027-06', 12), ('202706', 12), ('2027-06-17', 12), ('20270319', 11)])
def test_a_future_is_named_by_its_month_or_its_last_trade_date(sdk, expiration, con_id):
    assert sdk.future_contract('mes', expiration).conId == con_id
    assert (sdk.asked[-1].symbol, sdk.asked[-1].secType) == ('MES', 'FUT')


def test_the_month_is_the_exchanges_and_not_that_of_the_last_trade(sdk):
    """February crude stops trading in January."""
    sdk.listed = [_future('202702', '20270119', 21, 'NYMEX', 'MCL'), _future('202701', '20261217', 20, 'NYMEX', 'MCL')]
    assert sdk.future_contract('MCL', '2027-02').conId == 21 and sdk.future_contract('MCL', '2027-01').conId == 20


@pytest.mark.parametrize('expiration, words', [
    ('2027-04', 'IB lists no future MES 2027-04. It lists: MES 2027-03 (last trade 2027-03-19, multiplier 5) on CME'), ('march', 'YYYY-MM'),
    ('2027', 'YYYY-MM'), ('2027-3', 'YYYY-MM'), ('2027-0319', 'YYYY-MM'), ('', 'YYYY-MM'), ('2027-03-20', 'lists no future')])
def test_a_month_that_is_none_is_refused_with_the_months_there_are(sdk, expiration, words):
    with pytest.raises(ValueError) as refused:
        sdk.future_contract('MES', expiration)
    assert words in str(refused.value)


def test_two_futures_of_one_month_are_not_guessed_between(sdk):
    sdk.listed = [_future('202703', '20270319', 11), _future('202703', '20270319', 13, 'EUREX')]
    with pytest.raises(ValueError, match='names 2 futures'):
        sdk.future_contract('MES', '2027-03')
    assert sdk.future_contract('MES', '2027-03', exchange='EUREX').conId == 13


DAX = [_future('202703', '20270319', number, 'EUREX', 'DAX', size) for number, size in ((31, '25'), (32, '5'), (33, '1'))]


def test_three_futures_of_one_day_differ_by_their_multiplier(sdk):
    sdk.listed = list(DAX)
    with pytest.raises(ValueError) as refused:
        sdk.future_contract('DAX', '2027-03')
    assert all(f'multiplier {size}) on EUREX' in str(refused.value) for size in ('25', '5', '1')) and 'Add' in str(refused.value)
    assert sdk.future_contract('DAX', '2027-03', multiplier='5').conId == 32
    with pytest.raises(ValueError, match='IB lists no future DAX 2027-03 with multiplier 10'):
        sdk.future_contract('DAX', '2027-03', multiplier='10')


@pytest.mark.parametrize('order', [('CME', 'QBALGO'), ('QBALGO', 'CME')])
def test_a_future_goes_to_its_exchange_and_not_to_its_route_for_algorithms(sdk, order):
    """IB lists ES on both, in either order, under one conId."""
    sdk.listed = [_future('202703', '20270319', 11, venue, 'ES', venues='CME,QBALGO') for venue in order]
    assert sdk.future_contract('ES', '2027-03').exchange == 'CME'
    assert sdk._resolve_contract(11, sec_type='FUT').exchange == 'CME'


def test_the_refusal_of_a_bare_name_says_which_month_each_is(sdk):
    with pytest.raises(ValueError) as refused:
        sdk._resolve_contract('MES', sec_type='FUT')
    text = str(refused.value)
    assert 'MES 2027-03 (last trade 2027-03-19, multiplier 5) on CME in USD (FUT) [conId 11]' in text and '--expiration YYYY-MM' in text


@pytest.mark.parametrize('command', ['buy', 'sell'])
def test_an_order_goes_to_the_month_that_was_typed(sdk, monkeypatch, command):
    sent = []
    monkeypatch.setattr(MMR, command, lambda self, symbol, **asked: sent.append((symbol, asked['sec_type'])) or SimpleNamespace(
        is_success=lambda: False, error='x', exception=None, obj=None))
    cli._dispatch(sdk, cli.build_parser().parse_args([command, 'MES', '-e', '2027-06', '--market', '--quantity', '1']))
    assert sent == [(12, 'FUT')]


@pytest.mark.parametrize('day, shown', [('20270319', '2027-03-19'), ('202703', '2027-03'), ('', ''), (None, ''), ('soon', 'soon')])
def test_ibs_dates_are_read_as_dates(day, shown):
    assert _dashed(day) == shown


@pytest.mark.parametrize('contract, words', [
    (Contract(symbol='MES', secType='FUT', lastTradeDateOrContractMonth='20270319'), 'MES 2027-03-19'),
    (Contract(symbol='MES', secType='FUT'), None), (Contract(symbol='F', secType='STK'), None)])
def test_an_order_for_a_future_is_listed_by_its_date(contract, words):
    assert _option_contract_words(contract) == words


# ── a universe says which of several listings it took ─────────────────────────

def test_a_name_with_several_listings_is_added_as_the_first_and_says_so(sdk, monkeypatch, capsys):
    from trader.data import universe
    added = []
    monkeypatch.setattr(universe.UniverseAccessor, '__init__', lambda self, *a, **k: None)
    monkeypatch.setattr(universe.UniverseAccessor, 'library', SimpleNamespace(list_symbols=lambda: ['x']), raising=False)
    monkeypatch.setattr(universe.UniverseAccessor, 'insert', lambda self, name, row, **_: added.append(row.conId))
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)

    def add(*words):
        cli._handle_universe(sdk, cli.build_parser().parse_args(['universe', 'add', 'x', *words]))
        out = capsys.readouterr()
        return ' '.join((out.out + out.err).split())
    said = add('MES', '--sectype', 'FUT')
    # Refusing it would refuse the bare `sell MES` of a holding that is sent today
    # (test_catalogue_writers_exits_at_the_broker.py).
    assert added == [11] and cli._exit_code == 0 and 'MES is more than one listing, and the FIRST was added: MES 2027-03' in said
    assert 'Not added: MES 2027-06' in said and '--expiration YYYY-MM' in said
    said = add('MES', '--sectype', 'FUT', '--expiration', '2027-06')
    assert added == [11, 12] and 'more than one' not in said


# ── what IB answers a moment after the order ─────────────────────────────────

def _trade(number=1081, status='Inactive', filled=0.0, said=('Order rejected - reason:The contract is not available for short sale.',)):
    return SimpleNamespace(order=SimpleNamespace(orderId=number, orderRef='global|mmr:direct:1', totalQuantity=1.0, lmtPrice=None),
                           orderStatus=SimpleNamespace(status=status, filled=filled), contract=SimpleNamespace(secType='STK', symbol='HTCR'),
                           log=[TradeLogEntry(None, status, message, 201) for message in said], orderId=number)


class Book:
    """The trader's book; each look at it is the next of `looks`, the last one for good."""
    def __init__(self, *looks):
        self.looks, self.asked = list(looks), 0

    def _latest_trades(self):
        self.asked += 1
        return self.looks.pop(0) if len(self.looks) > 1 else self.looks[0]


def _placed(trade):
    return SimpleNamespace(is_success=lambda: True, obj=trade, error=None, exception=None, warnings=[], notes=[], execution_outcome=None)


@pytest.fixture
def clock(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(cli.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(cli.time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    return now


@pytest.mark.parametrize('as_json', [False, True])
def test_an_order_ib_refuses_at_once_is_no_success(as_json, clock, monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', as_json)
    monkeypatch.setattr(cli, '_exit_code', 0)
    sent = _trade(status='PendingSubmit', said=())
    cli._print_direct_order(Book([sent], [_trade(said=())], [_trade()]), _placed(sent), 'SELL', 'HTCR')
    out = capsys.readouterr()
    reason = 'IB refused order 1081 (Inactive, nothing filled): The contract is not available for short sale.'
    assert cli._exit_code == 1
    if as_json:
        document = json.loads(out.out)
        assert (document['success'], document['error'], document['status'], document['orderId']) == (False, reason, 'Inactive', 1081)
    else:
        said = ' '.join((out.out + out.err).split())
        assert 'SELL HTCR: failed' in said and reason in said and 'success' not in said


@pytest.mark.parametrize('trade, status', [
    (_trade(status='Filled', filled=1.0, said=()), 'Filled'), (_trade(status='Submitted', said=()), 'Submitted'),
    (_trade(status='Cancelled', filled=1.0), 'Cancelled')])
def test_an_order_that_stands_or_filled_in_part_is_a_success_with_its_newest_status(trade, status, clock, monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._print_direct_order(Book([trade]), _placed(_trade(status='PendingSubmit', said=())), 'BUY', 'HTCR')
    document = json.loads(capsys.readouterr().out)
    assert document['success'] is True and document['status'] == status and cli._exit_code == 0


def test_the_wait_for_ibs_word_is_bounded_and_a_book_that_cannot_be_read_changes_nothing(clock):
    book = Book([_trade(status='PendingSubmit', said=())])
    assert list(first_word.as_ib_has_them(book, [1081])) == [1081]
    assert first_word.FIRST_WORD_S <= clock[0] <= first_word.FIRST_WORD_S + 0.2
    assert first_word.as_ib_has_them(SimpleNamespace(), [1081]) == {} and first_word.as_ib_has_them(book, []) == {}
    assert first_word.as_ib_has_them(Book([]), [1081]) == {}


def test_another_programs_order_of_the_same_number_is_not_ours(clock):
    foreign = _trade()
    foreign.order.orderRef = ''
    assert first_word.refused_by_ib(_trade()) and first_word.as_ib_has_them(Book([foreign]), [1081]) == {}


def test_an_approval_whose_order_ib_ended_is_a_failure(clock):
    ended = _trade(1109, 'Cancelled', said=('Order Canceled - reason:At the open order can not be executed.',))
    ok, message = cli._approval_message(61, SimpleNamespace(is_success=lambda: True, obj=[1109], warnings=[]), Book([ended]))
    assert not ok and message.endswith('IB refused order 1109 (Cancelled, nothing filled): At the open order can not be executed.')
    assert cli._approval_message(61, SimpleNamespace(is_success=lambda: True, obj=[1109], warnings=[]))[0] is True


# ── the reason of a refusal ──────────────────────────────────────────────────

STATE = ('\nstartup_time: 2026-12-23 06:45:13\nlast_connect_time: 2026-12-23 06:45:14\nstorage_connected: True\n'
         'ib_connected: True\ncall_stack:\n    trader.trading.executioner.place_order\n')


@pytest.mark.parametrize('text, reason', [
    ('risk gate rejected: too large' + STATE, 'risk gate rejected: too large'), ('no quote', 'no quote'),
    ("place_order()" + STATE + "inner_exception:\n    <class 'ValueError'>: no such venue", "place_order(): <class 'ValueError'>: no such venue"),
    ('two\nlines', 'two\nlines'), ('', ''),
    ('REJECTED: intent direct:1: margin impact could not be computed (whatIfOrder failed: whatIfOrder was refused by the broker: 201 Order '
     'rejected - reason:No Trading Permission, Regulatory Restriction.) — refusing to open new exposure without the leverage check '
     '(fail-closed; exits are exempt)', 'IB would not take this order, and it was not sent: No Trading Permission, Regulatory Restriction (IB error 201)')])
def test_the_state_of_the_service_is_not_printed_under_a_refusal(text, reason):
    assert cli._the_reason(text) == reason


@pytest.mark.parametrize('typed, hint', [('BRK.B', '"BRK B"'), ('BRK-B', '"BRK B"'), ('BAC-L', '"BAC PRL"'), ('BAC-PRL', '"BAC PRL"'),
                                         ('BHP.ASX', ''), ('AAPL', ''), ('7203', '')])
def test_a_share_class_is_spelled_ibs_way(typed, hint):
    assert hint in cli._as_ib_spells_it(typed) and bool(hint) is bool(cli._as_ib_spells_it(typed))


# ── the rest ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('kind, said', [('OPT', {'sec_type': 'OPT'}), ('FUT', {'sec_type': 'FUT'}), ('STK', {})])
def test_a_holding_is_protected_as_what_it_is(kind, said, monkeypatch, capsys):
    """`protect` asked for the conId of a held option as a stock: there is no such contract."""
    asked = []
    row = {'symbol': 'X', 'secType': kind, 'conId': 957261775, 'position': 1.0, 'mktPrice': 0.36, 'currency': 'USD'}
    mmr = SimpleNamespace(portfolio=lambda: pd.DataFrame([row]), place_protective_order=lambda **words: asked.append(words) or SimpleNamespace(
        is_success=lambda: False, error='stop here'))
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_protect(mmr, cli.build_parser().parse_args(['protect', 'X', '--stop', '0.2']))
    assert asked[0]['con_id'] == 957261775 and {key: asked[0][key] for key in asked[0] if key == 'sec_type'} == said


HELD = [{'symbol': 'BHP', 'secType': 'STK', 'conId': 21, 'position': 100.0, 'mktPrice': 40.0, 'currency': 'AUD'},
        {'symbol': 'BHP', 'secType': 'STK', 'conId': 22, 'position': 7.0, 'mktPrice': 50.0, 'currency': 'USD'},
        {'symbol': 'F     270115C00014000', 'secType': 'OPT', 'conId': 23, 'position': -2.0, 'mktPrice': 0.05, 'currency': 'USD'}]


@pytest.mark.parametrize('words, sent', [
    ('--conid 23 --stop 0.12 --action BUY', ('F     270115C00014000', 23, 2.0, 'OPT')),
    ('F --conid 23 --stop 0.12 --action BUY', ('F     270115C00014000', 23, 2.0, 'OPT')),
    ('--conid 22 --stop 45', ('BHP', 22, 7.0, None)), ('BHP --conid 22 --stop 45', ('BHP', 22, 7.0, None)),
    ('--conid 24 --stop 1', 'no such position with conId 24'), ('F --conid 22 --stop 45', 'no such position with conId 22'),
    ('BHP --stop 45', 'BHP names more than one open position: conId 21 (AUD, 100), conId 22 (USD, 7)'), ('BHP --currency USD --stop 45', ('BHP', 22, 7.0, None)),
    ('--stop 45', 'by its symbol, or by --conid N'), ('F --stop 0.12', 'Held on F: F 270115C00014000 - name it with `--conid 23`')])
def test_protect_names_a_position_by_its_contract(words, sent, monkeypatch, capsys):
    asked = []
    mmr = SimpleNamespace(portfolio=lambda: pd.DataFrame(HELD), place_protective_order=lambda **said: asked.append(said) or SimpleNamespace(
        is_success=lambda: False, error='stop here'))
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_quote_units_per_currency', lambda *a: 1)
    cli._handle_protect(mmr, cli.build_parser().parse_args(['protect', *words.split()]))
    out = capsys.readouterr()
    if isinstance(sent, str):
        assert asked == [] and sent in ' '.join((out.out + out.err).split()) and cli._exit_code == 1
    else:
        assert [(row['symbol'], row['con_id'], row['quantity'], row.get('sec_type')) for row in asked] == [sent]


@pytest.mark.parametrize('typed, found', [('MET', {31: 'METF7'}), ('ME', {}), ('F', {23: 'F 270115C00014000'}), ('M', {}),
                                          ('MES', {32: 'MESH27'}), ('METF7', {})])
def test_what_is_held_on_a_name_is_found_under_ibs_name_of_it(typed, found):
    """`close MET` beside a held METF7 said that there is no position and nothing more."""
    futures = [{**HELD[2], 'symbol': name, 'secType': 'FUT', 'conId': con_id} for name, con_id in (('METF7', 31), ('MESH27', 32))]
    assert cli._derivatives_on(typed, pd.DataFrame(HELD + futures)) == found


OPTION = {'conId': 23, 'symbol': 'F', 'secType': 'OPT', 'exchange': 'SMART', 'currency': 'USD', 'multiplier': '100',
          'lastTradeDateOrContractMonth': '20270115', 'strike': 14.0, 'right': 'C'}


@pytest.mark.parametrize('changed, terms', [
    ({}, ('20270115', 14.0, 'C')), ({'right': ''}, ('', 0.0, '')), ({'strike': 0.0}, ('', 0.0, '')),
    ({'secType': 'FUT', 'strike': 0.0, 'right': ''}, ('20270115', 0.0, '')), ({'secType': 'STK'}, ('', 0.0, ''))])
def test_an_order_for_a_holding_says_which_option_it_is(changed, terms):
    """A stop on a held option was listed as `BUY F ? ? ?`. All the terms or none."""
    held = {**OPTION, **changed}
    for source in (held, Contract(**held)):
        built = MMR._to_contract(source)
        assert (built.lastTradeDateOrContractMonth, built.strike, built.right) == terms and built.conId == 23


@pytest.mark.parametrize('kind', ['WAR', 'IOPT'])
def test_every_warrant_on_a_stock_is_not_asked_for(sdk, monkeypatch, kind):
    monkeypatch.setattr(sdk, 'chain_lookup_guard', True, raising=False)
    sdk.listed = []
    with pytest.raises(ValueError, match='every warrant'):
        sdk.resolve('AAPL', sec_type=kind)
    assert sdk.asked == []


@pytest.mark.parametrize('words, till, refusal', [
    ('--tif GTD --good-till 2099-01-15', '20990115 23:59:59 US/Eastern', None), ('--tif GTD', None, 'needs --good-till'),
    ('--good-till 2099-01-15', None, 'belongs to --tif GTD')])
def test_an_order_good_till_a_date_can_be_dated(words, till, refusal, monkeypatch, capsys):
    """GTD was among the choices, and no option took the date."""
    stored = []
    monkeypatch.setattr(cli, '_json_mode', False)
    mmr = SimpleNamespace(propose=lambda **asked: stored.append(asked['execution'].good_till_date) or (_ for _ in ()).throw(ValueError('stored')))
    args = cli.build_parser().parse_args(['propose', 'F', 'BUY', '--limit', '5', '--quantity', '1', *words.split()])
    try:
        cli._handle_propose(mmr, args)
    except ValueError as ex:
        assert str(ex) == 'stored'
    out = capsys.readouterr()
    assert stored == ([till] if till else []) and (refusal is None or refusal in out.out + out.err)


def test_a_date_that_has_passed_is_refused():
    with pytest.raises(ValueError, match='has passed'):
        cli._good_till(SimpleNamespace(good_till='2020-01-01'))
    with pytest.raises(ValueError, match='YYYY-MM-DD'):
        cli._good_till(SimpleNamespace(good_till='tomorrow'))


def test_a_quote_without_a_price_says_so(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', False)
    nan = float('nan')
    mmr = SimpleNamespace(snapshot=lambda *a, **k: dict(symbol='SPX', bid=nan, ask=nan, last=nan, close=nan), check_ib_upstream=lambda: None)
    cli._dispatch(mmr, cli.build_parser().parse_args(['snapshot', 'SPX', '--sectype', 'IND']))
    out = capsys.readouterr()
    assert 'IB sent no price for it' in ' '.join((out.out + out.err).split())

    monkeypatch.setattr(cli, '_json_mode', True)             # an agent was told nothing but nulls
    cli._dispatch(mmr, cli.build_parser().parse_args(['--json', 'snapshot', 'SPX', '--sectype', 'IND']))
    assert 'IB sent no price for it' in json.loads(capsys.readouterr().out)['data']['note']
    mmr.snapshot = lambda *a, **k: dict(symbol='SPX', bid=nan, ask=nan, last=7397.79, close=7418.97)
    cli._dispatch(mmr, cli.build_parser().parse_args(['--json', 'snapshot', 'SPX', '--sectype', 'IND']))
    assert 'note' not in json.loads(capsys.readouterr().out)['data']


# ── what is no contract ──────────────────────────────────────────────────────

@pytest.mark.parametrize('command', ['buy ES --sectype {} --market --quantity 1', 'sell ES --sectype {} --market --quantity 1',
                                     'propose ES BUY --sectype {} --market --quantity 1'])
@pytest.mark.parametrize('kind, words', [('CONTFUT', '--sectype FUT --expiration YYYY-MM'), ('ind', 'it is quoted and not traded')])
def test_an_index_and_a_continuous_future_are_not_ordered(command, kind, words, monkeypatch, capsys):
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_json_mode', False)
    args = cli.build_parser().parse_args(command.format(kind).split())
    cli.dispatch(SimpleNamespace(check_ib_upstream=lambda: None), args)      # nothing else is asked of the SDK
    out = capsys.readouterr()
    assert words in ' '.join((out.out + out.err).split()) and cli._exit_code == 1


@pytest.mark.parametrize('command', ['resolve AAPL', 'snapshot AAPL', 'buy AAPL --market --quantity 1', 'propose AAPL BUY --market'])
def test_a_security_type_ib_does_not_know_is_refused_as_that(command, capsys):
    assert cli.build_parser().parse_args(f'{command} --sectype fut'.split()).sectype == 'fut'
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(f'{command} --sectype STOCK'.split())
    assert "'STOCK' is no security type of IB: one of STK, OPT" in capsys.readouterr().err


# ── currency pairs ───────────────────────────────────────────────────────────

PAIRS = {('EUR', 'USD'): 12087792, ('EUR', 'GBP'): 12087807, ('USD', 'JPY'): 15016059}


@pytest.fixture
def idealpro(sdk, monkeypatch):
    """IB's answer to a pair is the pair, or nothing."""
    def lookup(contract):
        sdk.asked.append(contract)
        con_id = PAIRS.get((contract.symbol, contract.currency))
        return [SimpleNamespace(**{**vars(_future('', '', con_id, 'IDEALPRO', contract.symbol, '')), 'secType': 'CASH',
                                   'currency': contract.currency})] if con_id else []
    rpc = SimpleNamespace(rpc=lambda return_type=None: SimpleNamespace(resolve_contract=lookup, resolve_symbol=lambda *a: []))
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: rpc))
    return sdk


@pytest.mark.parametrize('words, pair', [('EUR --currency GBP', ('EUR', 'GBP')), ('USD --currency JPY', ('USD', 'JPY')),
                                         ('EUR', ('EUR', 'USD')), ('EURGBP', ('EUR', 'GBP'))])
def test_resolve_shows_the_pair_that_was_named(idealpro, words, pair, monkeypatch, capsys):
    """`resolve EUR --sectype CASH --currency GBP` showed EUR.USD."""
    monkeypatch.setattr(cli, '_json_mode', True)
    idealpro.check_ib_upstream = lambda: None
    cli.dispatch(idealpro, cli.build_parser().parse_args(['--json', 'resolve', *words.split(), '--sectype', 'CASH']))
    row, = json.loads(capsys.readouterr().out)['data']
    assert (row['symbol'], row['currency'], row['conId']) == (*pair, PAIRS[pair])


def test_an_unknown_pair_says_how_one_is_named(idealpro):
    with pytest.raises(ValueError, match='Could not resolve symbol: USD. A currency pair is named whole: USDJPY'):
        idealpro._resolve_contract('USD', sec_type='CASH', currency='jpy')
    assert idealpro._resolve_contract('EUR', sec_type='CASH', currency='GBP').conId == 12087807        # as an order always asked


def test_a_universe_says_that_it_stored_another_currency(idealpro, monkeypatch, capsys):
    from trader.data import universe
    added = []
    monkeypatch.setattr(universe.UniverseAccessor, '__init__', lambda self, *a, **k: None)
    monkeypatch.setattr(universe.UniverseAccessor, 'library', SimpleNamespace(list_symbols=lambda: ['x']), raising=False)
    monkeypatch.setattr(universe.UniverseAccessor, 'insert', lambda self, name, row, **_: added.append(row.conId))
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._handle_universe(idealpro, cli.build_parser().parse_args('universe add fx EUR --sectype CASH --currency GBP'.split()))
    out = capsys.readouterr()
    said = ' '.join((out.out + out.err).split())
    assert added == [12087792] and cli._exit_code == 1            # what is stored waits for the owner's word (BUG-70)
    assert 'was added, NOT one in GBP' in said and '`universe add fx EURGBP --sectype CASH`' in said


@pytest.mark.parametrize('amount, shown', [(0.5, '0.50'), (12.25, '12.25'), (99.0, '99'), (1848.4, '1,848'), (5000, '5,000'), (0, '0')])
def test_a_small_amount_is_not_shown_as_nothing(amount, shown):
    assert cli._amount_text(amount) == f'{shown} (base ccy)'


# ── a proposal of a future ───────────────────────────────────────────────────

def _proposal(symbol='MES', kind='FUT', **metadata):
    return SimpleNamespace(id=7, symbol=symbol, sec_type=kind, metadata={'con_id': 11, **metadata})


MARCH = {'future': {'month': '202703'}}


@pytest.mark.parametrize('proposal, check, contract', [
    (_proposal(**MARCH), 'names MES 2027-03', 'MES 2027-03 (last trade 2027-03-19), 5 per contract, USD'),
    (_proposal(), 'names MES 2027-03', 'MES 2027-03 (last trade 2027-03-19), 5 per contract, USD'),        # the month was not typed
    (_proposal(future={'month': '202706'}), 'DIFFERS: the proposal states MES 2027-06 and conId 11 is MES 2027-03', None),
    (_proposal(symbol='ES'), 'DIFFERS: conId 11 is MES 2027-03', None), (_proposal(con_id=99), 'DIFFERS: IB knows no contract', None)])
def test_the_reviewer_reads_which_future_approval_trades(sdk, proposal, check, contract):
    """The dashboard said `MES · conId N`, one share."""
    said, words = sdk._future_pin_review(proposal)
    assert said.startswith(check) and words == contract


def test_what_ib_cannot_be_asked_leaves_the_catalogues_check(sdk, monkeypatch):
    assert sdk._future_pin_review(_proposal(kind='STK')) is None and sdk._future_pin_review(_proposal(con_id='11')) is None
    monkeypatch.setattr('trader.sdk.consume', lambda answer: (_ for _ in ()).throw(TimeoutError('no answer')))
    assert sdk._future_pin_review(_proposal()) is None


def test_a_listing_of_proposals_counts_contracts_and_names_the_month(sdk, monkeypatch):
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    rows = [TradeProposal(id=n, symbol=symbol, action='BUY', quantity=quantity, amount=amount, sec_type=kind, metadata=metadata,
                          execution=ExecutionSpec())
            for n, (symbol, kind, quantity, amount, metadata) in enumerate([
                ('MES', 'FUT', 1.0, None, MARCH), ('MES', 'FUT', 2.0, None, {}), ('EUR', 'CASH', 50.0, None, {}),
                ('F', 'STK', 5.0, None, {}), ('F', 'STK', None, 5000.0, {})])]
    store = SimpleNamespace(expire_stale=lambda ttl: None, query=lambda **_: rows)
    monkeypatch.setattr(MMR, '_proposal_store', lambda self: store)
    monkeypatch.setattr(MMR, '_proposal_ttl', lambda self: 1)
    monkeypatch.setattr(MMR, '_proposal_fill_outcomes', lambda self, props: {})
    listed = sdk.proposals()
    assert list(listed['size']) == ['1 ct', '2 ct', '50', '5 sh', '5000 (base ccy)']
    assert list(listed.contract) == ['MES 2027-03', 'month not stated', '', '', '']


@pytest.mark.parametrize('typed, stated, kind, said', [
    ('mes', None, 'FUT', True), ('MES', '2027-03', 'FUT', False), ('NQ', None, 'FUT', False), ('MES', None, 'STK', False)])
def test_the_month_a_bare_name_was_taken_for_is_said(typed, stated, kind, said):
    listing = SimpleNamespace(**{**vars(MES[0]), 'secType': kind})
    note = cli._which_future_note(SimpleNamespace(last_resolved=listing), typed, stated)
    assert bool(note) is said and (not said or 'MES 2027-03' in note and '--expiration YYYY-MM' in note)


@pytest.mark.parametrize('flag', [None, '0.85'])
@pytest.mark.parametrize('kind, multiplier, said', [('FUT', '5', True), ('OPT', '100', True), ('STK', '', False), ('FUT', '1', False)])
def test_a_backtest_says_that_it_buys_units_and_not_contracts(kind, multiplier, said, flag, monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', False)
    row = SimpleNamespace(conId=11, symbol='MES', secType=kind, multiplier=multiplier, currency='USD')
    rules = cli._commission_rules_for([11, 12], SimpleNamespace(get_all=lambda: [SimpleNamespace(security_definitions=[row])]), flag)
    out = capsys.readouterr()
    assert ('ONE unit at the quoted price' in ' '.join((out.out + out.err).split())) is said and set(rules) == {11, 12}


@pytest.mark.parametrize('words, asked, said', [
    ('MES --sectype FUT -e 2027-06', 12, {'sec_type': 'FUT'}), ('VIX --sectype IND', 'VIX', {'sec_type': 'IND'}), ('F', 'F', {})])
def test_listen_follows_a_future_or_an_index(sdk, words, asked, said, monkeypatch):
    """`listen VIX`: "Could not resolve symbol", with no way to say that it is an index."""
    called = []
    over = SimpleNamespace(is_active=lambda: False, stop=lambda: None)
    monkeypatch.setattr(MMR, 'subscribe_ticks', lambda self, symbol, callback, **named: called.append((symbol, named)) or over)
    cli._handle_listen(sdk, cli.build_parser().parse_args(['listen', *words.split()]))
    (symbol, named), = called
    assert symbol == asked and {key: named[key] for key in named if key == 'sec_type'} == said


@pytest.mark.parametrize('pair, hint', [('XAUUSD', '`mmr snapshot XAUUSD --sectype CMDTY`'), ('GBPEUR', 'ask for EURGBP')])
def test_a_metal_is_no_currency_pair_the_other_way_round(pair, hint):
    assert hint in cli._the_pair_the_other_way_round(f'Could not resolve symbol: {pair}', 'ib')


# ── the completion of the prompt ─────────────────────────────────────────────

@pytest.fixture(scope='module')
def completes():
    from prompt_toolkit.completion import CompleteEvent
    from prompt_toolkit.document import Document
    completer = cli._build_completer(cli.build_parser())
    return lambda typed: [found.text for found in completer.get_completions(Document(typed), CompleteEvent())]


@pytest.mark.parametrize('typed, among, never', [
    ('po', ['portfolio', 'portfolio-risk'], ['orders']), ('--js', ['--json'], ['portfolio']),
    ('options ', ['buy', 'chain', 'expirations'], []), ('options b', ['buy'], ['chain']),
    ('options buy F --s', ['--strike'], ['--stop', '--sectype']),                          # were completed for no subcommand
    ('options buy F -r ', ['C', 'P'], ['--strike']), ('buy MET --e', ['--exchange', '--expiration'], ['--limit']),
    ('buy MET --sectype f', ['FUT', 'FOP', 'FUND'], ['STK']), ('protect F --action ', ['BUY', 'SELL'], []),
    ('universe add x --cu', ['--currency'], []), ('buy MET --quantity ', [], ['--limit']), ('nonsense --', [], ['--json']),
    ('buy MET ', [], ['BUY', '--limit'])])
def test_the_prompt_completes_subcommands_options_and_values(completes, typed, among, never):
    offered = completes(typed)
    assert set(among) <= set(offered) and not set(never) & set(offered) and (among or not offered)


@pytest.mark.parametrize('typed, step, error, note', [
    ('met', 0.5, 'whatIf: 110 The price does not conform to the minimum price variation for this contract.', 'the smallest price step of met is 0.5'),
    ('MET', 0.5, 'order rate limit exceeded', None), ('MES', 0.5, 'minimum price variation', None),
    ('MET', 0.0, 'minimum price variation', None), ('MET', None, 'minimum price variation', None)])
def test_a_price_on_no_step_is_told_the_step(typed, step, error, note):
    assert cli._price_step_note(SimpleNamespace(last_resolved=SimpleNamespace(symbol='MET', minTick=step)), typed, error) == note


@pytest.mark.parametrize('row, unit', [({'secType': 'STK'}, 'shares'), ({}, 'shares'), ({'secType': 'OPT'}, 'contracts'),
                                       ({'secType': 'FUT'}, 'contracts'), ({'secType': 'CASH'}, 'units')])
def test_a_holding_is_counted_in_its_own_unit(row, unit):
    assert cli._unit_of(row) == unit
