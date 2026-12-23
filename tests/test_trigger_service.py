"""``mmr triggers`` from the command to the answer: the inbox, the service over its real RPC, the command line.

The market, the event log and the portfolio are stand-ins; time is handed in. The conditions themselves
are tests/test_trigger_conditions.py.
"""

import asyncio
import datetime as dt
import json
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async.contract import Contract

from trader import mmr_cli as cli
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.messaging.clientserver import RPCServer
from trader.triggers import book as books
from trader.triggers import cli as command
from trader.triggers.book import Refused, TriggerBook, when_busy
from trader.triggers.conditions import BadCondition, leaves, parse
from trader.triggers.feed import contract_record, price_of
from trader.triggers.service import TriggerService, day_result_pct, recorded_event

T0 = 1_000_000.0
SIGNAL, FILLED = {'signal': 'any'}, {'order': 'filled'}


@pytest.fixture
def book(tmp_path):
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    yield book
    book.close()


def _add(book, name='t', when=SIGNAL, agent='default', now=T0, **more):
    return book.add(agent, name, {'when': when, 'expires_s': 3600, **more}, now)


def _signal(book, at, symbol='AAPL', conid=1, strategy='orb', action='BUY'):
    return book.event(at, conid, {'kind': 'signal', 'strategy': strategy, 'symbol': symbol, 'action': action, 'price': 10.0})


def _fill(book, at, symbol='AAPL', conid=1):
    return book.event(at, conid, {'kind': 'filled', 'strategy': 'global', 'symbol': symbol, 'action': 'BUY', 'price': 10.0, 'quantity': 1, 'order_id': 7})


def _taken(book, now, agent='default'):
    call, _why = book.take(agent, now)
    return None if call is None else [(signal['trigger'], signal['merged']) for signal in call['signals']]


# ── registering ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize('more, says', [
    ({'name': ''}, 'has a name'), ({'expires_s': None}, 'when it expires'), ({'expires_s': 91 * 86400}, 'at most 90d'), ({'cooldown_s': 60}, 'trigger that repeats'),
    ({'when_busy': 'keep'}, 'latest, batch'), ({'when_busy': 'queue:0'}, 'latest, batch'), ({'when_busy': 'batch:2:x'}, 'latest, batch'),
    ({'when': FILLED, 'when_busy': 'drop'}, 'loses signals'), ({'when': {'any': [SIGNAL, {'position': 'any', 'loses_pct': 1}]}, 'when_busy': 'latest'}, 'loses signals')])
def test_what_is_not_registered(book, more, says):
    with pytest.raises(ValueError, match=says):
        _add(book, **more)
    assert book.active() == []


@pytest.mark.parametrize('when, stated, answer', [
    ({'price': 'F', 'above': 1}, '', {'how': 'latest'}), (SIGNAL, '', {'how': 'batch', 'seconds': 2.0, 'max': 20}), (SIGNAL, 'batch:30:5', {'how': 'batch', 'seconds': 30.0, 'max': 5}),
    (SIGNAL, 'batch:1m', {'how': 'batch', 'seconds': 60.0, 'max': 20}), (SIGNAL, 'queue:3', {'how': 'queue', 'max': 3}), (FILLED, 'queue', {'how': 'queue', 'max': 500}), (SIGNAL, 'DROP', {'how': 'drop'})])
def test_what_becomes_of_a_signal_while_the_agent_is_busy(when, stated, answer):
    assert when_busy(stated, leaves(parse(when))) == answer


def test_a_name_is_one_active_trigger_of_one_agent(book):
    _add(book)
    _add(book, agent='other')
    with pytest.raises(Refused, match='already|active trigger called'):
        _add(book)
    book.remove('default', 't')
    _add(book)
    with pytest.raises(Refused, match='there are: t'):
        book.remove('default', 'x')


def test_there_are_only_so_many(book, monkeypatch):
    monkeypatch.setattr(books, 'MAX_TRIGGERS', 1)
    _add(book)
    with pytest.raises(Refused, match='the most there can be'):
        _add(book, 'second')


# ── firing ───────────────────────────────────────────────────────────────────

def test_a_trigger_fires_once_and_one_that_repeats_rests(book):
    _add(book, 'once')
    _add(book, 'again', repeat=True, cooldown_s=60)
    assert _signal(book, T0 + 1) == ['once', 'again'] and _signal(book, T0 + 2) == [] and _signal(book, T0 + 62) == ['again']
    assert [(each['name'], each['state'], each['fired']) for each in book.listed(None, True)] == [('again', 'active', 2), ('once', 'fired', 1)]


def test_a_price_that_trembles_around_its_level_fires_once_a_minute(book):
    price = _add(book, when={'price': 'F', 'above': 10}, repeat=True)
    both = _add(book, 'both', when={'any': [SIGNAL, {'price': 'F', 'above': 10}]}, repeat=True)
    assert (price.spec['cooldown_s'], both.spec['cooldown_s']) == (60.0, 0.0)            # a signal is not to be missed
    assert _add(book, 'stated', when={'price': 'F', 'above': 10}, repeat=True, cooldown_s=5).spec['cooldown_s'] == 5.0


def test_a_trigger_that_expired_does_not_fire(book):
    _add(book)
    assert _signal(book, T0 + 3600) == [] and book.tick(T0 + 3600) == [] and book.active() == []
    assert book.listed(None, True)[0]['state'] == 'expired' and book.listed(None, False) == []


def test_a_price_fires_when_it_gets_there(book):
    trigger = _add(book, when={'price': 'F', 'above': 10}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=0)
    prices = [(5, 9.0), (6, 11.0), (5, 10.0), (5, 12.0), (5, 9.5), (5, 10.5)]
    assert [book.level(T0 + n, conid, 'price', {'price': price}, {'kind': 'price', 'symbol': 'F'}) for n, (conid, price) in enumerate(prices)] == [
        [], [], ['t'], [], [], ['t']]
    call, _ = book.take('default', T0 + 9)
    assert call['signals'][0]['found'][-1]['events'] == [{'kind': 'price', 'symbol': 'F', 'was': 9.5, 'now': 10.5, 'at': T0 + 5}] and trigger.fired == 2


def test_any_holding_is_each_holding(book):
    _add(book, when={'position': 'any', 'loses_pct': 5}, repeat=True, cooldown_s=0)
    _add(book, 'one', when={'position': 'F', 'loses_pct': 5}, repeat=True, cooldown_s=0)
    def day(conid, symbol, pct):
        return book.level(T0, conid, 'position', {'day_pct': pct}, {'symbol': symbol})
    assert [day(1, 'F', -1), day(2, 'GM', -1), day(1, 'F', -6), day(2, 'GM', -6), day(1, 'F', -7)] == [[], [], ['t', 'one'], ['t'], []]


def test_a_restart_forgets_nothing_that_matters(tmp_path):
    """The first half of a join, on which side of a level a price was, what waits, and what is not done."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, 'join', when={'then': [SIGNAL, FILLED], 'within': '10m'})
    _add(book, 'level', when={'price': 'F', 'above': 10}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=0)
    _signal(book, T0)
    for price in (11.0, 9.0, 9.1):
        book.level(T0, 5, 'price', {'price': price}, {'kind': 'price'})
    book.close()
    book = TriggerBook(path)
    assert _fill(book, T0 + 5) == ['join'] and book.level(T0 + 6, 5, 'price', {'price': 10.0}, {'kind': 'price'}) == ['level']
    given, _ = book.take('default', T0 + 9)
    book.close()
    book = TriggerBook(path)
    again, _ = book.take('default', T0 + 10)
    assert again == {**given, 'again': True} and [each['name'] for each in book.listed(None, False)] == ['level']
    book.close()


def test_something_that_does_not_follow_fires_by_itself(book):
    _add(book, when={'after': SIGNAL, 'unless': FILLED, 'within': 60}, repeat=True)
    _signal(book, T0)
    _signal(book, T0 + 1, 'GM', 2)
    _fill(book, T0 + 30)
    assert book.tick(T0 + 60) == [] and book.tick(T0 + 61) == ['t'] and book.tick(T0 + 62) == []
    call, _ = book.take('default', T0 + 99)
    assert [event['symbol'] for event in call['signals'][0]['found'][0]['events']] == ['GM']
    assert book.tick(T0 + 200) == [] and book.active()[0].happened == []


# ── the inbox ────────────────────────────────────────────────────────────────

def test_signals_of_one_moment_are_one_call_and_priority_orders_them(book):
    _add(book, 'low', when_busy='latest')
    _add(book, 'high', priority=5, when_busy='latest')
    _signal(book, T0)
    assert _taken(book, T0) == [('high', 1), ('low', 1)]


def test_a_batch_is_held_from_its_first_signal_until_it_is_full(book):
    _add(book, repeat=True, when_busy='batch:10:3')
    _signal(book, T0)
    _signal(book, T0 + 9)
    assert _taken(book, T0 + 9.9) is None and _taken(book, T0 + 10) == [('t', 2)]
    book.done('default', 1)
    for _ in range(3):
        _signal(book, T0 + 20)
    assert _taken(book, T0 + 20) == [('t', 3)]


@pytest.mark.parametrize('policy, calls, dropped', [('latest', [[('t', 1)], [('t', 3)]], 0), ('batch:1', [[('t', 1)], [('t', 3)]], 0), ('drop', [[('t', 1)]], 3),
                                                    ('queue', [[('t', 1)]] * 4, 0), ('queue:2', [[('t', 1)]] * 3, 1)])
def test_what_comes_while_a_call_is_not_done(book, policy, calls, dropped):
    _add(book, repeat=True, when_busy=policy)
    _signal(book, T0)
    given, told = [_taken(book, T0 + 5)], 0
    for number in (6, 7, 8):
        _signal(book, T0 + number, symbol=f'S{number}')
    for number in range(1, 9):
        book.done('default', number)
        call, _ = book.take('default', T0 + 20 + number)
        if call is None:
            break
        given.append([(signal['trigger'], signal['merged']) for signal in call['signals']])
        told += sum(each['signals'] for each in call.get('dropped', []))
    assert given == calls and book.active()[0].dropped == dropped
    if policy == 'latest':
        assert [event['symbol'] for each in call_signals(book) for event in each['found'][0]['events']] == ['S8']
    if dropped and policy != 'drop':
        assert told == dropped


def call_signals(book):
    return book.calls(None)[0]['signals']


def test_what_was_dropped_is_said_with_the_next_call(book):
    _add(book, repeat=True, when_busy='drop')
    _signal(book, T0)
    _taken(book, T0)
    _signal(book, T0 + 1)
    book.done('default', 1, 'nothing to do', T0 + 2)
    _signal(book, T0 + 3)
    call, _ = book.take('default', T0 + 3)
    assert call['dropped'] == [{'trigger': 't', 'signals': 1}]
    book.done('default', call['call'])
    _signal(book, T0 + 4)
    assert 'dropped' not in book.take('default', T0 + 4)[0]
    assert [(each['call'], each['outcome']) for each in book.calls('default')] == [(3, ''), (2, ''), (1, 'nothing to do')]


def test_a_call_is_given_until_it_is_done(book):
    _add(book, when_busy='latest')
    _signal(book, T0)
    first, _ = book.take('default', T0)
    again, _ = book.take('default', T0 + 1)
    assert (first['again'], again['again'], again['call'], again['signals']) == (False, True, first['call'], first['signals'])
    with pytest.raises(Refused, match='was given no call 9'):
        book.done('default', 9)
    with pytest.raises(Refused, match='other was given no call'):
        book.done('other', first['call'])
    book.done('default', first['call'])
    assert book.take('default', T0 + 2) == (None, None)


def test_an_agent_is_called_so_often_and_is_told_what_waits(book):
    _add(book, repeat=True, when_busy='latest')
    assert book.limits('default') == {'max_per_day': 200, 'min_gap_s': 0.0} and book.limits('default', 2, 10) == {'max_per_day': 2, 'min_gap_s': 10.0}
    def called(at):
        _signal(book, at)
        call, why = book.take('default', at)
        if call:
            book.done('default', call['call'])
        return why
    assert [called(T0), called(T0 + 9), called(T0 + 10)] == [None, '1 signal(s) wait: the next call is 1 s away (the gap between two)', None]
    assert '2 calls in 24 hours' in called(T0 + 30) and called(T0 + 86401) is None
    with pytest.raises(Refused, match='1 to 10000'):
        book.limits('default', 0)


def test_removed_before_it_was_told_it_is_not_told(book):
    _add(book, repeat=True, when_busy='latest')
    _signal(book, T0)
    assert book.remove('default', 't').fired == 1 and book.take('default', T0) == (None, None)


# ── what the sources say ─────────────────────────────────────────────────────

@pytest.mark.parametrize('kind, last, bid, ask, price', [('STK', 10, 9, 11, 10), ('STK', None, 9, 11, None), ('STK', float('nan'), 9, 11, None), ('STK', -1, 9, 11, None),
                                                         ('CASH', None, 1.0, 1.2, 1.1), ('CASH', None, -1, 1.2, None), ('FUT', '10.5', None, None, 10.5)])
def test_the_price_of_a_tick(kind, last, bid, ask, price):
    quote = price_of(SimpleNamespace(contract=Contract(conId=1, secType=kind, symbol='X'), last=last, bid=bid, ask=ask))
    assert quote is None if price is None else quote['price'] == pytest.approx(price)


@pytest.mark.parametrize('row, pct', [({'dailyPNL': -5, 'marketValue': 95}, -5), ({'dailyPNL': -5, 'marketValue': -105}, -5), ({'dailyPNL': None, 'marketValue': 95}, None),
                                      ({'dailyPNL': float('nan'), 'marketValue': 95}, None), ({'dailyPNL': 1.7976931348623157e308, 'marketValue': 95}, None), ({'dailyPNL': 0, 'marketValue': 0}, None)])
def test_the_day_of_a_holding(row, pct):
    result = day_result_pct(row)
    assert (result is None or result != result) if pct is None else result == pytest.approx(pct)


def test_a_contract_is_kept_and_built_again():
    contract = Contract(secType='FUT', conId=5, symbol='MES', exchange='CME', currency='USD', multiplier='5', lastTradeDateOrContractMonth='20270319')
    assert Contract(**json.loads(json.dumps(contract_record(contract)))) == contract


# ── the service, over its RPC ────────────────────────────────────────────────

class _Feed:
    """Prices when the test says so; `slow` never answers."""

    def __init__(self, service):
        self.service, self.wanted, self.last_seen, self.first, self.released = service, {}, {}, {}, []

    def want(self, contract):
        if contract.symbol == 'DARK':
            raise ConnectionError('no market data')
        self.wanted[contract.conId] = contract
        if contract.symbol in self.first:
            self.price(contract, self.first[contract.symbol])

    def price(self, contract, price):
        self.last_seen[contract.conId] = time.time()
        self.service._price(contract.conId, {'price': price, 'bid': price, 'ask': price, 'symbol': contract.symbol})

    def renew(self):
        return {}

    def release(self, conid):
        self.released.append(conid)
        self.wanted.pop(conid)

    def stop(self):
        pass


@pytest.fixture
def served(tmp_path):
    """The service on its own loop and a free port; ``config`` is what the command line reads."""
    import socket
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    path = str(tmp_path / 'mmr.duckdb')
    service = TriggerService(path, zmq_trigger_rpc_server_port=port)
    service.TROUBLE_AFTER_S = 0.1
    desk = SimpleNamespace(service=service, events=EventStore(path), holdings=pd.DataFrame(), running=['orb_gld'],
                           config={'zmq_strategy_rpc_server_address': 'tcp://127.0.0.1', 'zmq_trigger_rpc_server_port': port})

    def resolve(symbol, sec_type='STK', exchange='', currency=''):
        if symbol == 'BHP' and not currency:
            raise ValueError("'BHP' is more than one listing")
        return Contract(conId=1005 if symbol == 'DARK' else 1000 + len(symbol), symbol=symbol, secType=sec_type, exchange='SMART', currency=currency or 'USD')
    mmr = SimpleNamespace(_resolve_contract=resolve, portfolio=lambda: desk.holdings,
                          strategies=lambda: pd.DataFrame([{'name': name, 'state': 'RUNNING'} for name in desk.running]))
    desk.feed = _Feed(service)
    ready, stop = threading.Event(), None

    async def main():
        nonlocal stop
        stop = asyncio.Event()
        await service.open(mmr, desk.feed, desk.events)
        server = RPCServer(service, 'tcp://127.0.0.1', port)
        await server.serve()
        loops = [asyncio.ensure_future(service._every(0.05, name, step)) for name, step in (
            ('the event log', service.read_events), ('time', service.pass_time), ('holdings', service.read_holdings), ('prices', service.keep_streams))]
        ready.set()
        await stop.wait()
        for each in loops:
            each.cancel()
        server.close()

    thread = threading.Thread(target=lambda: asyncio.run(main()), daemon=True)
    thread.start()
    assert ready.wait(10)
    yield desk
    service.loop.call_soon_threadsafe(stop.set)
    thread.join(10)
    service.book.close()


@pytest.fixture
def mmr(served, monkeypatch):
    """``mmr('add', ...)``: one command line through the real parser; what it printed as JSON."""
    monkeypatch.setattr('trader.container.Container.instance', classmethod(lambda cls: SimpleNamespace(config=lambda: served.config)))
    monkeypatch.setattr(cli, '_json_mode', True)
    printed = []
    monkeypatch.setattr(cli, 'print', printed.append, raising=False)

    def run(*words):
        cli._handle_triggers(cli.build_parser().parse_args(['--json', 'triggers', *words]))
        return json.loads(printed.pop())['data']
    return run


def _record(served, kind, symbol='GLD', strategy='orb_gld', action='BUY', order_id=0):
    served.events.append(TradingEvent(kind, dt.datetime.now(), strategy, conid=77, symbol=symbol, action=action, quantity=3, price=12.5, order_id=order_id))


def test_a_price_from_the_command_to_the_call(served, mmr):
    served.feed.first = {'AAPL': 199.0}
    added = mmr('add', 'breakout', '--price', 'AAPL above 200', '--expires', '1h', '--ask', 'Buy?', '--note', 'range since March')
    assert added['notes'] == ['AAPL is at 199'] and added['next'] == 'mmr triggers wait --timeout 10m'
    listed = mmr()['triggers'][0]
    assert (listed['name'], listed['prices'][0]['price']) == ('breakout', 199.0)
    served.feed.price(served.feed.wanted[1004], 200.5)
    call = mmr('wait', '--timeout', '10')
    signal = call['signals'][0]
    assert (call['call'], signal['what'], signal['ask'], signal['note'], call['watching']) == (1, ['AAPL is at 200.5 (was 199)'], 'Buy?', 'range since March', [])
    assert mmr('wait', '--timeout', '10')['again'] is True
    ended = mmr('wait', '--done', '1', '--outcome', 'bought 10', '--timeout', '10')
    assert ended['call'] is None and ended['why'].startswith('nothing is watched')            # at once, not after ten seconds
    assert mmr('calls')[0]['outcome'] == 'bought 10'


def test_a_signal_and_a_fill_come_from_the_event_log(served, mmr):
    _record(served, EventType.ORDER_FILLED)                                    # before anybody asked
    added = mmr('add', 'join', '--expires', '1h', '--when', '{"then": [{"signal": "orb_*"}, {"order": "filled"}], "within": "10m"}')
    assert added['notes'] == [] and added['when_busy'] == {'how': 'batch', 'seconds': 2.0, 'max': 20}
    _record(served, EventType.SIGNAL)
    _record(served, EventType.ORDER_FILLED, strategy='orb_gld|mmr:auto-1', order_id=9)
    call = mmr('wait', '--timeout', '15')
    assert call['signals'][0]['what'] == ['orb_gld: BUY signal on GLD at 12.5', 'order 9 filled: BUY 3 GLD at 12.5 (orb_gld)']


def test_a_holding_that_loses(served, mmr):
    def holdings(result):
        return pd.DataFrame([{'conId': 5, 'symbol': 'F', 'position': 10, 'marketValue': 100 + result, 'dailyPNL': result, 'mktPrice': 10, 'currency': 'USD'}])
    served.holdings = holdings(-1.0)
    mmr('add', 'pain', '--position', 'any loses 5%', '--expires', '1h')
    time.sleep(0.3)
    served.holdings = holdings(-6.0)
    assert mmr('wait', '--timeout', '15')['signals'][0]['what'] == ['F is down 6% on the day']


@pytest.mark.parametrize('words, says', [
    (['--price', 'BHP above 50'], 'more than one listing'), ([], 'state what to wait for'), (['--signal', 'a', '--attach', 'buy {symbol} --market --quantity 1'], 'only reads'),
    (['--signal', 'a', '--attach', 'listen {symbol}'], 'only reads'), (['--signal', 'a', '--attach', 'nonsense'], 'only reads'), (['--order', 'gone'], 'filled, cancelled, rejected or any'),
    (['--when', '{"all": [{"signal": "a"}, {"signal": "b"}]}'], 'needs a "within"')])
def test_what_the_command_refuses(served, mmr, words, says):
    with pytest.raises(Exception, match=says):
        mmr('add', 'x', '--expires', '1h', *words)
    assert served.service.book.active() == []


def test_what_stands_in_the_way_is_said_when_it_is_registered(served, mmr):
    served.feed.first = {'AAPL': 210.0}
    assert mmr('add', 'there', '--price', 'AAPL above 200', '--expires', '1h')['notes'] == ['AAPL is at 210, above 200 already: it fires when it comes back there']
    assert mmr('add', 'none', '--signal', 'orb_spy', '--expires', '1h')['notes'] == ["no running strategy is called 'orb_spy': there is no signal of it until one runs"]
    notes = mmr('add', 'dark', '--price', 'DARK above 1', '--expires', '1h')['notes']
    assert 'cannot be streamed (no market data)' in notes[0] and 'no price has come yet' in notes[1]
    until = time.time() + 5
    while 'prices' not in served.service.trouble and time.time() < until:
        time.sleep(0.05)
    assert 'DARK: ConnectionError' in mmr()['trouble']['prices']


def test_a_stream_nobody_needs_is_ended(served, mmr):
    served.feed.first = {'AAPL': 1.0}
    mmr('add', 'one', '--price', 'AAPL above 200', '--expires', '1h')
    mmr('remove', 'one')
    until = time.time() + 5
    while not served.feed.released and time.time() < until:
        time.sleep(0.05)
    assert served.feed.released == [1004]


def test_two_agents_have_their_own_triggers(served, mmr):
    mmr('add', 'mine', '--signal', 'any', '--expires', '1h', '--as', 'claude')
    assert mmr('wait', '--timeout', '1')['watching'] == [] and mmr('list', '--as', 'claude')['triggers'][0]['agent'] == 'claude'
    _record(served, EventType.SIGNAL)
    assert mmr('wait', '--as', 'claude', '--timeout', '10')['next'] == 'mmr triggers wait --as claude --done 1'


def test_nothing_in_the_time_is_an_answer(served, mmr):
    mmr('add', 'quiet', '--signal', 'any', '--expires', '1h')
    began, answer = time.time(), mmr('wait', '--timeout', '1')
    assert (answer['call'], answer['why'], answer['watching']) == (None, 'nothing fired', ['quiet']) and 0.9 < time.time() - began < 5


def test_a_service_that_is_not_there_is_said(monkeypatch):
    monkeypatch.setattr('trader.container.Container.instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {'zmq_trigger_rpc_server_port': 1})))
    with pytest.raises(ConnectionError, match='trigger_service does not answer at .*restart'):
        cli._handle_triggers(cli.build_parser().parse_args(['triggers']))


# ── what is attached ─────────────────────────────────────────────────────────

def _found(*symbols, attach=()):
    return [{'attach': list(attach), 'found': [{'events': [{'symbol': symbol, 'conid': 1} for symbol in symbols]}]}]


def test_the_attached_commands_are_run_once_each_for_the_symbols_that_fired(monkeypatch):
    ran = []
    monkeypatch.setattr(command.subprocess, 'run', lambda line, **_: ran.append(line[4:]) or SimpleNamespace(stdout='{"data": 1}', stderr=''))
    answers = command.attached(_found('F', 'GM', 'F', attach=['snapshot {symbol}', 'portfolio-snapshot']) * 2, cli._command_capability)
    assert sorted(ran) == [['portfolio-snapshot'], ['snapshot', 'F'], ['snapshot', 'GM']] and answers['snapshot F'] == {'data': 1}


def test_the_screen_is_the_commands_again_afterwards(monkeypatch):
    """The first live run of `triggers run` went silent: two commands were judged in two threads, each turning the
    screen away and one of them giving back the other's."""
    import sys
    monkeypatch.setattr(command.subprocess, 'run', lambda *_, **__: SimpleNamespace(stdout='1', stderr=''))
    screen = sys.stdout
    for _ in range(20):
        command.attached(_found('F', attach=['snapshot {symbol}', 'orders', 'portfolio-snapshot', 'portfolio-risk', 'status']), cli._command_capability)
        assert sys.stdout is screen


def test_a_command_that_acts_is_not_run_whoever_registered_it(monkeypatch):
    monkeypatch.setattr(command.subprocess, 'run', lambda *_, **__: pytest.fail('it was run'))
    assert 'only reads' in command.attached(_found('F', attach=['close {symbol}']), cli._command_capability)['close F']['error']


@pytest.mark.parametrize('symbol', ['F --help', "F'; buy F", 'BRK B'])
def test_a_symbol_stays_one_word_of_the_command(monkeypatch, symbol):
    ran = []
    monkeypatch.setattr(command.subprocess, 'run', lambda line, **_: ran.append(line[4:]) or SimpleNamespace(stdout='', stderr='no such symbol'))
    assert command.attached(_found(symbol, attach=['snapshot {symbol}']), cli._command_capability) == {command.shlex.join(['snapshot', symbol]): {'text': 'no such symbol'}}
    assert ran == [['snapshot', symbol]]


def test_what_a_command_answers_is_bounded(monkeypatch):
    def run(line, **_):
        if line[-1] == 'SLOW':
            raise command.subprocess.TimeoutExpired(line, 1)
        return SimpleNamespace(stdout='x' * 30_000, stderr='')
    monkeypatch.setattr(command.subprocess, 'run', run)
    answers = command.attached(_found('SLOW', *(f'S{n}' for n in range(12)), attach=['snapshot {symbol}']), cli._command_capability)
    assert answers['snapshot SLOW'] == {'error': 'no answer within 40 s'} and len(answers['snapshot S1']['text']) == 20_000
    assert answers['not run'] == {'error': '3 more commands: at most 10 are run for a call'}


@pytest.mark.parametrize('words, document', [
    (['--price', 'BRK B below 480.5'], {'price': 'BRK B', 'below': 480.5}), (['--price', 'AAPL moves 3%'], {'price': 'AAPL', 'moves_pct': 3.0}),
    (['--order', 'filled AAPL'], {'order': 'filled', 'symbol': 'AAPL'}), (['--position', 'any gains 10'], {'position': 'any', 'gains_pct': 10.0})])
def test_a_condition_in_words(words, document):
    args = cli.build_parser().parse_args(['triggers', 'add', 'x', '--expires', '1h', *words])
    assert args.when == [document] and command.document_in_words(document)


@pytest.mark.parametrize('words', [['--price', 'AAPL 200'], ['--price', 'AAPL over 200'], ['--position', 'any above 5'], ['--when', '{'], ['--when', '@/no/such/file'], ['--expires', 'soon']])
def test_a_condition_that_cannot_be_read_ends_with_the_usage(words, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['triggers', 'add', 'x', *words])
    assert 'usage' in capsys.readouterr().err.lower() or cli._CommandParser.refused_for


def test_a_condition_is_said_in_words():
    assert command.document_in_words({'then': [{'signal': 'orb_*', 'action': 'BUY'}, {'any': [{'order': 'filled'}, {'price': 'F', 'moves_pct': 3}]}], 'within': '10m'}) == (
        'signal orb_* BUY, then order filled or F moves 3% within 10m')
    assert command.document_in_words({'after': {'signal': 'a'}, 'unless': {'order': 'filled'}, 'within': 60}) == 'signal a and no order filled within 60s'


def test_a_row_of_the_event_log():
    at = dt.datetime(2026, 12, 23, 11, 0)
    assert recorded_event((1, 'ORDER_REJECTED', at, 'global|mmr:x', 5, 'F', 'Action.SELL', 2.0, 0.0, 9, 0.0)) == (
        at.timestamp(), 5, {'kind': 'rejected', 'strategy': 'global', 'symbol': 'F', 'conid': 5, 'action': 'SELL', 'price': None, 'quantity': 2.0, 'order_id': 9})


# ── the runner ───────────────────────────────────────────────────────────────

@pytest.fixture
def desk(tmp_path):
    """``desk(calls, harness)``: the runner with these calls and a shell command for an LLM."""
    from trader.triggers import runner

    def run(calls, harness="sh -c 'cat > prompt; echo thinking; echo \"**OUTCOME:** left it\"'", clock=time.time, sleep=lambda _s: None, **options):
        left, finished, said = list(calls), [], []
        ended = {'call': None, 'watching': [], 'still_waiting': 0}
        status = runner.run('me', runner.harness_of(harness) if isinstance(harness, str) else harness,
                            {'model': '', 'time_s': 20.0, 'max_usd': 1.0, 'max_usd_per_day': 5.0, **options}, tmp_path,
                            lambda _done, _outcome: left.pop(0) if left else ended, lambda call, outcome: finished.append((call, outcome)), said.append,
                            clock=clock, sleep=sleep)
        return SimpleNamespace(status=status, finished=finished, said=said, prompt=(tmp_path / 'prompt').read_text() if (tmp_path / 'prompt').exists() else None,
                               runs=[json.loads(line) for line in (tmp_path / 'runs.jsonl').read_text().splitlines()])
    return run


def _call(number, again=False, **signal):
    return {'call': number, 'again': again, 'now': '2026-12-23T11:00:00-07:00', 'watching': ['t'], 'still_waiting': 0, 'attached': {'orders': {'data': []}},
            'signals': [{'trigger': 't', 'what': ['F is at 12.6'], 'merged': 1, 'first_at': 'x', 'ask': 'Buy?', 'note': 'my note', **signal}]}


def test_a_call_is_put_to_the_llm_and_closed_with_its_outcome(desk):
    ran = desk([_call(1), _call(2)])
    assert (ran.status, ran.finished) == (0, [(1, 'left it'), (2, 'left it')])
    for words in ('F is at 12.6', 'You asked to be asked: Buy?', 'Your note: my note', '--as me', 'What your last calls came to:', '2026-12-23T11:00:00-07:00: left it', '"orders"'):
        assert words in ran.prompt
    assert ran.said[-1].startswith('nothing is watched any more')


@pytest.mark.parametrize('harness, says', [('sh -c "echo no login; exit 3"', 'FAILED: no login'), ('sh -c "echo broken >&2; exit 1"', 'FAILED: broken'), ('sh -c "sleep 30"', 'FAILED: stopped after 0.3 s')])
def test_a_call_that_failed_is_not_made_again_and_three_in_a_row_end_it(desk, harness, says):
    ran = desk([_call(number) for number in range(1, 9)], harness, time_s=0.3 if 'sleep' in harness else 20.0)
    assert ran.status == 1 and [number for number, _ in ran.finished] == [1, 2, 3] and all(outcome.startswith(says) for _, outcome in ran.finished)


def test_a_call_that_was_interrupted_is_closed_and_the_next_one_is_told(desk):
    ran = desk([_call(1, again=True), _call(2)])
    assert [outcome.partition(':')[0] for _, outcome in ran.finished] == ['UNKNOWN', 'left it'] and 'this call was interrupted; look at the orders' in ran.prompt


def test_a_day_costs_no_more_than_was_said(desk):
    from trader.triggers import runner
    now, slept = [1e9], []
    harness = runner.Harness(lambda _options: ['sh', '-c', 'cat >/dev/null'], lambda _text: runner.Answer(True, 'OUTCOME: x', cost=3.0))
    ran = desk([_call(1), _call(2), _call(3)], harness, clock=lambda: now[0], sleep=lambda s: slept.append(s) or now.__setitem__(0, now[0] + 40_000))
    assert len(ran.finished) == 3 and len(slept) == 3 and any('is the most' in said for said in ran.said)


def test_a_service_that_goes_away_does_not_end_the_runner(tmp_path):
    """Gone while it is asked, and gone while the LLM thinks: the outcome is told when it is back."""
    from trader.triggers import runner
    answers = [_call(1), ConnectionError('away'), ConnectionError('away'), _call(1, again=True), {'call': None, 'watching': [], 'still_waiting': 0}]
    told, said, away = [], [], [True]

    def next_call(_done, _outcome):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def finish(call, outcome):
        if away.pop() if away else False:
            raise ConnectionError('away')
        told.append((call, outcome))
    harness = runner.harness_of("sh -c 'cat >/dev/null; echo OUTCOME: bought'")
    options = {'model': '', 'time_s': 20.0, 'max_usd': 1.0, 'max_usd_per_day': 5.0}
    assert runner.run('me', harness, options, tmp_path, next_call, finish, said.append, sleep=lambda _s: None) == 0
    assert told == [(1, 'bought')] and len((tmp_path / 'runs.jsonl').read_text().splitlines()) == 1
    assert sum('asked again every 10 s' in line for line in said) == 1 and 'trigger_service answers again' in said


def test_one_runner_an_agent(tmp_path):
    from trader.triggers.runner import Journal
    first = Journal(tmp_path)
    with pytest.raises(ValueError, match='active already'):
        Journal(tmp_path)
    first.file.close()
    Journal(tmp_path).file.close()


def test_what_claude_answers():
    from trader.triggers.runner import HARNESSES, outcome_of
    answer = HARNESSES['claude'].read(json.dumps({'result': 'Looked.\n\nOUTCOME: nothing to do', 'total_cost_usd': 0.06, 'session_id': 's', 'is_error': False,
                                                   'permission_denials': [{'tool_name': 'Bash', 'tool_input': {'command': 'rm -rf x'}}]}))
    assert (answer.ok, answer.cost, answer.session, outcome_of(answer)) == (True, 0.06, 's', 'nothing to do') and 'not allowed: rm -rf x' in answer.text
    argv = HARNESSES['claude'].argv({'model': 'sonnet', 'max_usd': 1.0})
    assert argv[argv.index('--allowedTools') + 1] == 'Bash(mmr *)' and argv[-2:] == ['--model', 'sonnet']


def test_what_is_no_harness():
    from trader.triggers.runner import harness_of
    with pytest.raises(ValueError, match='claude, codex, or a command'):
        harness_of('no-such-llm')
