"""``mmr triggers`` from the command to the answer: the service over its real RPC, and the command line.

The market and the portfolio are stand-ins, the event log is a real one. The conditions are
tests/test_trigger_conditions.py, the inbox tests/test_trigger_book.py, the runner tests/test_trigger_runner.py.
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
from trader.data.duckdb_store import DuckDBConnection
from trader.messaging.clientserver import RPCServer
from trader.messaging.trigger_service_api import TriggerServiceApi
from trader.triggers import cli as command
from trader.triggers.feed import contract_record, price_of
from trader.triggers import service as services
from trader.triggers.service import TriggerService, day_result_pct, recorded_event


# ── what the sources say ─────────────────────────────────────────────────────

@pytest.mark.parametrize('kind, last, bid, ask, price', [('STK', 10, 9, 11, 10), ('STK', None, 9, 11, None), ('STK', float('nan'), 9, 11, None), ('STK', -1, 9, 11, None),
                                                         ('CASH', None, 1.0, 1.2, 1.1), ('CASH', None, -1, 1.2, None), ('CASH', 1.1, None, 1.2, None), ('FUT', '10.5', None, None, 10.5)])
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
        self.service, self.wanted, self.quotes, self.first, self.released = service, {}, {}, {}, []

    def want(self, contract):
        if contract.symbol == 'DARK':
            raise ConnectionError('no market data')
        self.wanted[contract.conId] = contract
        if contract.symbol in self.first:
            self.price(contract, self.first[contract.symbol])

    def price(self, contract, price):
        quote = {'price': price, 'bid': price, 'ask': price, 'symbol': contract.symbol}
        self.quotes[contract.conId] = {**quote, 'at': time.time()}
        self.service._price(contract.conId, quote)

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
    desk = SimpleNamespace(service=service, events=EventStore(path), holdings=pd.DataFrame(), running=['orb_gld'], asked=[], catalogue={},
                           config={'zmq_strategy_rpc_server_address': 'tcp://127.0.0.1', 'zmq_trigger_rpc_server_port': port})

    def resolve(symbol, sec_type='STK', exchange='', currency=''):
        if symbol == 'BHP' and not currency:
            raise ValueError("'BHP' is more than one listing")
        desk.asked.append((symbol, sec_type, exchange, currency))
        return Contract(conId=1000 + sum(map(ord, symbol)), symbol=symbol, secType=sec_type, exchange='SMART', primaryExchange='NYSE', currency=currency or 'USD')
    mmr = SimpleNamespace(_resolve_contract=resolve, portfolio=lambda: desk.holdings, resolve=lambda conid: desk.catalogue.get(conid, []),
                          _price_magnifier_of=lambda contract: 100 if contract.currency == 'GBP' else 1,
                          strategies=lambda: pd.DataFrame([{'name': name, 'state': 'RUNNING'} for name in desk.running]))
    desk.feed = _Feed(service)
    ready, stop = threading.Event(), None

    async def main():
        nonlocal stop
        stop = asyncio.Event()
        await service.open(mmr, desk.feed, DuckDBConnection.get_instance(path))
        server = RPCServer(TriggerServiceApi(service), 'tcp://127.0.0.1', port)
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


AAPL = 1000 + sum(map(ord, 'AAPL'))


def _record(served, kind, symbol='GLD', strategy='orb_gld', action='BUY', order_id=0, conid=77, **more):
    served.events.append(TradingEvent(kind, dt.datetime.now(), strategy, conid=conid, symbol=symbol, action=action, quantity=3, price=12.5, order_id=order_id, metadata=more or None))


def _soon(what, seconds=5.0):
    until = time.time() + seconds
    while not what() and time.time() < until:
        time.sleep(0.02)
    return what()


def test_a_price_from_the_command_to_the_call(served, mmr):
    served.feed.first = {'AAPL': 199.0}
    added = mmr('add', 'breakout', '--price', 'AAPL above 200', '--expires', '1h', '--ask', 'Buy?', '--note', 'range since March')
    assert added['notes'] == ['AAPL (NYSE, USD) is at 199'] and added['next'] == 'mmr triggers wait --timeout 10m'
    listed = mmr('list')['triggers'][0]
    assert (listed['name'], listed['prices'][0]['price'], listed['prices'][0]['instrument']['conId']) == ('breakout', 199.0, AAPL)
    served.feed.price(served.feed.wanted[AAPL], 200.5)
    call = mmr('wait', '--timeout', '10')
    signal = call['signals'][0]
    assert (call['call'], signal['what'], signal['ask'], signal['note'], call['watching']) == (1, ['AAPL is at 200.5 USD (was 199)'], 'Buy?', 'range since March', [])
    assert mmr('wait', '--timeout', '10')['again'] is True
    ended = mmr('wait', '--done', '1', '--outcome', 'bought 10', '--timeout', '10')
    assert ended['call'] is None and ended['why'].startswith('nothing is watched')            # at once, not after ten seconds
    assert mmr('calls')[0]['outcome'] == 'bought 10'


def test_a_signal_and_a_fill_come_from_the_event_log(served, mmr):
    _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0)       # before anybody asked
    added = mmr('add', 'join', '--expires', '1h', '--when', '{"then": [{"signal": "orb_*"}, {"order": "filled"}], "within": "10m"}')
    assert added['notes'] == [] and added['when_busy'] == {'how': 'batch', 'seconds': 2.0, 'max': 20}
    _record(served, EventType.SIGNAL)
    _record(served, EventType.ORDER_FILLED, strategy='orb_gld|mmr:auto-1', order_id=9, status='Filled', remaining=0, currency='USD')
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
    (['--signal', 'a', '--attach', 'listen {symbol}'], 'only reads'), (['--signal', 'a', '--attach', 'nonsense'], 'only reads'), (['--order', 'gone'], 'filled, cancelled, rejected'), (['--signal', 'a', '--attach', 'portfolio-diff'], 'only reads'),
    (['--signal', 'a', '--attach', '--json listen F'], 'only reads'), (['--signal', 'a', '--attach', 'depth {symbol}'], 'only reads'),
    (['--when', '{"all": [{"signal": "a"}, {"signal": "b"}]}'], 'needs a "within"')])
def test_what_the_command_refuses(served, mmr, words, says):
    with pytest.raises(Exception, match=says):
        mmr('add', 'x', '--expires', '1h', *words)
    assert served.service.book.active() == []


def test_what_stands_in_the_way_is_said_when_it_is_registered(served, mmr):
    served.feed.first = {'AAPL': 210.0}
    assert mmr('add', 'there', '--price', 'AAPL above 200', '--expires', '1h')['notes'] == ['AAPL (NYSE, USD) is at 210, above 200 already: it fires when it comes back there']
    assert mmr('add', 'none', '--signal', 'orb_spy', '--expires', '1h')['notes'] == ["no running strategy is called 'orb_spy': there is no signal of it until one runs"]
    notes = mmr('add', 'dark', '--price', 'DARK above 1', '--expires', '1h')['notes']
    assert 'cannot be streamed (no market data)' in notes[0] and 'no price has come yet' in notes[1]
    assert _soon(lambda: 'prices' in served.service.trouble) and 'DARK: ConnectionError' in mmr('list')['trouble']['prices']


def test_a_stream_nobody_needs_is_ended(served, mmr):
    served.feed.first = {'AAPL': 1.0}
    mmr('add', 'one', '--price', 'AAPL above 200', '--expires', '1h')
    mmr('remove', 'one')
    assert _soon(lambda: served.feed.released) == [AAPL]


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

def _found(*symbols, attach=(), kind='STK'):
    return [{'attach': list(attach), 'found': [{'events': [{'symbol': symbol, 'conid': 1, 'instrument': {'type': kind, 'currency': 'USD'}} for symbol in symbols]}]}]


@pytest.fixture
def ran(monkeypatch):
    """The attached commands that were run; ``ran.says`` is what they print."""
    class Ran(list):
        says, wrong = '{"data": 1}', ''
    ran = Ran()

    def run(line, stdout, stderr, **_):
        if line[-1] == 'SLOW':
            raise command.subprocess.TimeoutExpired(line, 1)
        ran.append(line[4:])
        stdout.write(ran.says.encode())
        stderr.write(ran.wrong.encode())
    monkeypatch.setattr(command.subprocess, 'run', run)
    return ran


def test_the_attached_commands_are_run_once_each_for_the_symbols_that_fired(ran):
    answers = command.attached(_found('F', 'GM', 'F', attach=['snapshot {symbol} --currency {currency}', 'portfolio-snapshot']) * 2)
    assert sorted(ran) == [['portfolio-snapshot'], ['snapshot', 'F', '--currency', 'USD'], ['snapshot', 'GM', '--currency', 'USD']] and answers['portfolio-snapshot'] == {'data': 1}


def test_the_screen_is_the_commands_again_afterwards(ran):
    """The first live run of `triggers run` went silent: two commands were judged in two threads, each turning the
    screen away and one of them giving back the other's."""
    import sys
    screen = sys.stdout
    for _ in range(20):
        command.attached(_found('F', attach=['snapshot {symbol}', 'orders', 'portfolio-snapshot', 'portfolio-risk', 'status']))
        assert sys.stdout is screen


def test_a_command_that_acts_is_not_run_whoever_registered_it(ran):
    assert 'only reads' in command.attached(_found('F', attach=['close {symbol}']))['close {symbol}']['error'] and ran == []


def test_a_symbol_that_means_another_instrument_alone_is_not_asked_for(ran):
    """An option on F and the share are both `F`: its snapshot would have been the share's."""
    answers = command.attached(_found('F', attach=['snapshot {symbol}', 'snapshot {conid} --exchange {exchange}'], kind='OPT'))
    assert 'its symbol alone means a stock' in answers['snapshot {symbol}']['error'] and 'exchange of what fired is not known' in answers['snapshot {conid} --exchange {exchange}']['error']
    assert ran == []


@pytest.mark.parametrize('symbol', ['F --help', "F'; buy F", 'BRK B'])
def test_a_symbol_stays_one_word_of_the_command(ran, symbol):
    ran.says, ran.wrong = '', 'no such symbol'
    assert command.attached(_found(symbol, attach=['snapshot {symbol}'])) == {command.shlex.join(['snapshot', symbol]): {'text': 'no such symbol'}} and ran == [['snapshot', symbol]]


def test_what_a_command_answers_is_bounded(ran):
    ran.says = 'x' * 30_000
    answers = command.attached(_found('SLOW', *(f'S{n}' for n in range(12)), attach=['snapshot {symbol}']))
    assert answers['snapshot SLOW'] == {'error': 'no answer within 40 s'} and len(answers['snapshot S1']['text']) == 20_000
    assert answers['not run'] == {'error': '3 more commands: at most 10 are run for a call'}


@pytest.mark.parametrize('words, document', [
    (['--price', 'BRK B below 480.5'], {'price': 'BRK B', 'below': 480.5}), (['--price', 'AAPL moves 3%'], {'price': 'AAPL', 'moves_pct': 3.0}),
    (['--order', 'filled AAPL'], {'order': 'filled', 'symbol': 'AAPL'}), (['--position', 'any gains 10%'], {'position': 'any', 'gains_pct': 10.0})])
def test_a_condition_in_words(words, document):
    args = cli.build_parser().parse_args(['triggers', 'add', 'x', '--expires', '1h', *words])
    assert args.when == [document] and command.document_in_words(document)


@pytest.mark.parametrize('words', [['--price', 'AAPL 200'], ['--price', 'AAPL over 200'], ['--position', 'any above 5'], ['--price', 'AAPL above 10%'], ['--price', 'AAPL moves 3'], ['--position', 'F loses 5'], ['--price', 'AAPL above nan'], ['--when', '{'], ['--when', '@/no/such/file'], ['--expires', 'soon']])
def test_a_condition_that_cannot_be_read_ends_with_the_usage(words, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['triggers', 'add', 'x', *words])
    assert 'usage' in capsys.readouterr().err.lower() or cli._CommandParser.refused_for


def test_a_condition_is_said_in_words():
    assert command.document_in_words({'then': [{'signal': 'orb_*', 'action': 'BUY'}, {'any': [{'order': 'filled'}, {'price': 'F', 'moves_pct': 3}]}], 'within': '10m'}) == (
        'signal orb_* BUY, then order filled or F moves 3% within 10m')
    assert command.document_in_words({'after': {'signal': 'a'}, 'unless': {'order': 'filled'}, 'within': 60}) == 'signal a and no order filled within 60s'


def _row(kind='ORDER_FILLED', order_id=9, metadata=None):
    return (1, kind, dt.datetime(2026, 12, 23, 11, 0), 'global|mmr:x', 5, 'F', 'Action.SELL', 2.0, 0.0, order_id, 0.0, metadata and json.dumps(metadata))


def test_a_row_of_the_event_log():
    assert recorded_event(_row('ORDER_REJECTED')) == (dt.datetime(2026, 12, 23, 11, 0).timestamp(), 5, {
        'kind': 'rejected', 'strategy': 'global', 'symbol': 'F', 'conid': 5, 'action': 'SELL', 'price': None, 'currency': None, 'quantity': 2.0, 'order_id': 9,
        'filled_in_all': None, 'left': None, 'status': None})


@pytest.mark.parametrize('metadata, kind', [({'status': 'Submitted', 'remaining': 8, 'cumulative_filled': 2}, 'partly_filled'), ({'status': 'Filled', 'remaining': 0}, 'filled'),
                                            ({'status': 'Submitted', 'remaining': 0}, 'filled'), ({'status': 'Filled'}, 'filled'), ({'status': 'PreSubmitted'}, 'partly_filled'), (None, 'partly_filled'), ('no mapping', 'partly_filled')])
def test_an_execution_is_not_a_filled_order(metadata, kind):
    """The log has a row ORDER_FILLED for every execution. Two of ten were told as "order 77 filled"."""
    event = recorded_event(_row(metadata=metadata))[2]
    assert event['kind'] == kind
    if metadata == {'status': 'Submitted', 'remaining': 8, 'cumulative_filled': 2}:
        assert command.in_words(event) == 'order 9 partly filled: SELL 2 F, 8 left (global)'


# ── one reader an agent ──────────────────────────────────────────────────────

def test_a_newer_wait_takes_the_place_of_an_older_one(served, mmr):
    """Two sessions that wait under one name would both act on the same call."""
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    older = {}
    client = command.TriggerClient(served.config)
    thread = threading.Thread(target=lambda: older.update(command.wait_for_call(client, 'default', 30, None, '')))
    thread.start()
    time.sleep(0.5)
    newer = threading.Thread(target=lambda: mmr('wait', '--timeout', '3'))
    newer.start()
    thread.join(10)
    newer.join(10)
    client.close()
    assert not thread.is_alive() and older['replaced'] and 'another reader took the calls' in older['why']


def test_a_wait_does_not_take_a_call_from_a_runner(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    first, second = (command._Desk('default', command.TriggerClient(served.config), command.TriggerClient(served.config)) for _ in range(2))
    with first:
        for asks in (lambda: mmr('wait', '--timeout', '1'), second.__enter__, lambda: second.client.ask('begin', 'default', 1, second.client.reader)):
            with pytest.raises(ValueError, match='takes the calls of default: end it first'):
                asks()
    first.client.close(), second.client.close()
    assert mmr('wait', '--timeout', '1')['why'] == 'nothing fired'


def test_a_runner_that_is_gone_holds_nothing_for_long_and_one_that_is_there_does(served, mmr, monkeypatch):
    monkeypatch.setattr(command._Desk, 'HOLDS_S', 0.6)
    there = command._Desk('default', command.TriggerClient(served.config), command.TriggerClient(served.config))
    with there:
        time.sleep(1.5)
        with pytest.raises(ValueError, match='end it first'):                   # it said so again meanwhile
            mmr('wait', '--timeout', '1')
        there.ended.set()                                                       # ... and now it does not: killed
        time.sleep(1.0)
        assert mmr('wait', '--timeout', '1')['why'].startswith('nothing is watched')
    there.client.close()


def test_an_llm_that_is_being_called_does_not_wait_or_call(served, mmr, monkeypatch):
    monkeypatch.setenv('MMR_TRIGGER_CALL', '1')
    for words in (['wait'], ['run', '--with', 'sh -c true'], ['limit', '--max-per-day', '9999']):
        with pytest.raises(ValueError, match='you are being called'):
            mmr(*words)
    mmr('add', 'next', '--signal', 'any', '--expires', '1h')                    # but it may ask to be called again


@pytest.mark.parametrize('kind, said', [(1, ''), (None, ''), (3, ', delayed data'), (2, ', frozen data')])
def test_a_price_that_is_not_live_says_so(kind, said):
    quote = price_of(SimpleNamespace(contract=Contract(conId=1, secType='STK', symbol='F'), last=10, bid=9, ask=11, marketDataType=kind))
    assert command.in_words({'kind': 'price', 'was': 9.0, **quote}) == f'F is at 10 (was 9){said}'


def test_the_event_log_is_read_when_it_changed_and_only_then(served, mmr):
    """A read locks the trading database for a writer: a quiet log is not read."""
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat', '--when-busy', 'batch:0.1')
    time.sleep(0.5)
    reads, real = [], served.service._events_after
    served.service._events_after = lambda number: reads.append(number) or real(number)
    time.sleep(0.6)
    assert reads == []
    for symbol in ('F', 'GM'):
        _record(served, EventType.SIGNAL, symbol=symbol)
        until = time.time() + 5
        while served.service.book.active()[0].fired < (1 if symbol == 'F' else 2) and time.time() < until:
            time.sleep(0.02)
    assert served.service.book.active()[0].fired == 2 and 1 <= len(reads) <= 4


def test_a_long_backlog_is_read_to_its_end(served, mmr, monkeypatch):
    monkeypatch.setattr('trader.triggers.service.EVENTS_AT_ONCE', 2)
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat')
    for symbol in 'ABCDE':
        _record(served, EventType.SIGNAL, symbol=symbol)
    until = time.time() + 5
    while served.service.book.active()[0].fired < 5 and time.time() < until:
        time.sleep(0.05)
    assert served.service.book.active()[0].fired == 5


# ── what the sources can do to it ────────────────────────────────────────────

def test_the_first_event_after_registering_is_the_first_that_counts(served, mmr):
    """Each trigger begins at the newest row there was; the common place in the log is not moved by it."""
    _record(served, EventType.SIGNAL, symbol='OLD')
    mmr('add', 'one', '--signal', 'any', '--expires', '1h', '--repeat', '--when-busy', 'queue')
    _record(served, EventType.SIGNAL, symbol='NEW')
    mmr('add', 'two', '--signal', 'any', '--expires', '1h', '--repeat', '--when-busy', 'queue')
    _record(served, EventType.SIGNAL, symbol='LAST')
    seen = {'one': [], 'two': []}
    done = []
    for _ in range(3):
        call = mmr('wait', '--timeout', '10', *done)
        done = ['--done', str(call['call'])]
        for signal in call['signals']:
            seen[signal['trigger']] += [event['symbol'] for found in signal['found'] for event in found['events']]
    assert seen == {'one': ['NEW', 'LAST'], 'two': ['LAST']}


def test_a_log_of_many_pages_is_read_to_its_end_before_anything_did_not_happen(served, mmr, monkeypatch):
    monkeypatch.setattr(services, 'EVENTS_AT_ONCE', 2)
    mmr('add', 'x', '--expires', '1h', '--repeat', '--when-busy', 'queue', '--when', '{"after": {"signal": "any"}, "unless": {"order": "filled"}, "within": "1s"}')
    blocked, real = threading.Event(), served.service._events_after
    monkeypatch.setattr(served.service, '_events_after', lambda number: blocked.wait(10) and real(number))
    _record(served, EventType.SIGNAL)
    for _ in range(4):
        _record(served, EventType.SIGNAL, symbol='KO', conid=5)
    _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0)
    _record(served, EventType.ORDER_FILLED, symbol='KO', conid=5, status='Filled', remaining=0)
    time.sleep(2.0)                                                             # the second is long over, and nobody could read
    blocked.set()
    time.sleep(3.0)
    assert served.service.book.active()[0].fired == 0


def test_a_locked_trading_database_does_not_stand_in_the_way(tmp_path, monkeypatch):
    """The first version made its event log ready to be WRITTEN before it opened: a locked file kept the service down."""
    monkeypatch.setattr(EventStore, '__init__', lambda *_: pytest.fail('it is not a writer'))
    service = TriggerService(str(tmp_path / 'mmr.duckdb'))

    async def opened():
        await service.open(SimpleNamespace(), _Feed(service))
        return service.log
    assert isinstance(asyncio.run(opened()), DuckDBConnection)
    service.book.close()


def test_a_source_that_hangs_holds_up_no_other(served, mmr, monkeypatch):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    free = threading.Event()
    monkeypatch.setattr(served.feed, 'renew', lambda: free.wait(10) and {})
    time.sleep(0.2)
    _record(served, EventType.SIGNAL)
    try:
        assert mmr('wait', '--timeout', '8')['call'] == 1
    finally:
        free.set()


def test_the_triggers_take_only_so_many_market_data_lines(served, mmr, monkeypatch):
    """Six valid triggers asked for 120 streams of the hundred that strategies and holdings live on."""
    monkeypatch.setattr(services, 'MAX_STREAMS', 3)
    served.feed.first = {'AB': 1.0, 'AC': 1.0, 'AD': 1.0, 'AE': 1.0}
    mmr('add', 'two', '--price', 'AB above 2', '--price', 'AC above 2', '--expires', '1h')
    with pytest.raises(ValueError, match='would watch 4 prices, and 3 is the most'):
        mmr('add', 'more', '--price', 'AD above 2', '--price', 'AE above 2', '--expires', '1h')
    mmr('add', 'same', '--price', 'AB below 0.5', '--price', 'AD above 2', '--expires', '1h')                # one it watches already is not another
    assert len(served.feed.wanted) == 3


def test_a_market_that_storms_is_not_kept_waiting_in_memory(served, mmr):
    served.feed.first = {'AAPL': 1.0}
    mmr('add', 'x', '--price', 'AAPL above 200', '--expires', '1h')
    held, contract = threading.Event(), served.feed.wanted[AAPL]
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for number in range(5000):
        served.feed.price(contract, 1.0 + number / 100_000)
    waiting = len(served.service.prices[AAPL])
    served.feed.price(contract, 201.0)
    held.set()
    assert waiting == services.PRICES_AT_ONCE and mmr('wait', '--timeout', '10')['signals'][0]['what'][0].startswith('AAPL is at 201 USD')


def test_an_instrument_is_named_with_what_a_price_of_it_means(served, mmr):
    """`F` in the log is the share or one of its options, and 0.35 of an option is 35 dollars."""
    served.catalogue = {77: [SimpleNamespace(conId=77, symbol='F', secType='OPT', exchange='SMART', primaryExchange='', currency='USD', multiplier='100', strike=14.0, right='C',
                                             lastTradeDateOrContractMonth='20270115')]}
    mmr('add', 'ends', '--order', 'any', '--expires', '1h')
    _record(served, EventType.ORDER_FILLED, symbol='F', strategy='global', order_id=9, status='Filled', remaining=0)
    call = mmr('wait', '--timeout', '10')
    assert call['signals'][0]['what'] == ['order 9 filled: BUY 3 F 20270115 14 C OPT at 12.5 USD (global)']
    assert call['signals'][0]['found'][0]['events'][0]['instrument'] == {'symbol': 'F', 'conId': 77, 'quoted_in': 'USD', 'type': 'OPT', 'currency': 'USD', 'multiplier': '100', 'strike': 14.0,
                                                                         'right': 'C', 'last_trade': '20270115', 'exchange': 'SMART'}


def test_a_price_in_pence_says_so(served, mmr):
    served.feed.first = {'VOD': 115.0}
    assert mmr('add', 'x', '--price', 'VOD above 120', '--currency', 'GBP', '--expires', '1h')['notes'] == ['VOD (NYSE, 1/100 GBP) is at 115']


def test_the_listing_says_the_last_price_and_its_age_beside_where_a_move_counts_from(served, mmr):
    served.feed.first = {'AAPL': 100.0}
    mmr('add', 'x', '--price', 'AAPL moves 10%', '--expires', '1h')
    served.feed.price(served.feed.wanted[AAPL], 108.0)
    served.feed.quotes[AAPL]['at'] -= 90
    price = _soon(lambda: mmr('list')['triggers'][0]['prices'][0])
    assert (price['price'], price['moves_from']) == (108.0, 100.0) and 89 < price['seconds_ago'] < 95
    assert command._stands(price) == 'AAPL at 108 USD, 2 min ago, moves from 100'


def test_what_expired_without_a_word_is_said_to_who_waits(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1s')
    answer = mmr('wait', '--timeout', '10')
    assert answer['call'] is None and [each['trigger'] for each in answer['expired']] == ['x']


def test_wide_and_contradictory_questions_are_not_put_to_the_broker():
    """A bare option chain stalls trader_service. What a person may not ask at the prompt, a trigger may not."""
    from trader.triggers.conditions import parse
    for leaf in ({'price': 'F', 'above': 1, 'sec_type': 'OPT'}, {'price': 'F', 'above': 1, 'sec_type': 'WAR'}, {'price': 'F', 'above': 1, 'sec_type': 'OPT', 'expiration': '2027-01'},
                 {'price': 'MES', 'above': 1, 'sec_type': 'FUT'}, {'price': 'F', 'above': 1, 'expiration': '2027-01', 'sec_type': 'STK'}):
        with pytest.raises(ValueError):
            parse(leaf)


def test_the_service_asks_as_carefully_as_a_person_is_asked(tmp_path, monkeypatch):
    made = []

    class _Sdk:
        def __init__(self, **_):
            made.append(self)

        def connect(self):
            return self
    monkeypatch.setattr('trader.sdk.MMR', _Sdk)
    service = TriggerService(str(tmp_path / 'mmr.duckdb'))
    asyncio.run(service.open())
    assert len(made) == 2 and all(each.numeric_symbol_guard and each.chain_lookup_guard for each in made)       # and prices have a connection of their own
    service.book.close()
