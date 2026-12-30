"""``mmr triggers`` from the command to the answer: the service over its real RPC, and the command line.

The market and the portfolio are stand-ins, the event log is a real one. The conditions are
tests/test_trigger_conditions.py, the inbox tests/test_trigger_book.py, the runner tests/test_trigger_runner.py.
"""

import asyncio
import datetime as dt
import json
import re
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async.contract import Contract

from trader import mmr_cli as cli
from trader.data import duckdb_store
from trader.data.event_store import EventType, TradingEvent
from trader.data.execution_journal import ExecutionJournal
from trader.data import signal_log
from trader.data.signal_log import SignalLog
from trader.messaging.clientserver import RPCServer
from trader.messaging.trigger_service_api import TriggerServiceApi
from trader.triggers import cli as command
from trader.triggers.feed import contract_record, price_of
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.triggers import conditions, gate, service as services
from trader.triggers.service import TriggerService, day_result_pct, recorded_event


# ── what the sources say ─────────────────────────────────────────────────────

@pytest.mark.parametrize('kind, last, bid, ask, price', [('STK', 10, 9, 11, 10), ('STK', None, 9, 11, None), ('STK', float('nan'), 9, 11, None), ('STK', -1, 9, 11, None),
                                                         ('CASH', None, 1.0, 1.2, 1.1), ('CASH', None, -1, 1.2, None), ('CASH', 1.1, None, 1.2, None), ('FUT', '10.5', None, None, 10.5),
                                                         ('CMDTY', None, 3646.5, 3647.5, 3647.0), ('CMDTY', None, 3647.5, 3646.5, None), ('CMDTY', None, 3646.5, None, None)])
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
        self.service, self.wanted, self.quotes, self.first, self.released, self.ending = service, {}, {}, {}, [], set()
        self.unanswered = set()

    def open(self):
        return set(self.wanted) | self.ending

    def want(self, contract):
        if contract.symbol == 'DARK':
            raise ConnectionError('no market data')
        self.wanted[contract.conId] = contract
        if contract.symbol in self.first:
            self.price(contract, self.first[contract.symbol])

    def price(self, contract, price):
        quote = {'price': price, 'bid': price, 'ask': price, 'symbol': contract.symbol}
        self.quotes[contract.conId] = quote = {**quote, 'at': time.time()}
        self.service._price(contract.conId, quote)

    def renew(self):
        return {}

    def release(self, conid):
        self.released.append(conid)
        self.wanted.pop(conid)

    def stop(self):
        pass


@pytest.fixture
def served(tmp_path, monkeypatch):
    """The service on its own loop and a free port; ``config`` is what the command line reads."""
    import socket
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    path = str(tmp_path / 'mmr.duckdb')
    monkeypatch.setattr(signal_log, 'BEAT_S', 0.05)
    service = TriggerService(path, zmq_trigger_rpc_server_port=port)
    service.TROUBLE_AFTER_S = 0.1
    desk = SimpleNamespace(service=service, signals=SignalLog(path).start(), journal=ExecutionJournal(path), holdings=pd.DataFrame(), running=['orb_gld'], asked=[], catalogue={}, link='', written=True, sold=set(),
                           config={'zmq_strategy_rpc_server_address': 'tcp://127.0.0.1', 'zmq_trigger_rpc_server_port': port})

    def resolve(symbol, sec_type='STK', exchange='', currency=''):
        if symbol == 'BHP' and not currency:
            raise ValueError("'BHP' is more than one listing")
        desk.asked.append((symbol, sec_type, exchange, currency))
        return Contract(conId=1000 + sum(map(ord, symbol)), symbol=symbol, secType=sec_type, exchange='SMART', primaryExchange='NYSE', currency=currency or 'USD')
    mmr = SimpleNamespace(_resolve_contract=resolve, portfolio=lambda: desk.holdings, resolve=lambda conid, sec_type='STK': [row for row in desk.catalogue.get(conid, []) if sec_type in ('', row.secType)],
                          _price_magnifier_of=lambda contract: 100 if contract.currency == 'GBP' and contract.secType != 'CASH' else 1, _price_magnifiers={}, link_to_ib=lambda: (desk.link, desk.written),
                          unconfirmed_portfolio_rows=lambda frame: [conid in desk.sold for conid in frame['conId']],
                          strategies=lambda: pd.DataFrame([{'name': name, 'state': 'RUNNING'} for name in desk.running]))
    desk.feed = _Feed(service)
    ready, stop = threading.Event(), None

    async def main():
        nonlocal stop
        stop = asyncio.Event()
        await service.open(mmr, desk.feed)
        server = RPCServer(TriggerServiceApi(service), 'tcp://127.0.0.1', port)
        await server.serve()
        loops = [asyncio.ensure_future(service._every(0.05, name, step)) for name, step in (
            ('trader_service', service.ask_trader), ('logs', service.read_logs), ('time', service.pass_time), ('holdings', service.read_holdings), ('prices', service.keep_streams))]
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
    desk.signals.close()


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


def _record(served, kind, symbol='GLD', strategy='orb_gld', action='BUY', order_id=0, conid=77, at=None, **more):
    """Written as the strategy service writes a signal, and trader_service what became of an order."""
    event = TradingEvent(kind, at or dt.datetime.now(), strategy, conid=conid, symbol=symbol, action=action, quantity=3, price=12.5, order_id=order_id, metadata=more)
    if kind == EventType.SIGNAL:
        served.signals.put(event)
    else:
        with served.journal.transaction() as conn:
            OrderLifecycleTracker._outbox(conn, f'{order_id}:{time.time_ns()}', event)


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
    assert call['signals'][0]['what'] == ['orb_gld: BUY signal on GLD (conId 77) at 12.5', 'order 9 filled: BUY 3 GLD (conId 77) at 12.5 (orb_gld)']


def test_a_holding_that_loses(served, mmr):
    def holdings(result):
        return pd.DataFrame([{'conId': 5, 'symbol': 'F', 'position': 10, 'marketValue': 100 + result, 'dailyPNL': result, 'mktPrice': 10, 'currency': 'USD'}])
    served.holdings = holdings(-1.0)
    mmr('add', 'pain', '--position', 'any loses 5%', '--expires', '1h')
    time.sleep(0.3)
    served.holdings = holdings(-6.0)
    assert mmr('wait', '--timeout', '15')['signals'][0]['what'] == ['F (conId 5) is down 6% on the day']


@pytest.mark.parametrize('words, says', [
    (['--price', 'BHP above 50'], 'more than one listing'), ([], 'state what to wait for'), (['--signal', 'a', '--attach', 'buy {symbol} --market --quantity 1'], 'only asks'),
    (['--signal', 'a', '--attach', 'listen {symbol}'], 'only asks'), (['--signal', 'a', '--attach', 'nonsense'], 'only asks'), (['--order', 'gone'], 'filled, cancelled, rejected'), (['--signal', 'a', '--attach', 'portfolio-diff'], 'only asks'),
    (['--signal', 'a', '--attach', '--json listen F'], 'only asks'), (['--signal', 'a', '--attach', 'depth {symbol}'], 'only asks'),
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


def test_an_agent_has_one_name_whatever_stands_around_it(served, mmr):
    mmr('add', 'mine', '--signal', 'any', '--expires', '1h', '--as', ' night ')
    _record(served, EventType.SIGNAL)
    assert mmr('wait', '--as', 'night ', '--timeout', '10')['call'] == 1 and [each['agent'] for each in mmr('calls', '--as', ' night')] == ['night']
    assert [each['agent'] for each in mmr('calls')] == ['night'] and mmr('calls', '--as', 'default') == []      # whose is not stated: everybody's, as `list` and `results`
    assert mmr('list', '--as', ' night ', '--all')['triggers'][0]['name'] == 'mine'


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
    command.private.stripped({})                             # git is asked once for the name of this person, by the same function that is replaced here

    def run(line, stdout, stderr, **_):
        if line[-1] == 'SLOW':
            raise command.subprocess.TimeoutExpired(line, 1)
        ran.append(line[4:])
        stdout.write(ran.says.encode())
        stderr.write(ran.wrong.encode())
    monkeypatch.setattr(command.subprocess, 'run', run)
    return ran


def test_what_is_attached_changes_nothing():
    """`proposals` writes down which have expired, `strategies fills` makes its table: neither may be run by a trigger."""
    from trader import cli_front
    assert not {name for name, _ in command.ATTACHABLE} & cli_front.DB_BACKED_COMMANDS
    assert {cli._ROLE_TABLE[each] for each in command.ATTACHABLE} == {'READ'}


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
    assert 'only asks' in command.attached(_found('F', attach=['close {symbol}']))['close {symbol}']['error'] and ran == []


def test_what_is_not_known_of_what_fired_is_not_made_up(ran):
    events = {'symbol': 'F', 'conid': 1, 'instrument': {'conId': 1, 'type': 'not known'}}
    answers = command.attached([{'attach': ['snapshot {symbol}', 'snapshot F --exchange {exchange}'], 'found': [{'events': [events]}]}])
    assert 'not known' in answers['snapshot {symbol}']['error'] and 'exchange of what fired is not known' in answers['snapshot F --exchange {exchange}']['error'] and ran == []


@pytest.mark.parametrize('symbol', ['F --help', "F'; buy F", 'BRK B'])
def test_a_symbol_stays_one_word_of_the_command(ran, symbol):
    ran.says, ran.wrong = '', 'no such symbol'
    assert command.attached(_found(symbol, attach=['snapshot {symbol}'])) == {command.shlex.join(['snapshot', symbol]): {'text': 'no such symbol'}} and ran == [['snapshot', symbol]]


def test_what_a_command_answers_is_bounded(ran):
    ran.says = 'x' * 30_000
    answers = command.attached(_found('SLOW', *(f'S{n}' for n in range(12)), attach=['snapshot {symbol}']))
    assert answers['snapshot SLOW'] == {'error': 'no answer within 40 s'} and len(answers['snapshot S1']['text']) == 20_000
    assert answers['not run'] == {'error': 'there are more commands: at most 10 are run for a call'}


@pytest.mark.parametrize('words, document', [
    (['--price', 'BRK B below 480.5'], {'price': 'BRK B', 'below': 480.5}), (['--price', 'BRK A above 1,250,000.5'], {'price': 'BRK A', 'above': 1250000.5}), (['--price', 'AAPL moves 3%'], {'price': 'AAPL', 'moves_pct': 3.0}),
    (['--order', 'filled AAPL'], {'order': 'filled', 'symbol': 'AAPL'}), (['--position', 'any gains 10%'], {'position': 'any', 'gains_pct': 10.0})])
def test_a_condition_in_words(words, document):
    args = cli.build_parser().parse_args(['triggers', 'add', 'x', '--expires', '1h', *words])
    assert args.when == [document] and command.document_in_words(document)


@pytest.mark.parametrize('words', [['--price', 'AAPL 200'], ['--price', 'AAPL over 200'], ['--position', 'any above 5'], ['--price', 'AAPL above 10%'], ['--price', 'AAPL moves 3'], ['--position', 'F loses 5'], ['--price', 'AAPL above nan'], ['--price', 'AAPL above 1,5'], ['--price', 'AAPL above 1,50,0'], ['--when', '{'], ['--when', '@/no/such/file'], ['--expires', 'soon']])
def test_a_condition_that_cannot_be_read_ends_with_the_usage(words, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['triggers', 'add', 'x', *words])
    assert 'usage' in capsys.readouterr().err.lower() or cli._CommandParser.refused_for


def test_a_condition_is_said_in_words():
    assert command.document_in_words({'then': [{'signal': 'orb_*', 'action': 'BUY'}, {'any': [{'order': 'filled'}, {'price': 'F', 'moves_pct': 3}]}], 'within': '10m'}) == (
        'signal orb_* BUY, then (order filled or F moves 3%) within 10m')
    a, b, c = {'signal': 'a'}, {'signal': 'b'}, {'signal': 'c'}                     # these two read alike
    assert command.document_in_words({'any': [a, {'all': [b, c], 'within': 5}]}) == 'signal a or (signal b and signal c within 5s)'
    assert command.document_in_words({'all': [{'any': [a, b]}, c], 'within': 5}) == '(signal a or signal b) and signal c within 5s'
    assert command.document_in_words({'after': {'signal': 'a'}, 'unless': {'order': 'filled'}, 'within': 60}) == 'signal a and no order filled within 60s'


def _row(kind='ORDER_FILLED', order_id=9, metadata=None):
    return json.dumps({'event_type': kind, 'timestamp': '2026-12-23T11:00:00', 'strategy_name': 'global|mmr:x', 'conid': 5, 'symbol': 'F', 'action': 'Action.SELL', 'quantity': 2.0,
                       'price': 0.0, 'order_id': order_id, 'signal_probability': 0.0, 'metadata': metadata})


def test_a_row_of_the_event_log():
    at = dt.datetime(2026, 12, 23, 11, 0).timestamp()
    assert recorded_event(_row('ORDER_SUBMITTED')) is None and recorded_event(_row('ORDER_REJECTED')) == {
        'kind': 'rejected', 'at': at, 'strategy': 'global', 'symbol': 'F', 'conid': 5, 'action': 'SELL', 'price': None, 'currency': None, 'quantity': 2.0, 'order_id': 9,
        'filled_in_all': None, 'left': None}


@pytest.mark.parametrize('metadata, kind', [({'status': 'Submitted', 'remaining': 8, 'cumulative_filled': 2}, 'partly_filled'), ({'status': 'Filled', 'remaining': 0}, 'filled'),
                                            ({'status': 'Submitted', 'remaining': 0}, 'filled'), ({'status': 'Filled'}, 'filled'), ({'status': 'PreSubmitted'}, 'partly_filled'), (None, 'partly_filled'), ('no mapping', 'partly_filled'), ([1], 'partly_filled')])
def test_an_execution_is_not_a_filled_order(metadata, kind):
    """The log has a row ORDER_FILLED for every execution. Two of ten were told as "order 77 filled"."""
    event = recorded_event(_row(metadata=metadata))
    assert event['kind'] == kind
    if metadata == {'status': 'Submitted', 'remaining': 8, 'cumulative_filled': 2}:
        assert command.in_words(event) == 'order 9 partly filled: SELL 2 F (conId 5), 8 left (global)'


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


def _runner(served, agent='default'):
    return command._Desk(agent, command.TriggerClient(served.config), command.TriggerClient(served.config))


def test_a_wait_does_not_take_a_call_from_a_runner(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    first, second = _runner(served), _runner(served)
    with first:
        for asks in (lambda: mmr('wait', '--timeout', '1'), second.__enter__, lambda: second.begin(1), lambda: second.finish(1, 'x'), lambda: second.next_call(True)):
            with pytest.raises(ValueError, match='takes the calls of default: end it first'):
                asks()
    first.client.close(), second.client.close()
    assert mmr('wait', '--timeout', '1')['why'] == 'nothing fired'


def test_a_runner_that_was_killed_is_waited_for_and_then_replaced(served, mmr, monkeypatch):
    """What it had begun can go on for a while: nobody takes over before that is certainly at its end."""
    monkeypatch.setattr(services, 'RUNNER_HOLDS_S', 3.0)
    monkeypatch.setattr(command._Desk, 'BEAT_S', 0.3)
    there = _runner(served)
    with there:
        time.sleep(3.5)
        with pytest.raises(ValueError, match='end it first'):                   # it said so again meanwhile
            mmr('wait', '--timeout', '1')
        there.ended.set()                                                       # ... and now it does not: killed
        time.sleep(3.6)
        assert mmr('wait', '--timeout', '1')['why'].startswith('nothing is watched')
        with pytest.raises(ValueError):
            there.finish(1, 'late')
    there.client.close()


def test_the_times_of_the_hold_fit_together():
    """A gate without a sign shuts, what was under way ends, and only then does the service let another runner in."""
    assert gate.SHUTS_AFTER_S + gate.SECONDS < 180.0 <= services.RUNNER_HOLDS_S and command._Desk.BEAT_S * 3 < gate.SHUTS_AFTER_S


def test_a_runner_that_lost_its_hold_knows(served, monkeypatch):
    monkeypatch.setattr(command._Desk, 'BEAT_S', 0.1)
    there = _runner(served)
    with there:
        served.service.loop.call_soon_threadsafe(served.service.book.db.execute, "UPDATE readers SET reader = 'run:other', until = 9e12")
        assert _soon(lambda: 'takes the calls of default' in there.lost)
        served.service.loop.call_soon_threadsafe(served.service.book.db.execute, 'DELETE FROM readers')
    there.client.close()


def test_two_waits_at_once_are_not_both_given_the_call(served, mmr, monkeypatch):
    """The older one was still finding out what the instrument is when the newer one came: both returned call 1."""
    held, real = threading.Event(), served.service._name_instruments
    holding = []

    async def slowly(call):
        if not holding:
            holding.append(True)
            while not held.is_set():
                await asyncio.sleep(0.01)
        await real(call)
    monkeypatch.setattr(served.service, '_name_instruments', slowly)
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--when-busy', 'latest')
    older, client = {}, command.TriggerClient(served.config)
    thread = threading.Thread(target=lambda: older.update(command.wait_for_call(client, 'default', 20, None, '')))
    thread.start()
    _record(served, EventType.SIGNAL)
    assert _soon(lambda: holding)
    newer = mmr('wait', '--timeout', '5')
    held.set()
    thread.join(10)
    client.close()
    assert (newer['call'], newer['again'], older['call'], older['replaced']) == (1, True, None, True)


def test_an_llm_that_is_being_called_does_not_wait_or_call(served, mmr, monkeypatch):
    monkeypatch.setenv('MMR_TRIGGER_CALL', '1')
    for words in (['wait'], ['run', '--with', 'sh -c true'], ['limit', '--max-per-day', '9999']):
        with pytest.raises(ValueError, match='you are being called'):
            mmr(*words)
    mmr('add', 'next', '--signal', 'any', '--expires', '1h')                    # but it may ask to be called again


@pytest.mark.parametrize('kind, said', [(1, ''), (None, ''), (3, ', delayed data, how old is not known'), (2, ', frozen data, how old is not known')])
def test_a_price_that_is_not_live_says_so(kind, said):
    quote = price_of(SimpleNamespace(contract=Contract(conId=1, secType='STK', symbol='F'), last=10, bid=9, ask=11, marketDataType=kind))
    assert command.in_words({'kind': 'price', 'was': 9.0, **quote}) == f'F is at 10 (was 9){said}'


def test_a_long_backlog_is_read_to_its_end(served, mmr, monkeypatch):
    monkeypatch.setattr(services, 'EVENTS_AT_ONCE', 2)
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat', '--when-busy', 'queue:50')
    for number in range(7):
        _record(served, EventType.SIGNAL, symbol=f'S{number}')
    assert _soon(lambda: served.service.book.active()[0].fired == 7)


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
    free, real = threading.Event(), served.service._rows_after
    monkeypatch.setattr(served.service, '_rows_after', lambda kind, number: free.wait(10) and real(kind, number))
    _record(served, EventType.SIGNAL)
    for _ in range(4):
        _record(served, EventType.SIGNAL, symbol='KO', conid=5)
    _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0)
    _record(served, EventType.ORDER_FILLED, symbol='KO', conid=5, status='Filled', remaining=0)
    time.sleep(1.5)                                                             # the second is long over, and nobody could read
    free.set()
    time.sleep(2.7)
    assert served.service.book.active()[0].fired == 0


def test_the_trading_database_is_never_opened(served, mmr, monkeypatch):
    """An exit writes its audit row there before it is sent, and waits for whoever reads: 294 ms for 11 (the second review)."""
    monkeypatch.setattr(duckdb_store.duckdb, 'connect', lambda *_, **__: pytest.fail('it was opened'))
    mmr('add', 'x', '--signal', 'any', '--order', 'any', '--expires', '1h', '--repeat')
    _record(served, EventType.SIGNAL), _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0)
    call = mmr('wait', '--timeout', '10')
    assert sum(signal['merged'] for signal in call['signals']) == 2 and served.service.trouble == {}


def test_a_reader_holds_up_no_writer(served):
    """The journal of the orders is written by an exit too: a reader in the middle of its question, for as long as it likes, and a row is written."""
    _record(served, EventType.ORDER_FILLED, order_id=1)
    served.service._rows_after('order', 0)
    reader = served.service.opened['order']
    reader.execute('BEGIN')
    assert len(reader.execute(services._LOGS['order'][0], [0, 10]).fetchall()) == 1
    began = time.perf_counter()
    _record(served, EventType.ORDER_FILLED, order_id=2)
    assert time.perf_counter() - began < 1.0 and len(reader.execute(services._LOGS['order'][0], [0, 10]).fetchall()) == 1            # it still reads what there was
    reader.execute('COMMIT')
    assert len(served.service._rows_after('order', 0)) == 2


def test_a_log_that_was_replaced_is_read_from_its_end(served, mmr):
    """After a restore it is shorter than it was read: nothing would have fired until it had grown past that."""
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat')
    _record(served, EventType.SIGNAL)
    assert _soon(lambda: served.service.book.active()[0].fired == 1)
    served.service.loop.call_soon_threadsafe(served.service.book.set_place, 'signal', 900)
    time.sleep(0.5)
    assert _soon(lambda: served.service.book.place('signal') == 1)
    _record(served, EventType.SIGNAL)
    assert _soon(lambda: served.service.book.active()[0].fired == 2)


def test_a_log_that_is_not_there_is_said(tmp_path):
    service = TriggerService(str(tmp_path / 'mmr.duckdb'))
    with pytest.raises(FileNotFoundError, match='has strategy_service started'):
        service._rows_after('signal', 0)
    assert service._newest('order') == 0


def test_a_row_that_cannot_be_read_does_not_stand_in_the_way(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    assert _soon(lambda: signal_log.os.path.exists(served.signals.path)) and _soon(lambda: 'signals' not in served.service.trouble)
    with __import__('sqlite3').connect(served.signals.path) as other:
        # The file is there a moment before its table is.
        assert _soon(lambda: other.execute("SELECT 1 FROM sqlite_master WHERE name = 'signals'").fetchone())
        other.execute("INSERT INTO signals (at, payload) VALUES ('2026', '{\"event_type\": \"SIGNAL\"}'), ('2026', 'null')")
    _record(served, EventType.SIGNAL, symbol='F')
    assert mmr('wait', '--timeout', '10')['signals'][0]['what'] == ['orb_gld: BUY signal on F (conId 77) at 12.5']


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
    with pytest.raises(ValueError, match='4 prices would be watched, and 3 is the most'):
        mmr('add', 'more', '--price', 'AD above 2', '--price', 'AE above 2', '--expires', '1h')
    mmr('add', 'same', '--price', 'AB below 0.5', '--price', 'AD above 2', '--expires', '1h')                # one it watches already is not another
    assert len(served.feed.wanted) == 3
    mmr('remove', 'two')
    mmr('add', 'after', '--price', 'AE above 2', '--expires', '1h')                                          # what nobody needs is ended first
    assert len(served.feed.wanted) <= 3
    mmr('remove', 'after')
    served.feed.ending = {1, 2}
    with pytest.raises(ValueError, match='Some of them are ending'):
        mmr('add', 'again', '--price', 'AC above 2', '--expires', '1h')


def test_a_market_that_storms_is_not_kept_waiting_in_memory(served, mmr):
    served.feed.first = {'AAPL': 1.0}
    mmr('add', 'x', '--price', 'AAPL above 200', '--expires', '1h')
    held, contract = threading.Event(), served.feed.wanted[AAPL]
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for number in range(services.PRICES_AT_ONCE):
        served.feed.price(contract, 1.0 + number / 1_000_000)
    served.feed.price(contract, 201.0)
    for number in range(500):
        served.feed.price(contract, 2.0)                    # it was there, and is gone again
    waiting = len(served.service.prices)
    held.set()
    assert waiting <= services.PRICES_AT_ONCE and mmr('wait', '--timeout', '10')['signals'][0]['what'][0].startswith('AAPL is at 201 USD')


def test_a_price_that_could_not_be_written_down_is_looked_at_again(served, mmr, monkeypatch):
    """One fault of the disk, and the instrument was never looked at again; then it was, and the level that had been reached was forgotten."""
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200', '--expires', '1h')
    contract, real = served.feed.wanted[AAPL], served.service.book._happens
    monkeypatch.setattr(served.service.book, '_happens', lambda *_: (_ for _ in ()).throw(OSError('disk')))
    served.feed.price(contract, 201.0)
    assert _soon(lambda: 'OSError: disk' in served.service.trouble.get('what is found', ''))
    served.feed.price(contract, 199.0)                                     # and it is gone again
    monkeypatch.setattr(served.service.book, '_happens', real)
    call = mmr('wait', '--timeout', '10')
    assert call['signals'][0]['what'] == ['AAPL is at 201 USD (was 199)'] and 'what is found' not in call['trouble']


@pytest.mark.parametrize('in_a_row', [100, 2])
@pytest.mark.parametrize('prices, fires', [((13, 9, 11, 8), 1), ((9, 11, 9, 11, 9, 11), 3), ((9, 9.5, 9.9, 9.95, 10.5, 12, 11, 10.5, 11, 10.9), 1), ((13, 12.5, 14), 0)])
def test_every_level_that_was_crossed_is_seen_however_busy_it_is(served, mmr, monkeypatch, prices, fires, in_a_row):
    """Above 10, from 12: 13, 9, 11, 8 while nobody looked. The lowest, the highest and the last of them never went above 10."""
    monkeypatch.setattr(services, 'PRICES_IN_A_ROW', in_a_row)
    served.feed.first = {'AAPL': 12.0}
    mmr('add', 'x', '--price', 'AAPL above 10', '--expires', '1h', '--repeat', '--cooldown', '1s', '--when-busy', 'queue')
    served.service.book.active()[0].spec['cooldown_s'] = 0.0
    held, contract = threading.Event(), served.feed.wanted[AAPL]
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for price in prices:
        served.feed.price(contract, price)
    held.set()
    time.sleep(0.4)
    assert served.service.book.active()[0].fired == fires and 'prices that were not looked at' not in served.service.trouble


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


def test_both_ways_of_a_move_are_of_one_instrument(served, mmr, monkeypatch):
    """It is looked up once: a catalogue that changed between two lookups gave the fall of one listing and the rise of another (the 47th review)."""
    real, asked = TriggerService._listing, []

    def once(self, leaf):
        asked.append(leaf.subject)
        return real(self, leaf)
    monkeypatch.setattr(TriggerService, '_listing', once)
    served.feed.first = {'AAPL': 100.0}
    mmr('add', 'x', '--price', 'AAPL moves 10% within 10m', '--price', 'GLD above 900', '--expires', '1h')
    assert asked == ['AAPL', 'GLD']
    prices = _soon(lambda: (now := mmr('list')['triggers'][0]['prices'])[0]['moves_from'] is not None and now)
    assert [command._stands(price) for price in prices[:2]] == ['AAPL at 100 USD, falls from 100', 'AAPL at 100 USD, rises from 100']


def test_what_a_move_within_a_time_counts_from_is_not_over():
    """100 was the highest of the last ten minutes until ten minutes were over: `falls from 100` was said of a price that counted from 99.5 (the 48th review)."""
    leaf = conditions.leaves(conditions.parse({'price': 'AAPL', 'falls_pct': 1, 'within': '10m'}))[0]
    trigger = SimpleNamespace(windows={'0': [(0.0, 100.0), (599.0, 99.5)]}, watched={'0': 100.0})
    assert [TriggerService._counts_from(trigger, leaf, now) for now in (599.0, 600.0, 601.0, 5_000.0)] == [100.0, 100.0, 99.5, None]
    assert trigger.windows == {'0': [(0.0, 100.0), (599.0, 99.5)]}
    since = conditions.leaves(conditions.parse({'price': 'AAPL', 'falls_pct': 1}))[0]
    assert TriggerService._counts_from(trigger, since, 5_000.0) == 100.0


def test_a_holding_that_is_there_already_is_said(served, mmr):
    """It fires when it GETS there: a trigger on "any gains 1%" is silent about the one that is up 6% now."""
    served.holdings = pd.DataFrame([{'conId': conid, 'symbol': symbol, 'position': 10, 'marketValue': 100 + result, 'dailyPNL': result, 'mktPrice': 10, 'currency': 'USD', 'secType': 'STK'}
                                    for conid, symbol, result in ((5, 'F', 6.0), (6, 'GM', 0.5))])
    assert mmr('add', 'up', '--position', 'any gains 1%', '--expires', '1h')['notes'] == ['F +6.0%: gains 1% already: fires when it comes back there']
    assert mmr('add', 'none', '--position', 'KO loses 1%', '--expires', '1h')['notes'] == ['there is no holding of KO']


def test_what_did_not_happen_is_said_as_well(served, mmr):
    """"SPY is at 732.79" was all that a trigger said that had waited for a fill that did not come."""
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', '{"after": {"signal": "any"}, "unless": {"order": "filled"}, "within": "1s"}')
    _record(served, EventType.SIGNAL)
    assert mmr('wait', '--timeout', '10')['signals'][0]['condition'] == 'signal any and no order filled within 1s'


def test_what_expired_without_a_word_is_said_to_who_waits(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1s')
    answer = mmr('wait', '--timeout', '10')
    assert answer['call'] is None and [each['trigger'] for each in answer['expired']] == ['x']


def test_a_call_names_what_ran_out_before_it_in_words(served, mmr):
    mmr('add', 'short', '--order', 'rejected', '--expires', '1s')
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    assert _soon(lambda: [each.name for each in served.service.book.active()] == ['x'])
    _record(served, EventType.SIGNAL)
    answer = mmr('wait', '--timeout', '10')
    assert [(each['trigger'], each['fired'], each['condition'], 'when' in each) for each in answer['expired']] == [('short', 0, 'order rejected', False)]
    assert isinstance(answer['expired'][0]['expired_at'], str)


def test_wide_and_contradictory_questions_are_not_put_to_the_broker():
    """A bare option chain stalls trader_service. What a person may not ask at the prompt, a trigger may not."""
    from trader.triggers.conditions import parse
    for leaf in ({'price': 'F', 'above': 1, 'sectype': 'OPT'}, {'price': 'F', 'above': 1, 'sectype': 'WAR'}, {'price': 'F', 'above': 1, 'sectype': 'OPT', 'expiration': '2027-01'},
                 {'price': 'MES', 'above': 1, 'sectype': 'FUT'}, {'price': 'F', 'above': 1, 'expiration': '2027-01', 'sectype': 'STK'}):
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


# ── the third review (2026-12-23) ────────────────────────────────────────────

ABSENT = '{"after": {"signal": "any"}, "unless": {"order": "filled"}, "within": "1s"}'


def test_nothing_came_is_said_only_while_something_could_have(served, mmr):
    """No order ends for anybody to see while trader_service does not hear from IB, and no signal is recorded while the strategy service is down."""
    served.link = 'the gateway is not connected to IBKR'
    assert _soon(lambda: served.service._asked('order') or mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', ABSENT))
    _record(served, EventType.SIGNAL)
    time.sleep(3.5)
    assert served.service.book.active()[0].fired == 0 and 'not connected to IBKR' in served.service.trouble['trader_service']
    served.link = ''
    assert mmr('wait', '--timeout', '10')['signals'][0]['condition'] == 'signal any and no order filled within 1s'


def test_a_strategy_service_that_is_down_is_said(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h')
    served.signals.close()
    with __import__('sqlite3').connect(served.signals.path) as other:
        other.execute('UPDATE complete SET up_to = up_to - 100')
    assert _soon(lambda: 'strategy_service has said nothing since' in served.service.trouble.get('signals', ''))


def test_signals_that_the_strategy_service_lost_are_told_as_dropped(served, mmr):
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat')
    with served.signals.changed:
        served.signals.lost = 3
        served.signals.changed.notify()
    _record(served, EventType.SIGNAL)
    assert _soon(lambda: served.service.book.active()[0].dropped == 3) and mmr('wait', '--timeout', '10')['dropped'] == [{'trigger': 'x', 'signals': 3}]


def test_a_stream_whose_start_was_not_confirmed_counts(monkeypatch):
    """Thirty starts whose answers were lost were thirty streams that nobody counted."""
    from trader.triggers import feed as feeds

    class _Rpc:
        def rpc(self, **_):
            return SimpleNamespace(view_contract=lambda *_: (_ for _ in ()).throw(TimeoutError('no answer')))
    feed = feeds.PriceFeed(SimpleNamespace(_rpc=_Rpc()), 'tcp://127.0.0.1:1', lambda *_: None)
    with pytest.raises(TimeoutError):
        feed.want(Contract(conId=5))
    assert feed.open() == {5} and feed.wanted == {}
    monkeypatch.setattr(feeds.time, 'monotonic', lambda real=time.monotonic: real() + 121)
    assert feed.open() == set()


def test_only_what_is_really_held_is_a_holding(served, mmr):
    """trader_service remembers a position that was sold, and another account's: "F is down 6%" was about shares that nobody had."""
    served.holdings = pd.DataFrame([{'conId': conid, 'symbol': symbol, 'position': 10, 'marketValue': 100 + result, 'dailyPNL': result, 'mktPrice': 10, 'currency': 'USD', 'secType': 'STK'}
                                    for conid, symbol, result in ((5, 'F', -6.0), (6, 'GM', -7.0))])
    served.sold = {5}
    assert mmr('add', 'pain', '--position', 'any loses 5%', '--expires', '1h')['notes'] == ['GM -7.0%: loses 5% already: fires when it comes back there']


def test_two_waits_of_which_one_is_still_reading_what_is_attached(served, mmr, monkeypatch):
    """The older one was given the call, and handed it on after the newer one had it too."""
    reading, go, printed = threading.Event(), threading.Event(), []
    real = command.attached

    def slowly(signals):
        if not reading.is_set():
            reading.set(), go.wait(10)
        return real(signals)
    monkeypatch.setattr(command, 'attached', slowly)
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--when-busy', 'latest')
    _record(served, EventType.SIGNAL)
    args = cli.build_parser().parse_args(['triggers', 'wait', '--timeout', '10'])
    older = threading.Thread(target=lambda: command.handle(args, served.config, lambda document, *_: printed.append(document)))
    older.start()
    assert reading.wait(10)
    newer = mmr('wait', '--timeout', '5')
    go.set(), older.join(10)
    assert (newer['call'], newer['again'], printed[0]['call'], printed[0]['replaced']) == (1, True, None, True)


def test_a_request_carries_the_rights_of_who_made_it(served, mmr, monkeypatch):
    monkeypatch.setenv('MMR_ROLE', 'proposer')
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--as', 'night')
    monkeypatch.delenv('MMR_ROLE')
    _record(served, EventType.SIGNAL)
    assert mmr('wait', '--as', 'night', '--timeout', '10')['signals'][0]['asked_as'] == 'proposer'
    monkeypatch.setenv('MMR_TRIGGER_ONLY_REDUCES', '1')                      # set by the gate of a session that looks after another
    mmr('add', 'y', '--signal', 'any', '--expires', '1h', '--as', 'night')
    _record(served, EventType.SIGNAL)
    assert mmr('wait', '--as', 'night', '--done', '1', '--timeout', '10')['signals'][0]['only_reduces'] is True


def test_default_is_an_agent_like_another(served, mmr):
    mmr('add', 'mine', '--signal', 'any', '--expires', '1h')
    mmr('add', 'theirs', '--signal', 'any', '--expires', '1h', '--as', 'other')
    names = lambda *words: sorted(each['name'] for each in mmr('list', *words)['triggers'])
    assert (names('--as', 'default'), names()) == (['mine'], ['mine', 'theirs'])


def test_a_unit_that_nobody_could_tell_is_not_guessed(served, mmr, monkeypatch):
    """The lookup failed, and pence were called pounds."""
    served.feed.first = {'VOD': 115.0}
    monkeypatch.setattr(served.service.mmr, '_price_magnifier_of', lambda _: 1)
    assert mmr('add', 'x', '--price', 'VOD above 120', '--currency', 'GBP', '--expires', '1h')['notes'] == ['VOD (NYSE, not known) is at 115']


@pytest.mark.parametrize('kind, currency, command_, says', [
    ('STK', 'AUD', 'snapshot {symbol} --currency USD', 'may mean another listing'), ('STK', 'AUD', 'snapshot {symbol}', 'may mean another listing'), ('STK', 'AUD', 'snapshot {symbol} --currency {currency}', None),
    ('STK', 'USD', 'snapshot {symbol}', None), ('OPT', 'USD', 'snapshot {symbol} --sectype STK --currency USD', 'no command finds it'), ('OPT', 'USD', 'snapshot {symbol}', 'no command finds it'),
    ('FUT', 'USD', 'snapshot {symbol}', 'means a stock'), ('FUT', 'USD', 'snapshot {symbol} --sectype {sectype} --expiration 2027-06', '--expiration {expiration}'),
    ('FUT', 'USD', 'snapshot {symbol} --sectype {sectype} --expiration {expiration}', None), ('CASH', 'USD', 'forex snapshot {symbol}', None), ('CASH', 'USD', 'snapshot {symbol}', 'means a stock'),
    ('STK', 'AUD', 'news {symbol}', 'may mean another listing'), ('OPT', 'USD', 'portfolio-snapshot', None)])
def test_a_command_that_names_what_fired_means_that_and_nothing_else(ran, kind, currency, command_, says):
    event = {'symbol': 'XYZ' if kind != 'CASH' else 'XYZUSD', 'conid': 1, 'instrument': {'type': kind, 'currency': currency, 'exchange': 'NYSE', 'last_trade': '20270319'}}
    answers = command.attached([{'attach': [command_], 'found': [{'events': [event]}]}])
    if says is None:
        assert len(ran) == 1, answers
    else:
        assert says in answers[command_]['error'] and ran == []


# ── the fourth review ────────────────────────────────────────────────────────

def _row_of_a_catalogue(conid, symbol, kind='STK', currency='USD', **more):
    return SimpleNamespace(**{'conId': conid, 'symbol': symbol, 'secType': kind, 'exchange': 'SMART', 'primaryExchange': '', 'currency': currency, 'multiplier': '', 'strike': 0.0, 'right': '',
                              'lastTradeDateOrContractMonth': '', **more})


def test_moves_of_one_moment_are_counted_one_by_one(served, mmr):
    """100, 103, 107, 100 while nobody looked are three moves of 3%; between the turns alone there were two."""
    served.feed.first = {'AAPL': 100.0}
    mmr('add', 'x', '--price', 'AAPL moves 3%', '--expires', '1h', '--repeat', '--cooldown', '1s', '--when-busy', 'queue')
    served.service.book.active()[0].spec['cooldown_s'] = 0.0
    held, contract = threading.Event(), served.feed.wanted[AAPL]
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for price in (103.0, 107.0, 100.0):
        served.feed.price(contract, price)
    held.set()
    assert _soon(lambda: served.service.book.active()[0].fired == 3)


def test_prices_that_waited_are_looked_at_with_their_times_and_none_is_made_up(served, mmr):
    """Of 201 that waited the turns were kept: 101 and 109 were crossed forty seconds apart, and it was said that they were within five."""
    served.feed.first = {'AAPL': 100.0}
    mmr('add', 'x', '--expires', '1h', '--when', '{"then": [{"price": "AAPL", "above": 101}, {"price": "AAPL", "above": 109}], "within": "5s"}')
    held, now = threading.Event(), time.time()
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for number in range(201):
        served.service._price(AAPL, {'price': 100 + number / 20, 'bid': 1.0, 'ask': 1.0, 'symbol': 'AAPL', 'at': now + number / 4})
    assert len(served.service.prices) == 201
    held.set()
    assert _soon(lambda: not served.service.prices) and served.service.book.active()[0].fired == 0 and served.service.book.active()[0].watched['0'] == 110.0


def test_what_is_given_up_of_a_backlog_is_said(served, mmr, monkeypatch):
    before = time.time()
    monkeypatch.setattr(services, 'PRICES_AT_ONCE', 5)
    served.feed.first = {'AAPL': 100.0}
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', '{"after": {"signal": "any"}, "unless": {"price": "AAPL", "above": 200}, "within": "1s", "same_symbol": false}')
    held, contract = threading.Event(), served.feed.wanted[AAPL]
    _record(served, EventType.SIGNAL)
    assert _soon(lambda: served.service.book.active()[0].happened)
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    time.sleep(0.1)
    for price in (201.0, *[100.0] * 9):
        served.feed.price(contract, price)
    held.set()
    call = mmr('wait', '--timeout', '10')
    assert 'came faster than they could be' in call['trouble']['prices that were not looked at']
    said = re.fullmatch('whether the price of AAPL got there (?:at (.*)|between (.*) and (.*)): nobody could see it then', call['signals'][0]['not_known'][0])
    begins, ends = (dt.datetime.fromisoformat(each).timestamp() for each in ((said[1], said[1]) if said[1] else (said[2], said[3])))
    assert before - 1 <= begins <= ends <= time.time() and ends - begins <= 1


def test_a_fill_that_is_heard_of_after_an_outage_counts_as_from_when_it_was(served, mmr):
    """It was executed 3 s before the end of its trigger and heard of a minute later: the trigger expired, and another said `not filled`."""
    clock = [time.time()]
    served.service.clock = lambda: clock[0]
    mmr('add', 'fill', '--order', 'filled', '--expires', '10s')
    mmr('add', 'none', '--expires', '1h', '--when', '{"no": {"order": "filled"}, "for": "10s"}')
    assert _soon(lambda: served.service.orders_at == clock[0])
    served.written, begun = False, clock[0]
    clock[0] += 60
    with served.journal.transaction() as conn:
        when = dt.datetime.fromtimestamp(begun + 7, dt.timezone.utc)
        conn.execute('INSERT INTO broker_execution_receipts VALUES (?, ?)', ['ACCOUNT:01', json.dumps({'execId': '01', 'time': when.isoformat()})])
    _record(served, EventType.ORDER_FILLED, at=dt.datetime.fromtimestamp(clock[0]), status='Filled', remaining=0, broker_identity='ACCOUNT:perm:9', execId='01')
    assert _soon(lambda: [each.name for each in served.service.book.active()] == ['none'])
    served.written = True
    assert _soon(lambda: not served.service.book.active())
    clock[0] += 5
    found = {signal['trigger']: signal['found'][0]['events'][0] for signal in mmr('wait', '--timeout', '1')['signals']}
    assert found.keys() == {'fill', 'none'} and (found['none']['since'], found['none']['at']) == ('it came', found['fill']['at'])                              # ten seconds without one, from the fill and not from the start


def test_a_short_time_without_ib_is_a_time_without_ib(served, mmr):
    """Seven seconds were `not long`: a five-second window that lay in them was said to have been empty."""
    served.feed.first = {'AAPL': 150.0}
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', '{"after": {"signal": "any"}, "unless": {"price": "AAPL", "above": 200}, "within": "1s", "same_symbol": false}')
    assert _soon(lambda: served.service.trader_at)
    served.link = 'the gateway is not connected to IBKR'
    assert _soon(lambda: served.service.away)
    _record(served, EventType.SIGNAL)
    time.sleep(1.5)
    served.link = ''
    assert 'nobody could see it then' in mmr('wait', '--timeout', '10')['signals'][0]['not_known'][0]


def test_a_pair_has_one_name_in_a_condition_and_two_in_the_logs(served, mmr, monkeypatch):
    """`unless an order of EURGBP is filled`: the log says EUR, and `not filled` was said of an order that was."""
    monkeypatch.setattr(served.service.mmr, '_resolve_contract', lambda symbol, **_: Contract(conId=9, symbol=symbol[:3], secType='CASH', exchange='IDEALPRO', currency=symbol[3:]))
    for name, symbol in (('whole', 'EURGBP'), ('slash', 'EUR'), ('other', 'EURUSD')):
        mmr('add', name, '--order', f'filled {symbol}', '--expires', '1h') if name != 'other' else None
    _record(served, EventType.ORDER_FILLED, symbol='EUR', conid=9, status='Filled', remaining=0, currency='GBP')
    assert _soon(lambda: not served.service.book.active()) and served.service.pairs == {9: 'EURGBP'}


def test_a_vendor_of_shares_is_not_asked_for_an_index(ran):
    """`snapshot SPX --sectype IND --source twelvedata`: the vendor's SPX is a share."""
    event = {'symbol': 'SPX', 'conid': 1, 'instrument': {'type': 'IND', 'currency': 'USD', 'exchange': 'CBOE'}}
    line = 'snapshot {symbol} --sectype {sectype} --source twelvedata'
    assert 'twelvedata quotes shares' in command.attached([{'attach': [line], 'found': [{'events': [event]}]}])[line]['error'] and ran == []


def test_one_command_serves_a_future_and_a_pair():
    """A pattern of strategies is fired by both, and a pair has no month (2026-12-23: the command was not run at all)."""
    from trader.triggers.cli import attached_words
    line = 'glance {symbol} --sectype {sectype} --expiration {expiration} --currency {currency}'
    pair = {'symbol': 'EUR', 'instrument': {'type': 'CASH', 'symbol': 'EURUSD', 'currency': 'USD'}}
    assert attached_words(line, pair) == ['glance', 'EURUSD', '--sectype', 'CASH', '--currency', 'USD']
    assert attached_words('glance {symbol} --expiration={expiration} -e {expiration} --multiplier {multiplier}', pair) == ['glance', 'EURUSD']
    with pytest.raises(ValueError, match='the expiration of what fired is not known'):                    # of another option it is not left out in silence
        attached_words('recent {symbol} --last {expiration}', pair)
    month = {'symbol': '1OZ', 'instrument': {'type': 'FUT', 'symbol': '1OZ', 'currency': 'USD', 'last_trade': '20270127'}}
    assert attached_words(line, month) == ['glance', '1OZ', '--sectype', 'FUT', '--expiration', '2027-01-27', '--currency', 'USD']
    del month['instrument']['last_trade']                                       # a future has one, and it is not known here
    for command_line, event in ((line, month), ('options chain {symbol} -e {expiration}', {'symbol': 'F', 'instrument': {'type': 'STK', 'currency': 'USD'}}), ('news {expiration}', pair)):
        with pytest.raises(ValueError, match='the expiration of what fired is not known'):
            attached_words(command_line, event)


def test_of_what_was_put_together_the_older_one_says_how_old_it_is():
    """Two signals within a quarter of an hour: the SELL of twelve minutes ago stood beside the BUY of now as if both had just come (2026-12-23)."""
    from trader.triggers.cli import _found_in_words
    sell, buy = ({'kind': 'signal', 'strategy': name, 'symbol': 'F', 'action': side, 'at': at, 'instrument': {'type': 'STK', 'currency': 'USD'}} for name, side, at in (('a', 'SELL', 1000.0), ('b', 'BUY', 1720.0)))
    assert _found_in_words({'events': [sell, buy], 'of': 2}) == ['a: SELL signal on F, 12 min before the last of these', 'b: BUY signal on F']
    assert _found_in_words({'events': [{**sell, 'at': 1700.0}, buy], 'of': 2}) == ['a: SELL signal on F', 'b: BUY signal on F']
    assert _found_in_words({'events': [{**sell, 'at': 1720.0 - 3 * 3600}, buy], 'of': 2})[0].endswith(', 3.0 hours before the last of these')
    assert 'before the last' not in ' '.join(_found_in_words({'events': [{'kind': 'time', 'time': '16:00', 'at': 0.0}, buy], 'of': 2}))


def test_a_price_that_is_not_live_says_how_old_it_is():
    from trader.triggers.feed import price_of
    contract = Contract(conId=1, symbol='BHP', secType='STK', exchange='ASX', currency='AUD')
    ticker = SimpleNamespace(contract=contract, bid=1.0, ask=1.1, last=1.05, marketDataType=3, delayedLastTimestamp=None)
    assert price_of(ticker)['traded_at'] == 'not known' and 'traded_at' not in price_of(SimpleNamespace(**{**vars(ticker), 'marketDataType': 1}))
    ticker.delayedLastTimestamp = dt.datetime(2026, 12, 23, 20, 0, tzinfo=dt.timezone.utc)
    event = {'kind': 'price', **price_of(ticker), 'instrument': {'type': 'STK', 'quoted_in': 'AUD'}}
    assert event['traded_at'] == ticker.delayedLastTimestamp.timestamp() and 'delayed data of 2026-12-23T' in command.in_words(event)
    assert 'how old is not known' in command.in_words({**event, 'traded_at': 'not known'})


def test_a_row_that_is_no_json_does_not_stop_the_rows_after_it(served, mmr):
    mmr('add', 'x', '--order', 'filled', '--expires', '1h')
    with served.journal.transaction() as conn:
        conn.execute("INSERT INTO broker_event_outbox (identity, payload) VALUES ('broken', '{')")
    _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0)
    assert _soon(lambda: not served.service.book.active())


def test_an_order_event_that_is_not_written_down_yet_is_waited_for(served, mmr):
    """The fill had been heard of and waited for the disk; IB was there, so `not filled` was said, and it was filled."""
    served.written = False
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', ABSENT)
    _record(served, EventType.SIGNAL)
    time.sleep(3.5)
    assert served.service.book.active()[0].fired == 0
    _record(served, EventType.ORDER_FILLED, at=dt.datetime.now() - dt.timedelta(seconds=3.2), status='Filled', remaining=0)
    served.written = True
    time.sleep(3.5)
    assert served.service.book.active()[0].fired == 0


def test_an_empty_answer_about_the_holdings_says_nothing_without_ib(served, mmr):
    served.link = 'IB does not answer'
    mmr('add', 'x', '--expires', '1h', '--when', '{"after": {"signal": "any"}, "unless": {"position": "any", "loses_pct": 5}, "within": "1s"}')
    _record(served, EventType.SIGNAL)
    time.sleep(3.5)
    assert served.service.book.active()[0].fired == 0
    served.link = ''
    assert _soon(lambda: not served.service.book.active(), 6)


def test_a_fill_that_is_heard_of_late_is_as_old_as_it_is(served, mmr):
    """IB repeats what was executed while it was away: 55 minutes ago was told as just now."""
    mmr('add', 'x', '--order', 'filled', '--expires', '1h')
    long_ago = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=55)).replace(microsecond=0)
    with served.journal.transaction() as conn:
        conn.execute('INSERT INTO broker_execution_receipts VALUES (?, ?)', ['ACCOUNT:0000e22a.01', json.dumps({'execId': '0000e22a.01', 'time': long_ago.isoformat()})])
    _record(served, EventType.ORDER_FILLED, status='Filled', remaining=0, broker_identity='ACCOUNT:perm:9', execId='0000e22a.01')
    event = mmr('wait', '--timeout', '10')['signals'][0]['found'][0]['events'][0]
    assert dt.datetime.fromisoformat(event['at']).timestamp() == long_ago.timestamp()


def test_a_holding_quoted_in_pence_is_told_in_pence(served, mmr):
    """1.2644 beside `1/100 GBP`: a stop made of it would have been wrong by a hundred."""
    def holdings(result):
        return pd.DataFrame([{'conId': 5, 'symbol': 'VOD', 'position': 10, 'marketValue': 100 + result, 'dailyPNL': result, 'mktPrice': 1.2644, 'currency': 'GBP', 'secType': 'STK'}])
    served.catalogue, served.holdings = {5: [_row_of_a_catalogue(5, 'VOD', currency='GBP')]}, holdings(-1.0)
    mmr('add', 'pain', '--position', 'any loses 5%', '--expires', '1h')
    time.sleep(0.3)
    served.holdings = holdings(-6.0)
    event = mmr('wait', '--timeout', '15')['signals'][0]['found'][0]['events'][0]
    assert (event['market_price'], event['instrument']['quoted_in']) == (126.44, '1/100 GBP')
    assert mmr('wait', '--timeout', '1')['signals'][0]['found'][0]['events'][0]['market_price'] == 126.44           # given again it is not multiplied again


def test_an_instrument_that_nobody_knows_is_asked_for_once(served, mmr, monkeypatch):
    """Twenty events of one unknown conId were twenty readings of the catalogue."""
    asked, real = [], served.service.mmr.resolve
    monkeypatch.setattr(served.service.mmr, 'resolve', lambda conid, sec_type='STK': asked.append(conid) or real(conid, sec_type))
    mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--repeat')
    for _ in range(8):
        _record(served, EventType.SIGNAL)
    call = mmr('wait', '--timeout', '10')
    assert call['signals'][0]['merged'] == 8 and asked == [77] and mmr('wait', '--timeout', '1')['again'] and asked == [77]


@pytest.mark.parametrize('stated, currency, pair', [('USDJPY', '', 'USDJPY'), ('EUR/USD', '', 'EURUSD'), ('EUR', 'GBP', 'EURGBP'), ('AUD', '', 'AUDUSD')])
def test_a_currency_pair_is_asked_for_by_its_whole_name(served, mmr, monkeypatch, stated, currency, pair):
    """`USDJPY` was asked for as the dollar, of which nothing is known."""
    def resolve(symbol, sec_type='STK', exchange='', currency=''):
        if len(symbol) != 6:
            raise ValueError(f'Could not resolve symbol: {symbol}')
        return Contract(conId=9, symbol=symbol[:3], secType='CASH', exchange='IDEALPRO', currency=symbol[3:])
    monkeypatch.setattr(served.service.mmr, '_resolve_contract', resolve)
    served.feed.first = {pair[:3]: 1.5}
    notes = mmr('add', 'x', '--price', f'{stated} above 200', '--sectype', 'CASH', *(['--currency', currency] if currency else []), '--expires', '1h')['notes']
    assert notes == [f'{pair} (IDEALPRO, {pair[3:]}) is at 1.5']


def test_a_pair_that_is_listed_the_other_way_round_is_said(served, mmr, monkeypatch):
    monkeypatch.setattr(served.service.mmr, '_resolve_contract', lambda *_, **__: (_ for _ in ()).throw(ValueError('No exact contract')))
    with pytest.raises(ValueError, match='is it EURGBP'):
        mmr('add', 'x', '--price', 'GBPEUR above 1', '--sectype', 'CASH', '--expires', '1h')


def test_a_command_about_a_pair_names_all_of_it(ran):
    """An order of EURGBP is one of `EUR` in the log, and `forex snapshot EUR` is EUR/USD."""
    event = {'kind': 'filled', 'symbol': 'EUR', 'conid': 9, 'instrument': {'type': 'CASH', 'symbol': 'EURGBP', 'currency': 'GBP', 'quoted_in': 'GBP'}}
    command.attached([{'attach': ['forex snapshot {symbol}'], 'found': [{'events': [event]}]}])
    assert ran == [['forex', 'snapshot', 'EURGBP']] and 'BUY 5 EURGBP' in command.in_words({**event, 'action': 'BUY', 'quantity': 5})
    event['instrument'] = {'type': 'CASH', 'currency': 'GBP'}
    assert 'the symbol of what fired is not known' in command.attached([{'attach': ['forex snapshot {symbol}'], 'found': [{'events': [event]}]}])['forex snapshot {symbol}']['error']


def test_a_number_that_a_command_reads_as_a_ticker_is_not_put_into_it(served, mmr):
    """`snapshot {conid}` asked for the ticker 4391."""
    with pytest.raises(ValueError, match='conid} is nothing that an event has; there are {symbol}'):
        mmr('add', 'x', '--signal', 'any', '--expires', '1h', '--attach', 'snapshot {conid}')


def test_what_is_not_known_is_said_in_words(served, mmr):
    served.feed.first = {}
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', '{"after": {"signal": "any"}, "unless": {"price": "AAPL", "above": 200}, "within": "1s", "same_symbol": false}')
    _record(served, EventType.SIGNAL)
    time.sleep(1.5)
    served.feed.price(served.feed.wanted[AAPL], 150.0)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    assert signal['condition'] == 'signal any and no AAPL above 200 within 1s' and 'whether the price of AAPL got there between' in signal['not_known'][0] and 'not_known' not in signal['found'][0]


def test_a_command_is_read_once_however_often_it_is_asked_for(ran, monkeypatch):
    """2,000 events of one instrument built the parser 2,001 times: 21 s."""
    from trader.triggers import gate
    reads, real = [], gate.read
    monkeypatch.setattr(gate, 'read', lambda words: reads.append(words) or real(words))
    event = {'symbol': 'XYZ', 'conid': 1, 'instrument': {'type': 'STK', 'currency': 'USD', 'exchange': 'NYSE'}}
    command.attached([{'attach': ['snapshot {symbol}'], 'found': [{'events': [event] * 60}]}])
    assert len(reads) == 1 and len(ran) == 1


def test_readers_that_never_stop_hold_up_no_writer(served):
    """The journal of the orders is written by an exit too: with two readers that ask without a pause, as many of its rows are late as without them."""
    def late(rows=60):
        slow = 0
        for number in range(rows):
            began = time.perf_counter()
            _record(served, EventType.ORDER_FILLED, order_id=number)
            slow += time.perf_counter() - began > 0.1
        return slow
    alone, ended = late(), threading.Event()

    def reads():
        reader = TriggerService(served.service.duckdb_path)
        while not ended.is_set():
            reader._rows_after('order', 0)
        reader.opened['order'].close()
    readers = [threading.Thread(target=reads) for _ in range(2)]
    for each in readers:
        each.start()
    beside = late()
    ended.set()
    for each in readers:
        each.join(10)
    assert beside <= alone + 6                             # one in ten: what a loaded machine does by itself


# ── a time, a silence, a while, one order ────────────────────────────────────

@pytest.mark.parametrize('words, document', [
    (['--at', 'close-10m NYSE'], {'time': 'close-10m NYSE'}), (['--order', 'filled #1934'], {'order': 'filled', 'order_id': 1934}), (['--order', 'any 1934'], {'order': 'any', 'symbol': '1934'})])
def test_the_newer_conditions_in_words(words, document):
    assert cli.build_parser().parse_args(['triggers', 'add', 'x', *words, '--expires', '1h']).when == [document]


def test_nested_and_newer_conditions_are_said_in_words():
    no, on = {'no': {'order': 'filled', 'order_id': 1934}, 'for': '10m'}, {'on': {'price': 'GLD', 'below': 330}, 'while': {'all': [{'price': 'SPY', 'above': 700}, {'position': 'any', 'loses_pct': 2}]}}
    assert command.document_in_words(no) == 'no order filled #1934 for 10m' and command.document_in_words({'any': [no, {'time': 'open NYSE'}]}) == '(no order filled #1934 for 10m) or it is open NYSE'
    assert command.document_in_words(on) == 'GLD below 330 while (SPY above 700 and holding any loses 2%)'


def test_the_seconds_of_a_time_are_said(served, mmr):
    """`2026-12-24T01:23:31-07:00 is next 2026-12-24T01:23-07:00`."""
    for second, says in ((31, ':31'), (0, '')):
        at = (dt.datetime.now().astimezone() + dt.timedelta(hours=1)).replace(second=second, microsecond=0)
        note = mmr('add', f'x{second}', '--expires', '2h', '--at', at.isoformat())['notes'][0]
        assert note == f'{at.isoformat()} is next {at:%Y-%m-%dT%H:%M}{says}{at.isoformat()[19:]}'


def test_a_time_and_what_is_so_from_the_command_to_the_call(served, mmr):
    served.feed.first = {'AAPL': 199.0}
    added = mmr('add', 'x', '--expires', '2d', '--when', '{"on": {"any": [{"signal": "any"}, {"time": "every 1h"}]}, "while": {"price": "AAPL", "below": 200}}')
    assert added['notes'][0] == 'AAPL (NYSE, USD) is at 199: AAPL below 200 is so now' and added['notes'][1].startswith('every 1h is next 20')
    times = mmr('list')['triggers'][0]['times']
    assert times[0]['time'] == 'every 1h' and dt.datetime.fromisoformat(times[0]['next_at']).timestamp() > time.time() + 3500
    _record(served, EventType.SIGNAL)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    assert signal['what'][0].startswith('orb_gld: BUY signal on GLD (conId 77) at 12.5 while AAPL at 199 (20') and signal['condition'] == '(signal any or it is every 1h) while AAPL below 200'


def test_silver_of_two_sizes(served, mmr, monkeypatch):
    """`SI 2027-03 names 2 futures: add --multiplier`, and there was none to add."""
    asked = []
    def future(symbol, month, **more):
        asked.append((symbol, month, more))
        return SimpleNamespace(conId=8)
    monkeypatch.setattr(served.service.mmr, 'future_contract', future, raising=False)
    monkeypatch.setattr(served.service.mmr, '_resolve_contract', lambda conid, **_: Contract(conId=conid, symbol='SI', secType='FUT', exchange='COMEX', currency='USD', lastTradeDateOrContractMonth='20270329'))
    served.feed.first = {'SI': 55.0}
    mmr('add', 'x', '--price', 'SI above 60', '--sectype', 'FUT', '-e', '2027-03', '--multiplier', '1000', '--expires', '1h')
    assert asked == [('SI', '2027-03', {'exchange': '', 'currency': '', 'multiplier': '1000'})]


@pytest.mark.parametrize('words, document, said', [
    (['--price', 'SPY falls 0.5% within 10m'], {'price': 'SPY', 'falls_pct': 0.5, 'within': '10m'}, 'SPY falls 0.5% within 10m'), (['--price', 'SPY rises 2%'], {'price': 'SPY', 'rises_pct': 2}, 'SPY rises 2%'),
    (['--when', '{"count": {"signal": "any"}, "times": 2, "within": "5m", "distinct": "strategy"}'], None, '2 times signal any within 5m, each of another strategy, of one instrument'),
    (['--when', '{"then": [{"order": "partly_filled"}, {"order": "cancelled"}], "within": 90, "same_order": true}'], None, 'order partly_filled, then order cancelled within 90s, of one order'),
    (['--when', '{"count": {"order": "rejected"}, "times": 3, "within": "10m", "same_symbol": false}'], None, '3 times order rejected within 10m')])
def test_what_was_understood_is_read_back(served, mmr, words, document, said):
    """`three orders were rejected, whatever they were for` was registered as three of one symbol, and nothing said so."""
    assert document is None or cli.build_parser().parse_args(['triggers', 'add', 'x', *words, '--expires', '1h']).when == [document]
    assert mmr('add', 'x', *words, '--expires', '1h')['fires_when'] == said


def test_a_thousandth_of_a_percent_and_a_time_after_the_close_are_pointed_out(served, mmr):
    """An LLM wrote 0.005 for half a percent, and four of five 15:50 for the end of a session that ends at 13:00 the day after."""
    served.feed.first = {'SPY': 734.0}
    assert 'half a percent is 0.5' in ' '.join(mmr('add', 'x', '--price', 'SPY moves 0.005%', '--expires', '1h')['notes'])
    noon = dt.datetime(2026, 12, 23, 17, 0, tzinfo=dt.timezone.utc).timestamp()
    served.service.clock = lambda: noon
    said = mmr('add', 'y', '--at', '15:50 NYSE', '--expires', '5d', '--repeat')['notes']
    assert len(said) == 2 and 'to 13:00 on Thu 24 Dec (America/New_York): it is after the close then. "close-10m NYSE"' in said[1]
    assert len(mmr('add', 'z', '--at', 'close-10m NYSE', '--expires', '5d', '--repeat')['notes']) == 1


# ── the sixth review ─────────────────────────────────────────────────────────

def test_prices_that_wait_come_before_the_end_of_their_trigger(served, mmr, monkeypatch):
    """A hundred of 110 were looked at, the trigger expired, and what the last ten did was never told; and `it did not get there` was."""
    served.feed.first = {'AAPL': 100.0}
    clock = [time.time()]
    served.service.clock = lambda: clock[0]
    mmr('add', 'there', '--price', 'AAPL above 101', '--expires', '28s')
    mmr('add', 'not', '--expires', '1h', '--when', '{"after": {"price": "AAPL", "above": 100.5}, "unless": {"price": "AAPL", "above": 101}, "within": "26s"}')
    held, began = threading.Event(), clock[0]
    served.service.loop.call_soon_threadsafe(held.wait, 10)
    for number in range(110):
        served.service._price(AAPL, {'price': 100.6 if 5 <= number < 107 else 101.5 if number >= 107 else 100.0, 'bid': 1.0, 'ask': 1.0, 'symbol': 'AAPL', 'at': began + number / 4})
    clock[0] += 30
    held.set()
    assert _soon(lambda: not any(each.name == 'there' for each in served.service.book.active()))
    time.sleep(0.3)
    rows = {each['name']: each for each in served.service.book.listed(None, True)}
    assert (rows['there']['state'], rows['there']['fired'], rows['not']['fired']) == ('fired', 1, 0)


def test_a_state_is_told_as_a_number_of_what_it_is(served, mmr):
    """`is_at: 729.0` came out as a day of 1969, and `any at -5%` named no holding."""
    served.feed.first = {'AAPL': 729.0}
    served.holdings = pd.DataFrame([{'conId': 5, 'symbol': 'GM', 'position': 10, 'marketValue': 95.0, 'dailyPNL': -5.0, 'mktPrice': 10, 'currency': 'USD', 'secType': 'STK'}])
    mmr('add', 'x', '--expires', '1h', '--when', '{"on": {"signal": "any"}, "while": {"all": [{"price": "AAPL", "below": 730}, {"position": "any", "loses_pct": 3}]}}')
    assert _soon(lambda: any(key.startswith('2:') for key in served.service.book.active()[0].watched))
    _record(served, EventType.SIGNAL)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    price, holding = signal['found'][0]['events'][0]['while']
    assert (price['price'], price['quoted_in'], holding['of'], holding['day_pct']) == (729.0, 'USD', 'GM', -5.0) and price['at'].startswith('20') and 'GM at -5%' in signal['what'][0]


def test_what_is_attached_is_about_all_that_fired_however_it_is_spelled(ran):
    """`snapshot F` was run for an option on F because something of GM fired after it, and `news bhp` for Sydney's BHP."""
    def event(symbol, kind='STK', currency='USD', exchange='NYSE'):
        return {'symbol': symbol, 'conid': 8, 'instrument': {'type': kind, 'currency': currency, 'exchange': exchange}}
    option, share = event('F', 'OPT', exchange='SMART'), event('GM')
    answers = command.attached([{'attach': ['snapshot F --currency USD', 'snapshot f --currency USD', 'orders'], 'found': [{'events': [option, share]}]}])
    assert all('no command finds it by its symbol' in answers[line]['error'] for line in ('snapshot F --currency USD', 'snapshot f --currency USD')) and len(ran) == 1
    ran.clear()
    answers = command.attached([{'attach': ['snapshot F --currency {currency}', 'snapshot {symbol} --currency {currency}'], 'found': [{'events': [option, share, event('F')]}]}])
    assert all('no command finds it by its symbol' in each['error'] for each in answers.values() if 'error' in each) and sorted(line[-3] for line in ran) == ['F', 'GM']       # what is filled in is of the one it is filled in for
    assert 'another listing' in command.attached([{'attach': ['news bhp'], 'found': [{'events': [event('BHP', currency='AUD', exchange='ASX')]}]}])['news bhp']['error']


@pytest.mark.parametrize('nothing', [{'kind': 'time', 'time': 'open+10m ASX', 'at': 1.0, 'says': ''}, {'kind': 'start', 'at': 1.0, 'since': 0.0, 'of': 'filled'}])
def test_what_is_written_out_is_run_for_a_time_which_is_about_no_instrument(ran, nothing):
    """`--at "open+10m ASX" --attach "glance BHP ..."`: a time has no symbol, "" was found among the options that nobody had stated, and the command was refused for
    " is not known in a currency that is not known here" (2026-12-27; every desk that was called by the clock had read its prices for itself)."""
    lines = ['glance BHP CBA --exchange ASX --currency AUD', 'recent 1OZ --sectype FUT --expiration 2027-02 --last 2h', 'glance EURUSD USDJPY --sectype CASH', 'snapshot SLV --source ib --currency USD', 'news AAPL', 'orders']
    answers = command.attached([{'attach': lines, 'found': [{'events': [nothing]}]}])
    assert answers == {line: {'data': 1} for line in lines} and sorted(map(command.shlex.join, ran)) == sorted(lines)
    ran.clear()                                              # what it asks to have filled in there is not, and that is said
    assert 'the symbol of what fired is not known' in command.attached([{'attach': ['glance {symbol}'], 'found': [{'events': [nothing]}]}])['glance {symbol}']['error'] and ran == []


def test_a_time_beside_an_instrument_hides_nothing_of_it(ran):
    """An option on F and then a time: `snapshot F` still is no command for the option. And an instrument that nobody could tell is not a time."""
    time_, option = {'kind': 'time', 'time': '10:00 NYSE', 'at': 2.0, 'says': ''}, {'symbol': 'F', 'conid': 8, 'instrument': {'type': 'OPT', 'currency': 'USD', 'exchange': 'SMART'}}
    for events in ([option, time_], [time_, option]):
        assert 'no command finds it by its symbol' in command.attached([{'attach': ['snapshot F --currency USD'], 'found': [{'events': events}]}])['snapshot F --currency USD']['error'] and ran == []
    unknown = {'symbol': '', 'conid': 9, 'instrument': {'conId': 9, 'type': 'not known', 'quoted_in': 'not known'}}
    assert 'no command finds it by its symbol' in command.attached([{'attach': ['snapshot F --currency USD'], 'found': [{'events': [unknown]}]}])['snapshot F --currency USD']['error'] and ran == []


@pytest.mark.parametrize('says, wrong', [
    ('{"data": {"symbol": "BHP", "conId": 21, "price": 40}}', True), ('{"data": {"symbol": "BHP", "conId": 22, "price": 25}}', False), ('{"data": [{"symbol": "BHP", "conId": 21}, {"symbol": "X", "conId": 9}]}', True),
    ('{"data": [{"symbol": "BHP", "conId": 22}, {"symbol": "X", "conId": 9}]}', False), ('{"data": [], "instrument": {"conId": 21}}', False), ('{"data": {"instrument": {"conId": 21}, "rows": []}}', True),
    ('{"data": {"symbol": "BHP", "conId": 21, "rows": "' + 'x' * command.ATTACHED_CHARS + '"}}', True), ('{"data": [{"symbol": "X", "conId": 9, "rows": "' + 'x' * command.ATTACHED_CHARS + '"}, {"symbol": "BHP", "conId": 22}]}', False), ('{"data": {"headline": "no number"}}', False)])
def test_what_is_attached_is_of_the_instrument_that_fired(ran, says, wrong):
    """A trigger for New York's BHP (conId 22) was handed the last minutes of Sydney's: the catalogue has that one, and a command without a currency finds it."""
    ran.says = says
    event = {'symbol': 'BHP', 'conid': 22, 'instrument': {'type': 'STK', 'currency': 'USD', 'exchange': 'NYSE'}}
    answer = command.attached([{'attach': ['recent {symbol} --last 10m'], 'found': [{'events': [event]}]}])['recent BHP --last 10m']
    assert ('BHP is conId 22 here, and this command answers for conId 21' in answer.get('error', '')) is wrong and len(ran) == 1
    ran.says = '{"data": [{"symbol": "BHP", "conId": 21}]}'                 # and what names no symbol is of the account, whatever it lists
    assert command.attached([{'attach': ['positions'], 'found': [{'events': [event]}]}])['positions'] == {'data': [{'symbol': 'BHP', 'conId': 21}]}


def test_a_month_names_a_future_whatever_else_has_this_symbol(ran):
    share = {'symbol': 'ES', 'conid': 8, 'instrument': {'type': 'STK', 'currency': 'USD', 'exchange': 'NYSE'}}
    answers = command.attached([{'attach': ['snapshot {symbol} --expiration 2027-03 --source ib'], 'found': [{'events': [share]}]}])
    assert 'the command means FUT' in next(iter(answers.values()))['error'] and not ran


@pytest.mark.parametrize('line, says', [
    (['--when', '{"then": [{"price": "GC", "falls_pct": 1}, {"price": "GC", "rises_pct": 1}], "within": "2h30m"}', '--sectype', 'FUT', '--expiration', '2027-02'],
     '--sectype, --expiration: that says what a --price means, and there is none. Inside --when each price states its own, like {"price": "NQ", "sectype": "FUT"'),
    (['--when', '{"price": "BHP", "above": 40, "currency": "AUD"}', '--currency', 'USD'], '--currency is USD, and the price of BHP says AUD: which is it?'),
    (['--at', 'close-10m ASX', '--exchange', 'ASX'], '--exchange: that says what a --price means, and there is none'),
    (['--when', '{"then": [{"at": "16:00 NYSE"}, {"signal": "a"}], "within": "1h"}'], 'a time is {"time": "16:00 NYSE"} here'),
    (['--when', '{"count": [{"signal": "a"}, {"signal": "b"}], "times": 2, "within": "1h"}'], 'one of several is {"any": [...]}'),
    (['--price', 'USDJPY above 162', '--sectype', 'CASH', '--currency', 'USD'], 'the currency of USDJPY is JPY, its second half, and not USD: leave it out')])
def test_what_an_llm_got_wrong_is_answered_with_what_is_right(mmr, line, says):
    """Haiku put --sectype FUT beside --when: it was passed over in silence, and gold was a share in Canada."""
    with pytest.raises(Exception) as refused:
        mmr('add', 'x', '--expires', '1h', *line)
    assert says in str(refused.value)


def test_a_condition_in_words_has_the_numbers_that_were_stated():
    assert command.document_in_words({'order_id': 1234567, 'order': 'filled'}) == 'order filled #1234567'
    assert command.document_in_words({'above': 28212.25, 'price': 'NQ'}) == 'NQ above 28212.25'
    assert command.in_words({'kind': 'price', 'symbol': 'NQ', 'price': 28242.75, 'was': 1234567.5}) == 'NQ is at 28242.75 (was 1234567.5)'


def test_a_command_about_another_size_of_a_future_is_not_run(ran):
    """1,000 ounces of silver fired, and what was attached asked for the 5,000."""
    event = {'symbol': 'SI', 'conid': 8, 'instrument': {'type': 'FUT', 'currency': 'USD', 'exchange': 'COMEX', 'last_trade': '20270329', 'multiplier': '1000'}}
    line = 'snapshot {symbol} --sectype {sectype} --expiration {expiration} --multiplier '
    answers = command.attached([{'attach': [line + '5000', line + '{multiplier}'], 'found': [{'events': [event]}]}])
    assert 'of the size 1000: state --multiplier {multiplier}' in answers[line + '5000']['error'] and len(ran) == 1 and ran[0][-1] == '1000'


def test_a_result_of_the_day_that_ib_does_not_state_is_a_time_that_nobody_saw(served, mmr):
    def holdings(result):
        return pd.DataFrame([{'conId': 5, 'symbol': 'F', 'position': 10, 'marketValue': 100.0, 'dailyPNL': result, 'mktPrice': 10, 'currency': 'USD', 'secType': 'STK'}])
    served.holdings = holdings(1.0)
    mmr('add', 'x', '--expires', '1h', '--when-busy', 'batch:0.1', '--when', '{"after": {"signal": "any"}, "unless": {"position": "F", "loses_pct": 5}, "within": "1s", "same_symbol": false}')
    assert _soon(lambda: served.service.read_to.get('position'))
    served.holdings = holdings(None)
    assert _soon(lambda: 'position' in served.service.away)
    _record(served, EventType.SIGNAL)
    time.sleep(1.5)
    served.holdings = holdings(1.0)
    assert 'the holding F got there between' in mmr('wait', '--timeout', '10')['signals'][0]['not_known'][0]


def test_order_nought_is_no_order():
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['triggers', 'add', 'x', '--order', 'filled #0', '--expires', '1h'])
