"""The simulated IB gateway (``tests/execution_model/gateway.py``) against a bare, real ``ib_async.IB``.

No ``Trader`` here: the client on the near side of the in-memory socket is the
ib_async library itself, connected through the virtual loop, so what each test
asserts is what a real client is told and what it makes of it.

ONE TEST PER MODELLED BEHAVIOUR. Every entry of ``gateway.BEHAVIOURS`` is
claimed by a test with ``@models(key)``. The table says, for each behaviour,
either the measurement behind it (a file in this repository and the words in
it) or nothing, in which case it is a row of ``UNVERIFIED.md``. That is held
together mechanically:

* every behaviour has a test (the first test below), and that test really
  exercises it: the gateway counts what it does, and the fixture fails a test
  that claims a behaviour it never reached;
* every cited measurement is still in the file it is cited from;
* every unmeasured behaviour is a row of ``UNVERIFIED.md``, and nothing else is.

Every test also ends with the gateway's self-check: a client message it does
not handle, or a frame the real client could not decode, fails the test.
"""
import asyncio
import contextlib
import re
import time
from decimal import Decimal
from pathlib import Path

import pytest
from ib_async import IB, Contract, ExecutionFilter, Order

from execution_model import gateway as model
from execution_model import wire
from execution_model.gateway import (
    ACK_HELD, ACK_LATE, BEHAVIOURS, CANCEL_HELD, CANCEL_LATE, DISPOSITIONS, EXEC_LATE, LATE, LATE_POSITION,
    POSITION_HELD, POSITION_LATE, PROMPT, QUIET, Disposition, GatewayFault, SimGateway, X, Y,
)
from execution_model.vloop import Livelock, virtual_loop
from execution_model.wire import IN, OUT, FrameReader, OrderFrame

REPOSITORY = Path(__file__).resolve().parent.parent
HOST, PORT, CLIENT, ACCOUNT = 'simulated-gateway', 4002, 7, 'DU_SIM01'
COVERED: dict = {}                      # behaviour key -> the tests that claim it


def models(*keys):
    """This test is THE test of these behaviours (it may assert others besides)."""
    def decorate(test):
        for key in keys:
            assert key in BEHAVIOURS, f'{key!r} is not a behaviour the gateway declares'
            COVERED.setdefault(key, []).append(test.__name__)
        test.models = keys
        return test
    return decorate


class Bench:
    """A gateway on a virtual loop, and real ib_async clients connected to it."""

    def __init__(self, loop, position=100):
        self.loop = loop
        self.gateway = SimGateway(loop, ACCOUNT)
        self.gateway.seed_position(X.conid, position)
        loop.listen(HOST, PORT, self.gateway)
        self.clients = []
        self.expect_fault = False

    def connect(self, client_id=CLIENT, **options) -> IB:
        ib = IB()
        self.clients.append(ib)
        self.loop.run(ib.connectAsync(HOST, PORT, clientId=client_id, **options))
        return ib

    @staticmethod
    def contract(instrument=X, exchange='SMART') -> Contract:
        return Contract(secType='STK', conId=instrument.conid, symbol=instrument.symbol, exchange=exchange,
                        primaryExchange=instrument.listing, currency='USD')

    @staticmethod
    def order(action, quantity, order_type='MKT', **fields) -> Order:
        values = dict(action=action, totalQuantity=Decimal(str(quantity)), orderType=order_type, tif='DAY',
                      account=ACCOUNT, outsideRth=True)
        values.update(fields)
        return Order(**values)

    def place(self, ib, action, quantity, order_type='MKT', contract=None, **fields):
        """Place an order through the real client and deliver whatever is due at once."""
        trade = ib.placeOrder(contract or self.contract(), self.order(action, quantity, order_type, **fields))
        self.loop.settle()
        return trade

    def limit(self, ib, action='SELL', quantity=40, price=11, **fields):
        return self.place(ib, action, quantity, 'LMT', lmtPrice=Decimal(str(price)), **fields)

    def held(self, trade):
        """The broker's own record of the order behind a client's Trade."""
        return self.gateway.orders[(trade.order.clientId, trade.order.orderId)]

    def bracket(self, ib, action='BUY', quantity=100, limit=10, take_profit=12, stop=8):
        """An entry with a take-profit and a stop attached, the way MMR stages one: the entry
        and the first leg with transmit off, the last leg with transmit on."""
        exit_side = 'SELL' if action == 'BUY' else 'BUY'
        entry = self.order(action, quantity, 'LMT', lmtPrice=Decimal(str(limit)), transmit=False)
        entry.orderId = ib.client.getReqId()
        target = self.order(exit_side, quantity, 'LMT', lmtPrice=Decimal(str(take_profit)), tif='GTC',
                            parentId=entry.orderId, transmit=False)
        target.orderId = ib.client.getReqId()
        protective = self.order(exit_side, quantity, 'STP', auxPrice=Decimal(str(stop)), tif='GTC',
                                parentId=entry.orderId, transmit=True)
        protective.orderId = ib.client.getReqId()
        trades = [ib.placeOrder(self.contract(), each) for each in (entry, target, protective)]
        self.loop.settle()
        return trades

    def errors(self, trade) -> list:
        return [entry.errorCode for entry in trade.log if entry.errorCode]


@contextlib.contextmanager
def a_world(position=100):
    """A bench on its own virtual loop, with ib_async on that loop's clock. On the way out
    the gateway's self-check must pass: no unhandled client message, no frame the client
    could not decode."""
    with virtual_loop() as loop, wire.client_on_virtual_time(loop):
        instance = Bench(loop, position)
        yield instance
        loop.settle()
        if not instance.expect_fault:
            instance.gateway.check(*instance.clients)
        for ib in instance.clients:
            ib.disconnect()


@pytest.fixture
def bench(request):
    with a_world() as instance:
        yield instance
        unexercised = [key for key in getattr(request.function, 'models', ()) if not instance.gateway.exercised[key]]
        assert not unexercised, f'the test claims behaviours it never exercised: {unexercised}'


# ---------------------------------------------------------------------------
# The table of behaviours is complete, cited, and matches UNVERIFIED.md
# ---------------------------------------------------------------------------

def _normalised(text: str, comments: bool = False) -> str:
    if comments:
        text = re.sub(r'^\s*#', '', text, flags=re.MULTILINE)   # a comment that runs over several lines
    return ' '.join(text.split())


def _unverified_rows() -> set:
    text = (Path(model.__file__).parent / 'UNVERIFIED.md').read_text()
    return set(re.findall(r'^\| `([a-z0-9.-]+)` \|', text, flags=re.MULTILINE))


def test_every_modelled_behaviour_has_a_test():
    untested = sorted(set(BEHAVIOURS) - set(COVERED))
    assert not untested, f'modelled, and no test claims it: {untested}'
    assert len(BEHAVIOURS) >= 60


def test_every_cited_measurement_is_still_in_the_file_it_is_cited_from():
    """A citation is a file in this repository and the words in it. If the words go, so does the claim."""
    missing = []
    for behaviour in BEHAVIOURS.values():
        for file, words in behaviour.measured:
            path = REPOSITORY / file
            found = path.exists() and _normalised(words) in _normalised(path.read_text(), comments=file.endswith('.py'))
            if not found:
                missing.append((behaviour.key, file, words))
    assert not missing, missing
    assert sum(1 for behaviour in BEHAVIOURS.values() if behaviour.verified) >= 20


def test_every_unmeasured_behaviour_is_a_row_of_unverified_md_and_nothing_else_is():
    unmeasured = {key for key, behaviour in BEHAVIOURS.items() if not behaviour.verified}
    rows = _unverified_rows()
    assert unmeasured - rows == set(), f'modelled without a measurement and not listed: {sorted(unmeasured - rows)}'
    assert rows - unmeasured == set(), f'listed as unverified but measured or gone: {sorted(rows - unmeasured)}'


@models('handshake.server-version', 'session.start')
def test_what_a_run_rested_on_can_be_read_back(bench):
    """A verdict that depends on an unmeasured behaviour has to be taggable: the gateway
    counts every behaviour it exercises and names the unmeasured ones."""
    bench.connect()
    gateway = bench.gateway
    assert gateway.exercised['handshake.server-version'] == 1 and gateway.exercised['session.start'] == 1
    rested_on = gateway.unverified_exercised()
    assert 'session.start' in rested_on and 'handshake.server-version' not in rested_on
    assert set(rested_on) <= _unverified_rows()
    with pytest.raises(KeyError):
        gateway._note('no.such-behaviour')


# ---------------------------------------------------------------------------
# The wire and the session
# ---------------------------------------------------------------------------

@models('sync.account', 'positions.answer', 'config.request')
def test_a_bare_real_ib_connects_through_the_loop_and_syncs(bench):
    """ib_async's own connect: handshake, API start, then its start-up requests (positions,
    open and completed orders, account updates, executions), each answered to its end marker.
    Measured: the stack answers at server version 228 on Gateway 10.53.1b (CLAUDE.md)."""
    started = time.perf_counter()
    ib = bench.connect()
    assert time.perf_counter() - started < 5.0
    assert bench.loop.elapsed() == 0.0                           # answered at once: no production timeout ran
    assert ib.isConnected() and ib.client.serverVersion() == wire.SERVER_VERSION == 228
    assert ib.managedAccounts() == [ACCOUNT]
    assert [(p.contract.conId, p.position) for p in ib.positions()] == [(X.conid, Decimal('100'))]
    assert {value.tag: value.value for value in ib.accountValues()}['NetLiquidation'] == '1000000.00'
    assert ib.openTrades() == [] and ib.fills() == []
    tally = ib.wrapper.tally
    assert (tally.decodeFailures, tally.unknownMessages, tally.requestsTimedOut) == (0, 0, 0)
    asked = [name for _at, direction, _session, name, _message in bench.gateway.transcript if direction == '>']
    assert asked == ['START_API', 'REQ_POSITIONS', 'REQ_COMPLETED_ORDERS', 'REQ_ACCT_DATA',
                     'REQ_ACCOUNT_UPDATES_MULTI', 'REQ_CONFIG', 'REQ_OPEN_ORDERS', 'REQ_EXECUTIONS']
    assert bench.gateway.session_up and bench.gateway.session.client_id == CLIENT


def test_every_frame_the_gateway_sends_is_one_ib_async_decodes():
    """The ids in ``wire.IN`` against ib_async's own decoder table, and every request the
    gateway handles against ib_async's own table of what it sends."""
    from ib_async import decoder
    expected = {
        IN.TICK_PRICE: 'TickPrice', IN.TICK_SIZE: 'TickSize', IN.ORDER_STATUS: 'OrderStatus', IN.ERROR: 'ErrorMessage',
        IN.OPEN_ORDER: 'OpenOrder', IN.ACCOUNT_VALUE: 'AccountValue', IN.NEXT_VALID_ID: 'NextValidId',
        IN.CONTRACT_DATA: 'ContractData', IN.EXECUTION: 'ExecutionDetails', IN.MANAGED_ACCOUNTS: 'ManagedAccounts',
        IN.CURRENT_TIME: 'CurrentTime', IN.CONTRACT_DATA_END: 'ContractDataEnd', IN.OPEN_ORDERS_END: 'OpenOrdersEnd',
        IN.ACCOUNT_END: 'AccountDataEnd', IN.EXECUTIONS_END: 'ExecutionDetailsEnd', IN.SNAPSHOT_END: 'TickSnapshotEnd',
        IN.COMMISSION: 'CommissionAndFeesReport', IN.POSITION: 'Position', IN.POSITION_END: 'PositionEnd',
        IN.ACCOUNT_MULTI_END: 'AccountUpdateMultiEnd', IN.PNL: 'PnL', IN.COMPLETED_ORDER: 'CompletedOrder',
        IN.COMPLETED_END: 'CompletedOrdersEnd', IN.CONFIG: 'ConfigResponse',
    }
    assert set(expected) == set(wire.IN_NAMES)
    for message_id, name in expected.items():
        assert decoder._PROTO_MESSAGES[message_id].name == name, wire.IN_NAMES[message_id]
    for message_id, (_request_class, handler) in SimGateway._REQUESTS.items():
        assert message_id in wire.OUT_NAMES and callable(getattr(SimGateway, handler)), message_id
    assert len(SimGateway._REQUESTS) == 25


def test_every_request_is_decoded_with_the_message_class_ib_async_encoded_it_with(bench):
    """A frame read with the wrong protobuf class does not fail: it reads as other fields.
    So every request the gateway handles is sent once by the real client, and the class
    the client built is compared with the class the gateway decodes that id with."""
    ib = IB()
    bench.clients.append(ib)
    client, sent = ib.client, {}
    real = client._request
    client._request = lambda message_id, message: (sent.setdefault(message_id, type(message).__name__),
                                                   real(message_id, message))[1]
    bench.loop.run(ib.connectAsync(HOST, PORT, clientId=CLIENT))     # StartApi and the start-up requests
    order = bench.order('SELL', 1, 'LMT', lmtPrice=Decimal('11'))
    client.placeOrder(900, bench.contract(), order)
    client.cancelOrder(900)
    client.reqGlobalCancel()
    client.reqPositions()
    client.cancelPositions()
    client.reqOpenOrders()
    client.reqAllOpenOrders()
    client.reqAutoOpenOrders(True)
    client.reqExecutions(901, ExecutionFilter())
    client.reqCompletedOrders(False)
    client.reqAccountUpdates(True, ACCOUNT)
    client.reqAccountUpdatesMulti(902, ACCOUNT, '', False)
    client.cancelAccountUpdatesMulti(902)
    client.reqPnL(903, ACCOUNT, '')
    client.cancelPnL(903)
    client.reqPnLSingle(904, ACCOUNT, '', X.conid)
    client.cancelPnLSingle(904)
    client.reqMktData(905, bench.contract(), '', True, False, [])
    client.cancelMktData(905)
    client.reqMarketDataType(1)
    client.reqCurrentTime()
    client.reqIds(1)
    client.reqConfig(906)
    client.reqContractDetails(907, Contract(conId=X.conid))
    bench.loop.settle()
    assert set(sent) == set(SimGateway._REQUESTS)
    for message_id, class_name in sent.items():
        assert SimGateway._REQUESTS[message_id][0].__name__ == class_name, wire.OUT_NAMES[message_id]


def test_the_three_modules_below_the_socket_import_nothing_from_the_code_under_test():
    """The gateway judges nothing, but what the specification reads comes from it: it must
    not be able to borrow the implementation's opinion of what an order is."""
    import ast
    allowed = {'__future__', 'asyncio', 'collections', 'contextlib', 'contextvars', 'dataclasses', 'datetime',
               'decimal', 'hashlib', 'math', 'selectors', 'struct', 'threading', 'time', 'typing', 'zoneinfo',
               'google', 'ib_async', 'wire', 'vloop'}
    for name in ('vloop.py', 'wire.py', 'gateway.py'):
        tree = ast.parse((Path(model.__file__).parent / name).read_text())
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported |= {alias.name.split('.')[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom):
                imported.add((node.module or '').split('.')[0])
        assert imported <= allowed, f'{name} imports {sorted(imported - allowed)}'
        assert 'trader' not in imported


def test_a_client_message_the_gateway_does_not_handle_fails_the_run(bench):
    bench.expect_fault = True
    ib = bench.connect()
    bench.gateway.check(ib)                                      # clean so far
    ib.client.reqNewsBulletins(True)                             # a request nobody modelled
    bench.loop.settle()
    assert bench.gateway.unhandled == [OUT.REQ_NEWS_BULLETINS]
    with pytest.raises(GatewayFault, match='REQ_NEWS_BULLETINS'):
        bench.gateway.check(ib)


def test_a_frame_the_real_client_cannot_decode_fails_the_run(bench):
    bench.expect_fault = True
    ib = bench.connect()
    bench.gateway.session.transport.deliver(wire.frame(b'\x00\x00\x00\xcd' + b'\xff\xff\xff'))   # a broken Position
    bench.gateway.session.transport.deliver(wire.frame(b'\x00\x00\x03\xe7'))                      # an id nobody knows
    assert (ib.wrapper.tally.decodeFailures, ib.wrapper.tally.unknownMessages) == (1, 1)
    with pytest.raises(GatewayFault, match='could not decode 1 frame'):
        bench.gateway.check(ib)
    bench.gateway.check()                                        # the gateway's own side is clean


def test_bytes_that_are_not_the_protocol_are_a_fault_and_never_reach_the_client_as_an_exception(bench):
    bench.expect_fault = True
    ib = bench.connect()
    ib.client.conn.sendMsg(wire.frame(b'\x00\x00\x00\x05text-frame'))    # a text frame: ib_async 3 sends none
    bench.loop.settle()
    assert ib.isConnected()
    with pytest.raises(GatewayFault, match='not a protobuf frame'):
        bench.gateway.check()


def test_a_bug_inside_the_simulation_is_a_fault_not_an_exception_in_the_clients_call(bench):
    bench.expect_fault = True
    ib = bench.connect()
    bench.gateway._current_time = lambda session, request: 1 / 0     # the simulation itself is broken
    ib.client.reqCurrentTime()                                       # the client's call returns normally
    bench.loop.settle()
    assert ib.isConnected()
    with pytest.raises(GatewayFault, match='ZeroDivisionError'):
        bench.gateway.check(ib)


def test_the_client_stream_is_split_into_messages_however_it_is_chunked():
    whole = (b'API\x00' + wire.frame(b'v226..228') + wire.frame(b'\x00\x00\x01\x0f' + b'\x08\x07')
             + wire.frame(b'\x00\x00\x01\x05'))
    expected = [('handshake', (226, 228)), ('message', 71, b'\x08\x07'), ('message', 61, b'')]
    assert FrameReader().feed(whole) == expected
    reader, found = FrameReader(), []
    for index in range(len(whole)):
        found += reader.feed(whole[index:index + 1])             # one byte at a time
    assert found == expected
    assert FrameReader().feed(b'GET / HTTP/1.1\r\n')[0][0] == 'garbage'


def test_nothing_arrives_inside_the_write_that_caused_it_and_frames_arrive_in_order(bench):
    ib = bench.connect()
    seen = []
    ib.orderStatusEvent += lambda trade: seen.append((trade.order.orderId, trade.orderStatus.status))
    first = ib.placeOrder(bench.contract(), bench.order('SELL', 10, 'LMT', lmtPrice=Decimal('11')))
    second = ib.placeOrder(bench.contract(), bench.order('SELL', 20, 'LMT', lmtPrice=Decimal('12')))
    assert seen == [] and first.orderStatus.status == 'PendingSubmit'    # nothing yet: the calls have just returned
    assert [order.quantity for order in bench.gateway.live_orders()] == [Decimal('10'), Decimal('20')]
    bench.loop.settle()
    assert seen == [(first.order.orderId, 'Submitted'), (second.order.orderId, 'Submitted')]


@models('connect.client-id-in-use-326')
def test_a_second_connection_under_a_client_id_in_use_is_refused_326(bench):
    """Measured: IB 326 "client id is already in use" (docs/MONITORING.md)."""
    first = bench.connect()
    second = IB()
    with pytest.raises(ConnectionError, match='326'):
        bench.loop.run(second.connectAsync(HOST, PORT, clientId=CLIENT))
    assert first.isConnected() and not second.isConnected()
    other = bench.connect(client_id=CLIENT + 1)                  # another id is welcome
    assert other.isConnected() and len([s for s in bench.gateway.sessions if s.up]) == 2


@models('gateway.down')
def test_a_gateway_that_is_down_refuses_connections_and_keeps_everything(bench):
    ib = bench.connect()
    resting = bench.limit(ib)
    bench.gateway.stop()
    bench.loop.settle()
    assert not ib.isConnected()
    with pytest.raises(ConnectionRefusedError):
        bench.loop.run(IB().connectAsync(HOST, PORT, clientId=CLIENT))
    assert bench.held(resting).live and bench.gateway.truth(X.conid) == 100
    bench.gateway.start()
    again = bench.connect()
    assert [trade.order.orderId for trade in again.openTrades()] == [resting.order.orderId]
    assert again.client.getReqId() > resting.order.orderId       # an OPEN order protects its id (ib_async's rule)
    staged = again.placeOrder(bench.contract(), bench.order('BUY', 1, 'LMT', lmtPrice=Decimal('9'), transmit=False))
    bench.gateway.restart()
    bench.loop.settle()
    assert bench.held(staged).state == 'CANCELLED'               # it lived only in the gateway
    assert bench.held(resting).live and bench.gateway.listening


@models('ids.restart-reissues')
def test_after_a_gateway_restart_order_ids_start_again_from_one(bench):
    """Measured: a recreated gateway re-issued 1946 and 1950-1952 the same day (CLAUDE.md).
    Here the client takes the next id it believes is free and it is one it used that morning;
    the broker, which still knows the finished order, refuses it as a duplicate."""
    ib = bench.connect()
    first, second = bench.limit(ib), bench.limit(ib)
    for trade in (first, second):
        bench.gateway.fill(bench.held(trade))
    bench.loop.settle()
    assert bench.gateway.next_valid_id == second.order.orderId + 1
    bench.gateway.restart(down_for=30.0)
    bench.loop.settle()
    assert not ib.isConnected()
    with pytest.raises(ConnectionRefusedError):
        bench.loop.run(IB().connectAsync(HOST, PORT, clientId=CLIENT))
    bench.loop.advance(30.0)
    again = bench.connect()
    session = bench.gateway.session
    assert session.number == 2                                   # a refused connection was never a session
    told = [message.orderId for _at, _d, number, name, message in bench.gateway.transcript
            if name == 'NEXT_VALID_ID' and number == session.number]
    assert told == [1]
    reissued = bench.limit(again)
    assert reissued.order.orderId == first.order.orderId         # an id used before the restart
    frame = bench.gateway.frames[-1]
    assert (frame.kind, frame.outcome) == ('duplicate', 'rejected:103')
    assert reissued.orderStatus.status == 'Cancelled' and bench.errors(reissued) == [103]
    assert bench.gateway.truth(X.conid) == 20                    # the broker kept everything else


@models('requests.unanswered', 'link.silent')
def test_a_request_the_gateway_does_not_answer_times_out_at_the_clients_own_bound(bench):
    """Measured: a black-holed link stays "connected" (CLAUDE.md: 140 s). Here one kind of
    request is black-holed at a time; the socket still reads connected and the caller's own
    timeout is the only thing that ends the wait."""
    ib = bench.connect()
    for kind, ask in (('positions', ib.reqPositionsAsync), ('open_orders', ib.reqAllOpenOrdersAsync),
                      ('executions', ib.reqExecutionsAsync), ('current_time', ib.reqCurrentTimeAsync)):
        bench.gateway.answers[kind] = False
        before = bench.loop.time()
        with pytest.raises(asyncio.TimeoutError):
            bench.loop.run(asyncio.wait_for(ask(), timeout=15.0))
        assert bench.loop.time() == before + 15.0 and ib.isConnected()
        bench.gateway.answers[kind] = True
    # ib_async goes on expecting an abandoned request's answer for 60 s and would take the next
    # answer for the abandoned one's (CLAUDE.md: why MMR withdraws a request it gives up on).
    bench.loop.advance(61.0)
    assert bench.loop.run(ib.reqPositionsAsync())                # answered again


def test_ib_async_forgets_an_abandoned_request_after_sixty_seconds_of_the_worlds_time():
    """ib_async times ONE thing on the wall clock: how long an abandoned request is still
    owed its answer (60 s, ``time.monotonic``). In that window the next answer for the key
    is discarded as the abandoned one's. Left on the wall clock under virtual time the
    window never closes: a minute of the world passes in a millisecond of the machine."""
    def ask_again(after: float, on_virtual_time: bool) -> tuple:
        clock = wire.client_on_virtual_time if on_virtual_time else (lambda _loop: contextlib.nullcontext())
        with virtual_loop() as loop, clock(loop):
            world = Bench(loop)
            ib = world.connect()
            assert (ib.wrapper.requests.clock == loop.time) is on_virtual_time
            world.gateway.answers['positions'] = False
            with pytest.raises(asyncio.TimeoutError):
                loop.run(asyncio.wait_for(ib.reqPositionsAsync(), timeout=15.0))     # abandoned, not withdrawn
            world.gateway.answers['positions'] = True
            loop.advance(after)
            try:
                loop.run(asyncio.wait_for(ib.reqPositionsAsync(), timeout=5.0))
                answered = True
            except asyncio.TimeoutError:
                answered = False
            tally = ib.wrapper.tally
            world.gateway.check(ib)
            ib.disconnect()
            return answered, tally.answersDiscarded, tally.answersForgotten

    assert ask_again(30.0, on_virtual_time=True) == (False, 1, 0)        # inside the minute: swallowed
    assert ask_again(61.0, on_virtual_time=True) == (True, 0, 1)         # past it: answered
    assert ask_again(61.0, on_virtual_time=False) == (False, 1, 0)       # on the wall clock the minute never passes


@models('time.current', 'ids.request')
def test_the_brokers_clock_and_its_next_order_id(bench):
    """The broker's clock is a fixed instant plus virtual time, never the real date, so
    every frame is the same in every run."""
    ib = bench.connect()
    first = bench.loop.run(ib.reqCurrentTimeAsync())
    bench.loop.advance(90.0)
    assert (bench.loop.run(ib.reqCurrentTimeAsync()) - first).total_seconds() == 90.0
    assert first == model.BROKER_EPOCH
    bench.limit(ib)
    ib.client.reqIds(1)
    bench.loop.settle()
    answered = [message for _at, _d, _s, name, message in bench.gateway.transcript if name == 'NEXT_VALID_ID']
    assert [message.orderId for message in answered] == [1, bench.gateway.next_valid_id]


@models('contract.details', 'order.unknown-contract-200')
def test_contract_details_answer_for_the_exchange_the_request_names(bench):
    """Measured against Gateway 10.53 (trader/common/ib_compat.py): asked with an inventory
    contract (the listing exchange as the route) IB returns the DIRECT listing; the conId alone
    gets the SMART definition."""
    ib = bench.connect()
    alone, = bench.loop.run(ib.reqContractDetailsAsync(Contract(conId=X.conid)))
    assert (alone.contract.exchange, alone.contract.primaryExchange) == ('SMART', 'NYSE')
    as_held = Contract(secType='STK', conId=X.conid, symbol=X.symbol, exchange='NYSE', currency='USD')
    direct, = bench.loop.run(ib.reqContractDetailsAsync(as_held))
    assert (direct.contract.exchange, direct.contract.primaryExchange) == ('NYSE', 'NYSE')
    assert bench.loop.run(ib.reqContractDetailsAsync(Contract(conId=424242))) == []
    assert ib.wrapper.tally.errors.get(200) == 1


# ---------------------------------------------------------------------------
# Account, PnL, quotes, the margin preview
# ---------------------------------------------------------------------------

@models('account.no-netliq')
def test_the_account_stream_may_have_no_net_liquidation_row(bench):
    bench.gateway.net_liquidation = None
    ib = bench.connect()
    tags = {value.tag for value in ib.accountValues()}
    assert 'NetLiquidation' not in tags and 'TotalCashValue' in tags


@models('pnl.stream')
def test_the_pnl_stream_carries_the_daily_figure_a_loss_or_no_figure_at_all(bench):
    ib = bench.connect()
    pnl = ib.reqPnL(ACCOUNT, '')
    bench.loop.settle()
    assert pnl.dailyPnL == 0.0
    bench.gateway.daily_pnl = -1e9
    assert bench.gateway.publish_pnl()
    bench.loop.settle()
    assert pnl.dailyPnL == -1e9
    bench.gateway.daily_pnl = None                               # a frame, with no daily figure in it
    bench.gateway.publish_pnl()
    bench.loop.settle()
    assert pnl.dailyPnL is None and pnl.unrealizedPnL == 0.0
    ib.cancelPnL(ACCOUNT, '')
    bench.loop.settle()
    assert not bench.gateway.publish_pnl()


@models('quote.snapshot')
def test_a_snapshot_is_bid_ask_last_close_and_volume_or_silence(bench):
    ib = bench.connect()
    x, y = bench.loop.run(ib.reqTickersAsync(bench.contract(X), bench.contract(Y)))
    assert (x.bid, x.ask, x.last, x.close, x.volume) == (10.0, 10.0, 10.0, 10.0, 5000.0)
    assert (y.bid, y.last) == (20.0, 20.0)
    bench.gateway.quotes = 'silent'
    before = bench.loop.time()
    with pytest.raises(asyncio.TimeoutError):
        bench.loop.run(asyncio.wait_for(ib.reqTickersAsync(bench.contract(X)), timeout=4.0))
    assert bench.loop.time() == before + 4.0


@models('quote.minus-one')
def test_a_quote_the_venue_does_not_have_is_minus_one(bench):
    """Measured: IB writes "none" as -1 (CLAUDE.md)."""
    ib = bench.connect()
    bench.gateway.quotes = 'minus-one'
    ticker, = bench.loop.run(ib.reqTickersAsync(bench.contract()))
    assert (ticker.bid, ticker.ask, ticker.last) == (-1.0, -1.0, -1.0)


def test_the_unset_sentinel_does_not_survive_the_wire_but_minus_one_does(bench):
    """IBKR's "unset" double (1.797e308) on the wire reads as an absent field in ib_async 3,
    so a quote can only be UNSET for the code under test if the harness injects that above
    the client. "No quote" as -1 does arrive."""
    from ib_async._pb import TickPrice_pb2
    ib = bench.connect()
    ticker = ib.reqMktData(bench.contract(), '', False, False)
    bench.loop.settle()
    assert (ticker.bid, ticker.last) == (10.0, 10.0)
    request_id = next(message.reqId for _at, _d, _s, name, message in bench.gateway.transcript
                      if name == 'REQ_MKT_DATA')
    transport = bench.gateway.session.transport
    sentinel = 1.7976931348623157e308
    transport.deliver(wire.proto(IN.TICK_PRICE, TickPrice_pb2.TickPrice(
        reqId=request_id, tickType=4, price=sentinel, size='100')))
    assert ticker.last == 10.0                                   # the tick carried no price at all
    transport.deliver(wire.proto(IN.TICK_PRICE, TickPrice_pb2.TickPrice(
        reqId=request_id, tickType=1, price=-1.0, size='0')))
    assert ticker.bid == -1.0
    ib.cancelMktData(bench.contract())


@models('whatif.reply')
def test_the_margin_preview_is_answered_refused_or_not_answered(bench):
    ib = bench.connect()
    preview = bench.order('BUY', 100)
    state = bench.loop.run(ib.whatIfOrderAsync(bench.contract(), preview))
    assert (float(state.initMarginChange), float(state.initMarginAfter), float(state.equityWithLoanAfter)) == (
        250.0, 1250.0, 1_000_000.0)                              # a quarter of 100 x 10.00
    bench.gateway.what_if = 'refused'
    refused = bench.loop.run(ib.whatIfOrderAsync(bench.contract(), preview))
    assert not refused.initMarginAfter and refused.whatIfErrorCode == 201
    bench.gateway.what_if = 'silent'
    with pytest.raises(asyncio.TimeoutError):
        bench.loop.run(asyncio.wait_for(ib.whatIfOrderAsync(bench.contract(), preview), timeout=10.0))
    previews = [frame for frame in bench.gateway.frames if frame.what_if]
    assert [frame.outcome for frame in previews] == ['answered', 'refused:201', 'unanswered']
    assert all(frame.kind == 'what-if' for frame in previews)
    assert bench.gateway.orders == {}                            # a preview is never an order
    malformed = bench.loop.run(ib.whatIfOrderAsync(bench.contract(), bench.order('BUY', 100, tif='')))
    assert malformed.whatIfErrorCode == 10052                    # TWS validates a preview like an order


# ---------------------------------------------------------------------------
# Orders: what the socket carried, and what the broker makes of it
# ---------------------------------------------------------------------------

def test_an_order_frame_is_the_text_and_presence_the_socket_carried(bench):
    ib = bench.connect()
    bench.gateway.tag = 'step-1'
    seen = []
    bench.gateway.on_frame = lambda frame, order: seen.append((frame.seq, order is not None))
    exact = bench.limit(ib, quantity='37.5', price='11.25', orderRef='orb|mmr:intent-9')
    frame = bench.gateway.frames[-1]
    assert isinstance(frame, OrderFrame) and frame.order_id == exact.order.orderId
    assert (frame.action, frame.quantity_text, frame.order_type, frame.limit, frame.aux) == (
        'SELL', '37.5', 'LMT', 11.25, None)
    assert (frame.conid, frame.symbol, frame.exchange, frame.primary_exchange, frame.currency) == (
        X.conid, 'SIMX', 'SMART', 'NYSE', 'USD')
    assert (frame.tif, frame.account, frame.order_ref, frame.transmit, frame.outside_rth) == (
        'DAY', ACCOUNT, 'orb|mmr:intent-9', True, True)
    assert {'totalQuantity', 'lmtPrice', 'tif', 'account', 'transmit'} <= frame.present
    assert 'auxPrice' not in frame.present
    assert (frame.kind, frame.outcome, frame.tag, frame.what_if) == ('new', 'accepted', 'step-1', False)
    assert frame.quantity == Decimal('37.5') and bench.held(exact).tag == 'step-1'
    assert seen == [(frame.seq, True)]
    # A float left on the order is sent as str(float): only the text shows it.
    careless = bench.order('SELL', 5, 'LMT', lmtPrice=Decimal('11'))
    careless.totalQuantity = 5.0
    ib.placeOrder(bench.contract(), careless)
    assert bench.gateway.frames[-1].quantity_text == '5.0'
    assert 'SELL 5.0 SIMX LMT lmt 11 tif=DAY via SMART/NYSE' in bench.gateway.frames[-1].describe()


@models('order.ack')
def test_an_accepted_order_is_acknowledged_with_its_status_and_quantities(bench):
    ib = bench.connect()
    limit = bench.limit(ib, quantity=40)
    stop = bench.place(ib, 'SELL', 60, 'STP', auxPrice=Decimal('8'), tif='GTC')
    assert (limit.orderStatus.status, stop.orderStatus.status) == ('Submitted', 'PreSubmitted')
    assert (limit.orderStatus.filled, limit.orderStatus.remaining) == (Decimal('0'), Decimal('40'))
    assert limit.order.permId == limit.orderStatus.permId == bench.held(limit).perm_id > 0
    assert limit.serverOrder is not None and limit.serverOrder.totalQuantity == Decimal('40')
    assert bench.held(limit).acknowledged and bench.held(limit).state == 'WORKING'
    assert ib.openTrades() == [limit, stop]


@models('latency.late', 'latency.ack-and-execution')
def test_latencies_are_enumerated_at_once_late_or_held(bench):
    """Measured: a cancel is confirmed about 0.3 s after the request; a position was still
    not listed 0.38 s after its execution (CLAUDE.md). Late is 0.3 s, 0.5 s for a position."""
    assert (LATE, LATE_POSITION, model.AT_ONCE, model.HELD) == (0.3, 0.5, 0.0, None)
    assert set(DISPOSITIONS) == {'prompt', 'ack-late', 'ack-held', 'cancel-late', 'cancel-held', 'quiet',
                                 'exec-late', 'position-late', 'position-held'}
    assert PROMPT == Disposition('prompt', 0.0, 0.0, 0.0, 0.0)
    assert (ACK_LATE.ack, CANCEL_LATE.cancel, EXEC_LATE.execution, POSITION_LATE.position) == (0.3, 0.3, 0.3, 0.5)
    assert (ACK_HELD.ack, CANCEL_HELD.cancel, POSITION_HELD.position, QUIET.ack, QUIET.cancel) == (None,) * 5
    ib, loop, gateway = bench.connect(), bench.loop, bench.gateway

    def took(name: str, since: int, asked: float) -> float:
        """How long after ``asked`` the first frame called ``name`` reached the client."""
        at = next(at for at, direction, _session, frame, _message in gateway.transcript[since:]
                  if direction == '<' and frame == name)
        return round(at - asked, 6)

    def now() -> tuple:
        return len(gateway.transcript), round(loop.elapsed(), 9)

    gateway.disposition = ACK_LATE
    mark = now()
    late = bench.limit(ib)
    assert late.orderStatus.status == 'PendingSubmit' and not bench.held(late).acknowledged
    loop.advance(0.25)
    assert late.orderStatus.status == 'PendingSubmit'
    loop.advance(0.1)
    assert late.orderStatus.status == 'Submitted' and took('OPEN_ORDER', *mark) == 0.3

    gateway.disposition = ACK_HELD
    held = bench.limit(ib)
    loop.advance(60.0)
    assert held.orderStatus.status == 'PendingSubmit' and held.orderStatus.filled is None
    assert gateway.acknowledge(bench.held(held)) and not gateway.acknowledge(bench.held(late))
    loop.settle()
    assert held.orderStatus.status == 'Submitted' and not gateway.acknowledge(bench.held(held))

    gateway.disposition = EXEC_LATE
    mark = now()
    gateway.fill(bench.held(late))
    loop.advance(0.25)
    assert late.orderStatus.status == 'Submitted' and gateway.told(X.conid) == 100
    loop.advance(0.1)
    assert late.orderStatus.status == 'Filled' and gateway.told(X.conid) == 60
    assert (took('EXECUTION', *mark), took('POSITION', *mark)) == (0.3, 0.3)

    gateway.disposition = CANCEL_LATE
    mark = now()
    ib.cancelOrder(held.order)
    loop.advance(0.25)
    assert held.orderStatus.status == 'PendingCancel'
    loop.advance(0.1)
    assert held.orderStatus.status == 'Cancelled' and took('ORDER_STATUS', *mark) == 0.3

    gateway.disposition = POSITION_LATE
    another = bench.limit(ib, quantity=5)
    mark = now()
    gateway.fill(bench.held(another))
    loop.advance(1.0)
    assert (took('EXECUTION', *mark), took('POSITION', *mark)) == (0.0, 0.5)


@models('order.warning-2109', 'order.warning-2109-timing')
def test_a_market_or_stop_order_with_the_outside_hours_attribute_draws_warning_2109(bench):
    """Measured: every MKT / STP order draws IB warning 2109 and ib_async sets the trade's
    status to ValidationError for a moment (CLAUDE.md). It arrives before the acknowledgement:
    with the acknowledgement held it is the only thing the client has heard about the order."""
    ib = bench.connect()
    bench.gateway.disposition = ACK_HELD
    market = bench.place(ib, 'SELL', 10)
    stop = bench.place(ib, 'SELL', 10, 'STP', auxPrice=Decimal('8'))
    limit = bench.limit(ib)
    quiet = bench.place(ib, 'SELL', 10, outsideRth=False)
    assert [bench.errors(trade) for trade in (market, stop, limit, quiet)] == [[2109], [2109], [], []]
    assert market.orderStatus.status == 'ValidationError' and market.serverOrder is None
    assert not market.isDone() and bench.held(market).state == 'WORKING'    # a warning: the order is live
    assert limit.orderStatus.status == 'PendingSubmit'
    bench.gateway.acknowledge(bench.held(market))
    bench.loop.settle()
    assert market.orderStatus.status == 'Submitted'
    assert ib.wrapper.tally.warnings == {2109: 2} and not ib.wrapper.tally.errors


@models('order.no-tif-10052')
def test_an_order_with_no_time_in_force_is_rejected_10052(bench):
    """Measured: IB 10052 "Invalid time in force:Empty" (CLAUDE.md). The protobuf protocol
    leaves an empty field off the wire, so the frame carries no tif at all."""
    ib = bench.connect()
    trade = bench.limit(ib, tif='')
    frame = bench.gateway.frames[-1]
    assert frame.tif is None and 'tif' not in frame.present and frame.outcome == 'rejected:10052'
    assert trade.orderStatus.status == 'Cancelled' and bench.errors(trade) == [10052]
    assert 'Invalid time in force:Empty' in trade.log[-1].message
    assert bench.gateway.orders == {}                            # the broker never held it


@models('order.blank-exchange-321')
def test_an_order_with_no_exchange_is_rejected_321_and_that_ends_it(bench):
    """Measured: blank-exchange contracts get IB 321, and 321 ENDS an order TWS has not
    accepted (CLAUDE.md)."""
    ib = bench.connect()
    trade = bench.limit(ib, contract=bench.contract(exchange=''))
    assert bench.gateway.frames[-1].outcome == 'rejected:321' and bench.gateway.frames[-1].exchange == ''
    assert trade.orderStatus.status == 'Cancelled' and trade.isDone() and bench.errors(trade) == [321]
    assert bench.gateway.orders == {}


@models('order.validation-codes')
def test_a_malformed_order_is_refused_and_never_held(bench):
    ib = bench.connect()
    cases = [
        (bench.order('SELL', 0, 'LMT', lmtPrice=Decimal('11')), 321),
        (bench.order('SELL', -5, 'LMT', lmtPrice=Decimal('11')), 321),
        (bench.order('SHORT', 5, 'LMT', lmtPrice=Decimal('11')), 321),
        (bench.order('SELL', 5, 'PEG MID'), 321),
        (bench.order('SELL', 5, 'LMT'), 110),
        (bench.order('SELL', 5, 'STP'), 110),
        (bench.order('SELL', 5, 'LMT', lmtPrice=Decimal('11'), account='DU_OTHER'), 321),
    ]
    for order, code in cases:
        trade = ib.placeOrder(bench.contract(), order)
        bench.loop.settle()
        assert bench.gateway.frames[-1].outcome == f'rejected:{code}', order
        assert trade.orderStatus.status == 'Cancelled' and bench.errors(trade) == [code]
    assert bench.gateway.orders == {} and len(bench.gateway.frames) == len(cases)
    nowhere = Contract(secType='STK', conId=424242, symbol='NOPE', exchange='SMART', currency='USD')
    unknown = bench.limit(ib, contract=nowhere)
    assert bench.errors(unknown) == [200] and bench.gateway.orders == {}


@models('order.unknown-parent-135')
def test_an_attached_order_whose_parent_the_broker_does_not_hold_is_refused(bench):
    ib = bench.connect()
    orphan = bench.place(ib, 'SELL', 10, 'STP', auxPrice=Decimal('8'), parentId=4242)
    assert bench.gateway.frames[-1].outcome == 'rejected:135' and bench.errors(orphan) == [135]
    assert orphan.orderStatus.status == 'Cancelled' and bench.gateway.orders == {}


@models('order.duplicate-id-103')
def test_an_order_under_the_id_of_one_that_has_ended_is_refused(bench):
    ib = bench.connect()
    first = bench.limit(ib)
    bench.gateway.fill(bench.held(first))
    bench.loop.settle()
    again = bench.order('SELL', 5, 'LMT', lmtPrice=Decimal('11'))
    again.orderId = first.order.orderId
    ib.placeOrder(bench.contract(), again)
    bench.loop.settle()
    frame = bench.gateway.frames[-1]
    assert (frame.kind, frame.outcome) == ('duplicate', 'rejected:103')
    assert ib.wrapper.tally.errors.get(103) == 1
    assert len(bench.gateway.orders) == 1 and bench.gateway.truth(X.conid) == 60


@models('order.staged-until-transmit')
def test_a_staged_order_is_held_at_the_gateway_until_its_family_transmits(bench):
    ib = bench.connect()
    entry = bench.order('BUY', 100, 'LMT', lmtPrice=Decimal('10'), transmit=False)
    staged = ib.placeOrder(bench.contract(), entry)
    bench.loop.settle()
    held = bench.held(staged)
    assert (held.state, held.transmitted, bench.gateway.fillable(held)) == ('STAGED', False, Decimal('0'))
    assert staged.orderStatus.status == 'PendingSubmit' and bench.gateway.fill(held) == 0
    assert bench.gateway.frames[-1].transmit is False and 'staged' in bench.gateway.frames[-1].describe()
    stop = bench.place(ib, 'SELL', 100, 'STP', auxPrice=Decimal('8'), parentId=entry.orderId, transmit=True)
    assert (held.state, held.transmitted, bench.held(stop).state) == ('WORKING', True, 'WORKING')
    assert (staged.orderStatus.status, stop.orderStatus.status) == ('Submitted', 'PreSubmitted')
    assert [frame.kind for frame in bench.gateway.frames] == ['new', 'child']


@models('bracket.child-waits-for-parent')
def test_an_attached_order_can_trade_only_what_its_entry_has_filled(bench):
    ib = bench.connect()
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    gateway = bench.gateway
    statuses = [trade.orderStatus.status for trade in (entry, target, stop)]
    assert statuses == ['Submitted', 'PreSubmitted', 'PreSubmitted']
    assert gateway.fillable(bench.held(target)) == 0 and gateway.fill(bench.held(stop)) == 0
    gateway.fill(bench.held(entry), 40)
    bench.loop.settle()
    assert gateway.fillable(bench.held(target)) == 40 and gateway.fillable(bench.held(stop)) == 40
    assert target.orderStatus.status == 'Submitted'               # the leg woke with its entry's fill
    assert gateway.fill(bench.held(target), 30) == 30
    assert gateway.fillable(bench.held(stop)) == 10               # the legs share what the entry filled
    assert gateway.truth(X.conid) == 100 + 40 - 30


@models('bracket.legs-are-one-oca-group', 'cancel.already-done-10148')
def test_the_legs_of_an_entry_are_one_oca_group(bench):
    """Measured: the legs are one OCA group, IB cancels the second when the first is
    cancelled, and MMR's own cancel for it then gets 10148 "cannot be cancelled, state:
    Cancelled" (docs/AUDIT_2026-11-14.md A9.7, CLAUDE.md). A cancel that lost the race with
    a fill gets "state: Filled"."""
    ib = bench.connect()
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    bench.gateway.fill(bench.held(entry))
    bench.loop.settle()
    ib.cancelOrder(target.order)
    bench.loop.settle()
    assert (target.orderStatus.status, stop.orderStatus.status) == ('Cancelled', 'Cancelled')
    assert bench.held(stop).state == 'CANCELLED'
    ib.cancelOrder(stop.order)                                   # the cancel MMR then sends for the other leg
    bench.loop.settle()
    assert bench.gateway.cancels[-1].outcome == 'refused:10148'
    assert 'cannot be cancelled, state: Cancelled' in bench.gateway.transcript[-1][4].errorMsg
    assert stop.orderStatus.status == 'Cancelled' and ib.wrapper.tally.errors.get(10148) == 1

    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    bench.gateway.fill(bench.held(entry))
    bench.gateway.fill(bench.held(stop))                         # one leg fills: the broker cancels the other
    bench.loop.settle()
    assert (stop.orderStatus.status, target.orderStatus.status) == ('Filled', 'Cancelled')
    ib.cancelOrder(stop.order)
    bench.loop.settle()
    assert 'state: Filled' in bench.gateway.transcript[-1][4].errorMsg and stop.orderStatus.status == 'Filled'
    assert bench.gateway.truth(X.conid) == 200


@models('bracket.parent-cancel-takes-children')
def test_cancelling_an_entry_cancels_what_is_attached_to_it(bench):
    ib = bench.connect()
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    ib.cancelOrder(entry.order)
    bench.loop.settle()
    assert [trade.orderStatus.status for trade in (entry, target, stop)] == ['Cancelled'] * 3
    assert bench.gateway.live_orders() == [] and len(bench.gateway.cancels) == 1


@models('oca.explicit-group')
def test_an_explicit_oca_group_ends_together(bench):
    ib = bench.connect()
    first = bench.limit(ib, quantity=50, price=11, ocaGroup='exit-1', ocaType=1)
    second = bench.place(ib, 'SELL', 50, 'STP', auxPrice=Decimal('8'), ocaGroup='exit-1', ocaType=1)
    apart = bench.limit(ib, quantity=10, price=12)
    bench.gateway.fill(bench.held(first))
    bench.loop.settle()
    assert (first.orderStatus.status, second.orderStatus.status, apart.orderStatus.status) == (
        'Filled', 'Cancelled', 'Submitted')
    assert bench.gateway.frames[0].oca_group == 'exit-1' and bench.gateway.frames[0].oca_type == 1


@models('order.rejected-on-arrival')
def test_an_armed_rejection_lands_inside_the_call_and_takes_the_attached_orders_with_it(bench):
    ib = bench.connect()
    bench.gateway.disposition = ACK_HELD                         # the rejection does not wait for an acknowledgement
    assert bench.gateway.reject_next(201)
    rejected = bench.limit(ib)
    assert rejected.orderStatus.status == 'Cancelled' and bench.errors(rejected) == [201]
    assert bench.held(rejected).state == 'REJECTED' and bench.held(rejected).end_told
    assert bench.loop.elapsed() == 0.0
    accepted = bench.limit(ib)                                   # one-shot: the next order is accepted
    assert bench.held(accepted).live
    bench.gateway.reject_next(321)
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    assert [bench.errors(trade) for trade in (entry, target, stop)] == [[321], [202], [2109, 202]]
    assert [trade.orderStatus.status for trade in (entry, target, stop)] == ['Cancelled'] * 3
    assert bench.gateway.live_orders() == [bench.held(accepted)]


@models('order.rejected-later')
def test_an_order_not_yet_acknowledged_can_still_be_rejected(bench):
    ib = bench.connect()
    bench.gateway.disposition = ACK_HELD
    for code in (201, 321, 10052):
        trade = bench.limit(ib)
        assert trade.orderStatus.status == 'PendingSubmit'
        assert bench.gateway.reject(bench.held(trade), code)
        bench.loop.settle()
        assert trade.orderStatus.status == 'Cancelled' and bench.errors(trade) == [code]
        assert bench.held(trade).state == 'REJECTED' and not bench.gateway.reject(bench.held(trade), code)
    bench.gateway.disposition = PROMPT
    acknowledged = bench.limit(ib)
    assert not bench.gateway.reject(bench.held(acknowledged))    # does not apply to an accepted order


@models('modify.oca-group-10327')
def test_modifying_a_working_order_into_an_oca_group_is_refused_10327_and_it_keeps_working(bench):
    """Measured on the paper gateway with a one-share GTC stop (CLAUDE.md, AUDIT_2026-11-14
    A7.4): IB answers 10327 "OCA group type revision is not allowed"; the stop stays WORKING
    at the broker while ib_async marks the session's Trade Cancelled, until the next
    open-orders refresh."""
    ib = bench.connect()
    stop = bench.place(ib, 'SELL', 1, 'STP', auxPrice=Decimal('8'), tif='GTC')
    stop.order.ocaGroup, stop.order.ocaType = 'resize-1', 3
    ib.placeOrder(bench.contract(), stop.order)
    bench.loop.settle()
    frame = bench.gateway.frames[-1]
    assert (frame.kind, frame.outcome) == ('modify', 'rejected:10327')
    assert bench.errors(stop)[-1] == 10327 and 'OCA group type revision is not allowed' in stop.log[-1].message
    assert stop.orderStatus.status == 'Cancelled' and ib.openTrades() == []      # what the client believes
    held = bench.held(stop)
    assert held.live and held.oca_group == '' and bench.gateway.fillable(held) == 1   # what is true
    bench.loop.run(ib.reqAllOpenOrdersAsync())
    assert stop.orderStatus.status == 'PreSubmitted' and ib.openTrades() == [stop]


@models('modify.applied')
def test_any_other_modification_of_a_working_order_is_applied_and_echoed(bench):
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40, price=11)
    bench.gateway.fill(bench.held(resting), 10)
    bench.loop.settle()
    resting.order.totalQuantity, resting.order.lmtPrice = Decimal('25'), Decimal('12')
    ib.placeOrder(bench.contract(), resting.order)
    bench.loop.settle()
    held = bench.held(resting)
    assert (bench.gateway.frames[-1].kind, bench.gateway.frames[-1].outcome) == ('modify', 'modified')
    assert (held.quantity, held.limit) == (Decimal('25'), 12.0)
    assert (held.filled, held.remaining) == (Decimal('10'), Decimal('15'))
    assert resting.orderStatus.remaining == Decimal('15') and resting.serverOrder.lmtPrice == Decimal('12')
    resting.order.totalQuantity = Decimal('5')                   # below what has already filled
    ib.placeOrder(bench.contract(), resting.order)
    bench.loop.settle()
    assert bench.gateway.frames[-1].outcome == 'rejected:321' and held.quantity == Decimal('25')


@models('order.held-399', 'order.held-399-details')
def test_outside_the_regular_session_a_market_order_is_accepted_and_held_399(bench):
    """Measured on paper, 2026-12-08 21:15 New York (CLAUDE.md): a MARKET order is HELD
    until 09:30 whatever the attribute; the notice is IB 399 "will not be placed at the
    exchange until ...", a warning: the order was accepted and is not yet working."""
    ib = bench.connect()
    bench.gateway.regular_session = False
    market = bench.place(ib, 'SELL', 10)
    resting = bench.limit(ib, outsideRth=False)
    assert bench.errors(market) == [2109, 399] and bench.errors(resting) == [399]
    assert 'will not be placed at the exchange until' in market.log[-1].message
    assert not market.isDone() and bench.held(market).state == 'WORKING'
    assert bench.gateway.fillable(bench.held(market)) == 0 and bench.gateway.fill(bench.held(market)) == 0
    assert bench.gateway.fillable(bench.held(resting)) == 0
    assert ib.wrapper.tally.warnings.get(399) == 2 and not ib.wrapper.tally.errors
    bench.gateway.regular_session = True                         # 09:30
    assert bench.gateway.fill(bench.held(market)) == 10
    bench.loop.settle()
    assert market.orderStatus.status == 'Filled'


@models('order.limit-trades-outside-rth')
def test_outside_the_regular_session_a_limit_order_with_the_attribute_trades_at_once(bench):
    """Measured on paper (CLAUDE.md): a LIMIT order with the outside-regular-hours attribute
    fills AT ONCE."""
    ib = bench.connect()
    bench.gateway.regular_session = False
    limit = bench.limit(ib, quantity=10, price=9)
    assert bench.errors(limit) == [] and limit.orderStatus.status == 'Submitted'
    assert bench.gateway.fill(bench.held(limit)) == 10
    bench.loop.settle()
    assert limit.orderStatus.status == 'Filled' and limit.fills[0].execution.price == Decimal('10.0')


@models('order.stop-waits-for-regular-session')
def test_a_stop_does_not_trigger_outside_the_regular_session(bench):
    """Measured on paper (CLAUDE.md): a STOP or TRAIL does not trigger outside the regular
    session (IB ignores the attribute, warning 2109)."""
    ib = bench.connect()
    bench.gateway.regular_session = False
    stop = bench.place(ib, 'SELL', 100, 'STP', auxPrice=Decimal('8'), tif='GTC')
    trail = bench.place(ib, 'SELL', 100, 'TRAIL', trailingPercent=Decimal('5'), tif='GTC')
    for trade in (stop, trail):
        assert bench.errors(trade) == [2109] and bench.held(trade).live
        assert bench.gateway.fillable(bench.held(trade)) == 0 and bench.gateway.fill(bench.held(trade)) == 0
    bench.gateway.regular_session = True
    assert bench.gateway.fill(bench.held(stop)) == 100


# ---------------------------------------------------------------------------
# Cancels
# ---------------------------------------------------------------------------

@models('cancel.is-a-request', 'status.pending-cancel')
def test_a_cancel_is_a_request_until_the_broker_confirms_it(bench):
    """Measured: a cancel is a request until the broker answers (about 0.3 s; the order is
    PendingCancel meanwhile) (CLAUDE.md). Meanwhile the order is still at the market."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.disposition = CANCEL_HELD
    ib.cancelOrder(resting.order)
    bench.loop.advance(30.0)
    held = bench.held(resting)
    assert resting.orderStatus.status == 'PendingCancel' and not resting.isDone()
    assert held.live and held.cancel_requested and bench.gateway.fillable(held) == 40
    requested = [(cancel.order_id, cancel.outcome) for cancel in bench.gateway.cancels]
    assert requested == [(resting.order.orderId, 'requested')]
    refreshed = bench.loop.run(ib.reqAllOpenOrdersAsync())       # the broker says so too
    assert [trade.orderStatus.status for trade in refreshed] == ['PendingCancel']
    assert bench.gateway.confirm_cancel(held)
    bench.loop.settle()
    assert resting.orderStatus.status == 'Cancelled' and not bench.gateway.confirm_cancel(held)


@models('cancel.confirmed-202')
def test_a_confirmed_cancel_is_a_cancelled_status_and_error_202(bench):
    """Recorded in the severity table (trader/listeners/ib_informational.py): 202, order
    cancelled, "IB reports a requested cancel as an error"."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.fill(bench.held(resting), 15)
    ib.cancelOrder(resting.order)
    bench.loop.settle()
    assert resting.orderStatus.status == 'Cancelled' and resting.orderStatus.filled == Decimal('15')
    assert ib.wrapper.tally.errors == {202: 1}
    assert bench.held(resting).state == 'CANCELLED' and bench.held(resting).end_told
    assert bench.gateway.truth(X.conid) == 85


@models('cancel.unknown-10147')
def test_a_cancel_for_an_order_the_broker_does_not_hold_is_refused_10147(bench):
    ib = bench.connect()
    ib.client.cancelOrder(4242)
    bench.loop.settle()
    assert [(cancel.order_id, cancel.outcome) for cancel in bench.gateway.cancels] == [(4242, 'refused:10147')]
    assert ib.wrapper.tally.errors == {10147: 1}


@models('cancel.staged-is-silent')
def test_a_cancel_for_an_order_that_never_left_the_gateway_reports_nothing(bench):
    ib = bench.connect()
    staged = ib.placeOrder(bench.contract(), bench.order('BUY', 100, 'LMT', lmtPrice=Decimal('10'), transmit=False))
    bench.loop.settle()
    sent = len(bench.gateway.transcript)
    ib.cancelOrder(staged.order)
    bench.loop.settle()
    assert staged.orderStatus.status == 'Cancelled'              # ib_async decides this by itself ...
    assert [entry[1] for entry in bench.gateway.transcript[sent:]] == ['>']    # ... the gateway sent nothing back
    assert bench.held(staged).state == 'CANCELLED' and bench.gateway.cancels[-1].outcome == 'staged'


@models('cancel.refused-while-working')
def test_the_broker_can_refuse_a_cancel_and_the_order_keeps_working(bench):
    """ib_async 3: a refused cancel no longer reads as Cancelled (CLAUDE.md). The client's
    trade stays PendingCancel; the truth is a working order."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.disposition = CANCEL_LATE
    ib.cancelOrder(resting.order)
    bench.loop.settle()
    held = bench.held(resting)
    assert bench.gateway.refuse_cancel(held) and not bench.gateway.refuse_cancel(held)
    bench.loop.advance(1.0)                                      # the confirmation that was on its way does nothing
    assert resting.orderStatus.status == 'PendingCancel' and not resting.isDone() and bench.errors(resting) == [10148]
    assert held.live and not held.cancel_requested and bench.gateway.fillable(held) == 40
    assert bench.gateway.fill(held) == 40


@models('cancel.global')
def test_a_global_cancel_is_a_cancel_request_for_every_working_order(bench):
    ib = bench.connect()
    trades = [bench.limit(ib, quantity=10, price=11 + index) for index in range(3)]
    ib.reqGlobalCancel()
    bench.loop.settle()
    assert [trade.orderStatus.status for trade in trades] == ['Cancelled'] * 3
    assert [(cancel.order_id, cancel.outcome) for cancel in bench.gateway.cancels] == [(None, 'global')]
    assert bench.gateway.live_orders() == []


@models('fill.during-cancel')
def test_an_order_can_fill_while_its_cancel_is_outstanding(bench):
    """PendingCancel means an execution may still arrive. The cancel is then answered 10148
    "state: Filled": a cancel that lost the race with a fill."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.disposition = CANCEL_LATE                      # confirmed 0.3 s after the request ...
    assert bench.gateway.fill_on_cancel(bench.held(resting), after=0.2)       # ... but it fills at 0.2 s
    ib.cancelOrder(resting.order)
    bench.loop.advance(0.15)
    assert resting.orderStatus.status == 'PendingCancel' and bench.gateway.truth(X.conid) == 100
    bench.loop.advance(0.1)                                      # 0.25 s: filled, the cancel still unanswered
    assert resting.orderStatus.status == 'Filled' and bench.gateway.truth(X.conid) == 60
    assert not ib.wrapper.tally.errors
    bench.loop.advance(0.1)                                      # 0.35 s: the cancel's answer
    assert resting.orderStatus.status == 'Filled' and ib.wrapper.tally.errors == {10148: 1}
    assert 'state: Filled' in bench.gateway.transcript[-1][4].errorMsg
    # With a prompt confirmation the cancel wins and nothing fills.
    bench.gateway.disposition = PROMPT
    other = bench.limit(ib, quantity=10)
    bench.gateway.fill_on_cancel(after=0.2)
    ib.cancelOrder(other.order)
    bench.loop.advance(1.0)
    assert other.orderStatus.status == 'Cancelled' and bench.gateway.truth(X.conid) == 60


# ---------------------------------------------------------------------------
# Fills, executions and positions
# ---------------------------------------------------------------------------

@models('fill.report')
def test_a_fill_is_reported_as_an_execution_a_commission_and_the_orders_status(bench):
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    assert bench.gateway.fill(bench.held(resting), 15) == 15
    bench.loop.settle()
    fill, = resting.fills
    execution = fill.execution
    assert (execution.shares, execution.cumQty, execution.side, execution.orderId) == (
        Decimal('15'), Decimal('15'), 'SLD', resting.order.orderId)
    assert execution.acctNumber == ACCOUNT and execution.permId == resting.order.permId
    assert fill.commissionReport.execId == execution.execId
    assert fill.commissionReport.commissionAndFees == Decimal('1.0')
    assert (resting.orderStatus.status, resting.orderStatus.filled, resting.orderStatus.remaining) == (
        'Submitted', Decimal('15'), Decimal('25'))
    assert bench.gateway.fill(bench.held(resting), 999) == 25    # never more than is left
    bench.loop.settle()
    assert resting.orderStatus.status == 'Filled' and len(resting.fills) == 2
    assert resting.fills[1].execution.cumQty == Decimal('40')
    assert bench.gateway.fill(bench.held(resting)) == 0          # nothing left: the event does not apply
    assert [e.exec_id for e in bench.gateway.executions] == [f.execution.execId for f in resting.fills]


@models('fill.price')
def test_a_fill_is_priced_at_the_market_or_at_the_orders_own_price_where_that_is_worse(bench):
    ib = bench.connect()
    cases = [
        (bench.place(ib, 'SELL', 1), 10.0),                                              # market
        (bench.limit(ib, 'SELL', 1, 11), 11.0),                                          # the market came up to it
        (bench.limit(ib, 'SELL', 1, 9), 10.0),                                           # marketable: at the market
        (bench.limit(ib, 'BUY', 1, 9), 9.0),
        (bench.place(ib, 'SELL', 1, 'STP', auxPrice=Decimal('8')), 8.0),                 # through its trigger
        (bench.place(ib, 'BUY', 1, 'STP', auxPrice=Decimal('12')), 12.0),
        (bench.limit(ib, 'BUY', 1, 21, contract=bench.contract(Y)), 20.0),               # the other instrument
    ]
    for trade, _price in cases:
        assert bench.gateway.fill(bench.held(trade)) == 1
    bench.loop.settle()
    assert [float(trade.fills[0].execution.price) for trade, _price in cases] == [price for _trade, price in cases]
    explicit = bench.limit(ib, 'SELL', 1, 11)
    bench.gateway.fill(bench.held(explicit), price=11.5)
    bench.loop.settle()
    assert explicit.fills[0].execution.price == Decimal('11.5') and explicit.orderStatus.avgFillPrice == Decimal('11.5')


@models('fill.execution-before-position')
def test_an_execution_is_reported_before_the_position_it_creates(bench):
    """Measured (CLAUDE.md, 2026-12-09): IB reports an execution before the position it
    creates. Found live on ASX: 3 BHP bought, the fill applied, and 0.38 s later a complete
    position read did not list BHP."""
    ib = bench.connect()
    order_of_events = []
    ib.execDetailsEvent += lambda trade, fill: order_of_events.append('execution')
    ib.positionEvent += lambda position: order_of_events.append(('position', position.position))
    bench.gateway.disposition = POSITION_LATE
    bought = bench.place(ib, 'BUY', 3, contract=bench.contract(Y))
    bench.gateway.fill(bench.held(bought))
    bench.loop.advance(0.38)
    gateway = bench.gateway
    assert order_of_events == ['execution'] and bought.orderStatus.status == 'Filled'
    assert [p.contract.conId for p in ib.positions()] == [X.conid]           # the new position is not listed yet
    assert (gateway.truth(Y.conid), gateway.told(Y.conid), gateway.reported(Y.conid)) == (3, 3, 0)
    bench.loop.advance(0.22)                                     # past the 0.5 s a late position report takes
    assert order_of_events == ['execution', ('position', Decimal('3'))]
    assert gateway.reported(Y.conid) == 3
    # ... and at once means: in the same instant, still execution first.
    gateway.disposition = PROMPT
    del order_of_events[:]
    more = bench.place(ib, 'BUY', 2, contract=bench.contract(Y))
    gateway.fill(bench.held(more))
    bench.loop.settle()
    assert order_of_events == ['execution', ('position', Decimal('5'))]


def test_truth_told_and_reported_are_three_different_positions(bench):
    ib = bench.connect()
    gateway = bench.gateway
    gateway.disposition = Disposition('everything-held', execution=None, position=None)
    resting = bench.limit(ib, quantity=40)
    gateway.fill(bench.held(resting), 30)
    bench.loop.advance(60.0)
    assert (gateway.truth(X.conid), gateway.told(X.conid), gateway.reported(X.conid)) == (70, 100, 100)
    assert resting.fills == [] and len(gateway.undelivered(X.conid)) == 1
    assert gateway.report_executions() and not gateway.report_executions()
    bench.loop.settle()
    assert (gateway.truth(X.conid), gateway.told(X.conid), gateway.reported(X.conid)) == (70, 70, 100)
    assert len(resting.fills) == 1 and ib.positions()[0].position == Decimal('100')
    assert gateway.report_positions() and not gateway.report_positions()
    bench.loop.settle()
    assert (gateway.truth(X.conid), gateway.told(X.conid), gateway.reported(X.conid)) == (70, 70, 70)
    assert ib.positions()[0].position == Decimal('70')
    assert gateway.history[X.conid] == [Decimal('100'), Decimal('70')]


def test_position_frames_are_built_at_delivery_so_the_client_never_ends_on_an_older_position():
    """Judge 6's probe. The spike's gateway built a position frame when the fill happened and
    delivered it later: after two fills whose reports took different times the client was
    last told the OLDER position (-90) while the truth was -10."""
    with a_world(position=-100) as short:
        ib, gateway, loop = short.connect(), short.gateway, short.loop
        first = short.limit(ib, 'BUY', 10, 9)
        second = short.limit(ib, 'BUY', 80, 9)
        gateway.disposition = Disposition('slow-position', execution=0.0, position=0.5)
        gateway.fill(short.held(first))                          # truth -90; its position report is due at 0.5 s
        gateway.disposition = Disposition('slow-execution', execution=0.3, position=0.0)
        gateway.fill(short.held(second))                         # truth -10; its position report is due at 0.3 s
        seen = []
        ib.positionEvent += lambda position: seen.append((round(loop.elapsed(), 3), position.position))
        loop.advance(2.0)
        assert gateway.truth(X.conid) == Decimal('-10')
        assert seen == [(0.3, Decimal('-10'))]                   # one report, the position as it was when it left
        assert [p.position for p in ib.positions()] == [Decimal('-10')] == [gateway.reported(X.conid)]


def test_whatever_the_latencies_of_two_fills_the_client_ends_on_what_the_model_calls_reported():
    """Every pair of (execution, position) latencies, with the second fill at once, a moment
    later, or after the first has been reported: 48 worlds."""
    latencies = [(execution, position) for execution in (0.0, 0.3) for position in (0.0, 0.5)]
    for first in latencies:
        for second in latencies:
            for gap in (0.0, 0.05, 0.4):
                with a_world() as world:
                    ib, gateway, loop = world.connect(), world.gateway, world.loop
                    one, two = world.limit(ib, 'SELL', 30, 9), world.limit(ib, 'BUY', 5, 11)
                    seen = []
                    ib.positionEvent += lambda position: seen.append(position.position)
                    gateway.disposition = Disposition('first', execution=first[0], position=first[1])
                    gateway.fill(world.held(one))
                    loop.advance(gap)
                    gateway.disposition = Disposition('second', execution=second[0], position=second[1])
                    gateway.fill(world.held(two))
                    loop.advance(2.0)
                    label = (first, second, gap)
                    assert [p.position for p in ib.positions()] == [Decimal('75')], label
                    assert gateway.reported(X.conid) == gateway.told(X.conid) == gateway.truth(X.conid) == 75, label
                    # 100, then 70 after the sale, then 75: never a step back to an older position
                    assert seen[-1] == Decimal('75') and seen == sorted(seen), label
                    assert [fill.execution.cumQty for fill in one.fills + two.fills] == [Decimal('30'), Decimal('5')]


@models('positions.inventory-contract')
def test_a_held_position_is_reported_on_its_listing_exchange_with_no_primary_exchange(bench):
    """Measured (CLAUDE.md, 2026-12-08): ib.positions() reports a held US stock with its
    LISTING exchange in ``exchange`` and an empty ``primaryExchange``."""
    ib = bench.connect()
    position, = ib.positions()
    assert (position.contract.exchange, position.contract.primaryExchange) == ('NYSE', '')
    assert (position.account, position.contract.symbol, position.avgCost) == (ACCOUNT, 'SIMX', Decimal('10.0'))


@models('positions.zero-on-close')
def test_inside_a_session_a_position_that_closes_is_reported_as_zero(bench):
    ib = bench.connect()
    reports = []
    ib.positionEvent += lambda position: reports.append(position.position)
    closing = bench.place(ib, 'SELL', 100)
    bench.gateway.fill(bench.held(closing))
    bench.loop.settle()
    assert reports == [Decimal('0')] and ib.positions() == []
    assert bench.gateway.reported(X.conid) == 0


@models('positions.nonzero-on-sync', 'events.while-disconnected', 'drop.orders-survive')
def test_a_new_session_lists_only_positions_that_are_not_zero(bench):
    """The 2026-11-14 positions-cache incident: a position was closed while MMR was
    disconnected (its stop filled across a gateway restart). The spike's gateway re-sent
    that position as zero on every resync, which told the client what the real broker never
    says and made the incident harmless."""
    ib = bench.connect()
    stop = bench.place(ib, 'SELL', 100, 'STP', auxPrice=Decimal('8'), tif='GTC')
    bought = bench.place(ib, 'BUY', 7, contract=bench.contract(Y))
    bench.gateway.fill(bench.held(bought))
    bench.loop.settle()
    bench.gateway.drop()
    bench.loop.settle()
    assert bench.gateway.fill(bench.held(stop)) == 100           # while nobody is listening
    assert bench.gateway.truth(X.conid) == 0 and bench.gateway.told(X.conid) == 100

    again = IB()
    bench.clients.append(again)
    told_as_positions = []
    again.positionEvent += lambda position: told_as_positions.append((position.contract.conId, position.position))
    bench.loop.run(again.connectAsync(HOST, PORT, clientId=CLIENT))
    assert told_as_positions == [(Y.conid, Decimal('7'))]        # X is simply absent: never a zero row
    rows = [message for _at, _d, session, name, message in bench.gateway.transcript
            if name == 'POSITION' and session == bench.gateway.session.number]
    assert [row.contract.conId for row in rows] == [Y.conid]
    assert bench.gateway.reported(X.conid) == 0 == bench.gateway.truth(X.conid)
    # What happened meanwhile is learned from the start-up answers, not replayed as events.
    assert bench.gateway.told(X.conid) == 0
    assert sorted(fill.execution.shares for fill in again.fills()) == [Decimal('7'), Decimal('100')]
    assert again.openTrades() == []


@models('drop.orders-survive')
def test_orders_survive_a_dropped_socket_and_the_client_marks_them_disconnected(bench):
    """Measured (CLAUDE.md, ib_async 3): a dropped socket marks every live order
    ``Disconnected`` and fires orderStatusEvent; it is a fact about the transport, not a
    broker observation. At the broker nothing has changed."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    finished = bench.limit(ib, quantity=10)
    bench.gateway.fill(bench.held(finished))
    bench.loop.settle()
    assert bench.gateway.drop() and not bench.gateway.drop()
    bench.loop.settle()
    assert not ib.isConnected() and not bench.gateway.session_up
    assert resting.orderStatus.status == 'Disconnected' and not resting.isDone() and not resting.isActive()
    assert finished.orderStatus.status == 'Filled'
    held = bench.held(resting)
    assert held.live and not held.cancel_requested and bench.gateway.fillable(held) == 40
    assert bench.gateway.fill(held, 15) == 15                    # the market does not wait for the client
    assert bench.gateway.truth(X.conid) == 75


def test_news_in_flight_when_the_socket_drops_is_lost_with_it(bench):
    """A late acknowledgement or execution report belongs to the session that was connected
    when it was sent. The next session is not handed it as a live event: it learns the same
    facts once, from its own start-up answers."""
    ib = bench.connect()
    bench.gateway.disposition = ACK_LATE
    slow = bench.limit(ib, quantity=40)
    bench.gateway.disposition = EXEC_LATE
    quick = bench.limit(ib, quantity=10, price=12)
    bench.loop.advance(0.4)
    bench.gateway.disposition = ACK_LATE
    another = bench.limit(ib, quantity=5, price=13)              # its acknowledgement is due in 0.3 s
    bench.gateway.disposition = EXEC_LATE
    bench.gateway.fill(bench.held(quick))                        # its report is due in 0.3 s
    bench.loop.advance(0.1)
    bench.gateway.drop()
    bench.loop.advance(0.1)
    again = IB()
    bench.clients.append(again)
    live = []
    again.execDetailsEvent += lambda trade, fill: live.append(fill.execution.execId)
    again.openOrderEvent += lambda trade: live.append(('open', trade.order.orderId))
    bench.loop.run(again.connectAsync(HOST, PORT, clientId=CLIENT))
    mark = len(bench.gateway.transcript)
    bench.loop.advance(1.0)                                      # well past both due times
    assert bench.gateway.transcript[mark:] == [] and live == []  # nothing was replayed as an event
    assert [fill.execution.shares for fill in again.fills()] == [Decimal('10')]      # learned once, by the sync
    assert sorted(trade.order.orderId for trade in again.openTrades()) == [slow.order.orderId, another.order.orderId]
    assert bench.gateway.told(X.conid) == bench.gateway.truth(X.conid) == 90
    assert bench.held(another).acknowledged                      # by the new session's open-orders answer


@models('sync.open-orders')
def test_an_open_orders_request_lists_every_working_order_with_its_status(bench):
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.fill(bench.held(resting), 15)
    stop = bench.place(ib, 'SELL', 60, 'STP', auxPrice=Decimal('8'), tif='GTC')
    gone = bench.limit(ib, quantity=5)
    ib.cancelOrder(gone.order)
    staged = ib.placeOrder(bench.contract(), bench.order('BUY', 1, 'LMT', lmtPrice=Decimal('9'), transmit=False))
    other = bench.connect(client_id=CLIENT + 1)
    theirs = bench.limit(other, quantity=1, price=13)
    bench.gateway.drop(bench.gateway.sessions[0])
    bench.loop.settle()

    again = bench.connect()                                      # the start-up sync asks for this client's orders
    mine = {trade.order.orderId: trade for trade in again.openTrades()}
    assert sorted(mine) == [resting.order.orderId, stop.order.orderId]
    assert (mine[resting.order.orderId].orderStatus.status, mine[resting.order.orderId].orderStatus.filled) == (
        'Submitted', Decimal('15'))
    assert mine[stop.order.orderId].orderStatus.status == 'PreSubmitted'
    assert mine[stop.order.orderId].order.auxPrice == Decimal('8')
    everyone = bench.loop.run(again.reqAllOpenOrdersAsync())
    assert sorted((trade.order.clientId, trade.order.orderId) for trade in everyone) == sorted(
        [(CLIENT, resting.order.orderId), (CLIENT, stop.order.orderId), (CLIENT + 1, theirs.order.orderId)])
    assert staged.order.orderId not in mine


@models('sync.completed-orders', 'sync.executions')
def test_a_new_session_is_told_the_orders_that_ended_and_every_execution(bench):
    ib = bench.connect()
    filled = bench.limit(ib, quantity=40)
    bench.gateway.fill(bench.held(filled), 15)
    bench.gateway.fill(bench.held(filled))
    cancelled = bench.limit(ib, quantity=5)
    ib.cancelOrder(cancelled.order)
    bench.gateway.reject_next(201)
    rejected = bench.limit(ib, quantity=3)
    bench.loop.settle()
    bench.gateway.drop()
    bench.loop.settle()

    again = bench.connect()
    ended = {trade.order.permId: trade.orderStatus.status for trade in again.trades()}
    assert ended == {filled.order.permId: 'Filled', cancelled.order.permId: 'Cancelled'}
    assert bench.held(rejected).perm_id not in ended             # the broker keeps no record of what it refused
    fills = again.fills()
    assert [(fill.execution.shares, fill.execution.cumQty) for fill in fills] == [
        (Decimal('15'), Decimal('15')), (Decimal('25'), Decimal('40'))]
    assert all(fill.commissionReport.commissionAndFees == Decimal('1.0') for fill in fills)
    assert again.positions()[0].position == Decimal('60')


@models('status.blank')
def test_a_status_can_arrive_with_no_quantities_in_it(bench):
    """ib_async 3 writes None where TWS reported nothing; an unreadable report must reach
    the reader as unknown, not as "nothing filled" (CLAUDE.md, ``reported(x)``)."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.fill(bench.held(resting), 15)
    bench.loop.settle()
    assert resting.orderStatus.filled == Decimal('15')
    assert bench.gateway.blank_status(bench.held(resting))
    bench.loop.settle()
    assert resting.orderStatus.status == 'Submitted'
    assert (resting.orderStatus.filled, resting.orderStatus.remaining, resting.orderStatus.avgFillPrice) == (None,) * 3
    blank = bench.gateway.transcript[-1][4]
    assert not blank.HasField('filled') and not blank.HasField('remaining') and blank.status == 'Submitted'


def test_two_clients_news_about_an_order_goes_to_the_client_that_owns_it(bench):
    trader, strategy = bench.connect(), bench.connect(client_id=CLIENT + 1)
    statuses = {'trader': [], 'strategy': []}
    trader.orderStatusEvent += lambda trade: statuses['trader'].append(trade.order.orderId)
    strategy.orderStatusEvent += lambda trade: statuses['strategy'].append(trade.order.orderId)
    mine = bench.limit(trader, quantity=40)
    theirs = bench.limit(strategy, quantity=10)
    assert mine.order.orderId == theirs.order.orderId             # the same id under two client ids
    assert bench.held(mine) is not bench.held(theirs)
    bench.gateway.fill(bench.held(theirs))
    bench.loop.settle()
    assert theirs.orderStatus.status == 'Filled' and mine.orderStatus.status == 'Submitted'
    assert trader.fills() == [] and len(strategy.fills()) == 1
    assert [p.position for p in trader.positions()] == [p.position for p in strategy.positions()] == [Decimal('90')]
    # What one client is shown about another's order does not count as telling its owner.
    bench.gateway.disposition = ACK_HELD
    unheard = bench.limit(trader, quantity=5)
    shown = bench.loop.run(strategy.reqAllOpenOrdersAsync())
    assert bench.held(unheard).perm_id in [trade.order.permId for trade in shown]
    assert not bench.held(unheard).acknowledged and unheard.orderStatus.status == 'PendingSubmit'


# ---------------------------------------------------------------------------
# Determinism
# ---------------------------------------------------------------------------

def _scripted_session() -> SimGateway:
    with a_world() as world:
        ib, gateway, loop = world.connect(), world.gateway, world.loop
        gateway.tag = 'script'
        gateway.disposition = ACK_LATE
        entry, target, stop = world.bracket(ib, 'BUY', 100)
        loop.advance(0.5)
        gateway.disposition = POSITION_LATE
        gateway.fill(world.held(entry), 40)
        resting = world.limit(ib, 'SELL', 30, 11, orderRef='orb|mmr:m1')
        loop.advance(0.05)
        gateway.disposition = CANCEL_LATE
        ib.cancelOrder(resting.order)
        gateway.fill(world.held(entry))
        loop.advance(1.0)
        gateway.fill(world.held(stop))
        loop.run(ib.whatIfOrderAsync(world.contract(), world.order('BUY', 10)))
        loop.run(ib.reqTickersAsync(world.contract(Y)))
        gateway.drop()
        loop.advance(1.0)
        world.connect()
        loop.advance(60.0)
    return gateway


def test_the_same_script_gives_the_same_transcript_and_the_digest_is_pinned():
    """Proof of determinism, not assumption: every message in both directions, with its
    virtual time, twice in one process and against a recorded digest (so also across
    processes and PYTHONHASHSEED values). Re-recording the digest is a reviewed act: it
    changes when the gateway's frames, or what ib_async puts on the wire, change."""
    first, second = _scripted_session(), _scripted_session()
    assert first.transcript_lines() == second.transcript_lines()
    assert first.digest() == second.digest()
    assert len(first.transcript) == 95
    assert first.digest() == '795e569b40700a43db14d78aac7c2c93f4521aea27a267cb164e449180d590a5'


def test_ib_asyncs_request_pacing_spins_under_an_exact_clock_and_is_named_livelock(bench):
    """Why a World turns pacing off (``Client.MaxRequests = 0``): at exactly one interval
    after the oldest request the throttle finds nothing old enough to drop and re-arms
    itself for the instant it runs at. A real clock has always moved on; this one has not."""
    ib = bench.connect()
    bench.loop.SPIN_LIMIT = 5_000
    for _ in range(ib.client.MaxRequests + 5):
        ib.client.reqCurrentTime()
    with pytest.raises(Livelock):
        bench.loop.advance(5.0)
    ib.client.MaxRequests = 0                                    # what the World does
    ib.client.sendMsg(None)
    bench.loop.advance(5.0)
    assert bench.loop.run(ib.reqCurrentTimeAsync())
