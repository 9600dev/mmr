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

One rule runs through the tests of what the BROKER does (a cancellation, a
fill, the position it shows): the fact is asserted on the gateway's own
records, and separately what the client was told of it. The two come apart
exactly when the socket is not there, and that is where the first version of
the gateway was wrong.
"""
import asyncio
import contextlib
import hashlib
import re
import struct
import threading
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
from execution_model.wire import IN, OUT, FrameReader, MemoryTransport, OrderFrame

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

    def raw(self) -> 'RawClient':
        """A connection that is not ib_async: whatever bytes the test writes."""
        client = RawClient()
        self.loop.run(self.loop.create_connection(lambda: client, HOST, PORT))
        return client

    def since(self, mark: int, direction: str = '<') -> list:
        """The names of the frames in the transcript after ``mark``, in one direction."""
        return [name for _at, way, _session, name, _message in self.gateway.transcript[mark:] if way == direction]


class RawClient(asyncio.Protocol):
    """The near end of the socket with no library on it."""

    def __init__(self):
        self.transport = None
        self.received = b''
        self.lost: list = []

    def connection_made(self, transport) -> None:
        self.transport = transport

    def data_received(self, data: bytes) -> None:
        self.received += data

    def connection_lost(self, error) -> None:
        self.lost.append(error)

    def hello(self, versions: str = 'v226..228') -> None:
        self.transport.write(b'API\x00' + wire.frame(versions.encode()))

    def send(self, message_id: int, payload: bytes = b'') -> None:
        self.transport.write(wire.frame(struct.pack('>I', wire.PROTOBUF_MSG_ID + message_id) + payload))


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
    allowed = {'__future__', 'asyncio', 'collections', 'concurrent', 'contextlib', 'contextvars', 'dataclasses',
               'datetime', 'decimal', 'hashlib', 'math', 'selectors', 'struct', 'threading', 'time', 'typing',
               'zoneinfo', 'google', 'ib_async', 'wire', 'vloop'}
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


@pytest.mark.parametrize('fault, counted, said', [
    (wire.frame(b'\x00\x00\x00\xcd' + b'\xff\xff\xff'), (1, 0), 'could not decode 1 frame'),     # a broken Position
    (wire.frame(b'\x00\x00\x03\xe7'), (0, 1), 'did not know 1'),                                 # an id nobody knows
])
def test_a_frame_the_real_client_cannot_decode_or_does_not_know_fails_the_run(bench, fault, counted, said):
    """ib_async counts the two apart, and EITHER ONE ALONE fails the run: a check that
    looked at only one of the counters passed while both faults were injected together."""
    bench.expect_fault = True
    ib = bench.connect()
    bench.gateway.check(ib)                                      # clean so far
    bench.gateway.session.transport.deliver(fault)
    assert (ib.wrapper.tally.decodeFailures, ib.wrapper.tally.unknownMessages) == counted
    with pytest.raises(GatewayFault, match=said):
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


def test_a_bug_in_building_the_frames_for_a_client_is_a_fault_too(bench):
    """The other half of the simulation: not what it does with a request, but what it
    sends. A builder that raises is recorded, and nothing of it reaches the loop."""
    bench.expect_fault = True
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway._execution_frames = lambda *args, **kwargs: 1 / 0      # the delivery side is broken
    assert bench.gateway.fill(bench.held(resting)) == 40
    bench.loop.settle()
    assert ib.isConnected() and bench.gateway.truth(X.conid) == 60       # the fill itself happened
    assert resting.fills == []                                           # ... and its report never left
    with pytest.raises(GatewayFault, match='building frames for session 1: ZeroDivisionError'):
        bench.gateway.check(ib)


def test_a_client_that_does_not_follow_the_protocol_is_a_fault(bench):
    """Three ways, none of which the real client takes: a request before the API has started,
    StartApi a second time, and a client that requires a newer server than the one modelled."""
    bench.expect_fault = True
    gateway = bench.gateway
    early = bench.raw()
    early.hello()
    early.send(OUT.REQ_POSITIONS)                                # no StartApi yet
    bench.loop.settle()
    assert gateway.faults == ['session 1: REQ_POSITIONS before the API started']
    assert bench.since(0) == ['HANDSHAKE'] and gateway.session is None       # it was not answered
    del gateway.faults[:]

    ib = bench.connect()
    ib.client.startApi()                                         # a second StartApi on a started session
    bench.loop.settle()
    assert gateway.faults == ['session 2: StartApi a second time'] and ib.isConnected()
    del gateway.faults[:]

    newer = bench.raw()
    newer.hello('v999..1000')
    bench.loop.settle()
    assert gateway.faults == ['the client requires server version 999 or newer; this gateway models 228']
    with pytest.raises(GatewayFault, match='requires server version 999'):
        gateway.check(ib)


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


def test_a_connection_that_was_refused_is_nobodys_session(bench):
    """What the specification is told a client "was last told as its position" has to be what
    that client's own cache holds. The first version read the NEWEST connection, and a
    connection refused with 326 is one: with the trader connected and holding 100, a second
    process trying its client id turned ``reported`` into 0, a "position report behind"
    that was not there."""
    ib = bench.connect()
    gateway = bench.gateway
    assert gateway.reported(X.conid) == 100
    with pytest.raises(ConnectionError, match='326'):
        bench.loop.run(IB().connectAsync(HOST, PORT, clientId=CLIENT))
    refused = gateway.sessions[-1]
    assert (refused.number, refused.started, refused.closed, refused.reported) == (2, False, True, {})
    assert ib.isConnected() and [p.position for p in ib.positions()] == [Decimal('100')]
    assert gateway.reported(X.conid) == 100                      # what the connected client holds
    assert gateway.session is gateway.sessions[0] and gateway.session_of(CLIENT) is gateway.sessions[0]
    assert gateway.reported(X.conid, refused) == 0               # asked about by name: it was told nothing


def test_a_client_that_has_been_told_nothing_has_been_told_zero(bench):
    """Its positions request went unanswered. Its cache is empty, and that is what
    ``reported`` says, whatever the broker holds: the default is zero, never the truth."""
    bench.gateway.answers['positions'] = False
    ib = bench.connect()                                         # ib_async gives up on the request and carries on
    assert ib.isConnected() and ib.positions() == [] and ib.wrapper.tally.requestsTimedOut == 1
    assert (bench.gateway.truth(X.conid), bench.gateway.reported(X.conid)) == (100, 0)
    assert bench.gateway.reported(Y.conid) == 0 and bench.gateway.session.reported == {}


def test_with_two_clients_the_caller_says_whose_view_it_wants(bench):
    """``reported`` is per client. A second client that refreshes its positions has not told
    the first one anything."""
    trader, gateway = bench.connect(), bench.gateway
    gateway.disposition = POSITION_HELD
    other = bench.connect(client_id=CLIENT + 1)
    selling = bench.place(trader, 'SELL', 40)
    gateway.fill(bench.held(selling))
    bench.loop.advance(1.0)
    other.client.cancelPositions()                               # the other client stops following positions ...
    bench.loop.settle()
    assert gateway.report_positions()                            # ... and misses the report
    bench.loop.settle()
    assert [p.position for p in trader.positions()] == [Decimal('60')]
    assert [p.position for p in other.positions()] == [Decimal('100')]
    assert (gateway.reported(X.conid, CLIENT), gateway.reported(X.conid, CLIENT + 1)) == (60, 100)
    with pytest.raises(ValueError, match=r'clients \[7, 8\] have each had a session'):
        gateway.reported(X.conid)                                # "the client" would be a guess
    assert gateway.session_of(CLIENT + 1).client_id == CLIENT + 1 and gateway.session_of(99) is None
    assert gateway.reported(X.conid, 99) == 0                    # a client that never connected was told nothing


def test_a_session_is_stamped_with_the_instants_it_started_and_closed(bench):
    """What "the link was down at some instant of the call" needs: when each session started
    and ended, in the world's time."""
    gateway, loop = bench.gateway, bench.loop
    assert not gateway.up_throughout(0.0)                        # nobody has connected yet
    loop.advance(1.0)
    bench.connect()
    first = gateway.session
    assert (first.connected_at, first.started_at, first.closed_at) == (1.0, 1.0, None)
    loop.advance(2.0)
    assert gateway.up_throughout(1.0) and gateway.up_throughout(2.5, CLIENT)
    assert not gateway.up_throughout(0.5)                        # it was not up yet at 0.5 s
    gateway.drop()
    loop.advance(0.5)
    assert first.closed_at == 3.0 and not gateway.up_throughout(1.0)
    bench.connect()
    second = gateway.session
    assert second is not first and (second.started_at, second.closed_at) == (3.5, None)
    loop.advance(1.0)
    assert gateway.up_throughout(3.5) and not gateway.up_throughout(3.25)    # down between 3.0 s and 3.5 s
    assert not gateway.up_throughout(3.5, CLIENT + 1)


def test_the_three_ways_a_connection_ends_each_tell_the_client_what_a_socket_would(bench):
    """A dropped socket is an ERROR to the client (``ConnectionResetError``); the far end
    closing, and the client hanging up, are not. Only the hang-up is something the gateway
    has to be told."""
    from ib_async._pb import StartApiRequest_pb2
    gateway = bench.gateway
    ib = bench.connect()                                         # client 7 is in use
    dropped, refused, hung_up = bench.raw(), bench.raw(), bench.raw()
    assert all(isinstance(client.transport, MemoryTransport) for client in (dropped, refused, hung_up))
    _first, second, third, fourth = gateway.sessions
    assert gateway.drop(second) and not gateway.drop(second)     # the network dies under one
    refused.hello()                                              # one is turned away: 326, then a clean close
    refused.send(OUT.START_API, StartApiRequest_pb2.StartApiRequest(clientId=CLIENT).SerializeToString())
    hung_up.transport.close()                                    # and one hangs up by itself
    bench.loop.settle()
    assert [type(error) for error in dropped.lost] == [ConnectionResetError]
    assert refused.lost == [None] and hung_up.lost == [None]
    assert (second.closed, third.closed, fourth.closed) == (True, True, True)
    assert not third.started and ib.isConnected()
    hung_up.transport.write(b'API\x00')                          # a write into a closed socket goes nowhere
    bench.loop.settle()
    assert gateway.faults == [] and hung_up.transport.is_closing()


def test_a_client_that_hangs_up_frees_its_client_id(bench):
    """``Trader.shutdown()`` followed by a new ``Trader`` under the same client id: if the
    gateway never heard the hang-up, the second one is refused with 326."""
    ib, gateway = bench.connect(), bench.gateway
    resting = bench.limit(ib, quantity=40)
    ib.disconnect()
    bench.loop.settle()
    assert not gateway.session_up and gateway.session.closed_at == 0.0
    assert bench.held(resting).live                              # the order is the broker's, not the socket's
    again = bench.connect()                                      # the same client id
    assert again.isConnected() and gateway.session.number == 2
    assert [trade.order.orderId for trade in again.openTrades()] == [resting.order.orderId]


def test_ib_asyncs_registry_is_put_back_when_the_block_ends():
    """``client_on_virtual_time`` replaces a name inside ib_async. Left in place, every ``IB``
    built afterwards in the process (other tests, on a real loop) would time its abandoned
    requests on a virtual clock that no longer exists."""
    import ib_async.wrapper as wrapper
    real = wrapper.RequestRegistry
    with virtual_loop() as loop:
        with wire.client_on_virtual_time(loop):
            assert wrapper.RequestRegistry is not real
            assert IB().wrapper.requests.clock == loop.time
        assert wrapper.RequestRegistry is real
        assert IB().wrapper.requests.clock is time.monotonic
        with pytest.raises(RuntimeError):                        # ... and also when the block ends badly
            with wire.client_on_virtual_time(loop):
                raise RuntimeError('the test inside failed')
        assert wrapper.RequestRegistry is real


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
    was_staged, was_resting = bench.held(staged), bench.held(resting)
    ids = bench.gateway.orders
    bench.gateway.restart()
    bench.loop.settle()
    assert bench.gateway.orders is ids                           # forgotten in place: whoever holds the table sees it
    assert was_staged.state == 'CANCELLED'                       # it lived only in the gateway
    assert was_resting.live and bench.gateway.listening
    # The new gateway knows the working order under its id, and has no id for what is gone.
    assert bench.gateway.orders == {was_resting.key: was_resting}
    assert bench.gateway.book == [was_resting, was_staged]       # the broker's record of both is intact


@models('ids.restart-reissues')
def test_after_a_gateway_restart_an_order_id_issued_again_names_a_new_order(bench):
    """Measured, 2026-11-14 (docs/AUDIT_2026-11-14.md B1.14, CLAUDE.md): a recreated gateway
    re-issued 1946 and 1950-1952 the same day, and MMR reused them. The orders placed under
    the re-issued ids were ACCEPTED: their final statuses were recorded, and "a proposal's
    stored order_ids now also name a different broker order".

    So here: the client takes the next id it believes is free, it is one it used that
    morning for an order that has since filled, and the broker takes the new order. The
    first version of this gateway refused it (103) and cited this incident for that."""
    ib = bench.connect()
    first, second = bench.limit(ib), bench.limit(ib)
    for trade in (first, second):
        bench.gateway.fill(bench.held(trade))
    bench.loop.settle()
    morning = bench.held(first)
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

    again.client.cancelOrder(second.order.orderId)               # the new gateway has no order under that id
    bench.loop.settle()
    assert bench.gateway.cancels[-1].outcome == 'refused:10147' and morning.state == 'FILLED'

    reissued = bench.limit(again, quantity=7, price=12)
    assert reissued.order.orderId == first.order.orderId         # an id used before the restart
    frame = bench.gateway.frames[-1]
    assert (frame.kind, frame.outcome) == ('new', 'accepted')
    assert reissued.orderStatus.status == 'Submitted' and bench.errors(reissued) == []
    afternoon = bench.held(reissued)
    # One API id, two broker orders: told apart by the broker's own identity, never by the id.
    assert afternoon is not morning and afternoon.key == morning.key
    assert afternoon.perm_id != morning.perm_id and reissued.order.permId == afternoon.perm_id
    assert (morning.state, morning.quantity, afternoon.state, afternoon.quantity) == (
        'FILLED', Decimal('40'), 'WORKING', Decimal('7'))
    assert bench.gateway.book == [morning, bench.gateway.book[1], afternoon]
    assert bench.gateway.fill(afternoon) == 7
    bench.loop.settle()
    assert reissued.orderStatus.status == 'Filled' and len(reissued.fills) == 1
    assert bench.gateway.truth(X.conid) == 13                    # 100 - 40 - 40 - 7: nothing of the morning was undone

    # The next session is told of all three orders, each once, and of every execution.
    bench.gateway.drop()
    bench.loop.settle()
    later = bench.connect()
    ended = sorted((trade.order.permId, trade.orderStatus.status) for trade in later.trades())
    assert ended == sorted((order.perm_id, 'Filled') for order in bench.gateway.book)
    assert sorted(fill.execution.shares for fill in later.fills()) == [Decimal('7'), Decimal('40'), Decimal('40')]


def test_after_a_gateway_restart_the_id_of_an_order_still_working_is_still_that_order(bench):
    """The other half: an order that is WORKING keeps its id across the restart. The real
    client is told of it and keeps clear of the id; a client that did not would be modifying
    the order, and a "modification" that names another side is not one (105): the first
    version turned a working SELL 40 @ 11 into a SELL 7 @ 9 on a BUY 7 @ 9."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40, price=11)
    held = bench.held(resting)
    bench.gateway.restart()
    bench.loop.settle()
    again = bench.connect()
    assert [trade.order.orderId for trade in again.openTrades()] == [resting.order.orderId]
    assert again.client.getReqId() > resting.order.orderId       # ib_async's own rule: an open order protects its id
    careless = bench.order('BUY', 7, 'LMT', lmtPrice=Decimal('9'))
    again.client.placeOrder(resting.order.orderId, bench.contract(), careless)    # the raw wire, under that id
    bench.loop.settle()
    frame = bench.gateway.frames[-1]
    assert (frame.kind, frame.outcome) == ('modify', 'rejected:105')
    assert (held.action, held.quantity, held.limit, held.live) == ('SELL', Decimal('40'), 11.0, True)
    assert bench.gateway.book == [held]


def test_an_attached_order_belongs_to_its_entry_not_to_whatever_its_entrys_id_names_later(bench):
    """An entry fills and its legs work on. After a gateway restart the entry's id is free
    again (the entry has ended); the legs' ids are not. An order that arrives under the
    entry's old id is a stranger to the legs: cancelling it does not take them with it, and
    what they may trade is still what THEIR entry filled. Attachment is to an order, not to
    a number."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    gateway.fill(bench.held(entry))
    loop.settle()
    morning, legs = bench.held(entry), [bench.held(target), bench.held(stop)]
    gateway.restart()
    loop.settle()
    again = bench.connect()
    again.client.placeOrder(entry.order.orderId, bench.contract(),
                            bench.order('SELL', 5, 'LMT', lmtPrice=Decimal('12')))
    loop.settle()
    stranger = gateway.orders[(CLIENT, entry.order.orderId)]
    assert stranger is not morning and gateway.frames[-1].kind == 'new' and stranger.live
    assert gateway.children(stranger) == [] and gateway.children(morning) == legs
    assert all(leg.parent is morning for leg in legs)
    assert [gateway.fillable(leg) for leg in legs] == [Decimal('100'), Decimal('100')]
    again.client.cancelOrder(entry.order.orderId)                # cancels the stranger, and only the stranger
    loop.settle()
    assert stranger.state == 'CANCELLED' and all(leg.live for leg in legs)
    assert gateway.fill(legs[1]) == 100 and legs[0].state == 'CANCELLED'      # still each other's alternative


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
def test_an_order_under_the_id_of_one_that_has_ended_is_refused_while_the_gateway_has_not_restarted(bench):
    """Not measured (UNVERIFIED.md): IBKR documents 103 "Duplicate order id" for an id the
    running gateway has already seen. After a gateway RESTART the same id is taken as a new
    order; that one is measured, and is the test of ``ids.restart-reissues``."""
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
    assert len(bench.gateway.book) == 1 and bench.gateway.truth(X.conid) == 60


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


def test_an_order_that_another_clients_order_ended_is_news_for_its_own_client(bench):
    """One cancels all, across two clients of one account. Whichever way the first order ends,
    the news about the second goes to the client that owns it: its status, and the 202."""
    gateway, loop = bench.gateway, bench.loop
    one, two = bench.connect(), bench.connect(client_id=CLIENT + 1)
    for ending in ('cancel', 'fill'):
        group = f'exit-{ending}'
        mine = bench.limit(one, quantity=10, price=11, ocaGroup=group, ocaType=1)
        theirs = bench.place(two, 'SELL', 10, 'STP', auxPrice=Decimal('8'), ocaGroup=group, ocaType=1)
        if ending == 'cancel':
            one.cancelOrder(mine.order)
        else:
            gateway.fill(bench.held(mine))
        loop.settle()
        assert mine.orderStatus.status == ('Cancelled' if ending == 'cancel' else 'Filled'), ending
        assert theirs.orderStatus.status == 'Cancelled', ending
        assert bench.held(theirs).state == 'CANCELLED' and bench.held(theirs).end_told, ending
    # Each client heard of its own orders only: one 202 for the first client's own cancel, and
    # one for each of the second client's two orders.
    assert one.wrapper.tally.errors == {202: 1} and two.wrapper.tally.errors == {202: 2}
    client_of = {session.number: session.client_id for session in gateway.sessions}
    misdirected = [(session, message.clientId, message.orderId)
                   for _at, way, session, name, message in gateway.transcript
                   if way == '<' and name == 'ORDER_STATUS' and message.clientId != client_of[session]]
    assert misdirected == []
    assert gateway.live_orders() == [] and gateway.truth(X.conid) == 90


@models('order.rejected-on-arrival')
def test_an_armed_rejection_lands_inside_the_call_and_takes_the_attached_orders_with_it(bench):
    ib = bench.connect()
    gateway = bench.gateway
    gateway.disposition = ACK_HELD                               # the rejection does not wait for an acknowledgement
    seen = []
    gateway.on_frame = lambda frame, order: seen.append((frame.order_id, frame.outcome))
    assert gateway.reject_next(201)
    rejected = bench.limit(ib)
    assert rejected.orderStatus.status == 'Cancelled' and bench.errors(rejected) == [201]
    assert bench.held(rejected).state == 'REJECTED' and bench.held(rejected).end_told
    assert bench.loop.elapsed() == 0.0
    # The frame says what the broker did with it, and says so to whoever watches frames arrive.
    frame = gateway.frames[-1]
    assert frame.outcome == 'rejected:201' and frame.describe().endswith('-> rejected:201')
    assert seen == [(rejected.order.orderId, 'rejected:201')]
    accepted = bench.limit(ib)                                   # one-shot: the next order is accepted
    assert bench.held(accepted).live and gateway.frames[-1].outcome == 'accepted'
    gateway.reject_next(321)
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    assert [bench.errors(trade) for trade in (entry, target, stop)] == [[321], [202], [2109, 202]]
    assert [trade.orderStatus.status for trade in (entry, target, stop)] == ['Cancelled'] * 3
    assert [frame.outcome for frame in gateway.frames[-3:]] == ['rejected:321', 'cancelled:202', 'cancelled:202']
    assert gateway.live_orders() == [bench.held(accepted)]
    assert [frame.order_id for frame in gateway.frames if frame.outcome == 'accepted'] == [accepted.order.orderId]


def test_a_margin_preview_does_not_use_up_an_armed_rejection(bench):
    """Production previews the margin of every opening order before it places it. If the
    preview consumed the armed rejection, ``reject-next`` could never reject an order that
    was actually sent."""
    ib = bench.connect()
    bench.gateway.reject_next(201)
    state = bench.loop.run(ib.whatIfOrderAsync(bench.contract(), bench.order('BUY', 10)))
    assert float(state.initMarginChange) == 25.0                 # the preview is answered as usual
    assert bench.gateway.frames[-1].outcome == 'answered'
    rejected = bench.place(ib, 'BUY', 10)
    assert rejected.orderStatus.status == 'Cancelled' and bench.errors(rejected)[-1] == 201
    assert bench.gateway.frames[-1].outcome == 'rejected:201' and bench.gateway.live_orders() == []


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


@models('modify.another-order-105')
def test_a_modification_that_names_another_side_or_another_instrument_is_refused_105(bench):
    """Not measured (UNVERIFIED.md). What matters to the model is what is NOT done: the
    order keeps its side, its instrument and its terms."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40, price=11)
    held = bench.held(resting)
    for contract, order in (
            (bench.contract(), bench.order('BUY', 40, 'LMT', lmtPrice=Decimal('11'))),         # the other side
            (bench.contract(Y), bench.order('SELL', 40, 'LMT', lmtPrice=Decimal('11')))):      # another instrument
        ib.client.placeOrder(resting.order.orderId, contract, order)
        bench.loop.settle()
        frame = bench.gateway.frames[-1]
        assert (frame.kind, frame.outcome) == ('modify', 'rejected:105')
        assert (held.action, held.conid, held.quantity, held.limit) == ('SELL', X.conid, Decimal('40'), 11.0)
        assert held.live and bench.gateway.fillable(held) == 40
    # To ib_async 105 is a warning: its marker on the trade, which it still counts as live. It is.
    assert ib.wrapper.tally.warnings.get(105) == 2 and not ib.wrapper.tally.errors
    assert resting.orderStatus.status == 'ValidationError' and not resting.isDone()
    assert bench.gateway.book == [held]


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
    bench.gateway.tag = 'step-7'
    ib.cancelOrder(resting.order)
    bench.loop.advance(30.0)
    held = bench.held(resting)
    assert resting.orderStatus.status == 'PendingCancel' and not resting.isDone()
    assert held.live and held.cancel_requested and bench.gateway.fillable(held) == 40
    requested = [(cancel.order_id, cancel.outcome, cancel.tag) for cancel in bench.gateway.cancels]
    assert requested == [(resting.order.orderId, 'requested', 'step-7')]
    refreshed = bench.loop.run(ib.reqAllOpenOrdersAsync())       # the broker says so too
    assert [trade.orderStatus.status for trade in refreshed] == ['PendingCancel']
    assert bench.gateway.confirm_cancel(held)
    bench.loop.settle()
    assert resting.orderStatus.status == 'Cancelled' and not bench.gateway.confirm_cancel(held)

    # A confirmation that comes before the broker's usual 0.3 s IS the answer to the request.
    # When the 0.3 s have passed there is nothing left to answer: no second reply, no 10148.
    bench.gateway.disposition = CANCEL_LATE
    another = bench.limit(ib, quantity=10)
    ib.cancelOrder(another.order)
    bench.loop.advance(0.1)
    assert bench.gateway.confirm_cancel(bench.held(another))
    bench.loop.settle()
    assert another.orderStatus.status == 'Cancelled'
    mark = len(bench.gateway.transcript)
    bench.loop.advance(1.0)
    assert bench.gateway.transcript[mark:] == [] and ib.wrapper.tally.errors == {202: 2}


def test_a_cancel_the_broker_was_asked_for_is_carried_out_whoever_is_still_listening():
    """The request reached the broker; the socket died during the 0.3 s it takes. "A dropped
    socket changes nothing at the broker" cuts both ways: the order is cancelled when the
    request falls due, and only the NEWS of it is lost. In the first version the cancellation
    lived inside the function that built its confirmation frames, which never ran for a
    session that was gone: the order worked on for ever, fillable, and every later session
    was told it was PendingCancel."""
    for drop in (False, True):
        with a_world() as world:
            ib, gateway, loop = world.connect(), world.gateway, world.loop
            resting = world.limit(ib, quantity=40)
            held = world.held(resting)
            gateway.disposition = CANCEL_LATE
            ib.cancelOrder(resting.order)
            loop.advance(0.1)
            assert gateway.cancels[-1].outcome == 'requested' and held.live      # the broker has the request
            if drop:
                assert gateway.drop()
            loop.advance(0.15)
            assert held.live and gateway.fillable(held) == 40    # 0.25 s: still at the market
            loop.advance(0.1)
            assert (held.state, held.live, gateway.fillable(held)) == ('CANCELLED', False, Decimal('0')), drop
            assert gateway.fill(held) == 0 and gateway.truth(X.conid) == 100
            if not drop:
                assert resting.orderStatus.status == 'Cancelled' and held.end_told
                continue
            assert not held.end_told                             # nobody was there to be told
            assert 'events.while-disconnected' in gateway.unverified_exercised()
            mark = len(gateway.transcript)
            again = world.connect()
            assert again.openTrades() == []                      # the next session learns it once, from its sync
            assert [trade.orderStatus.status for trade in again.trades()] == ['Cancelled']
            assert held.end_told and 'ORDER_STATUS' not in world.since(mark)


def test_a_cancellation_that_falls_due_after_its_client_came_back_is_news_for_the_new_session(bench):
    """The request was made on one connection; the broker gets to it when the client is on
    its next. That session saw the order still working in its sync (its cancel outstanding),
    and is told of the cancellation as it happens: it is not old news, it has only just
    become true."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    resting = bench.limit(ib, quantity=40)
    held = bench.held(resting)
    gateway.disposition = CANCEL_LATE
    ib.cancelOrder(resting.order)                                # the broker will get to it at 0.3 s
    loop.advance(0.1)
    gateway.drop()
    loop.settle()
    again = bench.connect()                                      # back at 0.1 s
    survivor, = again.openTrades()
    assert survivor.orderStatus.status == 'PendingCancel' and held.live and not held.end_told
    loop.advance(0.25)
    assert held.state == 'CANCELLED' and held.end_told
    assert survivor.orderStatus.status == 'Cancelled' and again.wrapper.tally.errors == {202: 1}
    assert again.openTrades() == []


def test_what_the_broker_does_has_happened_when_the_event_returns(bench):
    """``confirm_cancel`` is the broker cancelling an order, as ``fill`` is the market trading
    one: the book has changed at the call. A socket that drops before the loop next runs
    loses the news and nothing else."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    resting, standing = bench.limit(ib, quantity=40), bench.limit(ib, quantity=10, price=12)
    held = bench.held(resting)
    assert gateway.confirm_cancel(held)
    assert not held.live and gateway.live_orders() == [bench.held(standing)]     # at once ...
    assert resting.orderStatus.status == 'Submitted' and not held.end_told       # ... and the news has not left yet
    gateway.drop()                                               # it never will
    loop.advance(5.0)
    assert held.state == 'CANCELLED' and not held.end_told and not gateway.confirm_cancel(held)
    assert bench.held(standing).live


def test_an_acknowledgement_with_nobody_to_hear_it_does_not_apply(bench):
    """An acknowledgement is news and nothing else. With the order's client gone there is
    nothing to deliver and nothing to record, and the event says so."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    gateway.disposition = ACK_HELD
    unheard = bench.limit(ib)
    held = bench.held(unheard)
    gateway.drop()
    loop.settle()
    assert not gateway.acknowledge(held) and not held.acknowledged and held.live
    bench.connect()                                              # its next session hears of the order from its own sync
    assert held.acknowledged and not gateway.acknowledge(held)


@models('cancel.confirmed-202')
def test_a_confirmed_cancel_is_a_cancelled_status_and_error_202(bench):
    """Recorded in the severity table (trader/listeners/ib_informational.py): 202, order
    cancelled, "IB reports a requested cancel as an error"."""
    ib = bench.connect()
    resting = bench.limit(ib, quantity=40)
    bench.gateway.fill(bench.held(resting), 15)
    ib.cancelOrder(resting.order)
    # Even a prompt broker has only been ASKED when the call returns: the order is still working.
    assert bench.held(resting).cancel_requested and bench.held(resting).live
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
    assert bench.gateway.fill(held, 15) == 15

    # Asked again, refused again, asked a third time: each request has its own 0.3 s, and
    # nothing left over from a request the broker refused confirms a later one early.
    started = bench.loop.time()
    ib.cancelOrder(resting.order)                                # due at 0.3 s
    bench.loop.advance(0.1)
    assert bench.gateway.refuse_cancel(held)                     # refused at 0.1 s
    bench.loop.advance(0.1)
    ib.cancelOrder(resting.order)                                # asked at 0.2 s: due at 0.5 s
    bench.loop.advance(0.15)
    assert held.live and held.cancel_requested                   # 0.35 s: the refused request did not come true
    bench.loop.advance(0.2)
    assert bench.loop.time() == pytest.approx(started + 0.55)
    assert held.state == 'CANCELLED' and resting.orderStatus.status == 'Cancelled'
    assert resting.orderStatus.filled == Decimal('15') and bench.gateway.truth(X.conid) == 85


@models('cancel.global')
def test_a_global_cancel_is_a_cancel_request_for_every_working_order(bench):
    ib = bench.connect()
    trades = [bench.limit(ib, quantity=10, price=11 + index) for index in range(3)]
    bench.gateway.tag = 'step-9'
    ib.reqGlobalCancel()
    bench.loop.settle()
    assert [trade.orderStatus.status for trade in trades] == ['Cancelled'] * 3
    assert [(cancel.order_id, cancel.outcome, cancel.tag) for cancel in bench.gateway.cancels] == [
        (None, 'global', 'step-9')]
    assert bench.gateway.live_orders() == []


def test_a_global_cancel_reaches_every_clients_orders_connected_or_not(bench):
    """It is a cancel request for every working order of the ACCOUNT. Each one is carried
    out when it falls due; each client that is connected is told of its own; and the order
    of a client that is away is cancelled all the same (the first version left it working
    for ever, with a cancel "requested")."""
    gateway, loop = bench.gateway, bench.loop
    trader, other, away = bench.connect(), bench.connect(client_id=CLIENT + 1), bench.connect(client_id=CLIENT + 2)
    mine, theirs = bench.limit(trader, quantity=10), bench.limit(other, quantity=20)
    absent = bench.limit(away, quantity=30)
    held = [bench.held(trade) for trade in (mine, theirs, absent)]
    assert gateway.drop(gateway.session_of(CLIENT + 2))          # the third client goes away
    loop.settle()
    gateway.disposition = CANCEL_LATE
    trader.reqGlobalCancel()
    loop.advance(0.25)
    assert all(order.live and order.cancel_requested for order in held)
    assert [trade.orderStatus.status for trade in (mine, theirs)] == ['Submitted', 'Submitted']
    loop.advance(0.1)
    assert gateway.live_orders() == [] and [order.state for order in held] == ['CANCELLED'] * 3
    assert [trade.orderStatus.status for trade in (mine, theirs)] == ['Cancelled', 'Cancelled']
    assert [order.end_told for order in held] == [True, True, False]     # the absent client has not heard
    assert trader.wrapper.tally.errors == {202: 1} and other.wrapper.tally.errors == {202: 1}
    assert [(cancel.client_id, cancel.order_id, cancel.outcome) for cancel in gateway.cancels] == [
        (CLIENT, None, 'global')]


@models('events.while-disconnected')
def test_the_broker_cancels_an_order_while_nobody_is_connected(bench):
    """Not measured (UNVERIFIED.md). The next session finds the order gone from the open
    orders and among the completed ones; nothing is replayed to it as an event."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    resting = bench.limit(ib, quantity=40)
    held = bench.held(resting)
    gateway.drop()
    loop.settle()
    assert gateway.confirm_cancel(held) and not gateway.confirm_cancel(held)
    assert (held.state, held.live, held.end_told) == ('CANCELLED', False, False)
    again = IB()
    bench.clients.append(again)
    events = []
    again.orderStatusEvent += lambda trade: events.append(trade.orderStatus.status)
    again.cancelOrderEvent += lambda trade: events.append('cancelled')
    bench.loop.run(again.connectAsync(HOST, PORT, clientId=CLIENT))
    assert again.openTrades() == [] and events == []
    assert [trade.orderStatus.status for trade in again.trades()] == ['Cancelled']
    assert held.end_told                                         # by the completed-orders answer


def test_fill_on_cancel_is_armed_for_one_cancel_only(bench):
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    first, second = bench.limit(ib, quantity=10), bench.limit(ib, quantity=20)
    gateway.disposition = CANCEL_LATE
    assert gateway.fill_on_cancel(after=0.2)
    ib.cancelOrder(first.order)
    loop.advance(1.0)
    ib.cancelOrder(second.order)
    loop.advance(1.0)
    assert (first.orderStatus.status, second.orderStatus.status) == ('Filled', 'Cancelled')
    assert gateway.truth(X.conid) == 90
    assert not gateway.fill_on_cancel(bench.held(second))        # an order that has ended cannot be armed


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


@models('positions.trail-executions')
def test_a_positions_request_inside_the_lag_is_answered_with_the_position_as_it_was(bench):
    """Measured, 2026-12-09, paper, ASX (CLAUDE.md; trader/strategy/auto_executor.py,
    ``_confirmed_absent``): 3 BHP bought, the fill applied, and 0.38 s later a complete
    position read did not list BHP. That read was not a cache: it was a FRESH positions round
    trip, and the executor "re-read to be sure" with a second one. "Even a fresh, complete
    read does not list the instrument yet."

    So what the broker shows as a position trails the execution for a request exactly as it
    does for a report. The first version answered a request with the truth, which is the
    one thing the measurement rules out, and made that incident impossible in its world."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    gateway.disposition = POSITION_LATE
    bought = bench.place(ib, 'BUY', 3, contract=bench.contract(Y))
    gateway.fill(bench.held(bought))
    loop.advance(0.38)
    assert bought.orderStatus.status == 'Filled' and len(bought.fills) == 1      # the fill has been applied
    before = loop.time()
    for _reading in ('the read', 'the re-read to be sure'):
        fresh = loop.run(ib.reqPositionsAsync())
        assert [(p.contract.conId, p.position) for p in fresh] == [(X.conid, Decimal('100'))]    # complete, and no Y
    assert loop.time() == before                                 # both were answered at once: not a timeout
    assert (gateway.truth(Y.conid), gateway.booked(Y.conid), gateway.reported(Y.conid)) == (3, 0, 0)
    loop.advance(0.2)                                            # past the 0.5 s by which the broker shows it
    assert (gateway.booked(Y.conid), gateway.reported(Y.conid)) == (3, 3)
    assert sorted((p.contract.conId, p.position) for p in ib.positions()) == [(X.conid, 100), (Y.conid, 3)]
    assert sorted((p.contract.conId, p.position) for p in loop.run(ib.reqPositionsAsync())) == [
        (X.conid, 100), (Y.conid, 3)]


@pytest.mark.parametrize('name', ['position-late', 'position-held'])
def test_a_positions_request_between_a_closing_fill_and_its_position_report(name):
    """The client's own cache and ``reported`` are the same thing at every instant, and a
    report that was only late, or held, still arrives.

    The first version answered this request with the truth and left a closed position OUT
    of the answer (a positions answer lists what is not zero) while recording it as
    reported. The client kept 100; ``reported`` said 0; the report that was owed then found
    "nothing changed" and was never sent. On the real Trader that was a flat book read as
    long 100 for good after one ``execution_snapshot``, and a SELL going out as an exit with
    no preview: a verdict with no cause in the world."""
    with a_world() as world:
        ib, gateway, loop = world.connect(), world.gateway, world.loop

        def cached() -> Decimal:
            return {p.contract.conId: p.position for p in ib.positions()}.get(X.conid, Decimal(0))

        gateway.disposition = DISPOSITIONS[name]
        closing = world.place(ib, 'SELL', 100)
        gateway.fill(world.held(closing))                        # the broker is flat ...
        loop.advance(0.1)                                        # ... and does not show it yet
        rows = []
        ib.positionEvent += lambda position: rows.append(position.position)
        fresh = loop.run(ib.reqPositionsAsync())                 # production's fresh read (execution_snapshot, resize)
        assert [p.position for p in fresh] == [Decimal('100')]   # what the broker shows: the position as it was
        assert cached() == gateway.reported(X.conid) == gateway.booked(X.conid) == 100
        assert gateway.truth(X.conid) == 0
        loop.advance(5.0)
        if name == 'position-held':
            assert cached() == gateway.reported(X.conid) == 100  # held: the broker still shows 100
            assert gateway.report_positions() and not gateway.report_positions()
            assert gateway.booked(X.conid) == 0 and cached() == 100      # shown at the call; the report is on its way
            loop.settle()
        assert cached() == gateway.reported(X.conid) == gateway.booked(X.conid) == gateway.truth(X.conid) == 0
        assert rows == [Decimal('100'), Decimal('0')]            # the answer's row, then the report that was owed
        assert loop.run(ib.reqPositionsAsync()) == []            # now a fresh read is empty
        sent = [message.position for _at, way, _session, name_, message in gateway.transcript
                if way == '<' and name_ == 'POSITION' and message.contract.conId == X.conid]
        assert sent == ['100', '100', '0']                       # the sync, the answer inside the lag, the report


def test_a_session_that_stopped_following_positions_is_brought_up_to_date_by_its_next_request(bench):
    """After ``cancelPositions`` a session gets no reports. If a position it was told about
    closes meanwhile, its next positions request has to SAY so, with a zero row: a row
    that is merely left out would leave 100 in the client's cache for ever. (A NEW session
    has been told nothing, and is told nothing of a flat instrument: that is the test of
    ``positions.nonzero-on-sync``.)"""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    ib.client.cancelPositions()
    loop.settle()
    mark = len(gateway.transcript)
    closing, bought = bench.place(ib, 'SELL', 100), bench.place(ib, 'BUY', 7, contract=bench.contract(Y))
    gateway.fill(bench.held(closing))
    gateway.fill(bench.held(bought))
    loop.advance(1.0)
    assert 'POSITION' not in bench.since(mark)                   # nothing was reported to it
    assert [(p.contract.conId, p.position) for p in ib.positions()] == [(X.conid, Decimal('100'))]
    assert (gateway.reported(X.conid), gateway.reported(Y.conid)) == (100, 0)        # ... and the model says so
    assert (gateway.booked(X.conid), gateway.booked(Y.conid)) == (0, 7)
    fresh = loop.run(ib.reqPositionsAsync())
    assert sorted((p.contract.conId, p.position) for p in fresh) == [(X.conid, 0), (Y.conid, 7)]
    assert [(p.contract.conId, p.position) for p in ib.positions()] == [(Y.conid, Decimal('7'))]
    assert (gateway.reported(X.conid), gateway.reported(Y.conid)) == (0, 7)
    more = bench.place(ib, 'BUY', 1, contract=bench.contract(Y))                     # it follows positions again
    gateway.fill(bench.held(more))
    loop.settle()
    assert [p.position for p in ib.positions()] == [Decimal('8')]
    # Asked once more, the flat instrument is not listed again: it has been told.
    assert [(p.contract.conId, p.position) for p in loop.run(ib.reqPositionsAsync())] == [(Y.conid, Decimal('8'))]


def test_a_position_can_only_be_seeded_before_any_client_has_connected(bench):
    """Seeding changes the truth behind everybody's back. Once a session has been told a
    position, or anything has traded, it would open a gap between the broker and what the
    client was told that no report ever closes."""
    gateway = bench.gateway
    gateway.seed_position(Y.conid, 5)                            # nobody has connected yet
    assert gateway.truth(Y.conid) == gateway.booked(Y.conid) == 5 and gateway.history[Y.conid] == [Decimal('5')]
    ib = bench.connect()
    with pytest.raises(ValueError, match='before any client has connected'):
        gateway.seed_position(Y.conid, 6)
    assert gateway.truth(Y.conid) == 5
    assert sorted((p.contract.conId, p.position) for p in ib.positions()) == [(X.conid, 100), (Y.conid, 5)]
    ib.disconnect()                                              # ... and not after it has gone, either
    bench.loop.settle()
    with pytest.raises(ValueError, match='before any client has connected'):
        gateway.seed_position(Y.conid, 6)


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


def test_told_and_undelivered_are_per_instrument(bench):
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    gateway.disposition = Disposition('everything-held', execution=None, position=None)
    bought = bench.place(ib, 'BUY', 7, contract=bench.contract(Y))
    gateway.fill(bench.held(bought))
    loop.advance(1.0)
    assert (gateway.truth(Y.conid), gateway.told(Y.conid)) == (7, 0)
    assert (gateway.truth(X.conid), gateway.told(X.conid)) == (100, 100)     # a fill in Y says nothing about X
    assert gateway.undelivered(X.conid) == [] and len(gateway.undelivered(Y.conid)) == 1
    assert gateway.undelivered() == gateway.undelivered(Y.conid)


def test_execution_reports_never_overtake_each_other(bench):
    """The first fill's report takes 0.3 s, the second one's nothing. The second still
    arrives second: a client that heard them the other way round would hold, for a moment,
    a position that never was."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    one, two = bench.limit(ib, 'SELL', 30, 9), bench.limit(ib, 'BUY', 5, 11)
    heard, implied = [], []
    ib.execDetailsEvent += lambda trade, fill: (heard.append((round(loop.elapsed(), 3), fill.execution.shares)),
                                                implied.append(gateway.told(X.conid)))
    gateway.disposition = Disposition('first', execution=0.3, position=0.0)
    gateway.fill(bench.held(one))
    gateway.disposition = Disposition('second', execution=0.0, position=0.0)
    gateway.fill(bench.held(two))
    loop.advance(1.0)
    assert heard == [(0.3, Decimal('30')), (0.3, Decimal('5'))]
    assert implied == [Decimal('70'), Decimal('75')]             # 100, then 70, then 75: never 105


def test_held_execution_reports_are_delivered_oldest_first(bench):
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    one, two = bench.limit(ib, 'SELL', 30, 9), bench.limit(ib, 'BUY', 5, 11)
    heard = []
    ib.execDetailsEvent += lambda trade, fill: heard.append(fill.execution.shares)
    gateway.disposition = Disposition('everything-held', execution=None, position=None)
    gateway.fill(bench.held(one))
    gateway.fill(bench.held(two))
    loop.advance(1.0)
    assert heard == [] and gateway.report_executions() and not gateway.report_executions()
    loop.settle()
    assert heard == [Decimal('30'), Decimal('5')]


def test_a_report_that_was_held_says_everything_a_prompt_one_would(bench):
    """Not only the execution and its order's status: also the attached orders the fill woke,
    and the order it ended (the other leg). Left out, the client would go on believing in a
    leg the broker cancelled."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    entry, target, stop = bench.bracket(ib, 'BUY', 100)
    gateway.disposition = Disposition('execution-held', execution=None, position=0.0)
    gateway.fill(bench.held(entry))
    loop.advance(1.0)
    statuses = [trade.orderStatus.status for trade in (entry, target, stop)]
    assert statuses == ['Submitted', 'PreSubmitted', 'PreSubmitted']
    assert gateway.report_executions()
    loop.settle()
    assert [trade.orderStatus.status for trade in (entry, target, stop)] == ['Filled', 'Submitted', 'PreSubmitted']
    gateway.fill(bench.held(stop))                               # one leg fills: the broker cancels the other
    loop.advance(1.0)
    assert bench.held(target).state == 'CANCELLED' and not bench.held(target).end_told
    assert (stop.orderStatus.status, target.orderStatus.status) == ('PreSubmitted', 'Submitted')
    assert gateway.report_executions() and not gateway.report_executions()
    loop.settle()
    assert (stop.orderStatus.status, target.orderStatus.status) == ('Filled', 'Cancelled')
    assert bench.held(target).end_told and ib.openTrades() == []
    assert gateway.truth(X.conid) == 100 and not gateway.report_executions()


def test_an_execution_report_that_reached_nobody_can_still_be_delivered(bench):
    """Two ways a report reaches nobody: its session dropped while it was on its way, and the
    order filled with nobody connected at all. Either way the fill stays UNDELIVERED until
    its client is told: by its next session's executions answer or, where that request goes
    unanswered, by the broker reporting it after all. It is never marked as told on the way."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    in_flight, unattended = bench.limit(ib, quantity=10, price=11), bench.limit(ib, quantity=20, price=12)
    gateway.disposition = EXEC_LATE
    gateway.fill(bench.held(in_flight))                          # its report is due in 0.3 s
    loop.advance(0.1)
    gateway.drop()
    loop.advance(1.0)
    gateway.disposition = PROMPT
    gateway.fill(bench.held(unattended))                         # nobody is connected
    loop.advance(1.0)
    assert len(gateway.undelivered(X.conid)) == 2
    assert (gateway.truth(X.conid), gateway.told(X.conid)) == (70, 100)
    assert not gateway.report_executions()                       # still nobody to tell
    gateway.answers['executions'] = False                        # and the next session's sync does not ask successfully
    again = bench.connect()
    assert again.fills() == [] and gateway.told(X.conid) == 100
    heard = []
    again.execDetailsEvent += lambda trade, fill: heard.append(fill.execution.shares)
    assert gateway.report_executions() and not gateway.report_executions()
    loop.settle()
    assert heard == [Decimal('10'), Decimal('20')]               # oldest first
    assert gateway.undelivered() == [] and gateway.told(X.conid) == 70


def test_the_status_of_a_fill_is_owed_even_to_a_client_that_asked_for_its_executions(bench):
    """The execution report is held; meanwhile the client asks for its executions (production
    does, in its replay) and so learns of the fill. What it has still not been sent is the
    order's status. The first version considered the report delivered and never sent it: the
    broker's order was FILLED and the client's stayed Submitted, filled 0, for ever."""
    ib, gateway, loop = bench.connect(), bench.gateway, bench.loop
    resting = bench.limit(ib, quantity=40)
    held = bench.held(resting)
    gateway.disposition = Disposition('execution-held', execution=None, position=0.0)
    gateway.fill(held, 15)
    gateway.fill(held)
    loop.advance(1.0)
    assert len(loop.run(ib.reqExecutionsAsync())) == 2
    assert gateway.undelivered() == [] and gateway.told(X.conid) == 60       # it knows of both fills ...
    assert (resting.orderStatus.status, resting.orderStatus.filled) == ('Submitted', Decimal('0'))
    assert held.state == 'FILLED' and not held.end_told                      # ... and not that the order is done
    mark = len(gateway.transcript)
    assert gateway.report_executions() and not gateway.report_executions()
    loop.settle()
    # One status, the order's as it now is: not the executions again, and not one status per fill.
    assert bench.since(mark) == ['ORDER_STATUS']
    assert (resting.orderStatus.status, resting.orderStatus.filled) == ('Filled', Decimal('40'))
    assert held.end_told and len(resting.fills) == 2 and ib.openTrades() == []
    assert not gateway.report_executions()                       # nothing is owed any more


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
    # ib_async empties its position cache with the connection; ``reported`` goes on saying what
    # that session had been told when it ended.
    assert ib.positions() == [] and bench.gateway.reported(X.conid) == 90
    held = bench.held(resting)
    assert held.live and not held.cancel_requested and bench.gateway.fillable(held) == 40
    assert bench.gateway.fill(held, 15) == 15                    # the market does not wait for the client
    assert bench.gateway.truth(X.conid) == 75 and len(bench.gateway.undelivered()) == 1
    # Its next session is told all of it by its own sync: the fill, and the order as it now is.
    # Nothing is left for the broker to report afterwards.
    again = bench.connect()
    survivor, = again.openTrades()
    assert (survivor.orderStatus.status, survivor.orderStatus.filled) == ('Submitted', Decimal('15'))
    assert bench.gateway.undelivered() == [] and held.told_filled == Decimal('15')
    assert not bench.gateway.report_executions()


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

PINNED_LENGTH, PINNED_DIGEST = 149, '73d8f1a142b75d98b6a9dc9ad99297a836656589fbf615e7af8755f1e2a48c8e'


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
        again = world.connect()
        loop.advance(60.0)
        # Everything above is the script as it was first recorded (95 messages). What follows is
        # what the fix added: a positions request inside the lag, a cancel that is carried out
        # after its client has gone, and an order id that is issued a second time.
        gateway.disposition = POSITION_LATE
        closing = world.place(again, 'SELL', 10)
        gateway.fill(world.held(closing))
        loop.advance(0.1)
        loop.run(again.reqPositionsAsync())
        loop.advance(1.0)
        gateway.disposition = CANCEL_LATE
        leaving = world.limit(again, 'SELL', 5, 12)
        again.cancelOrder(leaving.order)
        loop.advance(0.1)
        gateway.restart()
        loop.advance(1.0)
        last = world.connect()
        world.limit(last, 'BUY', 3, 9)
        loop.advance(1.0)
    return gateway


def test_the_same_script_gives_the_same_transcript_and_the_digest_is_pinned():
    """Proof of determinism, not assumption: every message in both directions, with its
    virtual time, twice in one process and against a recorded digest (so also across
    processes and PYTHONHASHSEED values). Re-recording the digest is a reviewed act: it
    changes when the gateway's frames, or what ib_async puts on the wire, change."""
    first, second = _scripted_session(), _scripted_session()
    lines = first.transcript_lines()
    assert lines == second.transcript_lines()
    assert first.digest() == second.digest()
    # The first 95 messages are the script as it was first recorded, and their digest is the
    # one recorded then: the fix changed nothing that the client or the broker saw in them.
    assert hashlib.sha256('\n'.join(lines[:95]).encode()).hexdigest() == (
        '795e569b40700a43db14d78aac7c2c93f4521aea27a267cb164e449180d590a5')
    assert (len(lines), first.digest()) == (PINNED_LENGTH, PINNED_DIGEST)
    # ... and the part that was added did what it was written to exercise.
    assert {'positions.trail-executions', 'ids.restart-reissues', 'events.while-disconnected'} <= set(first.exercised)
    assert [frame.kind for frame in first.frames[-1:]] == ['new'] and first.frames[-1].order_id in {
        order.order_id for order in first.book[:-1]}


def test_ib_asyncs_request_pacing_spins_under_an_exact_clock_and_is_named_livelock(bench):
    """Why a World turns pacing off (``Client.MaxRequests = 0``): at exactly one interval
    after the oldest request the throttle finds nothing old enough to drop and re-arms
    itself for the instant it runs at. A real clock has always moved on; this one has not."""
    ib = bench.connect()
    bench.loop.SPIN_LIMIT = 5_000
    for _ in range(ib.client.MaxRequests + 5):
        ib.client.reqCurrentTime()
    # Nothing but the loop's own guard ends this spin: a pytest timeout does not (it raises
    # inside a callback, and the loop carries on). So that a broken guard FAILS this test
    # instead of hanging the suite, pacing is switched off from outside after twenty real
    # seconds; with the guard working that never happens.
    rescue = threading.Timer(20.0, setattr, (ib.client, 'MaxRequests', 0))
    rescue.start()
    try:
        with pytest.raises(Livelock):
            bench.loop.advance(5.0)
    finally:
        rescue.cancel()
        rescue.join()
    ib.client.MaxRequests = 0                                    # what the World does
    ib.client.sendMsg(None)
    bench.loop.advance(5.0)
    assert bench.loop.run(ib.reqCurrentTimeAsync())
