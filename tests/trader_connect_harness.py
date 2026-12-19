"""The connect harness: the REAL Trader, started the way ``trader_service`` starts it.

Until this harness existed ``Trader.__init__``, ``Trader.connect()``, ``Trader.shutdown()`` past
its fourth statement, ``connected_event`` past its coalescing guard, ``IBAIORx.shutdown`` and both
service entry points were executed by no test (verification plan, wave 2: G72, G95, G114). Every
deletion in them passed the suite: the account-pin call, the order in which the servers and the
gates are built, the trading-filter attach.

REAL in a stage:
    * the ``Container`` reading a ``trader.yaml`` on disk, and ``Trader.__init__``;
    * ``Trader.connect()`` and everything it builds: the stores (temporary DuckDB files),
      ``RiskLimits.load``, the ``RiskGate``, the on-disk ``ReloadingTradingFilter``, the
      ``OrderLifecycleTracker`` and its journal, the ``TradeExecutioner``, the ``TraderServiceApi``;
    * ``IBAIORx`` and the ``ib_async`` ``IB`` object it owns (handler preservation across the IB
      replacement, ``managedAccounts()``, ``disconnect()``, the request and stream registries);
    * the event loop: one loop, made current, driven synchronously, as ``trader_service.main``
      does. ``connect()`` is called with no loop running, exactly as in production.

NOT real, and recorded instead:
    * the socket to the gateway. ``IB.connect`` / ``IB.connectAsync`` are replaced for the
      duration of a stage: the IB object is driven to its API-ready state by ``tests/ib3_harness``
      and a scripted :class:`Gateway` answers, in IBKR's protobuf frames, the requests start-up
      makes - or stays silent on the ones a test names. Nothing here can open a socket;
    * the four ZMQ endpoint classes (RPC server, pubsub, message bus, strategy RPC client). The
      recorders check every constructor call against the real class's signature.

Nothing replaces the pin predicate, the gate, the filter or the tracker.

ALONE IN ITS PROCESS, as a service is. ib_async closes an ``IB`` object when the garbage collector
frees it (``IB.__del__``), and when an API-ready one closes it tells every ``ib_async.util.run`` of
the PROCESS (``util.globalErrorEvent``): the run is cancelled and raises ``ConnectionError('Socket
disconnect')``. ``Trader.connect()`` runs three awaitables through ``util.run``. Other test files
leave API-ready ``IB`` objects behind, and the cycle collector frees them at whatever allocation it
happens to run on - on 2026-12-11, once in a run of 109 files, inside a stage's ``connect()``, and
that start "lost its socket". A service process holds no connection but its own, so:
    * inside a stage, an ``IB`` object that the stage's gateway never accepted is freed WITHOUT
      ib_async's teardown (it is counted in ``Stage.kept_out`` when it was API-ready): nothing of
      an earlier test runs inside a stage;
    * a connection of the stage itself closes exactly as ib_async closes it;
    * ``Stage.close()`` disconnects every connection the stage made, so a stage leaves nothing
      behind for the tests that come after it.
``tests/test_trader_connect_harness.py`` holds the harness to all three.

The configuration directory is a sandbox (``trader.container.MMR_CONFIG_DIR``): nothing is read
from or written to ``~/.config/mmr``. The stage's ``trader.yaml`` is written at the sandbox's
DEFAULT path, which is how ``start_services.sh`` and the container launch the services (no
``--config``, no ``TRADER_CONFIG``).
"""
from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import signal
import struct
import threading
from typing import Any, Callable, Iterable, Optional

from ib_async import IB
from ib_async._pb import (
    CompletedOrdersEnd_pb2, Contract_pb2, Execution_pb2, ExecutionDetails_pb2, ExecutionDetailsEnd_pb2,
    ExecutionRequest_pb2, ManagedAccounts_pb2, OpenOrder_pb2, OpenOrdersEnd_pb2, Order_pb2, OrderState_pb2,
    OrderStatus_pb2, Position_pb2, PositionEnd_pb2,
)

import trader.container as container_module
import trader.trading.trading_runtime as trading_runtime
from ib3_harness import PROTOBUF_MSG_ID, make_ready, proto_frame
from trader.config import MMRConfig
from trader.container import Container
from trader.messaging.clientserver import MessageBusServer, MultithreadedTopicPubSub, RPCClient, RPCServer
from trader.trading.trading_runtime import Trader

PAPER_ACCOUNT, LIVE_ACCOUNT = 'DU111', 'U999'
OTHER_PAPER_ACCOUNT = 'DU222'
PAPER_PORT, LIVE_PORT = 4004, 4003

# Two instruments, one of them SHORT, at prices that are not round: what the gateway reports as
# the account's positions when a test asks for a book that is not empty.
POSITIONS = (
    (PAPER_ACCOUNT, 4391, 'AMD', '140', 162.37),
    (PAPER_ACCOUNT, 265598, 'AAPL', '-40', 344.17),
)

BASE_YAML = """\
ib_server_address: 127.0.0.1
ib_paper_account: {paper}
ib_live_account: {live}
ib_paper_port: {paper_port}
ib_live_port: {live_port}
trading_runtime_ib_client_id: 905
universe_library: Universes
zmq_pubsub_server_address: tcp://127.0.0.1
zmq_pubsub_server_port: 1
zmq_rpc_server_address: tcp://127.0.0.1
zmq_rpc_server_port: 1
zmq_strategy_rpc_server_address: tcp://127.0.0.1
zmq_strategy_rpc_server_port: 1
zmq_messagebus_server_address: tcp://127.0.0.1
zmq_messagebus_server_port: 1
duckdb_path: {duckdb}
history_duckdb_path: {history}
risk_limits:
  max_open_orders: {max_open_orders}
  max_daily_loss: {max_daily_loss}
"""

# The limits a stage's trader.yaml states. Neither is the code default (15 and 1000.0).
MAX_OPEN_ORDERS, MAX_DAILY_LOSS = 3, 250.0

# What the on-disk trading filter of a stage denies (so "the on-disk filter is in force" is a
# statement about behaviour, not about the type of an attribute).
DENIED_SYMBOL, DENIED_EXCHANGE = 'NKLA', 'PINK'
FILTER_YAML = f'denylist: [{DENIED_SYMBOL}]\ndeny_exchanges: [{DENIED_EXCHANGE}]\n'

# More than one working order, on two instruments and both sides: a GTC stop under the AMD long
# and a resting limit that would cover part of the AAPL short.
WORKING_ORDERS = (
    dict(order_id=41, perm_id=880041, con_id=4391, symbol='AMD', action='SELL', quantity='140', order_type='STP',
         aux_price=149.38, tif='GTC', order_ref='orb_amd', status='PreSubmitted'),
    dict(order_id=42, perm_id=880042, con_id=265598, symbol='AAPL', action='BUY', quantity='15', order_type='LMT',
         limit_price=338.9, tif='DAY', order_ref='manual', status='Submitted'),
)

# Outgoing request ids, as ib_async 3.1 writes them -> the name a test reads.
_REQUESTS = {99: 'completedOrders', 7: 'executions', 61: 'positions', 16: 'openOrders',
             92: 'pnl', 93: 'cancelPnL', 59: 'marketDataType', 49: 'currentTime', 71: 'startApi',
             3: 'placeOrder', 4: 'cancelOrder', 58: 'globalCancel'}
_ORDER_STATUS, _OPEN_ORDER, _MANAGED_ACCOUNTS, _OPEN_ORDERS_END, _EXECUTIONS_END = 3, 5, 15, 53, 55
_EXECUTION = 11
_POSITION, _POSITION_END, _COMPLETED_ORDERS_END = 61, 62, 102


def order_frames(order: dict, *, account: str, client_id: int, status: Optional[str] = None, filled: str = '0',
                 average_price: float = 0.0) -> list[bytes]:
    """An open order and its status, as the gateway sends them (two protobuf frames)."""
    status = status or order['status']
    quantity = order['quantity']
    remaining = str(int(quantity) - int(filled))
    return [
        proto_frame(_OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=order['order_id'],
            contract=Contract_pb2.Contract(conId=order['con_id'], symbol=order['symbol'], secType='STK',
                                           exchange='SMART', currency='USD'),
            order=Order_pb2.Order(
                clientId=client_id, orderId=order['order_id'], permId=order['perm_id'], action=order['action'],
                totalQuantity=quantity, orderType=order['order_type'], tif=order['tif'], account=account,
                orderRef=order['order_ref'],
                **({'lmtPrice': order['limit_price']} if 'limit_price' in order else {}),
                **({'auxPrice': order['aux_price']} if 'aux_price' in order else {})),
            orderState=OrderState_pb2.OrderState(status=status))),
        proto_frame(_ORDER_STATUS, OrderStatus_pb2.OrderStatus(
            orderId=order['order_id'], status=status, filled=filled, remaining=remaining,
            avgFillPrice=average_price, permId=order['perm_id'], clientId=client_id)),
    ]


def execution_frame(order: dict, *, account: str, client_id: int, request_id: int, exec_id: str, shares: str,
                    cumulative: str, price: float = 150.0) -> bytes:
    """One execution of an order, as the gateway sends it: a row of the answer to an executions
    request (``request_id`` is the request's) or a live fill (``request_id`` -1)."""
    return proto_frame(_EXECUTION, ExecutionDetails_pb2.ExecutionDetails(
        reqId=request_id,
        contract=Contract_pb2.Contract(conId=order['con_id'], symbol=order['symbol'], secType='STK',
                                       exchange='SMART', currency='USD'),
        execution=Execution_pb2.Execution(
            orderId=order['order_id'], execId=exec_id, time='20261216 10:15:00 US/Eastern', acctNumber=account,
            exchange='NASDAQ', side='BOT' if order['action'] == 'BUY' else 'SLD', shares=shares, price=price,
            permId=order['perm_id'], clientId=client_id, cumQty=cumulative, avgPrice=price,
            orderRef=order['order_ref'])))


class Gateway:
    """The other end of the socket that is not there.

    ``managed`` is what the login manages; ``positions`` and ``orders`` are what the account
    holds and has working (an order that states ``filled`` is listed with that much of it
    traded; the others with nothing); ``executions`` are the day's executions an executions
    request is answered with, each ``(order, exec id, shares, cumulative)``. ``silent`` names
    the requests that are never answered
    (``'positions'``, ``'openOrders'``, ``'completedOrders'``, ``'executions'``);
    ``silent_times`` bounds that to the first N requests of each name. ``requests`` is every
    request received, in order, over every connection. ``left_unanswered`` is every request
    that will NEVER be answered - one named ``silent`` when it arrived, or one this gateway has
    no answer for - with the connection it arrived on: the moment a request is in that list,
    its fate is known (``Stage.shorten_request_bounds`` reads it). An answer arrives on the
    loop's next turn; ``answers_after`` makes that turn come so many seconds of real time
    later, which is what a loaded machine does to a stage.
    """

    def __init__(self, managed: Iterable[str], positions: Iterable[tuple] = (), orders: Iterable[dict] = (),
                 silent: Iterable[str] = (), silent_times: Optional[int] = None):
        self.managed = tuple(managed)
        self.positions = tuple(positions)
        self.orders = tuple(orders)
        self.executions: tuple = ()
        self.silent = set(silent)
        self.silent_times = silent_times
        self.requests: list[str] = []
        self.left_unanswered: list[tuple[IB, str]] = []
        self.answers_after = 0.0
        self.connections = 0
        self.accepted: list[IB] = []             # every IB object a connection was made for

    def accept(self, ib: IB, client_id: int) -> None:
        """One connection: the handshake, the next valid id and the managed-accounts list.

        ib_async 3.1 is API-ready only once a NON-EMPTY managed-accounts list has arrived
        (``Client._onSocketHasData``), so a login that manages nothing is delivered the only
        way a connected client can see it: as a second message that empties the list.
        """
        self.connections += 1
        self.accepted.append(ib)
        self.client_id = client_id
        frames = make_ready(ib, client_id=client_id, account=','.join(self.managed) or 'DU000')
        if not self.managed:
            ib.client._onSocketHasData(proto_frame(_MANAGED_ACCOUNTS, ManagedAccounts_pb2.ManagedAccounts(
                accountsList=',')))

        def received(frame: bytes) -> None:
            frames.append(frame)
            self._received(ib, frame)

        ib.client.conn.sendMsg = received

    def report(self, order: dict, **status) -> None:
        """The gateway reports an order's state on the current connection (a fill, say)."""
        ib = self.accepted[-1]
        for frame in order_frames(order, account=self.managed[0], client_id=self.client_id, **status):
            ib.client._onSocketHasData(frame)

    def report_execution(self, order: dict, exec_id: str, shares: str, cumulative: str) -> None:
        """The gateway reports a LIVE execution of an order on the current connection."""
        self.accepted[-1].client._onSocketHasData(execution_frame(
            order, account=self.managed[0], client_id=self.client_id, request_id=-1, exec_id=exec_id,
            shares=shares, cumulative=cumulative))

    def report_position(self, account: str, con_id: int, symbol: str, quantity: str, average_cost: float) -> None:
        """The gateway reports a position of the account on the current connection."""
        self.accepted[-1].client._onSocketHasData(proto_frame(_POSITION, Position_pb2.Position(
            account=account, position=quantity, avgCost=average_cost,
            contract=Contract_pb2.Contract(conId=con_id, symbol=symbol, secType='STK',
                                           exchange='NASDAQ', currency='USD'))))

    def _received(self, ib: IB, frame: bytes) -> None:
        (length,), body = struct.unpack('>I', frame[:4]), frame[4:]
        if len(body) != length or len(body) < 4:
            return
        (wire_id,) = struct.unpack('>I', body[:4])
        name = _REQUESTS.get(wire_id - PROTOBUF_MSG_ID, f'message {wire_id - PROTOBUF_MSG_ID}')
        self.requests.append(name)
        if name in self.silent and (self.silent_times is None or self.requests.count(name) <= self.silent_times):
            self.left_unanswered.append((ib, name))
            return
        replies = list(self._replies(name, body[4:]))
        if not replies:
            self.left_unanswered.append((ib, name))
            return

        def deliver() -> None:
            if ib.client.isReady():             # a reply never arrives on a closed connection
                for reply in replies:
                    ib.client._onSocketHasData(reply)

        try:                                    # as a socket would: on a later turn of the loop
            loop = asyncio.get_running_loop()
        except RuntimeError:
            deliver()
        else:
            if self.answers_after > 0:          # ... one that comes this much real time later
                loop.call_later(self.answers_after, deliver)
            else:
                loop.call_soon(deliver)

    def _replies(self, name: str, payload: bytes):
        if name == 'positions':
            for account, con_id, symbol, quantity, average_cost in self.positions:
                yield proto_frame(_POSITION, Position_pb2.Position(
                    account=account, position=quantity, avgCost=average_cost,
                    contract=Contract_pb2.Contract(conId=con_id, symbol=symbol, secType='STK',
                                                   exchange='NASDAQ', currency='USD')))
            yield proto_frame(_POSITION_END, PositionEnd_pb2.PositionEnd())
        elif name == 'openOrders':
            for order in self.orders:
                yield from order_frames(order, account=self.managed[0], client_id=self.client_id,
                                        filled=order.get('filled', '0'))
            yield proto_frame(_OPEN_ORDERS_END, OpenOrdersEnd_pb2.OpenOrdersEnd())
        elif name == 'completedOrders':
            yield proto_frame(_COMPLETED_ORDERS_END, CompletedOrdersEnd_pb2.CompletedOrdersEnd())
        elif name == 'executions':
            request_id = ExecutionRequest_pb2.ExecutionRequest.FromString(payload).reqId
            for order, exec_id, shares, cumulative in self.executions:
                yield execution_frame(order, account=self.managed[0], client_id=self.client_id,
                                      request_id=request_id, exec_id=exec_id, shares=shares, cumulative=cumulative)
            yield proto_frame(_EXECUTIONS_END, ExecutionDetailsEnd_pb2.ExecutionDetailsEnd(reqId=request_id))


def _recorder(real: type, name: str, log: list, built: dict, coroutines: tuple = (), calls: tuple = ()):
    """A stand-in for one ZMQ endpoint class: it records, and binds nothing.

    It is held to the real class: the constructor call is bound against the REAL signature, and
    every method the recorder answers must exist on the real class and be a coroutine function
    there exactly when it is one here - so a ``connect()`` or ``shutdown()`` that calls something
    the real endpoint does not have fails here too.
    """
    signature = inspect.signature(real.__init__)
    for method in coroutines + calls:
        assert inspect.iscoroutinefunction(getattr(real, method)) == (method in coroutines), (real, method)

    class Endpoint:
        def __class_getitem__(cls, item):
            return cls

        def __init__(self, *args, **kwargs):
            self.arguments = signature.bind(self, *args, **kwargs).arguments
            self.published: list = []
            log.append(f'construct:{name}')
            built.setdefault(name, []).append(self)

        def put(self, item):
            self.published.append(item)

        def rpc(self, *args, **kwargs):
            raise ConnectionError('there is no strategy service in this harness')

    def coroutine(method: str):
        async def call(self, *args, **kwargs):
            log.append(f'{name}.{method}')
        return call

    def plain(method: str):
        def call(self, *args, **kwargs):
            log.append(f'{name}.{method}')
        return call

    for method in coroutines:
        setattr(Endpoint, method, coroutine(method))
    for method in calls:
        setattr(Endpoint, method, plain(method))
    Endpoint.__name__ = f'Recording{name}'
    return Endpoint


SERVER_CONSTRUCTIONS = ('construct:RPCServer', 'construct:PubSub', 'construct:MessageBus',
                        'construct:StrategyRPCClient')


class _Log(list):
    """The ordered record of a stage. ``on_step`` (if set) sees each entry as it is made, which
    is how a test reads the Trader's state AT a step rather than after the fact."""

    on_step: Optional[Callable[[str], None]] = None

    def append(self, entry: str) -> None:
        super().append(entry)
        if self.on_step is not None:
            self.on_step(entry)


class Stage:
    """One service process's worth of state: a loop, a gateway, a configuration, a Trader."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.log: _Log = _Log()                  # what connect() / shutdown() did to the outside
        self.endpoints: dict[str, list] = {}     # the ZMQ recorders that were constructed
        self.resolved: list = []                 # everything the Container was asked to build
        self.unhandled: list[dict] = []          # what asyncio reported to the loop's handler
        self.kept_out = 0                        # API-ready IB objects of other tests, freed in here
        self.signal_handlers: dict[int, tuple] = {}
        self.gateway = Gateway([PAPER_ACCOUNT])
        self.managed_accounts_failure: Optional[BaseException] = None
        self.on_running: Optional[Callable[[], None]] = None
        self.on_timer: Optional[Callable[[float, Callable], float]] = None
        self.stop_grace_s = 15.0                 # how long a signalled service gets before it is "killed"
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.trader: Optional[Trader] = None
        self.config_dir = tmp_path / 'config'
        self.config_path = self.config_dir / 'trader.yaml'
        self._previous_loop_state = None
        self._real_new_event_loop = asyncio.new_event_loop
        self._install()

    # -- the sandbox -------------------------------------------------------------------------

    def _install(self) -> None:
        patch = self.monkeypatch
        for name in self._environment_names():
            patch.delenv(name, raising=False)
        self._environment = dict(os.environ)     # put back at close(): a service may export
        self.config_dir.mkdir(parents=True, exist_ok=True)
        patch.setattr(container_module, 'MMR_CONFIG_DIR', self.config_dir)
        (self.config_dir / 'trading_filters.yaml').write_text(FILTER_YAML)
        # Container.create() (the service entry points use it) keeps a process-wide instance.
        patch.setattr(Container, '_instance', Container._instance)
        stage, real_resolve = self, Container.resolve

        def resolve(container, wanted, **extra_arguments):
            instance = real_resolve(container, wanted, **extra_arguments)
            if wanted is Trader:
                stage.trader = instance
            stage.resolved.append(instance)
            return instance

        patch.setattr(Container, 'resolve', resolve)

        log, built = self.log, self.endpoints
        patch.setattr(trading_runtime, 'RPCServer',
                      _recorder(RPCServer, 'RPCServer', log, built, coroutines=('serve',), calls=('close',)))
        patch.setattr(trading_runtime, 'MultithreadedTopicPubSub',
                      _recorder(MultithreadedTopicPubSub, 'PubSub', log, built, calls=('start', 'stop')))
        patch.setattr(trading_runtime, 'MessageBusServer',
                      _recorder(MessageBusServer, 'MessageBus', log, built, coroutines=('start',), calls=('stop',)))
        patch.setattr(trading_runtime, 'RPCClient',
                      _recorder(RPCClient, 'StrategyRPCClient', log, built, coroutines=('connect',),
                                calls=('close',)))

        real_managed, real_disconnect, real_finalizer = IB.managedAccounts, IB.disconnect, IB.__del__

        def connect(ib, host='127.0.0.1', port=7497, clientId=1, timeout=4, readonly=False, account='', **_):
            log.append('ib.connect')
            stage.gateway.accept(ib, int(clientId))
            ib.connectedEvent.emit()             # the last act of ib_async's own connectAsync
            return ib

        async def connect_async(ib, host='127.0.0.1', port=7497, clientId=1, timeout=4, readonly=False,
                                account='', **_):
            log.append('ib.connectAsync')
            stage.gateway.accept(ib, int(clientId))
            ib.connectedEvent.emit()
            return ib

        def managed_accounts(ib):
            log.append('ib.managedAccounts')
            if stage.managed_accounts_failure is not None:
                raise stage.managed_accounts_failure
            return real_managed(ib)

        def disconnect(ib):
            # Only a connection of THIS stage that exists is recorded as closed (disconnect() is
            # also called on IB objects that never were one: the object IBAIORx holds before it
            # connects, a client that never connected).
            if stage.owns(ib) and ib.isConnected():
                log.append('ib.disconnect')
            return real_disconnect(ib)

        def finalizer(ib):
            # What the garbage collector calls when it frees an IB object (ALONE IN ITS PROCESS,
            # in the module docstring). A connection of this stage is closed as ib_async closes
            # it; any other IB object is some other test's and goes without that teardown.
            if stage.owns(ib):
                real_finalizer(ib)
                return
            with contextlib.suppress(Exception):         # a finalizer never raises
                if ib.client.isReady():
                    stage.kept_out += 1

        self._real_disconnect = real_disconnect

        patch.setattr(IB, 'connect', connect)
        patch.setattr(IB, 'connectAsync', connect_async)
        patch.setattr(IB, 'managedAccounts', managed_accounts)
        patch.setattr(IB, 'disconnect', disconnect)
        patch.setattr(IB, '__del__', finalizer)
        patch.setattr(asyncio, 'new_event_loop', self._new_event_loop)

    def owns(self, ib: IB) -> bool:
        """Whether ``ib`` is a connection of this stage: one that its gateway accepted."""
        return any(ib is accepted for accepted in self.gateway.accepted)

    @staticmethod
    def _environment_names() -> list[str]:
        """Every variable that can override a configuration key or a Trader parameter."""
        names = {key.upper() for key in MMRConfig()._FLAT_KEY_MAP}
        names |= {name.upper() for name in inspect.signature(Trader.__init__).parameters if name != 'self'}
        names |= {'TRADER_CONFIG', 'MMR_APPROVER_KEY', 'MMR_LINK_RECONNECT_PROBES', 'MMR_ROOT',
                  'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY', 'TRADER_NODEBUG', 'MMR_ASYNCIO_DEBUG',
                  'MMR_LOOP_LAG_WARN_S', 'MMR_LOG_RETENTION_DAYS'}
        return sorted(names)

    # -- the loop ----------------------------------------------------------------------------

    def _new_event_loop(self) -> asyncio.AbstractEventLoop:
        """What ``asyncio.new_event_loop()`` returns inside a stage: a real loop that installs no
        OS signal handler (the request is recorded) and says when it is told to run for ever.
        A stage has ONE service loop, made on the main thread; any other loop is left alone."""
        loop = self._real_new_event_loop()
        if self.loop is not None or threading.current_thread() is not threading.main_thread():
            return loop
        stage = self
        real_run_forever, real_run_until_complete = loop.run_forever, loop.run_until_complete
        real_call_later = loop.call_later
        nested = [0]

        def add_signal_handler(sig, callback, *args):
            stage.signal_handlers[sig] = (callback, args)

        def call_later(delay, callback, *args, **kwargs):
            if stage.on_timer is not None:       # a test may record a timer and shorten its wait
                delay = stage.on_timer(delay, callback)
            return real_call_later(delay, callback, *args, **kwargs)

        def run_until_complete(future):          # asyncio implements it WITH run_forever
            nested[0] += 1
            try:
                return real_run_until_complete(future)
            finally:
                nested[0] -= 1

        def run_forever():
            if not nested[0]:                    # the service's own "run until told to stop"
                stage.log.append('loop.run_forever')
                if stage.on_running is not None:
                    loop.call_soon(stage.on_running)
            return real_run_forever()

        loop.add_signal_handler = add_signal_handler       # type: ignore[method-assign]
        loop.call_later = call_later                       # type: ignore[method-assign]
        loop.run_until_complete = run_until_complete       # type: ignore[method-assign]
        loop.run_forever = run_forever                     # type: ignore[method-assign]
        loop.set_exception_handler(lambda _loop, context: stage.unhandled.append(context))
        if self.loop is None:
            self._previous_loop_state = _loop_state()
        self.loop = loop
        return loop

    def start_loop(self) -> asyncio.AbstractEventLoop:
        """What ``trader_service.main`` does first: a new loop, made current."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop

    def deliver(self, sig: int = signal.SIGTERM) -> None:
        """Deliver a signal the way asyncio does: the registered handler runs on the loop."""
        callback, args = self.signal_handlers[sig]
        callback(*args)

    def run(self, awaitable) -> Any:
        assert self.loop is not None
        return self.loop.run_until_complete(awaitable)

    def pending_tasks(self) -> list:
        """The tasks on the loop that have not finished (the caller's own excluded)."""
        assert self.loop is not None
        try:
            current = asyncio.current_task(self.loop)
        except RuntimeError:
            current = None
        return [task for task in asyncio.all_tasks(self.loop) if not task.done() and task is not current]

    async def wait_until(self, until: Callable[[], bool], timeout: float = 10.0) -> bool:
        """Inside the loop: wait until ``until()`` holds. ``timeout`` only bounds a wrong outcome."""
        deadline = asyncio.get_running_loop().time() + timeout
        while not until():
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(0.005)
        return True

    def settle(self, until: Callable[[], bool] = lambda: False, timeout: float = 10.0) -> bool:
        """Run the loop until ``until()`` holds (or, with no condition, for ``timeout``)."""
        return self.run(self.wait_until(until, timeout))

    # -- liberties with time ----------------------------------------------------------------

    def shorten_request_bounds(self, seconds: float = 0.2) -> None:
        """The 30 s that ``single_flight`` waits for positions and for open orders become
        ``seconds`` - for a request the gateway will NEVER answer, counted from the moment the
        gateway has it. There a test's statement is that the bound expires, and no reply races
        it. A request the gateway answers keeps production's bound: the answer comes on a later
        turn of the loop, and how long that takes is not what any test on a stage is about.

        Until 2026-12-15 EVERY read had the short bound, answered or not. On a loaded machine
        the turn of the loop that delivers an answer can be more than ``seconds`` of real time
        after the request (the process is not scheduled; another callback of the same turn is
        slow): the timer is then due in the turn the answer arrives in, the read is given up
        although it was answered, and a clean start reads as a failed first setup
        (tests/test_trader_connect_harness.py holds both halves of the rule).

        ib_async writes a request inside the call that asks for it, before that call returns,
        so the gateway has said whether it will answer by the time the wait begins. (A caller
        that joins a request already in flight writes nothing and keeps production's bound.)
        The requests, the bound's mechanism (``asyncio.wait_for``; ``single_flight`` hears the
        ``TimeoutError`` as its own) and what a timeout does are unchanged."""
        import trader.listeners.ibreactive as ibreactive
        real, stage = ibreactive.single_flight, self

        async def bounded(ib, key, call, timeout=10.0):
            def asked():
                left = stage.gateway.left_unanswered
                already = len(left)
                answer = call()
                if any(connection is ib for connection, _name in left[already:]):
                    return asyncio.wait_for(answer, min(timeout, seconds))
                return answer

            return await real(ib, key, asked, timeout)

        self.monkeypatch.setattr(ibreactive, 'single_flight', bounded)
        self.monkeypatch.setattr(trading_runtime, 'single_flight', bounded)

    def shorten_runtime_sleeps(self, seconds: float = 0.01) -> None:
        """Every ``asyncio.sleep`` made BY trading_runtime (the reconnect backoff, the delayed
        start-up reconcile) lasts at most ``seconds``. Only that module's view of asyncio
        changes; nothing else in the process sleeps differently."""
        real_asyncio = asyncio

        class _ShortSleeps:
            def __getattr__(self, name):
                return getattr(real_asyncio, name)

            @staticmethod
            async def sleep(delay, result=None):
                return await real_asyncio.sleep(min(delay, seconds), result)

        self.monkeypatch.setattr(trading_runtime, 'asyncio', _ShortSleeps())

    # -- the service -------------------------------------------------------------------------

    def write_config(self, *, mode: Optional[str] = 'paper', extra: str = '', path=None,
                     paper: str = PAPER_ACCOUNT, live: str = LIVE_ACCOUNT, stores: str = 'stage',
                     max_open_orders: int = MAX_OPEN_ORDERS) -> str:
        """Write a trader.yaml (by default at the sandbox's default path) and return its path."""
        target = self.config_path if path is None else path
        text = BASE_YAML.format(paper=paper, live=live, paper_port=PAPER_PORT, live_port=LIVE_PORT,
                                duckdb=self.tmp_path / f'{stores}.duckdb',
                                history=self.tmp_path / f'{stores}_history.duckdb',
                                max_open_orders=max_open_orders, max_daily_loss=MAX_DAILY_LOSS)
        if mode is not None:
            text += f'trading_mode: {mode}\n'
        target.write_text(text + extra)
        return str(target)

    def build(self, *, managed: Iterable[str] = (PAPER_ACCOUNT,), env: Optional[dict] = None,
              config: Optional[str] = None, **config_arguments) -> Trader:
        """The composition root, as ``trader_service.main`` runs it: a loop, a Container on the
        configuration file, and the Trader resolved from it. Nothing is connected yet."""
        self.gateway.managed = tuple(managed)
        for key, value in (env or {}).items():
            self.monkeypatch.setenv(key, value)
        if config is None:
            config = self.write_config(**config_arguments)
        self.start_loop()
        return Container(config).resolve(Trader, simulation=False)

    def run_entry_point(self, module, **arguments) -> 'Exit':
        """Call a service's ``main`` the way the launcher's ``python -m`` does, and say how the
        process would have ended. The two things ``main`` does that are neither a decision nor
        safe in a test - pruning the shared log directory and probing the routed interface -
        are recorded instead. ``os._exit`` is recorded and unwinds instead of killing the test
        process: whatever ``main`` does afterwards, the status is the one it was called with."""
        patch = self.monkeypatch
        patch.setattr(module, 'prune_old_logs', lambda **_: self.log.append('prune_old_logs'))
        if hasattr(module, 'get_network_ip'):
            patch.setattr(module, 'get_network_ip', lambda: '127.0.0.1')
        hard: list[int] = []

        def hard_exit(code=0):
            hard.append(code)
            raise _HardExit(code)

        patch.setattr(os, '_exit', hard_exit)
        try:
            module.main.callback(**arguments)
        except SystemExit as stopped:
            code = stopped.code
            ended = Exit(0 if code is None else code if isinstance(code, int) else 1, None)
        except BaseException as error:           # an uncaught exception ends a process with status 1
            ended = Exit(1, error)
        else:
            ended = Exit(0, None)
        return Exit(hard[0], None, hard=True) if hard else ended

    def serve(self, module, script: Optional[Callable] = None, **arguments) -> 'Exit':
        """Run a service's ``main``. Once its loop is told to run for ever, ``script`` (a
        coroutine function) runs on that loop; when it returns the service is stopped the way
        the launcher stops it, with SIGTERM.

        A service that registered no handler for the signal, or that is still running
        ``stop_grace_s`` after it was signalled, is stopped anyway - the launcher would kill it -
        and the stage says so in ``killed``, so a test can state "it stopped by itself" instead
        of hanging."""
        def kill(why: str) -> None:
            if self.loop.is_running():
                self.log.append(f'killed: {why}')
                self.loop.stop()

        def up():
            async def run_script():
                try:
                    if script is not None:
                        await script()
                finally:
                    if signal.SIGTERM in self.signal_handlers:
                        self.deliver(signal.SIGTERM)
                        self.loop.call_later(self.stop_grace_s, kill, 'still running after the grace period')
                    else:
                        kill('no SIGTERM handler')
            self._script_task = self.loop.create_task(run_script())      # held: the loop's reference is weak

        self.on_running = up
        return self.run_entry_point(module, **arguments)

    @property
    def killed(self) -> list[str]:
        """Why the stage had to stop a service that did not stop by itself (normally: nothing)."""
        return [entry for entry in self.log if entry.startswith('killed: ')]

    def endpoint(self, name: str):
        (instance,) = self.endpoints[name]
        return instance

    @property
    def composition(self) -> list[str]:
        """The log without the loop's own entries."""
        return [entry for entry in self.log if not entry.startswith('loop.')]

    # -- the end -----------------------------------------------------------------------------

    def close(self) -> None:
        trader, loop = self.trader, self.loop
        if trader is not None:
            for disposable in list(getattr(trader, 'disposables', ())):
                with contextlib.suppress(Exception):
                    disposable.dispose()
            tracker = getattr(trader, 'order_tracker', None)
            if tracker is not None:
                with contextlib.suppress(Exception):
                    tracker.close(timeout=1.0)
        for ib in self.gateway.accepted:         # nothing of this stage stays "connected" ...
            if trader is not None:               # ... and closing it here starts no reconnect
                with contextlib.suppress(Exception):
                    ib.connectedEvent -= trader.connected_event
                with contextlib.suppress(Exception):
                    ib.disconnectedEvent -= trader.disconnected_event
            with contextlib.suppress(Exception):
                self._real_disconnect(ib)
        if loop is not None and not loop.is_closed():
            pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                with contextlib.suppress(BaseException):
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            with contextlib.suppress(BaseException):
                loop.run_until_complete(loop.shutdown_default_executor())
            loop.close()
        if self._previous_loop_state is not None:
            _restore_loop_state(self._previous_loop_state)
        for name in set(os.environ) - set(self._environment):
            del os.environ[name]
        os.environ.update(self._environment)


class _HardExit(SystemExit):
    """What ``os._exit`` raises inside a stage. A SystemExit, because that is what asyncio lets
    out of a running loop; the status itself is recorded where no ``except`` can lose it."""


class Exit:
    """How a service's ``main`` ended: the status the process would exit with, the exception
    that escaped it (if one did), and whether it left through ``os._exit``."""

    def __init__(self, code: int, error: Optional[BaseException], hard: bool = False):
        self.code, self.error, self.hard = code, error, hard

    def __repr__(self) -> str:
        return f'Exit(code={self.code!r}, error={self.error!r}, hard={self.hard})'


def _loop_state():
    """The calling thread's current-loop state, read without creating a loop."""
    local = getattr(asyncio.get_event_loop_policy(), '_local', None)
    return local, getattr(local, '_loop', None), getattr(local, '_set_called', False)


def _restore_loop_state(state) -> None:
    local, loop, set_called = state
    if local is None:
        asyncio.set_event_loop(None)
        return
    local._loop = loop
    local._set_called = set_called

