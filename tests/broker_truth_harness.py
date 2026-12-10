"""A scripted IB Gateway behind REAL ib_async objects.

Broker truth reaches MMR through three layers: ib_async's ``IB`` (events,
wrapper state, request registry), ``IBAIORx`` (the connect path, the handlers it
carries from one ``IB`` to the next) and ``Trader`` (``connected_event`` ->
``setup_subscriptions``). Tests of that path used a hand-written IB whose
behaviour was the test author's guess; the code they did not reach
(``setup_subscriptions`` past the book subscription, a replay over a non-empty
``ib.trades()``) is exactly where the guess and the library differ.

Here all three layers are the production objects. What is replaced is the TCP
socket: ``loop.create_connection`` hands ib_async an in-memory wire whose other
end is ``ScriptedGateway``. The gateway

* answers the handshake with real frames (``tests/ib3_harness.py``), so
  ``Client.connectAsync`` and ``IB.connectAsync`` (the startup sync included)
  run as they do against TWS;
* answers a request by calling the wrapper callbacks ib_async's decoder calls
  for TWS's answer (``position`` ... ``positionEnd``, ``openOrder`` /
  ``orderStatus`` ... ``openOrderEnd``, ``completedOrder``, ``execDetails``);
  the protobuf DECODING of those answers is the one thing not exercised;
* can withhold an answer (``hold`` / ``release``), never give one (``lose``),
  push what TWS pushes unasked (``report``, ``execute``) and drop the socket
  (``drop``), which runs ib_async's own teardown.

A request the gateway has no script for is recorded and left unanswered, so a
new dependency on the broker shows up as a wait that never ends, not as a
silently empty answer.

One more thing can be replaced, and only where a test asks for it
(``Stack.own_the_clock``): the wall clock behind the Trader's periodic jobs.
The jobs stay the ones ``setup_subscriptions`` armed; the test decides when
their period has passed, so "the retry fired" is never a race with a timer.

Nothing here touches a network, a real account, ``~/.config/mmr`` or
``~/.local/share/mmr``.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime as dt
import struct
import time
from decimal import Decimal
from types import SimpleNamespace
from typing import Callable, Iterable, Optional

from ib_async import IB, Contract, Execution, Order, OrderState, OrderStatus
from ib_async import _pb_msgids as _M
from ib_async._pb import (AccountUpdatesMultiRequest_pb2, ConfigRequest_pb2, ConfigResponse_pb2,
                          ExecutionRequest_pb2, ManagedAccounts_pb2, NextValidId_pb2)
from reactivex.disposable import Disposable

from ib3_harness import MANAGED_ACCOUNTS, NEXT_VALID_ID, PROTOBUF_MSG_ID, handshake_frame, proto_frame
from trader.data.event_store import EventStore, EventType
from trader.listeners.ibreactive import IBAIORx
from trader.trading.trading_runtime import Trader

_REQUEST_NAMES = {
    _M.REQ_POSITIONS: 'positions',
    _M.REQ_OPEN_ORDERS: 'openOrders',
    _M.REQ_ALL_OPEN_ORDERS: 'allOpenOrders',
    _M.REQ_COMPLETED_ORDERS: 'completedOrders',
    _M.REQ_EXECUTIONS: 'executions',
    _M.REQ_ACCT_DATA: 'accountUpdates',
    _M.REQ_ACCOUNT_UPDATES_MULTI: 'accountUpdatesMulti',
    _M.REQ_CONFIG: 'config',
    _M.REQ_PNL: 'pnl',
    _M.CANCEL_PNL: 'cancelPnl',
    _M.REQ_MARKET_DATA_TYPE: 'marketDataType',
    _M.PLACE_ORDER: 'placeOrder',
    _M.CANCEL_ORDER: 'cancelOrder',
}
_START_API = 71


class ControlFailed(Exception):
    """The scenario itself did not come about (a wait that never ended, a
    precondition of a pinned-defect test that did not hold). Deliberately not
    an AssertionError: a test marked ``xfail(strict=True,
    raises=AssertionError)`` must fail on the ONE assertion that states the
    correct behaviour, and never hide a scenario that did not set up."""


def control(condition, what: str) -> None:
    if not condition:
        raise ControlFailed(what)


def D(value) -> Decimal:
    """A number as IB delivers it: a Decimal read from its printed form."""
    return value if isinstance(value, Decimal) else Decimal(str(value))


@dataclasses.dataclass
class BrokerOrder:
    """One order as the BROKER holds it (the truth MMR has to learn)."""
    contract: Contract
    order: Order
    status: str = 'Submitted'
    filled: Decimal = Decimal(0)
    avg_price: Decimal = Decimal(0)
    # TWS reports a completed order's executed quantity in Order.filledQuantity;
    # False models the reports that arrive without it.
    reports_completed_quantity: bool = True
    # TWS does not promise an orderStatus for every openOrder; False lists the
    # order by openOrder alone.
    announces_status: bool = True

    @property
    def remaining(self) -> Decimal:
        return D(self.order.totalQuantity) - self.filled

    @property
    def done(self) -> bool:
        return self.status in OrderStatus.DoneStates


class _Wire:
    """The in-memory socket between one ib_async client and the gateway."""

    def __init__(self, gateway: 'ScriptedGateway', ib: IB, protocol):
        self.gateway, self.ib, self.protocol = gateway, ib, protocol
        self.open = True

    def write(self, data) -> None:
        if self.open:
            self.gateway._written(self, bytes(data))

    def write_eof(self) -> None:
        pass

    def is_closing(self) -> bool:
        return not self.open

    def close(self) -> None:
        # The client closed its end; asyncio then reports the loss to the protocol.
        if self.open:
            self.open = False
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop().call_soon(self.protocol.connection_lost, None)


class ScriptedGateway:
    def __init__(self, accounts: Iterable[str], *, next_order_id: int = 1, master_client: bool = False):
        self.accounts = list(accounts)
        self.next_order_id = next_order_id
        # True: this client id is TWS's master API client, so the startup sync
        # asks for every client's open orders.
        self.master_client = master_client
        self.listening = True
        # --- the broker's truth -------------------------------------------
        self.orders: list[BrokerOrder] = []
        self.executions: list[tuple[Contract, Execution]] = []
        self.positions: dict[tuple[str, int], tuple[Contract, Decimal, Decimal]] = {}
        self.net_liquidation: dict[str, str] = {}
        # --- what was asked of it -----------------------------------------
        self.requests: list[tuple[IB, str]] = []
        self.wires: list[_Wire] = []
        self._served: list = []
        self._held: dict[str, Optional[int]] = {}
        self._lost: dict[str, Optional[int]] = {}
        self._pending: list[tuple[_Wire, str, bytes]] = []
        self._after: dict[str, list[Callable[[], None]]] = {}

    # ------------------------------------------------------------------ transport
    def serve(self, owner) -> None:
        """Accept connections from ``owner.ib`` (an ``IBAIORx``; its ``ib`` is
        replaced on every connect) or from ``owner`` itself (an ``IB``)."""
        self._served.append(owner)

    def _ib_for(self, protocol) -> IB:
        for owner in self._served:
            ib = owner if isinstance(owner, IB) else owner.ib
            if ib.client.conn is protocol:
                return ib
        raise ConnectionRefusedError('a socket was opened by something the scripted gateway does not serve')

    async def create_connection(self, protocol_factory, host=None, port=None, **_kwargs):
        """Stands in for ``loop.create_connection``: the only replaced call."""
        if not self.listening:
            raise ConnectionRefusedError(f'scripted gateway is not listening on {host}:{port}')
        protocol = protocol_factory()
        wire = _Wire(self, self._ib_for(protocol), protocol)
        self.wires.append(wire)
        protocol.connection_made(wire)
        return wire, protocol

    def wire(self, ib: Optional[IB] = None) -> _Wire:
        for wire in reversed(self.wires):
            if wire.open and (ib is None or wire.ib is ib):
                return wire
        raise ControlFailed('no open connection to the scripted gateway')

    def drop(self, ib: Optional[IB] = None) -> None:
        """The peer closes the socket. ib_async tears the session down itself:
        in-flight requests fail, live orders are marked Disconnected, its state
        is wiped and disconnectedEvent fires."""
        wire = self.wire(ib)
        wire.open = False
        wire.protocol.connection_lost(None)

    @staticmethod
    def _soon(callback: Callable, *args) -> None:
        asyncio.get_running_loop().call_soon(callback, *args)

    def _written(self, wire: _Wire, data: bytes) -> None:
        if data.startswith(b'API\0'):
            # ib_async's version offer; TWS answers with its server version.
            self._soon(self._receive, wire, handshake_frame(wire.ib.client.MaxClientVersion, '20261208 15:00:00 EST'))
            return
        (length,), body = struct.unpack('>I', data[:4]), data[4:]
        control(len(body) == length, 'one write to the wire is one frame')
        (wire_id,) = struct.unpack('>I', body[:4])
        message_id, payload = wire_id - PROTOBUF_MSG_ID, body[4:]
        if message_id == _START_API:
            self._soon(self._receive, wire, proto_frame(
                NEXT_VALID_ID, NextValidId_pb2.NextValidId(orderId=self.next_order_id)))
            self._soon(self._receive, wire, proto_frame(
                MANAGED_ACCOUNTS, ManagedAccounts_pb2.ManagedAccounts(accountsList=','.join(self.accounts) + ',')))
            return
        name = _REQUEST_NAMES.get(message_id, f'message-{message_id}')
        self.requests.append((wire.ib, name))
        if self._take(self._lost, name):
            return
        if self._take(self._held, name):
            self._pending.append((wire, name, payload))
            return
        self._soon(self._answer, wire, name, payload)

    @staticmethod
    def _receive(wire: _Wire, frame: bytes) -> None:
        if wire.open:
            wire.protocol.data_received(frame)

    @staticmethod
    def _take(table: dict, name: str) -> bool:
        if name not in table:
            return False
        left = table[name]
        if left is not None:
            if left <= 1:
                del table[name]
            else:
                table[name] = left - 1
        return True

    # ------------------------------------------------------------------ scripting
    def hold(self, name: str, times: Optional[int] = None) -> None:
        """Withhold the answer to the next ``times`` requests named ``name``
        (all of them when None) until ``release``."""
        self._held[name] = times

    def release(self, name: str) -> None:
        """Answer every withheld ``name`` request, oldest first, and stop withholding."""
        self._held.pop(name, None)
        due = [item for item in self._pending if item[1] == name]
        self._pending = [item for item in self._pending if item[1] != name]
        for item in due:
            self._answer(*item)

    def lose(self, name: str, times: Optional[int] = None) -> None:
        """Never answer the next ``times`` requests named ``name``."""
        self._lost[name] = times

    def then(self, name: str, callback: Callable[[], None]) -> None:
        """Run ``callback`` right after the next ``name`` request has been
        answered - before the client's coroutine has seen the answer."""
        self._after.setdefault(name, []).append(callback)

    def count(self, name: str, ib: Optional[IB] = None) -> int:
        return sum(1 for asked, what in self.requests if what == name and (ib is None or asked is ib))

    async def received(self, name: str, *, ib: Optional[IB] = None, count: int = 1) -> None:
        await until(lambda: self.count(name, ib) >= count,
                    f'the gateway to receive {count} {name!r} request(s)')

    # ------------------------------------------------------------------ answers
    def _answer(self, wire: _Wire, name: str, payload: bytes) -> None:
        if not wire.open:
            return      # an answer cannot arrive on a socket that is gone
        wrapper = wire.ib.wrapper
        if name == 'positions':
            for (account, _con_id), (contract, size, cost) in list(self.positions.items()):
                wrapper.position(account, contract, size, cost)
            wrapper.positionEnd()
        elif name in ('openOrders', 'allOpenOrders'):
            for broker_order in self.orders:
                if broker_order.done:
                    continue
                if name == 'openOrders' and broker_order.order.clientId != wrapper.clientId:
                    continue        # this client's own orders only
                self._send_order(wrapper, broker_order)
            wrapper.openOrderEnd()
        elif name == 'completedOrders':
            for broker_order in self.orders:
                if broker_order.done:
                    wrapper.completedOrder(broker_order.contract, self._completed_order(broker_order),
                                           OrderState(status=broker_order.status, completedStatus=broker_order.status))
            wrapper.completedOrdersEnd()
        elif name == 'executions':
            request = ExecutionRequest_pb2.ExecutionRequest.FromString(payload)
            for contract, execution in list(self.executions):
                wrapper.execDetails(request.reqId, contract, dataclasses.replace(execution))
            wrapper.execDetailsEnd(request.reqId)
        elif name == 'accountUpdates':
            for account, value in self.net_liquidation.items():
                wrapper.updateAccountValue('NetLiquidation', value, 'USD', account)
            wrapper.accountDownloadEnd('')
        elif name == 'accountUpdatesMulti':
            request = AccountUpdatesMultiRequest_pb2.AccountUpdatesMultiRequest.FromString(payload)
            wrapper.accountUpdateMultiEnd(request.reqId)
        elif name == 'config':
            request = ConfigRequest_pb2.ConfigRequest.FromString(payload)
            response = ConfigResponse_pb2.ConfigResponse(reqId=request.reqId)
            if self.master_client:
                response.api.settings.masterClientId = wrapper.clientId
            wrapper.configResponseProtoBuf(response)
        # pnl, marketDataType, ...: TWS sends nothing back at once.
        for callback in self._after.pop(name, []):
            callback()

    @staticmethod
    def _completed_order(broker_order: BrokerOrder) -> Order:
        """A completed order as TWS reports it: by permanent id only (the
        completedOrder message carries neither the API order id nor the client
        id), with the executed quantity when TWS supplies it."""
        changes = dict(orderId=0, clientId=0)
        if broker_order.reports_completed_quantity:
            changes['filledQuantity'] = broker_order.filled
        return dataclasses.replace(broker_order.order, **changes)

    @staticmethod
    def _send_order(wrapper, broker_order: BrokerOrder) -> None:
        order = broker_order.order
        wrapper.openOrder(order.orderId, broker_order.contract, dataclasses.replace(order),
                          OrderState(status=broker_order.status))
        if broker_order.announces_status:
            wrapper.orderStatus(order.orderId, broker_order.status, broker_order.filled, broker_order.remaining,
                                broker_order.avg_price, order.permId, order.parentId, broker_order.avg_price,
                                order.clientId, '', Decimal(0))

    # ------------------------------------------------------------------ what TWS pushes unasked
    def report(self, broker_order: BrokerOrder, *, ib: Optional[IB] = None) -> None:
        """TWS pushes the order's current state (openOrder + orderStatus)."""
        self._send_order(self.wire(ib).ib.wrapper, broker_order)

    def execute(self, broker_order: BrokerOrder, shares, price, *, exec_id: str,
                at: dt.datetime, heard: bool = True, report_execution: bool = True,
                report_status: bool = True) -> Execution:
        """The order trades at the BROKER. That always changes the truth.
        ``heard=False``: no client is connected to be told. Otherwise which of
        TWS's two messages (execDetails, orderStatus) arrive is the caller's
        choice - either can be the one a client misses."""
        shares, price = D(shares), D(price)
        order = broker_order.order
        notional = broker_order.filled * broker_order.avg_price + shares * price
        broker_order.filled += shares
        broker_order.avg_price = notional / broker_order.filled
        if broker_order.filled >= D(order.totalQuantity):
            broker_order.status = 'Filled'
        execution = Execution(
            execId=exec_id, time=at, acctNumber=order.account, exchange='SCRIPTED',
            side='BOT' if order.action == 'BUY' else 'SLD', shares=shares, price=price, permId=order.permId,
            clientId=order.clientId, orderId=order.orderId, cumQty=broker_order.filled,
            avgPrice=broker_order.avg_price, orderRef=order.orderRef)
        self.executions.append((broker_order.contract, execution))
        key = (order.account, broker_order.contract.conId)
        _contract, held, cost = self.positions.get(key, (broker_order.contract, Decimal(0), price))
        held += shares if order.action == 'BUY' else -shares
        if held:
            self.positions[key] = (broker_order.contract, held, cost)
        else:
            self.positions.pop(key, None)
        if heard:
            wrapper = self.wire().ib.wrapper
            if report_execution:
                wrapper.execDetails(-1, broker_order.contract, dataclasses.replace(execution))
            if report_status:
                wrapper.orderStatus(order.orderId, broker_order.status, broker_order.filled, broker_order.remaining,
                                    broker_order.avg_price, order.permId, order.parentId, price, order.clientId,
                                    '', Decimal(0))
            if held:
                wrapper.position(order.account, broker_order.contract, held, cost)
            else:
                wrapper.position(order.account, broker_order.contract, Decimal(0), cost)
        return execution

    def hold_position(self, account: str, contract: Contract, size, cost) -> None:
        self.positions[(account, contract.conId)] = (contract, D(size), D(cost))

    def position_rows(self, account: str, *, first: Optional[int] = None, ib: Optional[IB] = None) -> None:
        """PART of an answer to a positions request arrives: the rows of
        ``account`` (its ``first`` rows only, when given) - and not the
        positionEnd that closes the answer. TWS answers for every account of
        the login, one row at a time; a client that looks between two socket
        reads sees ib_async's table half filled."""
        wrapper = self.wire(ib).ib.wrapper
        rows = [(owner, contract, size, cost) for (owner, _con_id), (contract, size, cost) in self.positions.items()
                if owner == account]
        for owner, contract, size, cost in rows[:first]:
            wrapper.position(owner, contract, size, cost)


# ---------------------------------------------------------------------- the stack
class _Published:
    """Where Trader publishes dataclass updates (the ZMQ socket is not under test)."""

    def __init__(self):
        self.messages: list = []

    def put(self, message) -> None:
        self.messages.append(message)


class OwnedClock:
    """Time for the Trader's periodic jobs, moved by the test.

    ``setup_subscriptions`` arms its periodic work (the PnL push, the pulse,
    the execution-replay retry) on ``trader.scheduler`` and uses one method of
    it: ``schedule_periodic(period, action)``. In production that is reactivex's
    ``AsyncIOThreadSafeScheduler`` on the wall clock. With this in its place the
    JOBS are still the ones the production code armed - nothing here knows what
    they do - and only the passing of time is the test's: ``advance`` runs every
    live job once for each whole period that has passed, on the calling
    (event-loop) thread as the real scheduler does, and says how many runs that
    was. A job that was disposed of - every reconnect disposes of the previous
    connection's - never runs again."""

    def __init__(self):
        self.now = 0.0
        self._jobs: list = []

    def schedule_periodic(self, period, action, state=None):
        job = SimpleNamespace(period=float(period), action=action, state=state, due=self.now + float(period),
                              live=True)
        self._jobs.append(job)
        return Disposable(lambda: setattr(job, 'live', False))

    def advance(self, seconds: float) -> int:
        end, runs = self.now + seconds, 0
        while True:
            due = [job for job in self._jobs if job.live and job.due <= end]
            if not due:
                break
            job = min(due, key=lambda job: job.due)
            self.now, job.due = job.due, job.due + job.period
            job.state = job.action(job.state)
            runs += 1
        self.now = end
        return runs


def build_trader(tmp_path, account: str, *, client_id: int = 7) -> Trader:
    """A Trader built by its own constructor, with the collaborators
    ``Trader.connect()`` creates - minus the ZMQ servers, the universe store
    and the executioner, which the broker-truth path does not use.

    One simplification: the tracker's journal is attached here BEFORE the
    socket is opened. ``Trader.connect()`` opens the socket first and attaches
    the journal further down, so the connected event can run in between; that
    order has its own test in tests/test_setup_subscriptions_wiring.py."""
    trader = Trader(
        ib_server_address='scripted-gateway', ib_server_port=4002, trading_runtime_ib_client_id=client_id,
        ib_account=account, duckdb_path=str(tmp_path / 'mmr.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://scripted', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://scripted', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://scripted', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://scripted', zmq_messagebus_server_port=1,
        paper_trading=True)
    trader.client = IBAIORx(trader.ib_server_address, trader.ib_server_port, client_id, account)
    trader.event_store = EventStore(trader.duckdb_path)
    trader.order_tracker.set_event_store(trader.event_store)
    trader.zmq_pubsub_server = _Published()
    # The one-shot startup reconcile sleeps 8 s and then reads the broker
    # again; it has its own tests and is kept out of these.
    trader._startup_reconciled = True
    return trader


@dataclasses.dataclass
class Stack:
    trader: Trader
    gateway: ScriptedGateway

    @property
    def ib(self) -> IB:
        return self.trader.client.ib

    @property
    def tracker(self):
        return self.trader.order_tracker

    async def connect(self) -> IB:
        """Open the socket the way the reconnect loop does after its back-off
        (``Trader.disconnected_event``): connect, then ``connected_event``. On
        a first connect the same ``connected_event`` is run by ib_async's
        connectedEvent instead."""
        await self.trader.client.connect_async()
        await self.trader.connected_event()
        return self.ib

    def follow_the_socket(self) -> None:
        """Register the two handlers ``Trader.connect()`` registers, so that a
        dropped socket starts the real reconnect loop."""
        ib = self.ib
        ib.connectedEvent += self.trader.connected_event
        ib.disconnectedEvent += self.trader.disconnected_event

    def own_the_clock(self) -> OwnedClock:
        """Before the first connect: the periodic jobs ``setup_subscriptions``
        arms from now on run when the test moves the clock, not on the wall
        clock (``setup_subscriptions`` creates its own scheduler only when the
        Trader has none)."""
        control(self.trader.scheduler is None, 'the clock is handed over before anything was armed')
        clock = self.trader.scheduler = OwnedClock()
        return clock

    async def reconnected(self, old: IB) -> IB:
        """Wait for the reconnect loop to finish on a new connection."""
        await until(lambda: self.ib is not old and self.ib.isConnected(), 'a new connection')
        await until(lambda: not getattr(self.trader, '_reconnecting', False)
                    and not self.trader._in_connected_event, 'the reconnect loop to finish')
        return self.ib

    async def settled(self) -> None:
        """Every broker message delivered so far is in the journal and the ledger."""
        await asyncio.sleep(0)
        control(await asyncio.to_thread(self.tracker.flush, 10.0), f'the journal to drain: {self.tracker.health}')

    def rows(self) -> dict:
        """Tracker rows by (account, permanent id)."""
        return {(row['account'], row['permId']): row for row in self.tracker.snapshot()}

    def fills(self) -> list:
        return fill_events(self.trader.event_store)

    async def close(self) -> None:
        trader = self.trader
        for ib in {wire.ib for wire in self.gateway.wires} | {self.ib}:
            ib.connectedEvent.disconnect(trader.connected_event)
            ib.disconnectedEvent.disconnect(trader.disconnected_event)
        for disposable in trader.disposables:
            with contextlib.suppress(Exception):
                disposable.dispose()
        trader.disposables.clear()
        trader._invalidate_account_pnl()
        await asyncio.to_thread(trader.order_tracker.close)
        self.ib.disconnect()
        await asyncio.sleep(0)


@contextlib.asynccontextmanager
async def broker_stack(tmp_path, accounts, *, client_id: int = 7, gateway: Optional[ScriptedGateway] = None):
    """``accounts[0]`` is the account MMR is pinned to; the others are accounts
    the same login also manages. The socket is not opened: script the broker,
    then ``await stack.connect()``."""
    gateway = gateway or ScriptedGateway(accounts)
    trader = build_trader(tmp_path, accounts[0], client_id=client_id)
    gateway.serve(trader.client)
    loop = asyncio.get_running_loop()
    loop.create_connection = gateway.create_connection      # instance attribute: this loop only
    stack = Stack(trader, gateway)
    try:
        yield stack
    finally:
        try:
            await stack.close()
        finally:
            del loop.create_connection


@contextlib.asynccontextmanager
async def connected_ib(gateway: ScriptedGateway, *, client_id: int = 7, account: str = ''):
    """A bare ib_async ``IB`` connected to the scripted gateway (startup sync
    included), for code that takes an ``ib`` and nothing else."""
    from trader.common.ib_compat import new_ib
    ib = new_ib()
    gateway.serve(ib)
    loop = asyncio.get_running_loop()
    loop.create_connection = gateway.create_connection
    try:
        await ib.connectAsync('scripted-gateway', 4002, clientId=client_id, account=account or gateway.accounts[0])
        yield ib
    finally:
        ib.disconnect()
        await asyncio.sleep(0)
        del loop.create_connection


# ---------------------------------------------------------------------- helpers
async def until(predicate: Callable[[], bool], what: str, timeout: float = 10.0) -> None:
    """Let the loop run until ``predicate`` holds. The deadline only stops a
    wrong implementation from hanging the suite; no assertion depends on it."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise ControlFailed(f'gave up waiting for {what}')
        await asyncio.sleep(0.002)


def fill_events(store) -> list:
    """ORDER_FILLED rows in the order they were journaled (the store answers
    newest first, by timestamp). The row id is that order; the timestamp is a
    wall-clock reading and decides nothing here."""
    rows = store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED)
    return sorted(rows, key=lambda event: event.id)


def skip_reconnect_backoff(monkeypatch) -> None:
    """``Trader.disconnected_event`` sleeps 2 s .. 120 s before each attempt.
    Waits of a second or more return at once; shorter ones are real."""
    real_sleep = asyncio.sleep

    async def sleep(delay, result=None):
        return await real_sleep(0 if delay >= 1 else delay, result)

    monkeypatch.setattr(asyncio, 'sleep', sleep)


def shorten_startup_sync(monkeypatch, seconds: float) -> None:
    """ib_async gives each startup request ``timeout`` seconds (IBAIORx asks
    for 10). A test about a startup fetch that TIMES OUT uses a shorter one."""
    original = IB.connectAsync

    async def connect(self, *args, **kwargs):
        kwargs['timeout'] = seconds
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(IB, 'connectAsync', connect)


def stock(symbol: str, con_id: int, currency: str = 'USD') -> Contract:
    from ib_async import Stock
    return Stock(symbol, 'SMART', currency, conId=con_id)


def broker_order(contract: Contract, *, order_id: int, perm_id: int, account: str, action: str, quantity,
                 order_type: str = 'LMT', owner: str = 'owner', intent: str = '', client_id: int = 7,
                 status: str = 'Submitted', filled=0, avg_price=0, **fields) -> BrokerOrder:
    reference = f'{owner}|mmr:{intent}' if intent else owner
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, account=account, action=action,
                  orderType=order_type, totalQuantity=D(quantity), orderRef=reference, tif='GTC', **fields)
    return BrokerOrder(contract, order, status=status, filled=D(filled), avg_price=D(avg_price))


SESSION = SimpleNamespace(
    # A fixed broker clock for executions: Tuesday 2026-12-08, 15:00 New York.
    at=dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc))
