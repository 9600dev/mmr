"""Scaffolding shared by the price-provenance tests: a clock that does not have
to be waited for, and a real ``IBAIORx`` with both directions of its wire in
view.

Nothing here decides anything. ``IBAIORx``, ib_async's ``IB``, its decoder,
wrapper, request ids and stream registry are the real ones (made API-ready by
``tests/ib3_harness.py``); what is replaced is the socket. Outbound, every
frame the client writes is kept and decoded, so a test reads what IBKR would
have been sent: the protobuf ``MarketDataRequest`` with its snapshot flag and
its regulatory-snapshot flag, the cancel, the market-data type. Inbound,
ticks, market-data types, halts, the parameters IBKR states for a request (its
minimum tick) and errors are protobuf frames pushed through
``Client._onSocketHasData`` - the function the socket calls - so a Ticker is
filled by ib_async's own code and an error reaches ``IBAIORx`` the way it does
in production.

The waits of the snapshot path are 4 s, 2 s and 15 s. ``run_virtual`` runs a
coroutine on an event loop whose clock jumps to the next timer instead of
sleeping until it, so a silent quote costs its 15 seconds in ``loop.time()``
and nothing on the wall: the bounds can be asserted exactly, in both
directions, on a busy machine. Do not use it for code that hands work to a
thread (``asyncio.to_thread``): the clock would run ahead while the thread
works. The order paths do that; they are driven on an ordinary loop.

A path that begins on the CLIENT's side of the RPC - ``MMR.approve`` sizing a
proposal's amount on a quote it asks the server for - is driven through
``InProcessRpc``: the SDK's client with the two ZMQ sockets taken out and
nothing else, so what the client is handed has crossed the wire's codec.
"""
from __future__ import annotations

import asyncio
import struct
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Optional

from ib_async import Contract

from ib3_harness import PROTOBUF_MSG_ID, make_ready, proto_frame
from trader.listeners.ibreactive import IBAIORx

# IBKR's ids for the messages of this slice.
OUT_MKT_DATA, OUT_CANCEL_MKT_DATA, OUT_MARKET_DATA_TYPE = 1, 2, 59
IN_TICK_PRICE, IN_TICK_SIZE, IN_ERROR, IN_TICK_GENERIC, IN_SNAPSHOT_END, IN_MARKET_DATA_TYPE = 1, 2, 4, 45, 57, 58
IN_TICK_REQ_PARAMS = 81
# ... and of the account requests a connection makes when it is set up, with
# the "that is all" message that answers each for an account with nothing in it.
OUT_OPEN_ORDERS, OUT_EXECUTIONS, OUT_ALL_OPEN_ORDERS, OUT_POSITIONS, OUT_COMPLETED_ORDERS = 5, 7, 16, 61, 99
IN_OPEN_ORDERS_END, IN_EXECUTIONS_END, IN_POSITIONS_END, IN_COMPLETED_ORDERS_END = 53, 55, 62, 102

# IBKR tick types: the live ones and the delayed ones ib_async writes into the
# SAME Ticker fields.
LIVE_TICKS = dict(bid=1, ask=2, last=4, high=6, low=7, volume=8, close=9, open=14, halted=49)
DELAYED_TICKS = dict(bid=66, ask=67, last=68, high=72, low=73, volume=74, close=75, open=76, halted=90)
SHORTABLE_SHARES_TICK = 89
# ... and the ticks that carry the size of a side ALONE, which IBKR sends when only the size has changed.
LIVE_SIZE_TICKS = dict(bid=0, ask=3, last=5)


class KnownDefect(AssertionError):
    """The one failure an ``xfail(strict=True, raises=KnownDefect)`` test of
    this group is allowed: the registered defect it names.

    A bare ``xfail`` expects ANY failure, so a broken fixture or a control that
    stopped holding would be reported as the expected failure. These tests
    assert their set-up and their controls with plain ``assert`` - which fails
    the test for real - and raise this only where the defect itself shows.
    """


def known_defect(holds: bool, message: str) -> None:
    """``assert holds`` for the statement a registered defect violates today."""
    if not holds:
        raise KnownDefect(message)


class VirtualClockLoop(asyncio.SelectorEventLoop):
    """An event loop whose clock advances to the next timer instead of
    sleeping until it.

    asyncio asks its selector to block for the time left until the earliest
    timer. Here that time is added to the clock and the selector is polled
    without blocking. With nothing ready and no timer the loop could only wait
    for the outside world, which a test of this kind does not have: that is a
    deadlock, and it is raised rather than hung on.
    """

    def __init__(self) -> None:
        super().__init__()
        self._virtual_now = 0.0
        poll = self._selector.select

        def select(timeout: Optional[float] = None):
            if timeout is None:
                raise RuntimeError(
                    'virtual clock: nothing is scheduled and nothing is ready - the code under test is '
                    'waiting for something that will never happen')
            if timeout > 0:
                self._virtual_now += timeout
            return poll(0)

        self._selector.select = select  # type: ignore[method-assign]

    def time(self) -> float:
        return self._virtual_now


def run_virtual(main: Callable[[], Awaitable[Any]]) -> Any:
    """Run ``main()`` to completion on a ``VirtualClockLoop`` and return its result."""
    with asyncio.Runner(loop_factory=VirtualClockLoop) as runner:
        return runner.run(main())  # type: ignore[arg-type]


def now() -> float:
    """The running loop's clock (virtual seconds under ``run_virtual``)."""
    return asyncio.get_running_loop().time()


def at(delay: float, action: Callable[[], Any]) -> None:
    """Run ``action`` ``delay`` seconds from now on the running loop."""
    asyncio.get_running_loop().call_later(delay, action)


def stock(con_id: int, symbol: str, currency: str = 'USD', exchange: str = 'SMART',
          primary: str = 'NASDAQ') -> Contract:
    return Contract(secType='STK', conId=con_id, symbol=symbol, exchange=exchange,
                    primaryExchange=primary, currency=currency)


class InProcessRpc:
    """The SDK's RPC client with the two ZMQ sockets taken out - and nothing
    else.

    ``MMR`` reaches trader_service through ``client.rpc(return_type=...)``,
    which hands back a proxy whose every method call is one request. Here a
    call is carried the way ``RPCClient`` and ``RPCServer`` carry it:

    * the request is packed with the wire codec and unpacked again, so the
      server method receives what the wire delivers;
    * it is dispatched by ``RPCServer``'s own request handler on the server's
      event loop: only a registered ``@rpcmethod`` runs, and an exception
      becomes the error reply the real server sends;
    * the reply is packed and then unpacked through the restricted unpickler,
      and becomes a return value or a raised exception by the client's own
      two functions.

    So the client-side code under test is handed what it is handed in
    production: a Ticker that has crossed the wire - a copy, holding the
    fields the codec carries - not the server's live object.

    The SDK is synchronous and blocks on each call, so it must run on a
    thread of its own (``asyncio.to_thread``) while ``loop`` runs the server:
    that is why this is for ordinary event loops, not ``run_virtual``.
    """
    is_setup = True

    def __init__(self, api: Any, loop: asyncio.AbstractEventLoop, timeout: float = 60.0) -> None:
        self._api, self._loop, self._timeout = api, loop, timeout

    def rpc(self, return_type: Any = None, *, timeout: Optional[float] = None) -> Any:
        return _InProcessCall(self, return_type)

    def call(self, name: str, args: tuple, kwargs: dict, return_type: Any) -> Any:
        from trader.messaging.clientserver import (
            RPCServer, _convert_return_type, _reconstruct_rpc_exception, pack, unpack,
        )
        request = pack({'method': name, 'args': args, 'kwargs': kwargs, 'req_id': 'in-process'})
        replies: list = []

        class _ReplySocket:                              # where RPCServer writes its reply
            async def send_multipart(self, frames: list) -> None:
                replies.append(frames[-1])

        async def on_the_server() -> None:
            server = SimpleNamespace(instance=self._api, socket=_ReplySocket())
            await RPCServer._handle_request(server, b'in-process', unpack(request))

        asyncio.run_coroutine_threadsafe(on_the_server(), self._loop).result(self._timeout)
        response = unpack(replies[0])
        if response.get('error'):
            raise _reconstruct_rpc_exception(response.get('exc_type', 'Exception'), response.get('exc_args', ()))
        result = response.get('result')
        if return_type and result is not None:
            result = _convert_return_type(result, return_type)
        return result


class _InProcessCall:
    """``client.rpc(return_type=...)``: an attribute is a method name, calling it is the request."""

    def __init__(self, client: InProcessRpc, return_type: Any) -> None:
        self._client, self._return_type = client, return_type

    def __getattr__(self, name: str) -> Callable[..., Any]:
        return lambda *args, **kwargs: self._client.call(name, args, kwargs, self._return_type)


class Wire:
    """A real ``IBAIORx`` whose socket is this object.

    ``sent()`` is what was written, decoded, in order::

        ('type', 1)                                    reqMarketDataType
        ('request', req_id, con_id, snapshot, ticks)   reqMktData; ``ticks`` is the generic tick list
        ('regulatory request', req_id, con_id, snapshot, ticks)
                                                       reqMktData with ``regulatorySnapshot`` set
        ('cancel', req_id)                             cancelMktData

    A REGULATORY snapshot is a different thing to ask IBKR for - it is billed
    per request - and nothing in MMR asks for one. It is therefore recorded
    under a kind of its own, not as a ``'request'`` with one more flag, so
    that no test has to remember to look at a flag:

    * a comparison with an expected record differs in the kind;
    * ``requests()`` lists it with the others, so "nothing was requested"
      is never true of a request IBKR bills for;
    * ``request_id()`` - the request a test goes on to answer - refuses it;
    * ``regulatory()`` lists only these.

    Everything else the client writes (the API start, account requests) is
    left out of that list and available through ``frames``.
    """

    def __init__(self, account: str = 'DU_FAKE', rx: Optional[IBAIORx] = None,
                 answer_account_requests: bool = False) -> None:
        self.rx = rx if rx is not None else IBAIORx('127.0.0.1', 1, 1, ib_account=account)
        self.account = account
        self.answer_account_requests = answer_account_requests
        self.frames: list = []
        #: the outbound record of every connection this object has been the socket of, oldest first
        self.connections: list = []
        #: (which connection, request id) of every request IBKR has reported its market-data type for
        self._typed: set = set()
        self.attach()

    # ------------------------------------------------------------------ the socket
    def attach(self) -> None:
        """Make the CURRENT ``rx.ib`` API-ready, as a connect does, and take
        its socket. Called again after ``IBAIORx`` replaced its ``IB``."""
        ib = self.rx.ib
        self.ib = ib
        self.frames = make_ready(ib, account=self.account)
        self.connections.append(self.frames)
        ib.client.conn.sendMsg = self._written
        ib.client.conn.disconnect = lambda: None        # there is no transport to close
        # IBAIORx.connect() hands IB's error stream to its handler; nothing
        # else does, and without it no error reaches error_subject.
        handler = self.rx._IBAIORx__handle_error
        if handler not in ib.errorEvent:
            ib.errorEvent += handler
        self.rx._shutdown = False

    @staticmethod
    def _decode(frame: bytes):
        """``(message id, payload)`` of a written frame, or None for the handshake."""
        (length,), body = struct.unpack('>I', frame[:4]), frame[4:]
        if len(body) != length or len(body) < 4:
            return None
        (wire_id,) = struct.unpack('>I', body[:4])
        return wire_id - PROTOBUF_MSG_ID, body[4:]

    def _written(self, frame: bytes) -> None:
        self.frames.append(frame)
        if self.answer_account_requests:
            decoded = self._decode(frame)
            if decoded is not None:
                self._answer_empty_account(*decoded)

    def _answer_empty_account(self, message_id: int, payload: bytes) -> None:
        """Answer an account request of a connection set-up as IBKR answers
        it for an account that holds nothing: no orders, no fills, no
        positions. (``answer_account_requests``; off unless asked for.)"""
        from ib_async._pb import (CompletedOrdersEnd_pb2, ExecutionDetailsEnd_pb2, ExecutionRequest_pb2,
                                  OpenOrdersEnd_pb2, PositionEnd_pb2)
        if message_id == OUT_COMPLETED_ORDERS:
            reply = proto_frame(IN_COMPLETED_ORDERS_END, CompletedOrdersEnd_pb2.CompletedOrdersEnd())
        elif message_id == OUT_EXECUTIONS:
            req_id = ExecutionRequest_pb2.ExecutionRequest.FromString(payload).reqId
            reply = proto_frame(IN_EXECUTIONS_END, ExecutionDetailsEnd_pb2.ExecutionDetailsEnd(reqId=req_id))
        elif message_id == OUT_POSITIONS:
            reply = proto_frame(IN_POSITIONS_END, PositionEnd_pb2.PositionEnd())
        elif message_id in (OUT_OPEN_ORDERS, OUT_ALL_OPEN_ORDERS):
            reply = proto_frame(IN_OPEN_ORDERS_END, OpenOrdersEnd_pb2.OpenOrdersEnd())
        else:
            return
        ib = self.ib
        asyncio.get_running_loop().call_soon(lambda: ib.client._onSocketHasData(reply))

    def sent(self, since: int = 0, frames: Optional[list] = None) -> list:
        """The decoded record of the current connection (or of ``frames``,
        one of ``connections``), from position ``since``."""
        out = []
        for frame in (self.frames if frames is None else frames)[since:]:
            decoded = self._decode(frame)
            if decoded is None:
                continue                                 # the handshake request
            message_id, payload = decoded
            if message_id == OUT_MARKET_DATA_TYPE:
                from ib_async._pb import MarketDataTypeRequest_pb2
                out.append(('type', MarketDataTypeRequest_pb2.MarketDataTypeRequest.FromString(payload).marketDataType))
            elif message_id == OUT_MKT_DATA:
                from ib_async._pb import MarketDataRequest_pb2
                request = MarketDataRequest_pb2.MarketDataRequest.FromString(payload)
                kind = 'regulatory request' if request.regulatorySnapshot else 'request'
                out.append((kind, request.reqId, request.contract.conId, bool(request.snapshot),
                            request.genericTickList))
            elif message_id == OUT_CANCEL_MKT_DATA:
                from ib_async._pb import CancelMarketData_pb2
                out.append(('cancel', CancelMarketData_pb2.CancelMarketData.FromString(payload).reqId))
        return out

    def mark(self) -> int:
        """A position in the outbound record, for ``sent(since=...)``."""
        return len(self.frames)

    def requests(self, con_id: Optional[int] = None, since: int = 0) -> list:
        """EVERY market-data request written (for ``con_id``): quotes,
        streams - and regulatory snapshots, each under its own kind. An empty
        list means nothing was asked of IBKR, billed or not."""
        return [m for m in self.sent(since)
                if m[0] in ('request', 'regulatory request') and (con_id is None or m[2] == con_id)]

    def regulatory(self, since: int = 0) -> list:
        """The requests written with the regulatory-snapshot flag: each is
        billed by IBKR, and no caller of the quote path asks for one."""
        return [m for m in self.sent(since) if m[0] == 'regulatory request']

    def request_id(self, con_id: int, since: int = 0) -> int:
        """The id of the newest market-data request written for ``con_id`` -
        the one a test goes on to answer. A regulatory snapshot is not a
        request any test here means to answer, and is refused by name."""
        found = self.requests(con_id, since)
        assert found, f'no market-data request was written for conId {con_id}: {self.sent(since)}'
        assert found[-1][0] == 'request', (
            f'the market-data request written for conId {con_id} is a REGULATORY snapshot - billed by IBKR per '
            f'request, and asked for by no caller of the quote path: {found[-1]}')
        return found[-1][1]

    def cancels(self, since: int = 0) -> list:
        return [m[1] for m in self.sent(since) if m[0] == 'cancel']

    def types(self, since: int = 0) -> list:
        return [m[1] for m in self.sent(since) if m[0] == 'type']

    # ------------------------------------------------------------------ what IBKR sends
    def receive(self, *frames: bytes) -> None:
        """One TCP packet holding ``frames``: ib_async stamps the tickers it
        touched and emits them once, when the packet has been processed."""
        self.ib.client._onSocketHasData(b''.join(frames))

    @staticmethod
    def price_frame(req_id: int, tick_type: int, price: float, size: float = 100.0) -> bytes:
        from ib_async._pb import TickPrice_pb2
        return proto_frame(IN_TICK_PRICE, TickPrice_pb2.TickPrice(
            reqId=req_id, tickType=tick_type, price=price, size=str(size), attrMask=0))

    @staticmethod
    def size_frame(req_id: int, tick_type: int, size: float) -> bytes:
        from ib_async._pb import TickSize_pb2
        return proto_frame(IN_TICK_SIZE, TickSize_pb2.TickSize(reqId=req_id, tickType=tick_type, size=str(size)))

    @staticmethod
    def generic_frame(req_id: int, tick_type: int, value: float) -> bytes:
        from ib_async._pb import TickGeneric_pb2
        return proto_frame(IN_TICK_GENERIC, TickGeneric_pb2.TickGeneric(
            reqId=req_id, tickType=tick_type, value=value))

    @staticmethod
    def type_frame(req_id: int, kind: int) -> bytes:
        from ib_async._pb import MarketDataType_pb2
        return proto_frame(IN_MARKET_DATA_TYPE, MarketDataType_pb2.MarketDataType(reqId=req_id, marketDataType=kind))

    @staticmethod
    def error_frame(req_id: int, code: int, text: str) -> bytes:
        from ib_async._pb import ErrorMessage_pb2
        return proto_frame(IN_ERROR, ErrorMessage_pb2.ErrorMessage(id=req_id, errorCode=code, errorMsg=text))

    @staticmethod
    def snapshot_end_frame(req_id: int) -> bytes:
        from ib_async._pb import TickSnapshotEnd_pb2
        return proto_frame(IN_SNAPSHOT_END, TickSnapshotEnd_pb2.TickSnapshotEnd(reqId=req_id))

    @staticmethod
    def request_params_frame(req_id: int, min_tick: str, bbo_exchange: str = 'a60001', permissions: int = 3) -> bytes:
        from ib_async._pb import TickReqParams_pb2
        return proto_frame(IN_TICK_REQ_PARAMS, TickReqParams_pb2.TickReqParams(
            reqId=req_id, minTick=min_tick, bboExchange=bbo_exchange, snapshotPermissions=permissions))

    def quote_frames(self, req_id: int, *, delayed: bool = False, sizes: Optional[dict] = None,
                     **fields: float) -> list:
        """Frames for the named fields, as IBKR words them.

        ``bid`` / ``ask`` / ``last`` of -1 are IBKR's "no quote on this side"
        / "no last trade": a price tick of -1 with a size of 0. ``volume`` and
        ``shortable`` are size / generic ticks; ``halted`` is the halt tick.

        IBKR sends the size of a side in the same message as its price.
        ``sizes`` names it, side by side (``sizes={'bid': 300.0}``); a side
        that is not named there carries 100. Beside -1 the size is 0, whatever
        ``sizes`` says: that pair is how IBKR words "no quote".
        """
        ticks = DELAYED_TICKS if delayed else LIVE_TICKS
        frames = []
        for name, value in fields.items():
            if name in ('bid', 'ask', 'last'):
                size = 0.0 if value == -1 else (sizes or {}).get(name, 100.0)
                frames.append(self.price_frame(req_id, ticks[name], value, size))
            elif name in ('close', 'open', 'high', 'low'):
                frames.append(self.price_frame(req_id, ticks[name], value, 0.0))
            elif name == 'volume':
                frames.append(self.size_frame(req_id, ticks['volume'], value))
            elif name == 'halted':
                frames.append(self.generic_frame(req_id, ticks['halted'], value))
            elif name == 'shortable':
                frames.append(self.size_frame(req_id, SHORTABLE_SHARES_TICK, value))
            else:
                raise ValueError(f'unknown quote field {name!r}')
        return frames

    def quote(self, req_id: int, *, delayed: bool = False, sizes: Optional[dict] = None, **fields: float) -> None:
        """Deliver ``fields`` for ``req_id`` in one packet (``sizes``: see ``quote_frames``).

        A quote says of what type it is: IBKR reports the market-data type it
        serves a request with (``data_type``). Where a test has staged no such
        message for ``req_id``, its first quote brings one, at the head of
        the same packet: LIVE, or DELAYED for a quote worded in the delayed
        ticks. The receive time needs no help - ib_async stamps the Ticker
        when the packet has been processed."""
        frames = self.quote_frames(req_id, delayed=delayed, sizes=sizes, **fields)
        if frames and (len(self.connections), req_id) not in self._typed:
            self._typed.add((len(self.connections), req_id))
            frames.insert(0, self.type_frame(req_id, 3 if delayed else 1))
        self.receive(*frames)

    def data_type(self, req_id: int, kind: int) -> None:
        self._typed.add((len(self.connections), req_id))
        self.receive(self.type_frame(req_id, kind))

    def error(self, req_id: int, code: int, text: str) -> None:
        self.receive(self.error_frame(req_id, code, text))

    def snapshot_end(self, req_id: int) -> None:
        self.receive(self.snapshot_end_frame(req_id))

    def request_params(self, req_id: int, min_tick: str) -> None:
        """What IBKR says about a market-data request before its ticks: the
        instrument's minimum tick (a decimal string on the wire), with the
        exchange map and the snapshot permissions."""
        self.receive(self.request_params_frame(req_id, min_tick))

    # ------------------------------------------------------------------ streams
    def open_stream(self, contract: Contract, *, delayed: bool = False) -> int:
        """A live stream for ``contract`` opened the way ``Trader.publish_contract``
        opens a strategy's feed, and its request id."""
        mark = self.mark()
        self.rx.subscribe_contract_direct(contract, delayed=delayed)
        return self.request_id(contract.conId, mark)

    def stream_is_live(self, contract: Contract) -> bool:
        """The instrument still has a streaming request and the 10197
        recovery loop still knows about it."""
        return self.rx._has_market_data_stream(contract) and hash(contract) in self.rx._streaming_contracts
