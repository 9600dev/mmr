"""The wire between ib_async and the simulated gateway.

ib_async 3 speaks IBKR's protobuf protocol. One frame is a 4-byte big-endian
length and a body; after the handshake a body opens with a 4-byte message id
(IBKR's id plus 200) followed by the protobuf message. Only the handshake is
text: the client sends ``API\\0`` and a framed ``v<min>..<max>``, the server
answers one framed ``<version>\\0<time>\\0``.

This module holds what both ends of that wire need and nothing about what a
broker does:

    IN / OUT          message ids in each direction
    frame, proto      building a frame for the client
    FrameReader       splitting the client's byte stream into messages
    MemoryTransport   what ib_async's ``Connection`` is given instead of a socket
    OrderFrame        ONE ``PlaceOrderRequest`` exactly as the socket carried it:
                      fields as text and presence, never an object the code
                      under test built. This is the evidence the specification
                      reads; a defect in how an order is ENCODED is visible here
                      and nowhere earlier.
    CancelFrame       one cancel request, likewise
    client_on_virtual_time
                      the one decision ib_async makes on the WALL clock, put on
                      the world's clock

Nothing here imports ``trader``. The message classes are ib_async's own
generated protobuf bindings: the gateway speaks the client's dialect by
construction, and a frame the client cannot decode is counted by the client
(``ib.wrapper.tally.decodeFailures``), which fails the run.
"""
from __future__ import annotations

import asyncio
import contextlib
import struct
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Iterator, Optional

import ib_async._pb_msgids as OUT                   # client -> gateway message ids, ib_async's own table
from google.protobuf import text_format

__all__ = [
    'CancelFrame', 'FrameReader', 'IN', 'IN_NAMES', 'MemoryTransport', 'OUT', 'OUT_NAMES', 'OrderFrame',
    'PROTOBUF_MSG_ID', 'SERVER_VERSION', 'client_on_virtual_time', 'decimal_or_none', 'decimal_text', 'frame',
    'handshake_answer', 'one_line', 'proto',
]

PROTOBUF_MSG_ID = 200
SERVER_VERSION = 228                               # Gateway 10.53, what production answers at


class IN:
    """Gateway -> client message ids (IBKR's canonical ids; ib_async's decoder table is the authority,
    and ``test_every_frame_the_gateway_sends_is_one_ib_async_decodes`` holds this list to it)."""
    TICK_PRICE = 1
    TICK_SIZE = 2
    ORDER_STATUS = 3
    ERROR = 4
    OPEN_ORDER = 5
    ACCOUNT_VALUE = 6
    NEXT_VALID_ID = 9
    CONTRACT_DATA = 10
    EXECUTION = 11
    MANAGED_ACCOUNTS = 15
    CURRENT_TIME = 49
    CONTRACT_DATA_END = 52
    OPEN_ORDERS_END = 53
    ACCOUNT_END = 54
    EXECUTIONS_END = 55
    SNAPSHOT_END = 57
    MARKET_DATA_TYPE = 58
    COMMISSION = 59
    POSITION = 61
    POSITION_END = 62
    ACCOUNT_MULTI_END = 74
    PNL = 94
    COMPLETED_ORDER = 101
    COMPLETED_END = 102
    CONFIG = 110


IN_NAMES = {value: name for name, value in vars(IN).items() if name.isupper()}
OUT_NAMES = {value: name for name, value in vars(OUT).items()
             if name.isupper() and isinstance(value, int) and name != 'PROTOBUF_MSG_ID'}


# ---------------------------------------------------------------------------
# Frames
# ---------------------------------------------------------------------------

def frame(body: bytes) -> bytes:
    return struct.pack('>I', len(body)) + body


def proto(message_id: int, message) -> bytes:
    """One protobuf frame for the client: length, wire id (canonical + 200), message."""
    return frame(struct.pack('>I', PROTOBUF_MSG_ID + message_id) + message.SerializeToString())


def handshake_answer(server_version: int, connection_time: str) -> bytes:
    return frame(f'{server_version}\x00{connection_time}\x00'.encode())


def one_line(message) -> str:
    """A protobuf message as one line of text: present fields only, in field order.
    The canonical form for transcripts and digests (bytes need not be canonical)."""
    return text_format.MessageToString(message, as_one_line=True)


class FrameReader:
    """Splits the bytes a client writes into messages, however they are chunked.

    ``feed(data)`` returns a list of ``('handshake', (min, max))`` (once, first) and
    ``('message', canonical_id, payload)``. A frame that is not a protobuf message, or
    a handshake that is not one, is returned as ``('garbage', bytes)``: the gateway
    records it as a fault and never guesses.
    """

    def __init__(self):
        self._buffer = b''
        self._greeted = False

    def feed(self, data: bytes) -> list:
        self._buffer += data
        found = []
        if not self._greeted:
            if len(self._buffer) < 4:
                return found
            if not self._buffer.startswith(b'API\0'):
                found.append(('garbage', self._buffer))
                self._buffer = b''
                return found
            if len(self._buffer) < 8:
                return found
            (length,) = struct.unpack('>I', self._buffer[4:8])
            if len(self._buffer) < 8 + length:
                return found
            text = self._buffer[8:8 + length].decode(errors='replace')
            self._buffer = self._buffer[8 + length:]
            self._greeted = True
            versions = text.split(' ', 1)[0]
            try:
                low, high = versions[1:].split('..')
                found.append(('handshake', (int(low), int(high))))
            except ValueError:
                found.append(('garbage', text.encode()))
        while len(self._buffer) >= 4:
            (length,) = struct.unpack('>I', self._buffer[:4])
            if len(self._buffer) < 4 + length:
                break
            body, self._buffer = self._buffer[4:4 + length], self._buffer[4 + length:]
            if len(body) < 4:
                found.append(('garbage', body))
                continue
            (wire_id,) = struct.unpack('>I', body[:4])
            if wire_id <= PROTOBUF_MSG_ID:
                found.append(('garbage', body))    # a text frame: ib_async 3 sends none
                continue
            found.append(('message', wire_id - PROTOBUF_MSG_ID, body[4:]))
        return found


# ---------------------------------------------------------------------------
# The transport
# ---------------------------------------------------------------------------

class MemoryTransport(asyncio.Transport):
    """What ib_async's ``Connection`` (an ``asyncio.Protocol``) is given instead of a socket.

    Client to peer: ``write`` hands the bytes to ``peer.received(transport, data)`` at once.
    Peer to client: ``deliver`` calls ``protocol.data_received``; the peer calls it from a
    loop callback, never from inside ``received``, so nothing arrives inside the write
    that caused it.

    Three ways it ends, each telling the client what a socket would:
        close() / abort()   the client hangs up: ``connection_lost(None)``; the peer is told
        peer_closed()       the far end closes cleanly: ``connection_lost(None)``
        drop(error)         the network dies: ``connection_lost(ConnectionResetError)``
    """

    def __init__(self, loop, protocol, peer, peername: tuple = ('simulated', 0)):
        super().__init__(extra={'peername': peername})
        self.loop, self.protocol, self.peer = loop, protocol, peer
        self.closed = False

    def write(self, data) -> None:
        if not self.closed:
            self.peer.received(self, bytes(data))

    def can_write_eof(self) -> bool:
        return True

    def write_eof(self) -> None:
        pass                                        # ib_async half-closes before it closes

    def is_closing(self) -> bool:
        return self.closed

    def close(self) -> None:
        self._end(None, by_client=True)

    def abort(self) -> None:
        self._end(None, by_client=True)

    def peer_closed(self) -> None:
        self._end(None, by_client=False)

    def drop(self, error: Optional[BaseException] = None) -> None:
        self._end(error or ConnectionResetError('connection reset by peer (simulated)'), by_client=False)

    def deliver(self, data: bytes) -> None:
        if not self.closed:
            self.protocol.data_received(data)

    def _end(self, error, by_client: bool) -> None:
        if self.closed:
            return
        self.closed = True
        if by_client:
            self.peer.hung_up(self)
        self.loop.call_soon(self.protocol.connection_lost, error)


# ---------------------------------------------------------------------------
# ib_async's own clock
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def client_on_virtual_time(loop) -> Iterator[None]:
    """Every ``IB`` built inside the block keeps its one wall-clock deadline on ``loop``'s clock.

    ib_async times everything on the event loop, with one exception. A request the
    caller gave up on (a timeout, a cancel) is still OWED its answer for 60 seconds,
    and the next answer for that key is discarded as the abandoned request's. Those 60
    seconds are read from ``time.monotonic`` (``RequestRegistry.clock``), not from the
    loop. Under virtual time a whole scenario is over in real milliseconds, so without
    this an abandoned positions or open-orders request would swallow the next answer
    for the rest of the run, where on a real clock it stops after a minute.

    The registry is rebuilt at every disconnect (and production builds a new ``IB`` at
    every reconnect), so one instance cannot be set once: the block replaces the name
    the client's wrapper constructs it by, and puts it back on exit.
    """
    import ib_async.wrapper as wrapper
    real = getattr(wrapper, 'RequestRegistry')

    def registry(**options):
        options.setdefault('clock', loop.time)
        return real(**options)

    setattr(wrapper, 'RequestRegistry', registry)
    try:
        yield
    finally:
        setattr(wrapper, 'RequestRegistry', real)


# ---------------------------------------------------------------------------
# What the socket carried
# ---------------------------------------------------------------------------

def decimal_or_none(text: Any) -> Optional[Decimal]:
    """A wire quantity as a broker reads it: a finite decimal number, or nothing."""
    if text is None:
        return None
    try:
        value = Decimal(str(text))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return value if value.is_finite() else None


def decimal_text(value: Decimal) -> str:
    """A quantity as TWS writes it: plain digits, no exponent, no trailing zeros, no signed zero."""
    text = format(value.normalize(), 'f')
    return '0' if text == '-0' else text


@dataclass
class OrderFrame:
    """One ``PlaceOrderRequest`` exactly as the socket carried it.

    Every field is what the protobuf message held: a field that was not on the
    wire reads None (``quantity_text``, ``tif``, the prices) or its protobuf
    default, and ``present`` names every ``Order`` field that WAS on the wire.
    ``kind`` and ``outcome`` are the gateway's: what the frame was to the broker
    and what the broker did with it ON ARRIVAL. For an order that was staged
    (``transmit`` off) that is decided when the frame that transmits its family
    arrives: an entry the broker rejects there reads ``rejected:<code>``, and
    what was attached to it ``cancelled:202``. Whatever happens to the order
    later (a fill, a cancel, a rejection that comes after) is in the broker's
    book, not here.
    """
    seq: int
    at: float                           # virtual seconds since the loop was built
    session: int
    client_id: int
    order_id: int
    what_if: bool
    conid: int
    symbol: str
    sec_type: str
    exchange: str
    primary_exchange: str
    currency: str
    action: str
    quantity_text: Optional[str]
    order_type: str
    limit: Optional[float]
    aux: Optional[float]
    trail_percent: Optional[float]
    trail_stop_price: Optional[float]
    tif: Optional[str]
    account: str
    order_ref: str
    transmit: bool
    parent_id: int
    oca_group: str
    oca_type: int
    outside_rth: bool
    present: frozenset
    kind: str = 'new'                   # new | child | what-if | modify | duplicate
    # an order: accepted | rejected:<code> | cancelled:202; a modification: modified | rejected:<code>;
    # a preview: answered | refused:<code> | unanswered
    outcome: str = ''
    tag: Any = None                     # whatever the harness had set as ``gateway.tag`` when it arrived

    @classmethod
    def decode(cls, request, *, seq: int, at: float, session: int, client_id: int, tag: Any = None) -> 'OrderFrame':
        contract, order = request.contract, request.order

        def number(name: str) -> Optional[float]:
            return getattr(order, name) if order.HasField(name) else None

        return cls(
            seq=seq, at=at, session=session, client_id=client_id, order_id=request.orderId,
            what_if=bool(order.whatIf), conid=contract.conId, symbol=contract.symbol, sec_type=contract.secType,
            exchange=contract.exchange, primary_exchange=contract.primaryExch, currency=contract.currency,
            action=order.action,
            quantity_text=order.totalQuantity if order.HasField('totalQuantity') else None,
            order_type=order.orderType, limit=number('lmtPrice'), aux=number('auxPrice'),
            trail_percent=number('trailingPercent'), trail_stop_price=number('trailStopPrice'),
            tif=order.tif if order.HasField('tif') else None, account=order.account, order_ref=order.orderRef,
            transmit=bool(order.transmit), parent_id=order.parentId, oca_group=order.ocaGroup,
            oca_type=order.ocaType, outside_rth=bool(order.outsideRth),
            present=frozenset(descriptor.name for descriptor, _value in order.ListFields()), tag=tag)

    @property
    def quantity(self) -> Optional[Decimal]:
        return decimal_or_none(self.quantity_text)

    def describe(self) -> str:
        prices = ''.join(f' {name} {value:g}' for name, value in (('lmt', self.limit), ('aux', self.aux))
                         if value is not None)
        attached = f', child of {self.parent_id}' if self.parent_id else ''
        staged = '' if self.transmit else ', staged'
        return (f'{"what-if " if self.what_if else ""}{self.action or "?"} '
                f'{self.quantity_text if self.quantity_text is not None else "<no quantity>"} {self.symbol} '
                f'{self.order_type}{prices} tif={self.tif or "<none>"} via {self.exchange or "<none>"}'
                f'/{self.primary_exchange or "-"} (order {self.order_id}{attached}{staged})'
                f' -> {self.outcome or "?"}')


@dataclass
class CancelFrame:
    """One cancel request as the socket carried it: an order id, or a global cancel.

    ``outcome`` and ``perm_ids`` are the gateway's: what became of the request ON ARRIVAL,
    and the broker's own identity of every order it reached. An API order id is not that
    identity: after a gateway restart one id can name two broker orders, and a judge that
    asks "which order did this call cancel" must not have to guess.
    """
    seq: int
    at: float                           # virtual seconds since the loop was built
    session: int
    client_id: int
    order_id: Optional[int]             # None: a global cancel
    outcome: str = ''                   # requested | staged | refused:10147 | refused:10148 | global
    # The order the id named at that moment (none: the broker holds no order under it); for a
    # global cancel, every order of the account that was live then, in the order they arrived.
    perm_ids: tuple = ()
    tag: Any = None
