"""The connection state machine on the real stack: a harness, not a test.

What is real: ``Trader`` (its ``__init__`` and every driver method it runs:
``connected_event``, ``setup_subscriptions``, ``disconnected_event``,
``reconnect``, the pulse, the link probe, ``publish_contract``), ``IBAIORx``
(``connect_async``, the 10197 loop, ``subscribe_contract_direct``), the order
book, the order-lifecycle tracker with its threads, and ALL of ib_async 3:
client, wrapper, decoder, request registry, stream registry, events.

What is not:

``FakeGateway``
    stands where the TCP socket to IB Gateway is. ``Connection.connectAsync``
    hands the client an in-memory transport; what the client writes is decoded
    frame by frame and answered in protobuf frames, so every reply travels
    through ib_async's own decoder. It can refuse or time out a connection,
    tell a client that its client id is in use and close on it (IB 326),
    leave a request unanswered, close the socket when a named request arrives,
    and push ticks and error codes. Everything the client asked is kept, per
    connection, in the order it arrived: that record is what the tests read.
    With it, who each connection was made AS: the address the client named,
    the client id of its start-API message, the account of every request
    that names one (``Wire.connections()``, ``Session.accounts_named()``).
    And, for every attempt, which of a wrapper's two ways in made it - the
    synchronous ``connect`` of a starting service or ``connect_async`` - which
    the wire itself does not show (``gateway.attempt_ways``).

    The login it stands for manages FOUR accounts, as an IB login can (the
    case ``Trader._assert_account_pinned`` exists for): a master, listed
    first; a sibling sub-account; the account the trader is pinned to; and
    another sibling, listed last (``login()``). Each holds positions of its
    own. So the trader's account is not the only one the login manages, nor
    the first it lists, nor the last, nor the first or the last that is not
    a master: an account taken from the login's list by its place or by its
    prefix is somebody else's. A positions request is answered with every
    account's (as IB answers it); an account-update request with the
    portfolio of the one account it names. A test that needs another login
    sets ``gateway.managed`` (and ``gateway.other_positions``) before it
    connects.

``VirtualClockLoop``
    is an ordinary selector event loop whose clock is a number. It moves only
    when the loop has nothing left to run and no worker thread owes it a
    result; then it jumps to the next timer. Every production wait keeps its
    production value (the 2..120 s backoff, the 10 s connect, the 30 s
    positions / open-orders bound, the 5 s ping, the 30 s pulse, the 60 s
    market-data retry) and fires at its own deadline, in order, in
    microseconds of real time. Nothing in ``trader/`` is patched to make a
    wait shorter.

``VirtualTime``
    stands for the module ``time`` inside ``trading_runtime``, ``ibreactive``,
    ``executioner``, ``order_acceptance`` and ``server_order_journal`` so
    ``time.monotonic()`` / ``time.time()`` there read the same number as the
    loop. No assertion in a test that uses this harness depends on the wall
    clock.

``VirtualDates``
    stands for the module ``datetime`` (``dt``) inside ``trading_runtime``
    and ``ibreactive``, so that the WALL clock as the trader and its wrapper
    read it - ``dt.datetime.now()`` - runs on with the loop's: the real
    instant, plus the seconds the loop's clock has moved. A trader has two
    records of it (when the process started, when it connected), and a
    reconnect that goes by "how long has this trader, or this link, been
    up" can keep a third of its own; with the real clock there, a trader
    that had run for a day in a test had been up for a few milliseconds by
    every reading of it. Nothing else in the process reads this clock: a
    test that reads a trader's two records against the real one sees them
    age by what ``LinkWorld.up_for`` also moves them back.

``Wire`` is the four of them together. ``LinkWorld`` adds a trader, wired as
``Trader.connect()`` wires it (trading_runtime.py 384-396): the wrapper and
the two connection handlers - and, with ``order_path=True``, the event store,
the order tracker's journal and the executioner (440-446, 492-493), which is
what an EXIT needs. The ZMQ servers, the RPC server and the risk gate are not
built: ``Trader.connect()`` itself is another package's subject.

``LinkWorld.start()`` then does what ``Trader.connect()`` does from its
connect on (397-413), in its order. The FIRST connection is made with the
SYNCHRONOUS ``IBAIORx.connect()``; the status watcher is attached; the login
is looked at, and one that production refuses to run on is refused here; the
instant is written down (``last_connect_time``). Every later connection is
``connect_async``'s, made by the trader's own reconnect loop. That is
production's sequence, and it has no other. Until 2026-12-12 the first
connection here was ``connect_async``'s as well ("both replace the IB
object, carry its handlers across, and end in ib_async's connectedEvent"),
so a trader of the tests lacked whatever a start leaves behind - and a
reconnect that goes by such a thing ran in no test
(tests/test_reconnect_harness_start.py).

WHAT THE GATEWAY DOES NOT MODEL, so no test here may lean on it: a broker. It
acknowledges an order ('Submitted') and a cancel ('Cancelled') when told to,
and nothing more - no fills, no open orders listed to a new connection, no
executions. A request it is told to leave unanswered is never answered (a
real gateway that is merely slow answers late, which ib_async treats
differently). Message contents are the minimum each decoder path needs.
IB streams ONE account's updates per connection and lets a second request
replace the first; this gateway answers every such request it gets, so a
test reads which accounts were asked for, not which one "won". The accounts
beside the trader's have no orders, no executions and no PnL. And the gateway
says "client id in use" when a test tells it to - to whoever connects next
('in_use'), to whoever connects for as long as the test says
(``turning_away = 'in_use'``), or to one client id until a given instant
(``held_client_ids``): it does not find out by itself that two of its
connections share an id.
Asked about an account the login does not manage, it answers with nothing
and an end marker; what IB says in that case is not known here, and a test
of such a login reads what the trader ASKED, not what it was told.
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import datetime
import gc
import importlib
import logging
import selectors
import struct
import time as _real_time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from ib_async import Contract
from ib_async import _pb_msgids as _M
from ib_async.client import Client
from ib_async.connection import Connection

from ib3_harness import MANAGED_ACCOUNTS, NEXT_VALID_ID, handshake_frame, proto_frame

# Every trader module a world reaches is imported HERE - when a test module
# imports this harness, which is at collection - and not first inside a test.
# The trader's logging set-up re-applies its whole configuration the first time
# each of its modules is imported, and that replaces the root logger's
# handlers, pytest's capture handler among them. With the trader imported only
# inside ``Wire`` / ``LinkWorld``, a test that built its world in its own body
# and then read the log (``caplog``) heard nothing unless an EARLIER test had
# imported the trader for it: it passed in its file and failed when selected
# alone (tests/test_reconnect_harness_alone.py).
#
# The first six are the modules this file names; the rest are the ones those
# import inside their own functions - while a trader is built, connects, sets
# up, places an order (``trader.trading.order_lifecycle`` is one, and it has a
# logger of its own).
for _module in ('trader.data.server_order_journal', 'trader.listeners.ibreactive',
                'trader.messaging.trader_service_api', 'trader.trading.executioner',
                'trader.trading.order_acceptance', 'trader.trading.trading_runtime',
                'trader.data.db_backup', 'trader.data.event_store', 'trader.data.position_groups',
                'trader.data.proposal_expiry', 'trader.data.proposal_store',
                'trader.trading.execution_replay', 'trader.trading.order_lifecycle',
                'trader.trading.position_sizing', 'trader.trading.proposal',
                'trader.trading.proposal_outcome', 'trader.trading.reconciliation',
                'trader.trading.risk_gate', 'trader.trading.strategy', 'trader.trading.trading_filter'):
    importlib.import_module(_module)

ACCOUNT = 'DU_FAKE'
# The login manages a SECOND account: a master beside the sub-account the
# trader is pinned to, as an IB login can. The gateway lists it first, and it
# holds positions of its own - one of them in an instrument most tests also
# hold in the pinned account. So "the only managed account", "the first managed
# account" and "every account's positions" are each the wrong book here, and a
# connection that does not NAME its account gets no portfolio at all (with
# several accounts and none chosen ib_async asks for no account updates).
MASTER_ACCOUNT = 'DF_MASTER'
# ... and a THIRD and a FOURTH: two sibling sub-accounts, one listed between
# the master and the trader's account and one after it, each with a position
# of its own (the second in an instrument most tests hold short in the pinned
# account). With the master alone the trader's account was the LAST the login
# lists and the only one that is not a master, so an account picked from the
# list by its place or by its prefix was the right one. Now it is not the
# first, nor the last, nor the first or the last that is not a master (and
# under the harness's own name, DU_FAKE, it is neither the first nor the last
# of the sub-accounts in alphabetical order either).
SIBLING_ACCOUNTS = ('DU_SIBLING', 'DU_ELDER')
CLIENT_ID = 7
# Where a wrapper is told the gateway is, unless a test says otherwise.
HOST, PORT = '127.0.0.1', 4002
# What TWS answers the start-API message with when another connection holds
# the client id - and then it closes the socket. Seen live on 2026-12-09: a
# link that had died on the gateway's side kept the id, and every reconnect
# was told this until the gateway dropped the dead connection. The text ends
# in an invitation ("Retry with a unique client id") that a trader must
# decline: its orders belong to the id it journals them under.
CLIENT_ID_IN_USE = (326, 'Unable to connect as the client id is already in use. Retry with a unique client id.')

# Canonical ids of the messages the gateway SENDS (ib_async/decoder.py).
IN_TICK_PRICE, IN_ORDER_STATUS, IN_ERROR = 1, 3, 4
IN_PORTFOLIO_VALUE = 7
IN_CURRENT_TIME, IN_OPEN_ORDER_END, IN_ACCOUNT_END, IN_EXECUTIONS_END = 49, 53, 54, 55
IN_SNAPSHOT_END, IN_POSITION, IN_POSITION_END, IN_ACCOUNT_MULTI_END = 57, 61, 62, 74
IN_COMPLETED_END, IN_CONFIG = 102, 110

# What a client can ask, by the name the scripts and assertions use.
REQUEST_NAMES: Dict[int, str] = {
    _M.START_API: 'startApi',
    _M.REQ_POSITIONS: 'positions',
    _M.REQ_OPEN_ORDERS: 'openOrders',
    _M.REQ_ALL_OPEN_ORDERS: 'allOpenOrders',
    _M.REQ_COMPLETED_ORDERS: 'completedOrders',
    _M.REQ_ACCT_DATA: 'accountUpdates',
    _M.REQ_ACCOUNT_UPDATES_MULTI: 'accountUpdatesMulti',
    _M.REQ_EXECUTIONS: 'executions',
    _M.REQ_CONFIG: 'config',
    _M.REQ_CURRENT_TIME: 'currentTime',
    _M.REQ_MKT_DATA: 'mktData',
    _M.CANCEL_MKT_DATA: 'cancelMktData',
    _M.REQ_MARKET_DATA_TYPE: 'marketDataType',
    _M.REQ_PNL: 'pnl',
    _M.CANCEL_PNL: 'cancelPnl',
    _M.REQ_PNL_SINGLE: 'pnlSingle',
    _M.CANCEL_PNL_SINGLE: 'cancelPnlSingle',
    _M.PLACE_ORDER: 'placeOrder',
    _M.CANCEL_ORDER: 'cancelOrder',
    _M.REQ_IDS: 'ids',
    _M.REQ_AUTO_OPEN_ORDERS: 'autoOpenOrders',
}

# The requests setup_subscriptions makes on a connection, in the order it
# makes them (trading_runtime.py 606-761). The ones ib_async's own connect
# makes first are a different set ('openOrders', 'accountUpdates', ...).
SETUP_REQUESTS = ('pnl', 'completedOrders', 'executions', 'positions', 'marketDataType', 'allOpenOrders')


def _pb(name: str):
    return getattr(importlib.import_module(f'ib_async._pb.{name}_pb2'), name)


def login(account: str = ACCOUNT) -> List[str]:
    """The accounts the gateway's login manages, in the order it lists them,
    when the trader is pinned to ``account``: the master, a sibling, the
    trader's own, another sibling."""
    assert account != MASTER_ACCOUNT and account not in SIBLING_ACCOUNTS, account
    return [MASTER_ACCOUNT, SIBLING_ACCOUNTS[0], account, SIBLING_ACCOUNTS[1]]


# --------------------------------------------------------------------------------------------- time

class Stalled(RuntimeError):
    """The loop has nothing to run, no timer and no thread at work: whatever
    is being awaited can never happen."""


class _JumpingSelector:
    """The real selector, except that waiting for a timer costs no time."""

    def __init__(self) -> None:
        self._real = selectors.DefaultSelector()
        self.loop: Optional['VirtualClockLoop'] = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    def select(self, timeout: Optional[float] = None):
        loop = self.loop
        assert loop is not None
        if timeout is not None and timeout <= 0:
            return self._real.select(0)
        if loop.thread_jobs:
            # A worker thread owes the loop a result. Wait for it for real, in
            # short slices, and leave the clock where it is: virtual time must
            # not run past a deadline while a thread is still working.
            return self._real.select(0.002)
        if timeout is None:
            raise Stalled('nothing to run, no timer and no thread at work')
        loop.jump_to_next_timer()
        return self._real.select(0)


class VirtualClockLoop(asyncio.SelectorEventLoop):
    """An event loop whose ``time()`` is a number that jumps to the next timer
    whenever the loop is otherwise idle."""

    START = 1_000.0

    def __init__(self) -> None:
        selector = _JumpingSelector()
        super().__init__(selector)
        selector.loop = self
        self._now = self.START
        self.thread_jobs = 0

    def time(self) -> float:
        return self._now

    def jump_to_next_timer(self) -> None:
        scheduled = self._scheduled          # asyncio's timer heap; its head is never a cancelled one here
        if scheduled:
            self._now = max(self._now, min(scheduled[0].when(), self._now + 86_400.0))

    def suspend(self, seconds: float) -> None:
        """The clock moves and nothing ran meanwhile - a stalled or frozen
        process. Every timer that came due fires late, in order."""
        self._now += float(seconds)

    def run_in_executor(self, executor, func, *args):
        future = super().run_in_executor(executor, func, *args)
        self.thread_jobs += 1
        future.add_done_callback(self._thread_job_done)
        return future

    def _thread_job_done(self, _future) -> None:
        self.thread_jobs -= 1

    def idle(self) -> bool:
        """Nothing is ready to run and no thread owes a result (timers that
        lie in the future do not count)."""
        if self.thread_jobs or self._ready:
            return False
        return not (self._scheduled and self._scheduled[0].when() <= self._now)


class VirtualTime:
    """Stands for the module ``time`` in a production module's namespace."""

    EPOCH = 1_800_000_000.0     # an arbitrary instant; only differences are read

    def __init__(self, loop: VirtualClockLoop) -> None:
        self._loop = loop

    def monotonic(self) -> float:
        return self._loop.time()

    def time(self) -> float:
        return self.EPOCH + self._loop.time()

    def __getattr__(self, name: str) -> Any:
        return getattr(_real_time, name)


class VirtualDates:
    """Stands for the module ``datetime`` in a production module's namespace.
    ``datetime.now()`` there is the real instant plus what the loop's clock
    has moved since it started - a plain ``datetime``, as the real one
    returns - and everything else is the real module's."""

    def __init__(self, loop: VirtualClockLoop) -> None:
        dates = self

        class _DateTime(datetime.datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.datetime.now(tz) + dates.moved()

        self._loop = loop
        self.datetime = _DateTime

    def moved(self) -> datetime.timedelta:
        """How far the loop's clock has run on."""
        return datetime.timedelta(seconds=self._loop.time() - VirtualClockLoop.START)

    def __getattr__(self, name: str) -> Any:
        return getattr(datetime, name)


# ------------------------------------------------------------------------------------------ gateway

class _Transport:
    """What asyncio would hand the client's ``Connection`` for a socket."""

    def __init__(self, session: 'Session') -> None:
        self._session = session

    def write(self, data: bytes) -> None:
        self._session.received(data)

    def write_eof(self) -> None:
        pass

    def close(self) -> None:
        self._session.client_closed()

    def is_closing(self) -> bool:
        return not self._session.open


class Session:
    """One accepted connection, as the gateway saw it."""

    def __init__(self, gateway: 'FakeGateway', conn: Connection, index: int) -> None:
        self.gateway = gateway
        self.conn = conn
        self.index = index
        self.open = True
        self.closed_by: Optional[str] = None          # 'client' | 'gateway'
        self.opened_at = gateway.loop.time()
        self.closed_at: Optional[float] = None
        # Who the client said it was: the address it connected to (as it named
        # it), and the client id of its start-API message (None until then).
        self.host: Optional[str] = None
        self.port: Optional[int] = None
        self.client_id: Optional[int] = None
        # (request name, account) for every request on this connection that
        # NAMES an account, in order: account updates, the account PnL, each
        # position's PnL, each order.
        self.accounts: List[Tuple[str, str]] = []
        self.mute = False                              # True: the gateway answers nothing at all
        self.in_use = False                            # True: its client id is held by another connection
        # (name, detail) for every request the client sent on this connection, in order.
        self.requests: List[Tuple[str, Any]] = []
        self.request_times: List[float] = []
        # What the gateway did with each of them: 'answered', 'silent' (scripted: no
        # answer), 'hangup' (scripted: the socket was closed instead), 'noted'
        # (a request that has no answer, such as a market-data type switch) or
        # 'refused' (the start-API message of a connection whose client id is in
        # use: IB 326, and then the socket was closed).
        self.outcomes: List[str] = []
        # (code, message) of everything the gateway said on the error channel of
        # this connection, in order.
        self.told: List[Tuple[int, str]] = []
        # reqId -> (conId, snapshot) for market-data requests that are live.
        self.market_data: Dict[int, Tuple[int, bool]] = {}
        self.unhandled: List[int] = []

    # -- what the client did -------------------------------------------------------------------
    def received(self, data: bytes) -> None:
        if not self.open or self.mute:
            return
        if data.startswith(b'API\0'):
            self.deliver(handshake_frame(Client.MaxClientVersion, '20261210 09:30:00 EST'))
            return
        while data:
            (length,) = struct.unpack('>I', data[:4])
            body, data = data[4:4 + length], data[4 + length:]
            (wire_id,) = struct.unpack('>I', body[:4])
            self.gateway.handle(self, wire_id - _M.PROTOBUF_MSG_ID, body[4:])

    def client_closed(self) -> None:
        if not self.open:
            return
        self.open = False
        self.closed_by = 'client'
        self.closed_at = self.gateway.loop.time()
        self.gateway.wake()
        # asyncio reports a transport the application closed on a later pass.
        self.gateway.loop.call_soon(self.conn.connection_lost, None)

    # -- what the gateway does -----------------------------------------------------------------
    def deliver(self, *frames: bytes) -> None:
        """Bytes arriving from the gateway: one packet, on a later loop pass."""
        self.gateway.loop.call_soon(self._arrive, b''.join(frames))

    def _arrive(self, packet: bytes) -> None:
        if self.open:
            self.conn.data_received(packet)

    def close(self) -> None:
        """The peer closes the socket (a gateway restart, a network drop)."""
        if not self.open:
            return
        self.open = False
        self.closed_by = 'gateway'
        self.closed_at = self.gateway.loop.time()
        self.conn.connection_lost(None)
        self.gateway.wake()

    # -- reading the record --------------------------------------------------------------------
    def asked(self, name: str) -> List[Any]:
        return [detail for kind, detail in self.requests if kind == name]

    def names(self) -> List[str]:
        return [kind for kind, _detail in self.requests]

    def outcomes_of(self, name: str) -> List[str]:
        return [outcome for (kind, _detail), outcome in zip(self.requests, self.outcomes) if kind == name]

    def times(self, name: str) -> List[float]:
        return [at for (kind, _detail), at in zip(self.requests, self.request_times) if kind == name]

    def accounts_named(self, *names: str) -> List[str]:
        """The account each request NAMED, in order - of the requests called
        one of ``names``, or of every request that names one."""
        return [account for kind, account in self.accounts if not names or kind in names]

    def streams(self) -> Dict[int, int]:
        """conId -> number of live STREAMING market-data requests for it."""
        counts: Dict[int, int] = collections.Counter()
        for con_id, snapshot in self.market_data.values():
            if not snapshot:
                counts[con_id] += 1
        return dict(counts)

    def stream_requests(self) -> List[Tuple[int, int]]:
        """(conId, market-data type in force) for every streaming request made
        on this connection, in order. The type is the last one the client set
        before the request (IB's own default, 1, when it never set one)."""
        current, out = 1, []
        for kind, detail in self.requests:
            if kind == 'marketDataType':
                current = detail
            elif kind == 'mktData' and not detail['snapshot']:
                out.append((detail['conId'], current))
        return out


class FakeGateway:
    """IB Gateway as far as the wire shows it."""

    def __init__(self, loop: VirtualClockLoop, account: str = ACCOUNT) -> None:
        self.loop = loop
        # The account the tests speak of: the one the trader is pinned to.
        self.account = account
        # Every account the login manages, as the gateway lists them: the
        # master first, and a sibling sub-account on either side of the
        # trader's (see MASTER_ACCOUNT, SIBLING_ACCOUNTS).
        self.managed: List[str] = login(account)
        self.sessions: List[Session] = []
        self.attempts: List[float] = []            # loop time of every connection attempt
        self.attempt_addresses: List[Tuple[str, int]] = []     # (host, port) each attempt was made to
        self.attempt_outcomes: List[str] = []
        # Which of a wrapper's two ways in made each attempt: 'connect' (the
        # synchronous one, of a starting service) or 'connect_async' (the one
        # that replaces a connection); None for an attempt made by neither -
        # an IB object a test connected by itself. ``way_in`` is the one in
        # progress now (see ``Wire.wrapper``).
        self.attempt_ways: List[Optional[str]] = []
        self.way_in: Optional[str] = None
        # Outcome of the next connection attempts, oldest first; 'ok' when empty.
        #   'refuse'  the port is closed            (ConnectionRefusedError)
        #   'timeout' nothing answers the connect   (the client's own 10 s bound)
        #   'hangup'  accepted, closed before the API handshake finishes
        #   'mute'    accepted, and nothing is ever answered - not even the handshake
        #   'oserror' the network is unreachable    (OSError)
        #   'in_use'  accepted, the handshake answered; the start-API message - in which
        #             the client says who it is - is answered with IB 326 "client id is
        #             already in use", and the socket is closed (CLIENT_ID_IN_USE)
        self.connects: Deque[str] = collections.deque()
        # What the gateway does to EVERY connection attempt until further notice - whatever is
        # scripted in ``connects``, which is left as it is meanwhile:
        #   None       nothing: an attempt is let in, or meets what is scripted for it
        #   'refuse'   the gateway is down: the port is closed
        #   'in_use'   the gateway is UP and goes on holding the client id of whoever connects (another
        #              process has it; a connection that died is still there on its side): each attempt
        #              is accepted, says who it is, and is told IB 326 and closed - the scripted
        #              'in_use', for as long as this stands
        # ``down`` (below) is the first of the two under its older name.
        self.turning_away: Optional[str] = None
        # client id -> the loop time until which the gateway HOLDS it: a connection
        # that says this id before then is told IB 326 and closed, as with 'in_use',
        # and one that says any other id is let in. ('in_use' refuses whoever
        # connects next; this is the gateway that still has ONE client's dead
        # connection and will drop it by itself.)
        self.held_client_ids: Dict[int, float] = {}
        # request name -> how many of the next ones get NO answer.
        self.unanswered: Dict[str, int] = collections.defaultdict(int)
        # request name -> how many of the next ones make the gateway close the socket.
        self.hangup_on: Dict[str, int] = collections.defaultdict(int)
        # The same two, aimed at the Nth request of a name on a connection (see ``fail``).
        self._nth_rules: List[dict] = []
        # Called with no arguments whenever something happens on the wire.
        self.observers: List[Callable[[], None]] = []
        # What the account holds: reported by reqPositions and by the account-update stream.
        self.positions: List[Tuple[Contract, float, float]] = []       # contract, quantity, average cost
        # What the OTHER managed accounts hold. reqPositions reports every
        # managed account's positions, as IB does; the account-update stream
        # reports ONE account's portfolio - the one it was asked for.
        self.other_positions: Dict[str, List[Tuple[Contract, float, float]]] = {
            MASTER_ACCOUNT: [(stock(265598, 'AAPL'), 9_000.0, 171.4), (stock(272093, 'MSFT'), -310.0, 402.15)],
            SIBLING_ACCOUNTS[0]: [(stock(4815747, 'NVDA'), 700.0, 131.2)],
            SIBLING_ACCOUNTS[1]: [(stock(4036818, 'BHP', exchange='ASX', currency='AUD'), 1_250.0, 44.9)]}
        # conId -> prices a SNAPSHOT request for it is answered with.
        self.quotes: Dict[int, Dict[str, float]] = {}
        # Whether a placed order is acknowledged 'Submitted' and a cancel 'Cancelled'.
        self.acknowledge_orders = False
        self.next_order_id = 1
        self.server_time = 1_800_000_000
        self._waiters: List[Tuple[Callable[[], bool], asyncio.Future]] = []

    # -- the socket ----------------------------------------------------------------------------
    def install(self, monkeypatch) -> None:
        """Every ``IB`` built from here on connects to this gateway."""
        gateway = self

        async def connect(conn, host, port):
            await gateway.accept(conn, host, port)

        monkeypatch.setattr(Connection, 'connectAsync', connect)
        # ib_async paces itself to 45 requests a second and re-arms that timer
        # for the exact instant it runs at; on a clock that does not move by
        # itself the timer would re-arm forever. Pacing is not under test.
        monkeypatch.setattr(Client, 'MaxRequests', 0)

    @property
    def down(self) -> bool:
        """True: no attempt gets in until this is False again. Setting it True
        is the gateway going down - every attempt is refused; setting it False
        lets attempts in again, whichever way they were being turned away
        (``turning_away``)."""
        return self.turning_away is not None

    @down.setter
    def down(self, down: bool) -> None:
        self.turning_away = 'refuse' if down else None

    async def accept(self, conn: Connection, host: str = HOST, port: int = PORT) -> None:
        self.attempts.append(self.loop.time())
        self.attempt_addresses.append((host, port))
        self.attempt_ways.append(self.way_in)
        if self.turning_away not in (None, 'refuse', 'in_use'):
            raise AssertionError(f'the gateway cannot turn every attempt away with {self.turning_away!r}')
        outcome = self.turning_away or (self.connects.popleft() if self.connects else 'ok')
        self.attempt_outcomes.append(outcome)
        self.wake()
        if outcome == 'refuse':
            raise ConnectionRefusedError(61, 'Connect call failed (fake gateway: port closed)')
        if outcome == 'oserror':
            raise OSError(51, 'Network is unreachable (fake gateway)')
        if outcome == 'timeout':
            await self.loop.create_future()        # until the client's own bound gives up
        if outcome not in ('ok', 'hangup', 'mute', 'in_use'):
            raise AssertionError(f'unknown connection outcome {outcome!r}')
        session = Session(self, conn, len(self.sessions))
        session.host, session.port = host, port
        session.mute = outcome == 'mute'
        session.in_use = outcome == 'in_use'
        self.sessions.append(session)
        conn.reset()
        conn.transport = _Transport(session)
        if outcome == 'hangup':
            self.loop.call_soon(session.close)

    @property
    def session(self) -> Session:
        """The newest accepted connection."""
        return self.sessions[-1]

    @property
    def live(self) -> List[Session]:
        return [session for session in self.sessions if session.open]

    # -- requests ------------------------------------------------------------------------------
    def handle(self, session: Session, canonical: int, payload: bytes) -> None:
        name = REQUEST_NAMES.get(canonical)
        if name is None:
            session.unhandled.append(canonical)
            return
        detail = self._decode(session, name, payload)
        session.requests.append((name, detail))
        session.request_times.append(self.loop.time())
        self.wake()
        if name == 'startApi' and (session.in_use or self.held_client_ids.get(detail, 0.0) > self.loop.time()):
            # As TWS does it: the reason first, on the error channel, and then the close.
            session.outcomes.append('refused')
            self.error(*CLIENT_ID_IN_USE, session=session)
            self.loop.call_soon(session.close)
            return
        how = self._nth_rule(session, name)
        if how == 'hangup' or (how is None and self.hangup_on[name] > 0):
            if how is None:
                self.hangup_on[name] -= 1
            session.outcomes.append('hangup')
            self.loop.call_soon(session.close)
            return
        if how == 'silent' or (how is None and self.unanswered[name] > 0):
            if how is None:
                self.unanswered[name] -= 1
            session.outcomes.append('silent')
            return
        frames = self._answer(session, name, detail)
        session.outcomes.append('answered' if frames else 'noted')
        if frames:
            session.deliver(*frames)

    def fail(self, name: str, how: str, nth: int, connections: int = 1) -> None:
        """The ``nth`` request called ``name`` on a connection is left
        unanswered (``how='silent'``) or makes the gateway close the socket
        (``how='hangup'``), on the next ``connections`` connections that get
        that far. ib_async's own connect asks for positions, completed orders
        and executions once each before setup_subscriptions asks again, so
        setup's are the SECOND of each on a connection."""
        assert how in ('silent', 'hangup') and nth >= 1
        self._nth_rules.append({'name': name, 'how': how, 'nth': nth, 'left': connections})

    def failures_pending(self) -> List[Tuple[str, str, int]]:
        """The failures asked for with ``fail`` that no connection has met yet.
        One can outlive the reconnect it was meant for: of two aimed at the
        same request, the second waits for a connection that gets that far
        afresh - and when the first left the request unanswered, the retry
        ran on the SAME connection, which was already past it."""
        return [(rule['name'], rule['how'], rule['nth']) for rule in self._nth_rules if rule['left'] > 0]

    def _nth_rule(self, session: Session, name: str) -> Optional[str]:
        count = len(session.asked(name))
        for rule in self._nth_rules:
            if rule['left'] > 0 and rule['name'] == name and rule['nth'] == count:
                rule['left'] -= 1
                return rule['how']
        return None

    def _decode(self, session: Session, name: str, payload: bytes) -> Any:
        if name == 'startApi':
            session.client_id = _pb('StartApiRequest').FromString(payload).clientId
            return session.client_id
        if name == 'mktData':
            request = _pb('MarketDataRequest').FromString(payload)
            session.market_data[request.reqId] = (request.contract.conId, bool(request.snapshot))
            return {'reqId': request.reqId, 'conId': request.contract.conId,
                    'snapshot': bool(request.snapshot), 'genericTickList': request.genericTickList}
        if name == 'cancelMktData':
            req_id = _pb('CancelMarketData').FromString(payload).reqId
            session.market_data.pop(req_id, None)
            return req_id
        if name == 'marketDataType':
            return _pb('MarketDataTypeRequest').FromString(payload).marketDataType
        if name == 'executions':
            return _pb('ExecutionRequest').FromString(payload).reqId
        if name == 'accountUpdatesMulti':
            request = _pb('AccountUpdatesMultiRequest').FromString(payload)
            session.accounts.append((name, request.account))
            return request.reqId
        if name == 'accountUpdates':
            account = _pb('AccountDataRequest').FromString(payload).acctCode
            session.accounts.append((name, account))
            return account
        if name == 'config':
            return _pb('ConfigRequest').FromString(payload).reqId
        if name == 'pnl':
            session.accounts.append((name, _pb('PnLRequest').FromString(payload).account))
            return None
        if name == 'pnlSingle':
            request = _pb('PnLSingleRequest').FromString(payload)
            session.accounts.append((name, request.account))
            return request.conId
        if name == 'placeOrder':
            request = _pb('PlaceOrderRequest').FromString(payload)
            session.accounts.append((name, request.order.account))
            return {'orderId': request.orderId, 'conId': request.contract.conId,
                    'action': request.order.action, 'totalQuantity': request.order.totalQuantity,
                    'orderType': request.order.orderType, 'account': request.order.account,
                    'orderRef': request.order.orderRef}
        if name == 'cancelOrder':
            return _pb('CancelOrderRequest').FromString(payload).orderId
        return None

    def _contract_into(self, message, contract: Contract) -> None:
        message.contract.conId = contract.conId
        message.contract.symbol = contract.symbol
        message.contract.secType = contract.secType
        message.contract.exchange = contract.exchange
        message.contract.currency = contract.currency

    def holdings(self, account: str) -> List[Tuple[Contract, float, float]]:
        """What one managed account holds (nothing, for an account the login
        does not manage - or for no account at all)."""
        if account not in self.managed:
            return []
        return self.positions if account == self.account else self.other_positions.get(account, [])

    def _answer(self, session: Session, name: str, detail: Any) -> List[bytes]:
        if name == 'startApi':
            return [proto_frame(NEXT_VALID_ID, _pb('NextValidId')(orderId=self.next_order_id)),
                    proto_frame(MANAGED_ACCOUNTS, _pb('ManagedAccounts')(accountsList=''.join(
                        f'{account},' for account in self.managed)))]
        if name == 'positions':
            # every managed account's, each under its own name
            frames = []
            for account in self.managed:
                for contract, quantity, average_cost in self.holdings(account):
                    message = _pb('Position')(account=account, position=str(quantity), avgCost=average_cost)
                    self._contract_into(message, contract)
                    frames.append(proto_frame(IN_POSITION, message))
            return frames + [proto_frame(IN_POSITION_END, _pb('PositionEnd')())]
        if name in ('openOrders', 'allOpenOrders'):
            return [proto_frame(IN_OPEN_ORDER_END, _pb('OpenOrdersEnd')())]
        if name == 'completedOrders':
            return [proto_frame(IN_COMPLETED_END, _pb('CompletedOrdersEnd')())]
        if name == 'accountUpdates':
            # the portfolio of the ONE account that was asked for
            frames = []
            for contract, quantity, average_cost in self.holdings(detail):
                message = _pb('PortfolioValue')(
                    position=str(quantity), marketPrice=average_cost, marketValue=quantity * average_cost,
                    averageCost=average_cost, unrealizedPNL=0.0, realizedPNL=0.0, accountName=detail)
                self._contract_into(message, contract)
                frames.append(proto_frame(IN_PORTFOLIO_VALUE, message))
            return frames + [proto_frame(IN_ACCOUNT_END, _pb('AccountDataEnd')(accountName=detail))]
        if name == 'accountUpdatesMulti':
            return [proto_frame(IN_ACCOUNT_MULTI_END, _pb('AccountUpdateMultiEnd')(reqId=detail))]
        if name == 'executions':
            return [proto_frame(IN_EXECUTIONS_END, _pb('ExecutionDetailsEnd')(reqId=detail))]
        if name == 'config':
            return [proto_frame(IN_CONFIG, _pb('ConfigResponse')(reqId=detail))]
        if name == 'currentTime':
            self.server_time += 1
            return [proto_frame(IN_CURRENT_TIME, _pb('CurrentTime')(currentTime=self.server_time))]
        if name == 'mktData' and detail['snapshot'] and detail['conId'] in self.quotes:
            quote = self.quotes[detail['conId']]
            frames = [proto_frame(IN_TICK_PRICE, _pb('TickPrice')(
                reqId=detail['reqId'], tickType=tick_type, price=quote[field], size='0' if quote[field] == -1 else '100'))
                for tick_type, field in ((1, 'bid'), (2, 'ask'), (4, 'last')) if field in quote]
            session.market_data.pop(detail['reqId'], None)
            return frames + [proto_frame(IN_SNAPSHOT_END, _pb('TickSnapshotEnd')(reqId=detail['reqId']))]
        if name == 'placeOrder' and self.acknowledge_orders:
            return [self._order_status(session, detail['orderId'], 'Submitted', detail['totalQuantity'])]
        if name == 'cancelOrder' and self.acknowledge_orders:
            return [self._order_status(session, detail, 'Cancelled', '0')]
        return []

    def _order_status(self, session: Session, order_id: int, status: str, remaining: str) -> bytes:
        return proto_frame(IN_ORDER_STATUS, _pb('OrderStatus')(
            orderId=order_id, status=status, filled='0', remaining=str(remaining),
            permId=900_000 + order_id, clientId=session.client_id or 0))

    # -- what the gateway says by itself -------------------------------------------------------
    def tick(self, con_id: int, *, bid: Optional[float] = None, ask: Optional[float] = None,
             last: Optional[float] = None, session: Optional[Session] = None) -> int:
        """One packet of prices for every live market-data request of
        ``con_id`` on the newest (or the given) connection. Returns how many
        requests it was sent for."""
        session = session or self.session
        frames: List[bytes] = []
        sent = 0
        for req_id, (requested, _snapshot) in session.market_data.items():
            if requested != con_id:
                continue
            sent += 1
            for tick_type, price in ((1, bid), (2, ask), (4, last)):
                if price is not None:
                    frames.append(proto_frame(IN_TICK_PRICE, _pb('TickPrice')(
                        reqId=req_id, tickType=tick_type, price=price, size='100')))
        if frames:
            session.deliver(*frames)
        return sent

    def error(self, code: int, message: str, req_id: int = -1, session: Optional[Session] = None) -> None:
        """An IB message on the error channel: 1100 / 1101 / 1102, 10197, the
        farm codes (and 326, which the gateway says by itself to a connection
        whose client id is in use)."""
        session = session or self.session
        session.told.append((code, message))
        session.deliver(proto_frame(IN_ERROR, _pb('ErrorMessage')(
            id=req_id, errorCode=code, errorMsg=message)))

    def drop(self) -> None:
        """Close every open connection from the gateway's side."""
        for session in list(self.live):
            session.close()

    # -- waiting for the wire ------------------------------------------------------------------
    def wake(self) -> None:
        for observer in list(self.observers):
            observer()
        for predicate, future in list(self._waiters):
            if not future.done() and predicate():
                future.set_result(None)
        self._waiters = [(p, f) for p, f in self._waiters if not f.done()]

    async def until(self, predicate: Callable[[], bool]) -> None:
        """Return as soon as ``predicate`` holds, checked whenever a
        connection is attempted, a request arrives or a socket closes."""
        if predicate():
            return
        future = self.loop.create_future()
        self._waiters.append((predicate, future))
        await future

    def total(self, name: str) -> int:
        return sum(len(session.asked(name)) for session in self.sessions)


# -------------------------------------------------------------------------------------------- world

class Publisher:
    """Stands for the ZMQ publisher: what was put on it, in order."""

    def __init__(self) -> None:
        self.published: List[Tuple[str, Any]] = []

    def put(self, item: Tuple[str, Any]) -> None:
        self.published.append(item)

    def tickers(self, con_id: Optional[int] = None) -> List[Any]:
        return [value for topic, value in self.published
                if topic == 'ticker' and (con_id is None or value.contract.conId == con_id)]

    def clear(self) -> None:
        del self.published[:]


class MemoryEvents:
    """An event store with no file behind it (the order tracker then keeps its
    journal in a temporary directory of its own)."""

    def __init__(self) -> None:
        self.events: List[Any] = []

    def append(self, event) -> None:
        self.events.append(event)

    def query_since(self, since, event_type=None):
        return [event for event in self.events
                if event.timestamp >= since and (event_type is None or event.event_type == event_type)]


def stock(con_id: int, symbol: Optional[str] = None, exchange: str = 'SMART', currency: str = 'USD') -> Contract:
    return Contract(secType='STK', conId=con_id, symbol=symbol or f'S{con_id}',
                    exchange=exchange, currency=currency)


@contextlib.contextmanager
def collector_off():
    """Around a SYNCHRONOUS ib_async call made in a test (``IBAIORx.connect``).

    ib_async cancels the synchronous call in progress whenever ANY IB object
    in the process is torn down (``util.globalErrorEvent``), and an IB object
    that was left connected is torn down when the garbage collector finds it
    (``IB.__del__``). The worlds of this harness disconnect what they opened
    (``Wire.close``); the IB objects other tests leave behind are not this
    harness's to close. So: what can be collected is collected before the
    call begins, and nothing is collected until it is over. Inside, a test
    that wants a collection at a named instant runs one by hand."""
    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if was_enabled:
            gc.enable()


def _current_thread_loop() -> Optional[asyncio.AbstractEventLoop]:
    """The loop set for this thread, without creating one."""
    policy = asyncio.get_event_loop_policy()
    return getattr(getattr(policy, '_local', None), '_loop', None)


def handler_count(event, handler) -> int:
    """How many times ``handler`` is connected to the eventkit ``event``."""
    obj, func = event._split(handler)
    return sum(1 for slot in event._slots.slots
               if slot.func is func and ((slot.weakref() if slot.weakref else slot.obj) is obj))


class Wire:
    """The loop, the clock and the gateway: enough to connect real ib_async
    objects (and an ``IBAIORx``) with no socket.

    ``settle()`` runs everything that can happen with NO time passing,
    ``advance(s)`` lets ``s`` seconds pass with every timer firing at its own
    instant, ``until(predicate)`` lets time pass until the gateway sees the
    predicate hold. ``with quietly():`` around any of them writes no log,
    which is what makes letting a day pass affordable.
    """

    def __init__(self, monkeypatch, *, account: str = ACCOUNT) -> None:
        from trader.data import server_order_journal
        from trader.listeners import ibreactive
        from trader.trading import executioner, order_acceptance, trading_runtime

        self._previous_loop = _current_thread_loop()
        self.loop = VirtualClockLoop()
        asyncio.set_event_loop(self.loop)
        self.account = account
        self.gateway = FakeGateway(self.loop, account)
        self.gateway.install(monkeypatch)
        self.clock = VirtualTime(self.loop)
        monkeypatch.setattr(trading_runtime, 'time', self.clock)
        monkeypatch.setattr(ibreactive, 'time', self.clock)
        monkeypatch.setattr(executioner, 'time', self.clock)
        monkeypatch.setattr(order_acceptance, 'time', self.clock)
        monkeypatch.setattr(server_order_journal, 'time', self.clock)
        self.dates = VirtualDates(self.loop)
        monkeypatch.setattr(trading_runtime, 'dt', self.dates)
        monkeypatch.setattr(ibreactive, 'dt', self.dates)
        monkeypatch.setattr(ibreactive, 'datetime', self.dates)        # the same module, under its other name there
        self.wrappers: List[Any] = []
        self.errors: List[dict] = []                # what the loop was told nobody handled
        self.loop.set_exception_handler(lambda _loop, context: self.errors.append(context))
        self._closed = False

    def wrapper(self, client_id: int = CLIENT_ID, host: str = HOST, port: int = PORT):
        """An ``IBAIORx`` as ``Trader.connect()`` builds it, not yet connected."""
        from trader.listeners.ibreactive import IBAIORx
        wrapper = IBAIORx(ib_server_address=host, ib_server_port=port,
                          ib_client_id=client_id, ib_account=self.account)
        self._note_its_ways_in(wrapper)
        self.wrappers.append(wrapper)
        return wrapper

    def _note_its_ways_in(self, wrapper) -> None:
        """A wrapper has two ways into IB, ``connect`` and ``connect_async``,
        and which of them made a connection cannot be read off the wire: they
        send the same. So each is passed through here, unchanged, with the
        gateway told which one is in progress - whoever calls it: a test, a
        world's ``start``, the trader's reconnect loop. ``gateway.attempt_ways``
        then says, attempt by attempt, how production's own sequence (the
        synchronous connect ONCE, ``connect_async`` for every connection
        after it) compares with what a test did."""
        gateway = self.gateway
        connect, connect_async = wrapper.connect, wrapper.connect_async

        def through_connect():
            outer, gateway.way_in = gateway.way_in, 'connect'
            try:
                return connect()
            finally:
                gateway.way_in = outer

        async def through_connect_async():
            outer, gateway.way_in = gateway.way_in, 'connect_async'
            try:
                return await connect_async()
            finally:
                gateway.way_in = outer

        wrapper.connect, wrapper.connect_async = through_connect, through_connect_async

    def connections(self) -> List[Tuple[Optional[str], Optional[int], Optional[int], List[str]]]:
        """Who each connection the gateway accepted was made as, oldest first:
        (host, port, client id, the accounts whose updates it asked for).

        The host and port are the ones the client NAMED; the client id is the
        one in its start-API message (None for a connection that ended before
        it - a connection told "client id in use" had said it, and asked for
        nothing after); the accounts are those of its account-update requests. ib_async's
        connect makes one, for the account it is given - and none at all when
        it is given no account and the login manages several, which is how a
        connection that does not name its account looks from here."""
        return [(session.host, session.port, session.client_id, session.asked('accountUpdates'))
                for session in self.gateway.sessions]

    # -- running -------------------------------------------------------------------------------
    def run(self, awaitable):
        return self.loop.run_until_complete(awaitable)

    def settle(self) -> None:
        """Run everything that is ready now, and what that makes ready, with
        no time passing. A result a worker thread owes counts as 'now'."""
        async def spin():
            quiet = 0
            for _ in range(200_000):
                await asyncio.sleep(0)
                if self.loop.idle():
                    quiet += 1
                    if quiet >= 3:
                        return
                else:
                    quiet = 0
                    if self.loop.thread_jobs:
                        _real_time.sleep(0.0005)
            raise AssertionError('the loop never became idle')

        self.loop.run_until_complete(spin())

    def advance(self, seconds: float) -> None:
        """Let ``seconds`` pass. Timers fire at their own instants on the way."""
        self.settle()
        self.loop.run_until_complete(asyncio.sleep(seconds))
        self.settle()

    def until(self, predicate: Callable[[], bool], within: float = 7_200.0) -> None:
        """Let time pass until ``predicate`` holds at the gateway (checked on
        every connection attempt, request and close); fail the test if
        ``within`` virtual seconds are not enough."""
        self.loop.run_until_complete(asyncio.wait_for(self.gateway.until(predicate), within))

    @contextlib.contextmanager
    def quietly(self):
        """Inside, no log record is made. Nothing else is different: every
        timer still fires at its own instant and every request reaches the
        gateway. For letting HOURS pass - a day of outage is several thousand
        records, and rendering them is more than half of what the day costs
        in real time. Not for a test that reads the log."""
        previous = logging.root.manager.disable
        logging.disable(logging.CRITICAL)
        try:
            yield
        finally:
            logging.disable(previous)

    def drop(self) -> None:
        """The gateway closes the socket. Nothing else has run yet."""
        self.gateway.drop()

    # -- teardown ------------------------------------------------------------------------------
    def _before_close(self) -> None:
        pass

    def _after_tasks(self) -> None:
        pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._before_close()
            for wrapper in self.wrappers:
                wrapper._shutdown = True
            for session in list(self.gateway.live):
                session.open = False
            # The client is told too, here, by the world itself. An IB object left
            # believing it is connected tears itself down when it is garbage-
            # collected (IB.__del__) - somewhere inside a LATER test - and ib_async
            # announces every teardown on a process-wide event that cancels whatever
            # synchronous ib_async call is in progress at that moment: a later
            # test's synchronous connect failed with "Socket disconnect" or not,
            # depending on when the collector ran
            # (tests/test_reconnect_harness_alone.py). The gateway's record does not
            # change: its connections were marked closed just above. And the
            # reconnect this starts in a trader is among the tasks cancelled next.
            for wrapper in self.wrappers:
                with contextlib.suppress(Exception):
                    wrapper.ib.disconnect()
            pending = [task for task in asyncio.all_tasks(self.loop) if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            self._after_tasks()
        finally:
            try:
                self.loop.run_until_complete(self.loop.shutdown_default_executor())
            except Exception:
                pass
            self.loop.close()
            previous = self._previous_loop
            asyncio.set_event_loop(previous if previous is not None and not previous.is_closed() else None)


class LinkWorld(Wire):
    """A trader wired to a gateway that exists only in memory.

    ``world.start()`` makes the first connection, as ``Trader.connect()``
    makes it. After that the test says
    what the gateway does (``world.drop()``, ``gateway.connects``,
    ``gateway.unanswered``, ``gateway.fail`` ...) and lets time pass;
    ``world.reconnected()`` lets it pass until the reconnect loop returns.

    The trader is a paper trader on a paper login unless the test says
    ``paper_trading=False`` - and then its account must look live, as
    production insists at its start.
    """

    def __init__(self, tmp_path, monkeypatch, *, account: str = ACCOUNT, client_id: int = CLIENT_ID,
                 host: str = HOST, port: int = PORT, order_path: bool = False,
                 paper_trading: bool = True) -> None:
        from trader.trading.trading_runtime import Trader

        super().__init__(monkeypatch, account=account)
        # Trader.__init__ reads two settings from the environment. A developer's
        # shell must not decide after how many unanswered requests a link is
        # closed, nor hand this trader an approver key.
        monkeypatch.delenv(Trader.LINK_RECONNECT_ENV, raising=False)
        monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
        trader = Trader(
            ib_server_address=host, ib_server_port=port, trading_runtime_ib_client_id=client_id,
            ib_account=account, duckdb_path=str(tmp_path / 'mmr.duckdb'), universe_library='Universes',
            zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
            zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
            zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
            zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
            paper_trading=paper_trading)
        # --- Trader.connect(), lines 384-396, without the servers ---------------------------
        # (what it does from its connect on, 397-413, is ``start``)
        trader.client = self.wrapper(client_id, host, port)
        trader.data = object()                      # status() only asks whether storage exists
        trader.contract_subscriptions = {}
        trader.market_data_subscriptions = {}
        trader.client.ib.connectedEvent += trader.connected_event
        trader.client.ib.disconnectedEvent += trader.disconnected_event
        trader.zmq_pubsub_server = Publisher()
        # -------------------------------------------------------------------------------------
        trader.proposal_ttl = None                  # the pulse's proposal sweep is not under test
        trader._startup_reconciled = True           # nor the report-only reconciliation 8 s after start
        if order_path:
            # The rest of Trader.connect() an EXIT needs (440-446, 492-493). No
            # risk gate: an exit is not judged by one, and an open is refused
            # without one.
            from trader.trading.executioner import TradeExecutioner
            trader.event_store = MemoryEvents()
            trader.order_tracker.set_event_store(trader.event_store)
            trader.executioner = TradeExecutioner()
            trader.executioner.connect(trader)
        self.trader = trader
        self.client = trader.client
        self.publisher: Publisher = trader.zmq_pubsub_server
        self.first_ib = trader.client.ib

    # -- the scenario's verbs ------------------------------------------------------------------
    def hold(self, contract: Contract, quantity: float, average_cost: float) -> None:
        """The account holds this (before ``start``). The 'portfolio' universe
        is taken to list it already: the universe store is not part of this
        harness, and a known conId is what makes the trader skip it."""
        self.gateway.positions.append((contract, quantity, average_cost))
        self.trader._known_portfolio_conids.add(contract.conId)

    def start(self) -> None:
        """The first connection, through to the end of the first setup - made
        the way production makes it, and leaving what production leaves.

        A trader's first connection is ``Trader.connect()``'s: the SYNCHRONOUS
        ``IBAIORx.connect()`` (trading_runtime.py 397), then the status
        watcher (400), then a look at the login - the service refuses to run
        on one that does not manage its account (405-411) - and then the
        instant it connected is written down (413). ``connect_async`` only
        ever REPLACES that connection (985, the reconnect loop).

        So this is not a detail. Whatever a reconnect goes by to tell "a
        trader that has been up" from one that has not - something the
        synchronous connect leaves in the wrapper, the trader's
        ``last_connect_time`` - is there in every production trader at every
        reconnect it ever makes. A world that started with ``connect_async``
        (as this one did until 2026-12-12) had none of it: its reconnects ran
        as those of a wrapper that had never started, and a wrong answer to a
        failed attempt that was given only by a STARTED trader - come back
        under another client id when told IB 326, name no account after a
        failed attempt - was given by no trader of any test."""
        from trader.trading import trading_runtime
        from trader.trading.trading_runtime import AccountNotPinnedError

        trader = self.trader
        with collector_off():                       # see collector_off: a synchronous ib_async call
            self.client.connect()                                           # 397
        trader._watch_ib_status()                                           # 400
        managed = self.client.ib.managedAccounts()                          # 405
        try:
            trader._assert_account_pinned(managed)                          # 407
        except AccountNotPinnedError:
            self.client.ib.disconnect()                                     # 409
            raise
        trader.last_connect_time = trading_runtime.dt.datetime.now()        # 413: the clock production reads
        self.settle()

    def publish(self, contract: Contract, delayed: bool = False):
        """A client asks for this instrument's ticks, as strategy_service does:
        through the RPC method (the socket in front of it is not part of this
        harness)."""
        from trader.messaging.trader_service_api import TraderServiceApi
        return TraderServiceApi(self.trader).publish_contract(contract, delayed)

    @property
    def ib(self):
        return self.trader.client.ib

    def reconnecting(self) -> bool:
        """The trader's own in-progress marker."""
        return bool(getattr(self.trader, '_reconnecting', False))

    def reconnect_loops(self) -> int:
        """Invocations of Trader.disconnected_event that have not returned -
        read off the event loop, not off the trader's marker."""
        return sum(1 for task in asyncio.all_tasks(self.loop)
                   if not task.done()
                   and getattr(task.get_coro(), '__qualname__', '') == 'Trader.disconnected_event')

    def reconnected(self, within: float = 7_200.0) -> None:
        """Let time pass until every reconnect loop has returned (and the
        marker, if one is set, is cleared)."""
        async def wait():
            while self.reconnect_loops() or self.reconnecting():
                await asyncio.sleep(0.25)

        self.settle()
        self.loop.run_until_complete(asyncio.wait_for(wait(), within))
        self.settle()

    def up_for(self, seconds: float) -> None:
        """The trader has been up - started, connected, answered, subscribed -
        for ``seconds`` longer than it has. A trader of a test is seconds
        old, and a trader whose link dies in production was running, for an
        hour or for weeks: whatever tells the two apart must be old here
        too. Every clock the trader reads is let run for that long,
        heartbeats and all, with no log written (``quietly``): the loop's,
        ``time`` as its modules read it, and the wall clock as it reads it
        (``VirtualDates``) - so a record of the wall clock that a reconnect
        keeps for itself has aged with the rest. Its own two records of the
        wall clock - when the process started (``startup_time``), when it
        connected (``last_connect_time``) - are moved back as well, so that
        they are that old to a test, which reads them against the real
        clock. (By the trader's own clock they are then older still.)"""
        ago = datetime.timedelta(seconds=seconds)
        self.trader.startup_time -= ago
        self.trader.last_connect_time -= ago
        with self.quietly():
            self.advance(seconds)

    # -- what a test asserts on ----------------------------------------------------------------
    def set_up(self) -> bool:
        """Is the CURRENT connection one the trader finished subscribing on?
        Each item is something setup_subscriptions leaves behind, read where
        an outsider can see it: the wire and the live IB object's events.

        The open-orders request is the last thing setup waits on, so "it was
        sent" is not "setup finished": a setup that stopped there - its
        failure swallowed, nothing retrying - has sent every request and left
        no heartbeat and no open orders in the book. The newest one must have
        been ANSWERED. (What setup does after that answer, the heartbeat, can
        only be seen by letting time pass: ``probes``.)"""
        trader, ib = self.trader, self.trader.client.ib
        if not ib.isConnected() or not self.gateway.sessions or not self.gateway.session.open:
            return False
        session = self.gateway.session
        asked = session.names()
        return (all(name in asked for name in SETUP_REQUESTS)
                and session.outcomes_of('allOpenOrders')[-1] == 'answered'
                and getattr(trader, '_positions_synced_ib', None) is ib
                and self.handlers(ib.orderStatusEvent, trader.order_tracker.on_trade) == 1
                and self.handlers(ib.execDetailsEvent, trader.order_tracker.on_execution) == 1
                and self.handlers(ib.orderStatusEvent, trader.book.on_eventkit_update) >= 1)

    def handlers(self, event, handler) -> int:
        return handler_count(event, handler)

    def probes(self, session: Optional[Session] = None, since: float = 0.0) -> int:
        """Live requests (reqCurrentTime) the pulse sent on a connection."""
        session = session or self.gateway.session
        return sum(1 for at in session.times('currentTime') if at >= since)

    # -- teardown ------------------------------------------------------------------------------
    def _before_close(self) -> None:
        for disposable in list(self.trader.disposables):
            try:
                disposable.dispose()
            except Exception:
                pass

    def _after_tasks(self) -> None:
        self.trader.order_tracker.close(timeout=1)
