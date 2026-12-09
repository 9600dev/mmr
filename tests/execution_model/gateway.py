"""The simulated IB gateway: the broker's truth, and TWS's side of the protocol.

``SimGateway`` sits on the far side of an in-memory socket from a REAL
``ib_async`` client. It decodes every frame the client writes with ib_async's
own protobuf bindings, holds what a broker holds, and answers in the frames
TWS sends. Nothing of ib_async above the socket is replaced, so everything the
client does with a frame (Decimal fields, ``Trade`` bookkeeping, which error
ends an order, the ``Disconnected`` status) is the library's own.

What it holds, and what the specification reads from it:

    truth         the position really held, and every value it has had
    booked        the position the broker SHOWS (its position service): it
                  trails the truth by the position latency, and it is what a
                  position report carries and what a positions request is
                  answered with
    book          every order the broker has ever held (``SimOrder``), in the
                  order they arrived; ``orders`` is the order each API order id
                  names NOW
    executions    every fill, and whether its report has reached the client
    delivered     what each session has been told: ``told`` (the position the
                  executions delivered so far imply), ``reported`` (the position
                  last delivered AS a position), ``acknowledged`` / ``end_told``
                  / ``told_filled`` per order
    frames        every ``PlaceOrderRequest`` exactly as the socket carried it
    cancels       every cancel request
    transcript    every message in both directions, in order

Latencies are enumerated, never drawn (``Disposition``): each of the
acknowledgement, the cancel confirmation, the execution report and the
position report arrives at once, late, or is HELD until the test delivers it.
Frames to one session arrive in the order (time, sequence).

THE BROKER DOES NOT WAIT FOR THE SOCKET. What happens at the broker happens
when it is due, whoever is listening: a fill, a cancellation the broker had
been asked for, the position service catching up with what has traded. Only
the NEWS of it is for a session, and only news can be lost. The first version
of this gateway applied a cancellation inside the function that built its
confirmation frames, so a cancel whose client dropped during the 0.3 s it
takes was never applied at all, and the order worked on for ever.

Two rules about what a frame says, both learned from the spikes' faults:

* A frame that reports STATE (a position, an order status) is built when it is
  DELIVERED, from the broker's records at that moment, never when the event
  happened. A position frame built at the fill and delivered later let the
  client end up holding an older position than one it already had.
* A frame that reports an EVENT (an execution, an error) is fixed when the
  event happens, and execution reports never overtake each other.

And three about sessions. News about an order belongs to the session its
client had when the news was sent: if that session is gone when the news is
due, the news is lost with it, and the next session learns the same facts
once, from its own start-up answers. A new session's positions answer lists
the positions that are NOT zero: a position closed while nobody was connected
is simply absent (re-sending it as zero made the 2026-11-14 positions-cache
incident harmless). And whatever a session is sent as a position, by a report
or in an answer, is recorded as ``reported`` for it, row for row: while a
session is up, its client's own cache and ``reported`` are the same thing.

Fidelity. Every modelled behaviour has an entry in ``BEHAVIOURS``: either the
measurement behind it (a file in this repository and the words in it), or no
source, in which case it is listed in ``UNVERIFIED.md`` beside this file. The
gateway counts each behaviour it actually exercises (``exercised``), so a
verdict can be tagged with the unverified behaviour it rests on
(``unverified_exercised()``). Two self-checks keep the plumbing honest: a
client message this gateway does not handle, or bytes it cannot read, is a
fault (``check()`` raises), and ``check(ib)`` also fails if the real client
could not decode something the gateway sent.

Nothing in this module imports ``trader``.
"""
from __future__ import annotations

import datetime as dt
import hashlib
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable, Iterable, Optional
from zoneinfo import ZoneInfo

from ib_async._pb import (
    AccountDataEnd_pb2, AccountDataRequest_pb2, AccountUpdateMultiEnd_pb2, AccountUpdatesMultiRequest_pb2,
    AccountValue_pb2, AllOpenOrdersRequest_pb2, AutoOpenOrdersRequest_pb2, CancelAccountUpdatesMulti_pb2,
    CancelMarketData_pb2, CancelOrderRequest_pb2, CancelPnL_pb2, CancelPnLSingle_pb2, CancelPositions_pb2,
    CommissionAndFeesReport_pb2, CompletedOrder_pb2, CompletedOrdersEnd_pb2, CompletedOrdersRequest_pb2,
    ConfigRequest_pb2, ConfigResponse_pb2, Contract_pb2, ContractData_pb2, ContractDataEnd_pb2,
    ContractDataRequest_pb2, ContractDetails_pb2, CurrentTime_pb2, CurrentTimeRequest_pb2, ErrorMessage_pb2,
    Execution_pb2, ExecutionDetails_pb2, ExecutionDetailsEnd_pb2, ExecutionRequest_pb2, GlobalCancelRequest_pb2,
    IdsRequest_pb2, ManagedAccounts_pb2, MarketDataRequest_pb2, MarketDataTypeRequest_pb2, NextValidId_pb2,
    OpenOrder_pb2, OpenOrdersEnd_pb2, OpenOrdersRequest_pb2, Order_pb2, OrderState_pb2, OrderStatus_pb2,
    PlaceOrderRequest_pb2, PnL_pb2, PnLRequest_pb2, PnLSingleRequest_pb2, Position_pb2, PositionEnd_pb2,
    PositionsRequest_pb2, StartApiRequest_pb2, TickPrice_pb2, TickSize_pb2, TickSnapshotEnd_pb2,
)

from .wire import (
    IN, IN_NAMES, OUT, OUT_NAMES, SERVER_VERSION, CancelFrame, FrameReader, MemoryTransport, OrderFrame,
    decimal_text, handshake_answer, one_line, proto,
)

__all__ = [
    'ACK_HELD', 'ACK_LATE', 'AT_ONCE', 'BEHAVIOURS', 'Behaviour', 'CANCEL_HELD', 'CANCEL_LATE', 'DISPOSITIONS',
    'Disposition', 'EXEC_LATE', 'Execution', 'GatewayFault', 'HELD', 'Instrument', 'LATE', 'LATE_POSITION',
    'POSITION_HELD', 'POSITION_LATE', 'PROMPT', 'QUIET', 'Session', 'SimGateway', 'SimOrder', 'X', 'Y',
]


# ---------------------------------------------------------------------------
# Behaviours: what is modelled, and on what evidence
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Behaviour:
    """One thing the gateway does because a broker does it.

    ``measured`` is the evidence: (file in this repository, the words in it),
    one or more. Empty means nobody has measured it: the behaviour comes from
    IBKR's documentation, from what the real ib_async client accepts, or from
    a guess, and ``UNVERIFIED.md`` says which."""
    key: str
    what: str
    measured: tuple = ()

    @property
    def verified(self) -> bool:
        return bool(self.measured)


def _behaviours(*entries) -> dict:
    table = {}
    for key, what, *measured in entries:
        assert key not in table, key
        table[key] = Behaviour(key, what, tuple(measured))
    return table


_CLAUDE = 'CLAUDE.md'
_AUDIT = 'docs/AUDIT_2026-11-14.md'
_SEVERITY = 'trader/listeners/ib_informational.py'
_COMPAT = 'trader/common/ib_compat.py'
_RUNTIME = 'trader/trading/trading_runtime.py'
_EXECUTOR = 'trader/strategy/auto_executor.py'
_MONITORING = 'docs/MONITORING.md'

BEHAVIOURS = _behaviours(
    # --- measured against the paper gateway (the source says where and how) ----------------
    ('handshake.server-version', 'The handshake is answered at server version 228.',
     (_CLAUDE, 'the stack answers at server version 228 on Gateway 10.53.1b')),
    ('connect.client-id-in-use-326', 'A second connection under a client id that is in use is refused: 326, then '
     'the socket is closed.',
     (_MONITORING, 'IB 326 "client id is already in use"')),
    ('order.no-tif-10052', 'An order with no time in force on the wire is rejected: 10052.',
     (_CLAUDE, 'IB 10052 "Invalid time in force:Empty"')),
    ('order.blank-exchange-321', 'An order whose contract names no exchange is rejected: 321.',
     (_CLAUDE, 'Blank-exchange contracts get IB 321.'),
     (_AUDIT, '321 "missing order exchange" arrives the same way, with the order dead')),
    ('order.warning-2109', 'A MKT / STP / TRAIL order carrying the outside-regular-hours attribute draws warning '
     '2109 and is accepted.',
     (_CLAUDE, 'Every MKT / STP order draws IB warning 2109 (the outside-RTH attribute is ignored)'),
     (_CLAUDE, 'a STOP or TRAIL does not trigger outside the regular session (IB ignores the attribute, '
               'warning 2109)')),
    ('order.held-399', 'Outside the regular session a MARKET order is accepted, answered with 399 and HELD: it '
     'cannot trade until the session opens.',
     (_CLAUDE, 'a MARKET order is HELD until 09:30 whatever the attribute'),
     (_CLAUDE, '"will not be placed at the exchange until …" is a WARNING')),
    ('order.limit-trades-outside-rth', 'Outside the regular session a LIMIT order with the outside-regular-hours '
     'attribute can trade at once.',
     (_CLAUDE, 'a LIMIT order with the outside-regular-hours attribute fills AT ONCE')),
    ('order.stop-waits-for-regular-session', 'A STOP or TRAIL does not trigger outside the regular session.',
     (_CLAUDE, 'a STOP or TRAIL does not trigger outside the regular session')),
    ('cancel.is-a-request', 'A cancel is a request until the broker confirms it; the order keeps working, and can '
     'fill, meanwhile.',
     (_CLAUDE, 'A cancel is a request until the broker answers (about 0.3 s; the order is `PendingCancel` meanwhile)')),
    ('cancel.confirmed-202', 'A confirmed cancel is reported as a Cancelled status and "error" 202.',
     (_SEVERITY, 'Order cancelled — IB reports a requested cancel as an "error"')),
    ('cancel.already-done-10148', 'A cancel for an order that has already ended is refused: 10148, naming the state '
     'it ended in.',
     (_CLAUDE, 'IB 10148 "cannot be cancelled, state: Cancelled"'),
     (_AUDIT, '"state: Filled" (a cancel that lost the race with a fill)')),
    ('bracket.legs-are-one-oca-group', 'The attached legs of one entry are one OCA group: when one is cancelled the '
     'broker cancels the other (that was observed), and likewise when one fills (that is what the group is).',
     (_AUDIT, 'the legs are one OCA group, IB cancels the second when the first is cancelled')),
    ('modify.oca-group-10327', 'Modifying a working order into (or out of) an OCA group is refused: 10327. The '
     'order keeps working on its old terms.',
     (_CLAUDE, 'error 10327, "OCA group type revision is not allowed"'),
     (_AUDIT, 'The stop stays WORKING at the broker while ib_async marks the session\'s Trade `Cancelled`')),
    ('fill.execution-before-position', 'An execution is reported before the position it creates.',
     (_CLAUDE, 'IB reports an execution before the position it creates.')),
    ('positions.trail-executions', 'What the broker SHOWS as a position trails the execution that creates it, for '
     'a positions request as for a position report: asked in between, the broker answers with the position as '
     'it was.',
     (_CLAUDE, '0.38 s later a complete position read did not list BHP'),
     (_EXECUTOR, 'even a fresh, complete read does not list the instrument yet')),
    ('drop.orders-survive', 'A dropped socket changes nothing at the broker: orders keep working and can fill '
     'while nobody is connected. (What the client then shows, the `Disconnected` status, is ib_async\'s own.)',
     (_RUNTIME, 'closed while MMR was disconnected (its stop filled across a gateway restart)'),
     (_CLAUDE, 'A dropped socket marks every live order `Disconnected`')),
    ('positions.inventory-contract', 'A held US stock is reported with its LISTING exchange as the route and no '
     'primary exchange.',
     (_CLAUDE, 'report a held US stock with its LISTING exchange in `exchange` and an empty `primaryExchange`')),
    ('contract.details', 'Contract details answer for the exchange the request names: the direct listing when it '
     'names the listing, the SMART definition when it gives the conId alone.',
     (_COMPAT, 'IB returns the DIRECT listing'),
     (_COMPAT, 'The conId alone names the instrument exactly and gets the SMART definition')),
    ('ids.restart-reissues', 'After a gateway restart order ids that were issued before are issued again, and an '
     'order placed under one of them is a NEW order: the id then names two broker orders.',
     (_CLAUDE, 'a recreated gateway re-issued 1946 and 1950-1952 the same day'),
     (_AUDIT, 'A proposal\'s stored `order_ids` now also name a different broker order')),
    ('quote.minus-one', 'A quote the venue does not have is sent as the price -1.',
     (_CLAUDE, 'IB writes "none" as -1')),
    ('link.silent', 'A connected socket on which the gateway answers nothing looks, to the client, like a '
     'connected socket.',
     (_CLAUDE, 'stayed True through 140 s of a black-holed link')),
    ('latency.late', 'A late answer takes 0.3 s (a cancel confirmation was measured at about that); a late '
     'position report takes 0.5 s (0.38 s was measured).',
     (_CLAUDE, 'The broker confirms about 0.3 s after the request'),
     (_CLAUDE, '0.38 s later a complete position read did not list BHP')),

    # --- not measured: see UNVERIFIED.md ---------------------------------------------------
    ('session.start', 'StartApi is answered with the next valid order id and the managed account.'),
    ('sync.open-orders', 'An open-orders request is answered with every transmitted working order (OpenOrder and '
     'OrderStatus each) and an end marker; all clients\' orders for reqAllOpenOrders.'),
    ('sync.completed-orders', 'A completed-orders request is answered with every filled or cancelled order and '
     'an end marker; a rejected order is not among them.'),
    ('sync.executions', 'An executions request is answered with every execution and its commission report, and an '
     'end marker.'),
    ('sync.account', 'An account-updates request is answered with account values and an end marker.'),
    ('positions.answer', 'A positions request is answered with one row per position the broker shows and an end '
     'marker, and subscribes the session to later changes.'),
    ('positions.nonzero-on-sync', 'A positions answer lists only positions that are not zero.'),
    ('positions.zero-on-close', 'Inside a session, a position that closes is reported as zero: as a report when '
     'the broker shows it closed, or in the answer to a positions request for a session that was last told '
     'otherwise.'),
    ('order.ack', 'An accepted order is acknowledged with OpenOrder and OrderStatus: Submitted, or PreSubmitted '
     'for a stop, a leg whose entry has not filled and an order held for the open.'),
    ('order.warning-2109-timing', 'Warning 2109 is sent on receipt: before the acknowledgement, and for a staged '
     'order too.'),
    ('order.held-399-details', 'The 399 notice comes with the acknowledgement; a LIMIT order without the '
     'outside-regular-hours attribute is held the same way.'),
    ('order.staged-until-transmit', 'An order sent with transmit off is held at the gateway, unseen by the '
     'market, until an order of its family arrives with transmit on.'),
    ('order.validation-codes', 'Which code refuses a malformed order (side, size, type, price, account).'),
    ('order.unknown-contract-200', 'An order or a request for an instrument the broker does not know is refused: 200.'),
    ('order.unknown-parent-135', 'An attached order whose parent the broker does not hold is refused: 135.'),
    ('order.duplicate-id-103', 'A new order under the id of one that has ended, with no gateway restart in '
     'between, is refused: 103.'),
    ('order.rejected-on-arrival', 'A rejection of a new order names it with an error; orders attached to it are '
     'cancelled (202) with it.'),
    ('order.rejected-later', 'An order the broker has not acknowledged can still be rejected.'),
    ('modify.applied', 'Any other modification of a working order is applied and echoed.'),
    ('modify.another-order-105', 'A PlaceOrder under the id of a working order that names another side or another '
     'instrument is refused: 105. The order keeps working on its old terms.'),
    ('bracket.child-waits-for-parent', 'An attached order can trade only what its entry has filled, less what the '
     'other legs have already traded.'),
    ('bracket.parent-cancel-takes-children', 'Cancelling an entry cancels the orders attached to it.'),
    ('oca.explicit-group', 'In an explicit OCA group, a complete fill or a cancel of one member cancels the others.'),
    ('cancel.unknown-10147', 'A cancel for an order id the broker does not hold is refused: 10147.'),
    ('cancel.staged-is-silent', 'A cancel for an order that was never transmitted removes it and reports nothing.'),
    ('cancel.refused-while-working', 'The broker can refuse a cancel of a working order (10148); the order keeps '
     'working.'),
    ('cancel.global', 'A global cancel is a cancel request for every working order of the account, whichever '
     'client placed it and whether or not that client is connected.'),
    ('status.pending-cancel', 'While a cancel is outstanding the broker reports the order as PendingCancel.'),
    ('status.blank', 'An order status can arrive with no quantities in it.'),
    ('fill.report', 'A fill is reported as ExecutionDetails, a commission report and the order\'s status; orders it '
     'woke or ended are reported with it. The status is owed even to a client that learned of the fill from an '
     'executions answer.'),
    ('fill.price', 'A fill is priced at the instrument\'s price, or at the order\'s own limit or trigger where '
     'that is worse for the market.'),
    ('fill.during-cancel', 'An order can fill while its cancel is outstanding; the cancel is then refused.'),
    ('events.while-disconnected', 'What happens at the broker with no session connected (a fill, a cancellation '
     'the broker had already been asked for) happens all the same, and is learned by the next session from its '
     'start-up answers, not replayed as events.'),
    ('whatif.reply', 'A what-if order is answered with an OpenOrder carrying margins (a quarter of the notional); '
     'it can also be refused with 201, or not answered at all.'),
    ('quote.snapshot', 'A market-data request is answered with bid, ask, last, close and volume in one burst (and '
     'an end marker for a snapshot), or not at all.'),
    ('pnl.stream', 'An account PnL request is answered with a PnL frame, and again when the figure changes; the '
     'frame may carry no daily figure.'),
    ('account.no-netliq', 'The account stream may have no NetLiquidation row.'),
    ('time.current', 'A current-time request is answered with the broker\'s clock.'),
    ('ids.request', 'A request for ids is answered with the next valid order id.'),
    ('config.request', 'A configuration request is answered.'),
    ('requests.unanswered', 'Any one kind of request can go unanswered while the rest of the session works.'),
    ('gateway.down', 'While the gateway is down a connection is refused; a restart drops every session and keeps '
     'every order and position.'),
    ('latency.ack-and-execution', 'A late acknowledgement and a late execution report take 0.3 s, like a late '
     'cancel confirmation.'),
)


class GatewayFault(AssertionError):
    """The simulation itself is wrong or incomplete: an unhandled client message,
    bytes it could not read, a frame the client could not decode."""


# ---------------------------------------------------------------------------
# Latencies
# ---------------------------------------------------------------------------

AT_ONCE: float = 0.0
LATE: float = 0.3                   # lands during a production wait, or after the call and before a settle
LATE_POSITION: float = 0.5
HELD = None                         # until the test delivers it; production waits time out at their own values


@dataclass(frozen=True)
class Disposition:
    """How promptly the broker tells the client things. Seconds, or ``HELD``.

    ``cancel`` is how long the broker takes over a cancel request: the order
    leaves the book then, whether or not the client is still there to be told.

    ``position`` is how far what the broker SHOWS as a position trails a fill:
    the position report, and equally the answer to a positions request made
    in between. It counts from the delivery of the execution report it follows
    (from the fill itself while execution reports are held)."""
    name: str
    ack: Optional[float] = AT_ONCE
    cancel: Optional[float] = AT_ONCE
    execution: Optional[float] = AT_ONCE
    position: Optional[float] = AT_ONCE


PROMPT = Disposition('prompt')
ACK_LATE = Disposition('ack-late', ack=LATE)
ACK_HELD = Disposition('ack-held', ack=HELD)
CANCEL_LATE = Disposition('cancel-late', cancel=LATE)
CANCEL_HELD = Disposition('cancel-held', cancel=HELD)
QUIET = Disposition('quiet', ack=HELD, cancel=HELD)
EXEC_LATE = Disposition('exec-late', execution=LATE)
POSITION_LATE = Disposition('position-late', position=LATE_POSITION)
POSITION_HELD = Disposition('position-held', position=HELD)
DISPOSITIONS = {each.name: each for each in (
    PROMPT, ACK_LATE, ACK_HELD, CANCEL_LATE, CANCEL_HELD, QUIET, EXEC_LATE, POSITION_LATE, POSITION_HELD)}


# ---------------------------------------------------------------------------
# What a broker holds
# ---------------------------------------------------------------------------

ORDER_TYPES = frozenset({'MKT', 'LMT', 'STP', 'STP LMT', 'TRAIL'})
STOPS = frozenset({'STP', 'STP LMT', 'TRAIL'})
ANSWERABLE = ('positions', 'open_orders', 'executions', 'completed_orders', 'account', 'pnl', 'current_time',
              'contract_details')
NO_SUCH_SECURITY = (200, 'No security definition has been found for the request')

# The broker's own clock: a fixed instant (Tuesday 2026-12-08 15:00 New York, the instant the
# suite judges orders at) plus virtual time. Never the real date: every frame is then the same
# in every run, and a transcript digest means something.
BROKER_EPOCH = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)
_NEW_YORK = ZoneInfo('America/New_York')


@dataclass(frozen=True)
class Instrument:
    conid: int
    symbol: str
    listing: str
    price: float = 10.0
    currency: str = 'USD'
    sec_type: str = 'STK'


X = Instrument(900_001, 'SIMX', 'NYSE', 10.0)
Y = Instrument(900_002, 'SIMY', 'NASDAQ', 20.0)


@dataclass(eq=False)
class SimOrder:
    """One order as the broker holds it. Two of them are the same order only if they are
    the same object: ``perm_id`` is the broker's identity for it, and an API order id can
    come to name a second order after a gateway restart."""
    seq: int
    client_id: int
    order_id: int
    perm_id: int
    contract: Any                       # Contract_pb2.Contract, as received
    order: Any                          # Order_pb2.Order, as received
    conid: int
    action: str
    quantity: Decimal
    order_type: str
    parent_id: int
    transmit: bool
    oca_group: str
    oca_type: int
    ref: str                            # orderRef, as received
    limit: Optional[float]
    aux: Optional[float]
    outside_rth: bool
    arrived_at: float
    tag: Any = None                     # ``gateway.tag`` when it arrived
    frame: Optional[OrderFrame] = None  # the frame that created it
    parent: Optional['SimOrder'] = None     # the entry it is attached to: the ORDER, not an id
    state: str = 'STAGED'               # STAGED -> WORKING -> FILLED | CANCELLED | REJECTED
    transmitted: bool = False
    acknowledged: bool = False          # the client has been sent a status for it
    cancel_requested: bool = False      # a cancel request is outstanding
    cancel_epoch: int = 0               # raised when the broker refuses the outstanding request
    end_told: bool = False              # the client has been told how it ended
    told_filled: Decimal = Decimal(0)   # the filled quantity in the last status its client was sent
    filled: Decimal = Decimal(0)
    cost: float = 0.0

    @property
    def key(self) -> tuple:
        """(client id, order id): what the API calls it. Not an identity across a gateway restart."""
        return (self.client_id, self.order_id)

    @property
    def sign(self) -> int:
        return 1 if self.action == 'BUY' else -1

    @property
    def remaining(self) -> Decimal:
        return self.quantity - self.filled

    @property
    def live(self) -> bool:
        return self.state in ('STAGED', 'WORKING')

    @property
    def done(self) -> bool:
        return not self.live


@dataclass(eq=False)
class Execution:
    """One fill. ``delivered`` is whether the client that owns the order has been told of it:
    by its report, or by the answer to an executions request."""
    order: SimOrder
    exec_id: str
    shares: Decimal
    price: float
    cumulative: Decimal
    average: float
    time: str
    at: float
    position_after: Decimal
    delivered: bool = False
    scheduled: bool = False             # its report is on its way
    ended: list = field(default_factory=list)      # the orders of the same client that this fill ended


@dataclass(eq=False)
class Session:
    """One connection from a client. The instants are virtual seconds since the loop was built."""
    number: int
    transport: MemoryTransport
    connected_at: float = 0.0
    reader: FrameReader = field(default_factory=FrameReader)
    client_id: int = -1                 # until the API starts
    started: bool = False               # the API has started: this session can be sent things
    started_at: Optional[float] = None
    closed: bool = False
    closed_at: Optional[float] = None
    positions_subscribed: bool = False
    reported: dict = field(default_factory=dict)       # conid -> the position last delivered as one
    pnl_requests: dict = field(default_factory=dict)   # request id -> account

    @property
    def up(self) -> bool:
        return self.started and not self.closed


# ---------------------------------------------------------------------------
# The gateway
# ---------------------------------------------------------------------------

class SimGateway:
    """TWS / IB Gateway and the broker behind it, as far as the order path can tell.

    Register it with the loop (``loop.listen(host, port, gateway)``) and connect
    a real ``ib_async.IB`` to that address.

    What a test sets:
        disposition      latencies of the four kinds of news (``PROMPT`` ...)
        regular_session  False: the venue's regular session is closed
        what_if          'ok' | 'refused' | 'silent'      the margin preview
        quotes           'ok' | 'silent' | 'minus-one'    market data
        daily_pnl        a number, or None: the PnL frame carries no daily figure
        net_liquidation  a number, or None: the account stream has no such row
        answers[kind]    False: that kind of request is not answered
        tag              stamped on every frame, cancel and order that arrives

    What a test makes the broker do: ``fill``, ``acknowledge``, ``confirm_cancel``,
    ``refuse_cancel``, ``reject``, ``reject_next``, ``blank_status``,
    ``report_positions``, ``report_executions``, ``fill_on_cancel``, ``drop``,
    ``stop`` / ``start`` / ``restart``. Each returns whether it applied, and
    whatever it changes at the broker has changed when it returns: only the
    news of it waits for the loop to run.
    """

    def __init__(self, loop, account: str = 'DU_SIM01', instruments: Iterable[Instrument] = (X, Y), *,
                 net_liquidation: Optional[float] = 1_000_000.0, disposition: Disposition = PROMPT):
        self.loop = loop
        self.account = account
        self.instruments = {instrument.conid: instrument for instrument in instruments}
        self.net_liquidation = net_liquidation
        self.disposition = disposition
        self.regular_session = True
        self.what_if = 'ok'
        self.quotes = 'ok'
        self.daily_pnl: Optional[float] = 0.0
        self.answers = {kind: True for kind in ANSWERABLE}
        self.tag: Any = None
        self.on_frame: Optional[Callable[[OrderFrame, Optional[SimOrder]], None]] = None
        self.listening = True
        # --- the broker's truth ---------------------------------------------------------
        self.book: list = []                                # every SimOrder ever held, in arrival order
        self.orders: dict = {}                              # (client id, order id) -> the SimOrder it names NOW
        self.executions: list = []
        self.history: dict = {conid: [Decimal(0)] for conid in self.instruments}
        self._booked: dict = {conid: Decimal(0) for conid in self.instruments}     # what the broker shows
        # --- everything the socket carried ----------------------------------------------
        self.frames: list = []                              # OrderFrame, previews included
        self.cancels: list = []                             # CancelFrame
        self.transcript: list = []                          # (at, '>' | '<', session, name, message)
        self.sessions: list = []                            # every connection, refused ones included
        # --- self-checks, and what was exercised ----------------------------------------
        self.unhandled: list = []                           # client message ids nobody handles
        self.faults: list = []
        self.exercised: Counter = Counter()
        # --- internals ---------------------------------------------------------------------
        self.next_valid_id = 1
        self._perm, self._exec, self._seq = 5000, 0, 0
        self._lanes: dict = {}                              # execution reports never overtake each other
        self._reject_next: Optional[tuple] = None
        self._fill_on_cancel: Optional[tuple] = None        # (order or None, seconds)
        self._positions_owed: set = set()                   # conids the broker is holding back from showing

    # ------------------------------------------------------------------ truth

    def seed_position(self, conid: int, quantity) -> None:
        """The position the account starts with. Only before any client has connected: after
        that somebody has been told the positions (and may have traded), and a position that
        changed behind their back would never be reported to them."""
        if any(session.started for session in self.sessions):
            raise ValueError('a position can only be seeded before any client has connected')
        self.history[conid] = [Decimal(str(quantity))]
        self._booked[conid] = self.history[conid][-1]

    def truth(self, conid: int) -> Decimal:
        """The position the broker really holds."""
        return self.history[conid][-1]

    def booked(self, conid: int) -> Decimal:
        """The position the broker SHOWS: what a position report carries and what a positions
        request is answered with. It is the truth as of the last time the broker's position
        service caught up, so it trails a fill by the position latency."""
        return self._booked[conid]

    def told(self, conid: int) -> Decimal:
        """The position implied by every execution report DELIVERED so far: the truth,
        less the fills the client has not been told about."""
        pending = sum((execution.order.sign * execution.shares for execution in self.executions
                       if execution.order.conid == conid and not execution.delivered), Decimal(0))
        return self.truth(conid) - pending

    def reported(self, conid: int, who: Any = None) -> Decimal:
        """The position last delivered AS a position to a client: by a position report, or
        in the answer to a positions request.

        ``who`` is the client id (or one ``Session``). It may be left out while only one
        client has ever started a session; with several, the caller has to say whose view
        it wants. The client's NEWEST session that started is read. While that session is
        up, this is exactly what the client's own cache holds. Once it is over, it is what
        that session had been told when it ended (ib_async empties its cache at a
        disconnect; what production keeps is production's own). A connection that was
        refused never started and was told nothing; a client that has been told nothing
        has been told zero, whatever the broker holds."""
        session = who if isinstance(who, Session) else self.session_of(who)
        if session is None:
            return Decimal(0)
        return session.reported.get(conid, Decimal(0))

    def undelivered(self, conid: Optional[int] = None) -> list:
        """Executions whose report has not reached the client."""
        return [execution for execution in self.executions
                if not execution.delivered and (conid is None or execution.order.conid == conid)]

    def live_orders(self, conid: Optional[int] = None) -> list:
        return [order for order in self.book if order.live and (conid is None or order.conid == conid)]

    def children(self, parent: SimOrder) -> list:
        return [order for order in self.book if order.parent is parent]

    def parent(self, order: SimOrder) -> Optional[SimOrder]:
        return order.parent

    def waits_for_the_open(self, order: SimOrder) -> bool:
        """Is the order one the venue will not act on until its regular session opens?"""
        if self.regular_session:
            return False
        return order.order_type in STOPS or order.order_type == 'MKT' or not order.outside_rth

    def fillable(self, order: SimOrder) -> Decimal:
        """How much of ``order`` the market could trade now."""
        if not order.live or not order.transmitted:
            return Decimal(0)
        if self.waits_for_the_open(order):
            if order.order_type in STOPS:
                self._note('order.stop-waits-for-regular-session')
            return Decimal(0)
        parent = self.parent(order)
        if parent is None:
            return order.remaining
        used = sum((leg.filled for leg in self.children(parent)), Decimal(0))
        return max(Decimal(0), min(order.remaining, parent.filled - used))

    # ------------------------------------------------------------------ the socket

    @property
    def session(self) -> Optional[Session]:
        """The newest session whose API STARTED, connected or not. A connection that was
        refused (326: the client id is in use) never became a session of anybody's."""
        return next((session for session in reversed(self.sessions) if session.started), None)

    def session_of(self, client_id: Optional[int] = None) -> Optional[Session]:
        """The newest session of ``client_id`` that started, connected or not; None if it never
        had one. The client may be left unnamed only while a single client has ever started a
        session: with several, "the session" would be a guess."""
        started = [session for session in self.sessions if session.started]
        if client_id is None:
            clients = {session.client_id for session in started}
            if len(clients) > 1:
                raise ValueError(f'clients {sorted(clients)} have each had a session: say which one is meant')
            return started[-1] if started else None
        return next((session for session in reversed(started) if session.client_id == client_id), None)

    @property
    def session_up(self) -> bool:
        return any(session.up for session in self.sessions)

    def up_throughout(self, since: float, client_id: Optional[int] = None) -> bool:
        """Has ``client_id`` had ONE session up at every instant from ``since`` (virtual seconds
        since the loop was built) until now? False as soon as the link was down at any instant
        of that span, however briefly, and for a client that has no session."""
        session = self.session_of(client_id)
        return (session is not None and session.up and session.started_at is not None
                and session.started_at <= since)

    def connect(self, loop, protocol) -> MemoryTransport:
        """A client dials in (``VirtualLoop.create_connection``)."""
        if not self.listening:
            self._note('gateway.down')
            raise ConnectionRefusedError('[simulated gateway] not accepting connections')
        transport = MemoryTransport(loop, protocol, self)
        self.sessions.append(Session(len(self.sessions) + 1, transport, connected_at=self._at()))
        return transport

    def received(self, transport: MemoryTransport, data: bytes) -> None:
        """Bytes from a client. Nothing raised here may reach the client's call stack:
        whatever goes wrong inside the simulation is a fault for ``check()``."""
        session = self._session_for(transport)
        if session is None or session.closed:
            return
        try:
            for item in session.reader.feed(data):
                if item[0] == 'handshake':
                    self._handshake(session, *item[1])
                elif item[0] == 'message':
                    self._dispatch(session, item[1], item[2])
                else:
                    self.faults.append(
                        f'session {session.number}: bytes that are not a protobuf frame: {item[1][:40]!r}')
        except Exception as error:      # noqa: BLE001 - a bug in the simulation, reported by check()
            self.faults.append(f'session {session.number}: {type(error).__name__}: {error}')

    def hung_up(self, transport: MemoryTransport) -> None:
        """The client closed its end. Its client id is free again."""
        session = self._session_for(transport)
        if session is not None:
            self._close(session)

    def _close(self, session: Session) -> bool:
        """The session is over, whoever ended it. Nothing at the broker changes."""
        if session.closed:
            return False
        session.closed = True
        session.closed_at = self._at()
        return True

    def _session_for(self, transport: MemoryTransport) -> Optional[Session]:
        for session in reversed(self.sessions):
            if session.transport is transport:
                return session
        return None

    def _session_of_client(self, client_id: int) -> Optional[Session]:
        for session in reversed(self.sessions):
            if session.up and session.client_id == client_id:
                return session
        return None

    # ------------------------------------------------------------------ sending

    def _post(self, target, build, *, after: float = 0.0, lane: Any = None,
              lost: Optional[Callable[[], None]] = None) -> float:
        """Queue NEWS for a client and return the virtual instant it is due.

        ``target`` is a ``Session`` (the answer to its request) or a client id (news about
        an order: for the session that client has NOW). Either way the frames are for one
        session: if it is gone when they are due they are lost with it, and a later session
        learns what happened from its own start-up answers. ``build`` is a list of
        ``(IN id, message)`` or a function of the receiving session returning one, called
        at DELIVERY. Like a socket, nothing arrives inside the call that caused it; unlike
        one, arrival order is exactly (time, sequence). ``lost`` is called if the frames
        never reach anybody.

        News only. ``build`` may record what the session has now been told; it must never
        change what the broker holds, because it does not run when nobody is there."""
        due = self.loop.time() + max(0.0, after)
        if lane is not None:
            due = max(due, self._lanes.get(lane, 0.0))
            self._lanes[lane] = due
        session = target if isinstance(target, Session) else self._session_of_client(target)
        if session is None:
            if lost is not None:
                lost()                                      # nobody is connected
            return due
        self.loop.call_at(due, self._deliver, session, build, lost)
        return due

    def _hand(self, client_id: int, build) -> None:
        """News about something that has just happened at the broker in the loop callback that
        is running (a cancellation that fell due): it leaves at that very moment, for the
        session the client has now, and is lost if it has none."""
        session = self._session_of_client(client_id)
        if session is not None:
            self._deliver(session, build)

    def _deliver(self, session: Session, build, lost: Optional[Callable[[], None]] = None) -> None:
        if not session.up:
            if lost is not None:
                lost()                                      # lost with the connection
            return
        try:
            messages = build(session) if callable(build) else build
        except Exception as error:      # noqa: BLE001
            self.faults.append(f'building frames for session {session.number}: {type(error).__name__}: {error}')
            return
        if not messages:
            return
        at = self._at()
        for message_id, message in messages:
            self.transcript.append((at, '<', session.number, IN_NAMES[message_id], message))
        session.transport.deliver(b''.join(proto(message_id, message) for message_id, message in messages))

    def _at(self) -> float:
        return round(self.loop.time() - self.loop.start, 9)

    def _note(self, key: str) -> None:
        if key not in BEHAVIOURS:
            raise KeyError(f'{key!r} is not a behaviour this gateway declares')
        self.exercised[key] += 1

    def _late(self, key: str, seconds: float) -> None:
        if seconds > 0:
            self._note(key)

    def _error(self, request_id: int, code: int, text: str):
        return (IN.ERROR, ErrorMessage_pb2.ErrorMessage(id=request_id, errorCode=code, errorMsg=text))

    # ------------------------------------------------------------------ dispatch

    _REQUESTS = {
        OUT.START_API: (StartApiRequest_pb2.StartApiRequest, '_start_api'),
        OUT.PLACE_ORDER: (PlaceOrderRequest_pb2.PlaceOrderRequest, '_place_order'),
        OUT.CANCEL_ORDER: (CancelOrderRequest_pb2.CancelOrderRequest, '_cancel_order'),
        OUT.REQ_GLOBAL_CANCEL: (GlobalCancelRequest_pb2.GlobalCancelRequest, '_global_cancel'),
        OUT.REQ_POSITIONS: (PositionsRequest_pb2.PositionsRequest, '_positions'),
        OUT.CANCEL_POSITIONS: (CancelPositions_pb2.CancelPositions, '_cancel_positions'),
        OUT.REQ_OPEN_ORDERS: (OpenOrdersRequest_pb2.OpenOrdersRequest, '_open_orders'),
        OUT.REQ_ALL_OPEN_ORDERS: (AllOpenOrdersRequest_pb2.AllOpenOrdersRequest, '_all_open_orders'),
        OUT.REQ_AUTO_OPEN_ORDERS: (AutoOpenOrdersRequest_pb2.AutoOpenOrdersRequest, '_accepted_in_silence'),
        OUT.REQ_EXECUTIONS: (ExecutionRequest_pb2.ExecutionRequest, '_executions'),
        OUT.REQ_COMPLETED_ORDERS: (CompletedOrdersRequest_pb2.CompletedOrdersRequest, '_completed_orders'),
        OUT.REQ_ACCT_DATA: (AccountDataRequest_pb2.AccountDataRequest, '_account'),
        OUT.REQ_ACCOUNT_UPDATES_MULTI: (AccountUpdatesMultiRequest_pb2.AccountUpdatesMultiRequest, '_account_multi'),
        OUT.CANCEL_ACCOUNT_UPDATES_MULTI: (CancelAccountUpdatesMulti_pb2.CancelAccountUpdatesMulti,
                                           '_accepted_in_silence'),
        OUT.REQ_PNL: (PnLRequest_pb2.PnLRequest, '_pnl'),
        OUT.CANCEL_PNL: (CancelPnL_pb2.CancelPnL, '_cancel_pnl'),
        OUT.REQ_PNL_SINGLE: (PnLSingleRequest_pb2.PnLSingleRequest, '_accepted_in_silence'),
        OUT.CANCEL_PNL_SINGLE: (CancelPnLSingle_pb2.CancelPnLSingle, '_accepted_in_silence'),
        OUT.REQ_MKT_DATA: (MarketDataRequest_pb2.MarketDataRequest, '_market_data'),
        OUT.CANCEL_MKT_DATA: (CancelMarketData_pb2.CancelMarketData, '_accepted_in_silence'),
        OUT.REQ_MARKET_DATA_TYPE: (MarketDataTypeRequest_pb2.MarketDataTypeRequest, '_accepted_in_silence'),
        OUT.REQ_CURRENT_TIME: (CurrentTimeRequest_pb2.CurrentTimeRequest, '_current_time'),
        OUT.REQ_IDS: (IdsRequest_pb2.IdsRequest, '_ids'),
        OUT.REQ_CONFIG: (ConfigRequest_pb2.ConfigRequest, '_config'),
        OUT.REQ_CONTRACT_DATA: (ContractDataRequest_pb2.ContractDataRequest, '_contract_data'),
    }

    def _dispatch(self, session: Session, message_id: int, payload: bytes) -> None:
        entry = self._REQUESTS.get(message_id)
        name = OUT_NAMES.get(message_id, f'message {message_id}')
        if entry is None:
            self.unhandled.append(message_id)
            self.transcript.append((self._at(), '>', session.number, name, None))
            return
        request = entry[0].FromString(payload)
        self.transcript.append((self._at(), '>', session.number, name, request))
        if message_id != OUT.START_API and not session.started:
            self.faults.append(f'session {session.number}: {name} before the API started')
            return
        getattr(self, entry[1])(session, request)

    def _accepted_in_silence(self, session: Session, request) -> None:
        """Subscriptions and settings the order path does not depend on: TWS sends
        nothing the model needs for them (UNVERIFIED.md, "not modelled")."""

    # ------------------------------------------------------------------ session start

    def _handshake(self, session: Session, low: int, high: int) -> None:
        if low > SERVER_VERSION:
            self.faults.append(
                f'the client requires server version {low} or newer; this gateway models {SERVER_VERSION}')
        self._note('handshake.server-version')
        connected = self._broker_time().astimezone(_NEW_YORK).strftime('%Y%m%d %H:%M:%S EST')
        # Sent ahead of the API start, straight to this session.
        self.loop.call_at(self.loop.time(), self._raw, session, handshake_answer(min(SERVER_VERSION, high), connected))

    def _raw(self, session: Session, data: bytes) -> None:
        if not session.closed:
            self.transcript.append((self._at(), '<', session.number, 'HANDSHAKE', None))
            session.transport.deliver(data)

    def _start_api(self, session: Session, request) -> None:
        client_id = request.clientId
        if session.started:
            self.faults.append(f'session {session.number}: StartApi a second time')
            return
        if self._session_of_client(client_id) is not None:
            self._note('connect.client-id-in-use-326')
            refusal = proto(*self._error(-1, 326, 'Unable to connect as the client id is already in use. '
                                                  'Retry with a unique client id.'))

            def refuse() -> None:
                if not session.closed:
                    self.transcript.append((self._at(), '<', session.number, 'ERROR', None))
                    session.transport.deliver(refusal)
                    self._close(session)
                    session.transport.peer_closed()
            self.loop.call_at(self.loop.time(), refuse)
            return
        session.client_id = client_id
        session.started = True
        session.started_at = self._at()
        self._note('session.start')
        self._post(session, [
            (IN.NEXT_VALID_ID, NextValidId_pb2.NextValidId(orderId=self.next_valid_id)),
            (IN.MANAGED_ACCOUNTS, ManagedAccounts_pb2.ManagedAccounts(accountsList=f'{self.account},')),
        ])

    def _ids(self, session: Session, request) -> None:
        self._note('ids.request')
        self._post(session, lambda _session: [
            (IN.NEXT_VALID_ID, NextValidId_pb2.NextValidId(orderId=self.next_valid_id))])

    def _config(self, session: Session, request) -> None:
        self._note('config.request')
        self._post(session, [(IN.CONFIG, ConfigResponse_pb2.ConfigResponse(reqId=request.reqId))])

    def _broker_time(self) -> dt.datetime:
        return BROKER_EPOCH + dt.timedelta(seconds=self.loop.time() - self.loop.start)

    def _current_time(self, session: Session, request) -> None:
        if not self._answers('current_time'):
            return
        self._note('time.current')
        self._post(session, lambda _session: [
            (IN.CURRENT_TIME, CurrentTime_pb2.CurrentTime(currentTime=int(self._broker_time().timestamp())))])

    def _answers(self, kind: str) -> bool:
        if self.answers[kind]:
            return True
        self._note('requests.unanswered')
        self._note('link.silent')
        return False

    # ------------------------------------------------------------------ account, PnL, quotes

    def _account_rows(self) -> list:
        rows = [('TotalCashValue', '1000000.00', 'USD'), ('AccountType', 'INDIVIDUAL', '')]
        if self.net_liquidation is None:
            self._note('account.no-netliq')
        else:
            rows.insert(0, ('NetLiquidation', f'{self.net_liquidation:.2f}', 'USD'))
        return [(IN.ACCOUNT_VALUE, AccountValue_pb2.AccountValue(
            key=key, value=value, currency=currency, accountName=self.account)) for key, value, currency in rows]

    def _account(self, session: Session, request) -> None:
        if not request.subscribe or not self._answers('account'):
            return
        self._note('sync.account')
        self._post(session, lambda _session: self._account_rows() + [
            (IN.ACCOUNT_END, AccountDataEnd_pb2.AccountDataEnd(accountName=self.account))])

    def _account_multi(self, session: Session, request) -> None:
        if not self._answers('account'):
            return
        self._note('sync.account')
        self._post(session, [
            (IN.ACCOUNT_MULTI_END, AccountUpdateMultiEnd_pb2.AccountUpdateMultiEnd(reqId=request.reqId))])

    def _pnl(self, session: Session, request) -> None:
        session.pnl_requests[request.reqId] = request.account
        self._publish_pnl(session)

    def _cancel_pnl(self, session: Session, request) -> None:
        session.pnl_requests.pop(request.reqId, None)

    def _pnl_frames(self, session: Session) -> list:
        frames = []
        for request_id in session.pnl_requests:
            message = PnL_pb2.PnL(reqId=request_id, unrealizedPnL=0.0, realizedPnL=0.0)
            if self.daily_pnl is not None:
                message.dailyPnL = self.daily_pnl
            frames.append((IN.PNL, message))
        return frames

    def _publish_pnl(self, session: Session) -> None:
        if not session.pnl_requests or not self._answers('pnl'):
            return
        self._note('pnl.stream')
        self._post(session, self._pnl_frames)

    def publish_pnl(self) -> bool:
        """The account's PnL changed (``daily_pnl``): tell every session that asked for it."""
        sessions = [session for session in self.sessions if session.up and session.pnl_requests]
        for session in sessions:
            self._publish_pnl(session)
        return bool(sessions)

    def _market_data(self, session: Session, request) -> None:
        instrument = self.instruments.get(request.contract.conId)
        if instrument is None:
            self._note('order.unknown-contract-200')
            self._post(session, [self._error(request.reqId, *NO_SUCH_SECURITY)])
            return
        self._note('quote.snapshot')
        if self.quotes == 'silent':
            return                                          # no ticks: the caller's own deadline decides
        if self.quotes == 'minus-one':
            self._note('quote.minus-one')
        price = -1.0 if self.quotes == 'minus-one' else instrument.price
        frames = [(IN.TICK_PRICE, TickPrice_pb2.TickPrice(reqId=request.reqId, tickType=tick, price=price, size='100'))
                  for tick in (1, 2, 4, 9)]                 # bid, ask, last, close
        frames.append((IN.TICK_SIZE, TickSize_pb2.TickSize(reqId=request.reqId, tickType=8, size='5000')))
        if request.snapshot:
            frames.append((IN.SNAPSHOT_END, TickSnapshotEnd_pb2.TickSnapshotEnd(reqId=request.reqId)))
        self._post(session, frames)

    def _contract_data(self, session: Session, request) -> None:
        if not self._answers('contract_details'):
            return
        asked = request.contract
        instrument = self.instruments.get(asked.conId)
        if instrument is None:
            instrument = next((each for each in self.instruments.values()
                               if not asked.conId and each.symbol == asked.symbol), None)
        if instrument is None:
            self._note('order.unknown-contract-200')
            self._post(session, [self._error(request.reqId, *NO_SUCH_SECURITY)])
            return
        self._note('contract.details')
        contract = Contract_pb2.Contract(
            conId=instrument.conid, symbol=instrument.symbol, secType=instrument.sec_type,
            exchange=asked.exchange or 'SMART', primaryExch=instrument.listing, currency=instrument.currency,
            localSymbol=instrument.symbol, tradingClass=instrument.symbol)
        details = ContractDetails_pb2.ContractDetails(
            marketName=instrument.symbol, minTick='0.01', orderTypes='LMT,MKT,STP,STP LMT,TRAIL',
            validExchanges=f'SMART,{instrument.listing}', longName=f'{instrument.symbol} SIMULATED INC',
            timeZoneId='US/Eastern', stockType='COMMON')
        self._post(session, [
            (IN.CONTRACT_DATA, ContractData_pb2.ContractData(reqId=request.reqId, contract=contract,
                                                             contractDetails=details)),
            (IN.CONTRACT_DATA_END, ContractDataEnd_pb2.ContractDataEnd(reqId=request.reqId))])

    # ------------------------------------------------------------------ positions

    def _inventory_contract(self, instrument: Instrument):
        return Contract_pb2.Contract(
            conId=instrument.conid, symbol=instrument.symbol, secType=instrument.sec_type,
            exchange=instrument.listing, currency=instrument.currency, localSymbol=instrument.symbol,
            tradingClass=instrument.symbol)

    def _position_frame(self, conid: int, quantity: Decimal):
        instrument = self.instruments[conid]
        self._note('positions.inventory-contract')
        return (IN.POSITION, Position_pb2.Position(
            account=self.account, contract=self._inventory_contract(instrument), position=decimal_text(quantity),
            avgCost=instrument.price if quantity else 0.0))

    def _positions(self, session: Session, request) -> None:
        if not self._answers('positions'):
            return

        def answer(session: Session) -> list:
            # Built now, at delivery, from what the broker SHOWS (``booked``). That trails a
            # fill exactly as a position report does: the measured read that did not list a
            # position 0.38 s after its execution was a fresh request like this one.
            self._note('positions.answer')
            self._note('positions.nonzero-on-sync')
            frames = []
            for conid in self.instruments:
                quantity = self._booked[conid]
                if quantity != self.truth(conid):
                    self._note('positions.trail-executions')
                if quantity:
                    frames.append(self._position_frame(conid, quantity))
                elif session.reported.get(conid, Decimal(0)):
                    # This session was last told it holds the position and has not heard that
                    # it closed (it had stopped listening). Left out, the row it was sent
                    # before would stand in its cache for ever.
                    self._note('positions.zero-on-close')
                    frames.append(self._position_frame(conid, quantity))
                session.reported[conid] = quantity          # exactly what this answer told it
            frames.append((IN.POSITION_END, PositionEnd_pb2.PositionEnd()))
            session.positions_subscribed = True
            return frames
        self._post(session, answer)

    def _cancel_positions(self, session: Session, request) -> None:
        session.positions_subscribed = False

    def _position_update(self, conid: int) -> Callable[[Session], list]:
        def update(session: Session) -> list:
            quantity = self._booked[conid]                  # what the broker shows NOW, at delivery
            if session.reported.get(conid, Decimal(0)) == quantity:
                return []                                   # nothing has changed for this session
            session.reported[conid] = quantity
            if not quantity:
                self._note('positions.zero-on-close')
            return [self._position_frame(conid, quantity)]
        return update

    def _book(self, conid: int) -> None:
        """The broker's position service catches up with what has traded: what it shows becomes
        what is held. A fact at the broker, due when it is due, whoever is connected."""
        self._booked[conid] = self.truth(conid)
        self._publish_position(conid)

    def _publish_position(self, conid: int) -> None:
        """Tell every session that follows positions what the broker now shows, if that is news to it."""
        for session in list(self.sessions):
            if session.up and session.positions_subscribed:
                self._deliver(session, self._position_update(conid))

    def report_positions(self, conid: Optional[int] = None) -> bool:
        """The broker's position service catches up NOW: for the instruments it was holding back,
        or for the one named. What it shows has changed when this returns; the reports to the
        sessions that follow positions leave when the loop next runs."""
        conids = sorted(self._positions_owed) if conid is None else [conid]
        self._positions_owed.difference_update(conids)
        behind = [each for each in conids if self._booked[each] != self.truth(each)]
        for each in behind:
            self._booked[each] = self.truth(each)
            self.loop.call_at(self.loop.time(), self._publish_position, each)
        return bool(behind)

    # ------------------------------------------------------------------ open and completed orders, executions

    def _status_name(self, order: SimOrder) -> str:
        if order.state == 'FILLED':
            return 'Filled'
        if order.done:
            return 'Cancelled'
        if order.cancel_requested:
            self._note('status.pending-cancel')
            return 'PendingCancel'
        parent = self.parent(order)
        if (parent is not None and parent.filled == 0) or order.order_type in STOPS or self.waits_for_the_open(order):
            return 'PreSubmitted'
        return 'Submitted'

    def _echo(self, order: SimOrder):
        echoed = Order_pb2.Order()
        echoed.CopyFrom(order.order)
        echoed.clientId, echoed.orderId, echoed.permId = order.client_id, order.order_id, order.perm_id
        return echoed

    def _open_order_frame(self, order: SimOrder):
        return (IN.OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=order.order_id, contract=order.contract, order=self._echo(order),
            orderState=OrderState_pb2.OrderState(status=self._status_name(order))))

    def _status_frame(self, order: SimOrder, session: Session, quantities: bool = True):
        """The order's status as it is NOW, for ``session``. Sending it to the client that owns
        the order is telling that client: the bookkeeping follows."""
        status = OrderStatus_pb2.OrderStatus(
            orderId=order.order_id, status=self._status_name(order), permId=order.perm_id,
            parentId=order.parent_id, clientId=order.client_id, whyHeld='')
        if quantities:
            status.filled, status.remaining = decimal_text(order.filled), decimal_text(order.remaining)
            status.avgFillPrice = order.cost / float(order.filled) if order.filled else 0.0
            status.lastFillPrice = status.avgFillPrice
        if session.client_id == order.client_id:
            order.acknowledged = True
            if quantities:
                order.told_filled = order.filled
            if order.done:
                order.end_told = True
        return (IN.ORDER_STATUS, status)

    def _open_orders(self, session: Session, request) -> None:
        self._list_open_orders(session, only_client=session.client_id)

    def _all_open_orders(self, session: Session, request) -> None:
        self._list_open_orders(session, only_client=None)

    def _list_open_orders(self, session: Session, only_client: Optional[int]) -> None:
        if not self._answers('open_orders'):
            return

        def answer(session: Session) -> list:
            self._note('sync.open-orders')
            frames = []
            for order in self.book:
                if order.live and order.transmitted and only_client in (None, order.client_id):
                    frames += [self._open_order_frame(order), self._status_frame(order, session)]
            return frames + [(IN.OPEN_ORDERS_END, OpenOrdersEnd_pb2.OpenOrdersEnd())]
        self._post(session, answer)

    def _completed_orders(self, session: Session, request) -> None:
        if not self._answers('completed_orders'):
            return

        def answer(session: Session) -> list:
            self._note('sync.completed-orders')
            frames = []
            for order in self.book:
                if order.state not in ('FILLED', 'CANCELLED'):
                    continue
                echoed = self._echo(order)
                echoed.filledQuantity = decimal_text(order.filled)
                status = 'Filled' if order.state == 'FILLED' else 'Cancelled'
                frames.append((IN.COMPLETED_ORDER, CompletedOrder_pb2.CompletedOrder(
                    contract=order.contract, order=echoed,
                    orderState=OrderState_pb2.OrderState(status=status, completedStatus=status,
                                                         completedTime=self._stamp()))))
                if session.client_id == order.client_id:
                    order.end_told = True
                    order.told_filled = order.filled
            return frames + [(IN.COMPLETED_END, CompletedOrdersEnd_pb2.CompletedOrdersEnd())]
        self._post(session, answer)

    def _execution_frames(self, execution: Execution, request_id: Optional[int] = None) -> list:
        order = execution.order
        details = ExecutionDetails_pb2.ExecutionDetails(
            contract=order.contract,
            execution=Execution_pb2.Execution(
                orderId=order.order_id, execId=execution.exec_id, time=execution.time, acctNumber=self.account,
                exchange=self.instruments[order.conid].listing, side='BOT' if order.action == 'BUY' else 'SLD',
                shares=decimal_text(execution.shares), price=execution.price, permId=order.perm_id,
                clientId=order.client_id, cumQty=decimal_text(execution.cumulative), avgPrice=execution.average,
                orderRef=order.ref))
        if request_id is not None:
            details.reqId = request_id
        return [(IN.EXECUTION, details),
                (IN.COMMISSION, CommissionAndFeesReport_pb2.CommissionAndFeesReport(
                    execId=execution.exec_id, commissionAndFees=1.0, currency='USD'))]

    def _executions(self, session: Session, request) -> None:
        if not self._answers('executions'):
            return

        def answer(session: Session) -> list:
            self._note('sync.executions')
            frames = []
            for execution in self.executions:
                frames += self._execution_frames(execution, request.reqId)
                if execution.order.client_id == session.client_id:
                    if not execution.delivered:
                        self._note('events.while-disconnected')
                    execution.delivered = True
            return frames + [(IN.EXECUTIONS_END, ExecutionDetailsEnd_pb2.ExecutionDetailsEnd(reqId=request.reqId))]
        self._post(session, answer, lane=('executions', session.client_id))

    def _stamp(self) -> str:
        return self._broker_time().astimezone(_NEW_YORK).strftime('%Y%m%d %H:%M:%S US/Eastern')

    # ------------------------------------------------------------------ orders

    def _place_order(self, session: Session, request) -> None:
        self._seq += 1
        frame = OrderFrame.decode(request, seq=self._seq, at=self._at(), session=session.number,
                                  client_id=session.client_id, tag=self.tag)
        self.frames.append(frame)
        self.next_valid_id = max(self.next_valid_id, request.orderId + 1)
        order = self._take_order(session, request, frame)
        # Told once, when the frame's kind and outcome say what the broker did with it.
        if self.on_frame is not None:
            self.on_frame(frame, order)

    def _take_order(self, session: Session, request, frame: OrderFrame) -> Optional[SimOrder]:
        """What the broker does with one PlaceOrderRequest; returns the order it concerns, if any."""
        refusal = self._tws_validation(frame)

        if frame.what_if:
            frame.kind = 'what-if'
            self._what_if(session, request, frame, refusal)
            return None

        key = (session.client_id, request.orderId)
        existing = self.orders.get(key)
        if existing is not None:
            self._modify(session, request, frame, existing, refusal)
            return existing

        parent = self.orders.get((session.client_id, frame.parent_id)) if frame.parent_id else None
        if refusal is None and frame.parent_id and parent is None:
            self._note('order.unknown-parent-135')
            refusal = (135, f"Can't find order with id ={frame.parent_id}")
        if refusal is not None:
            frame.outcome = f'rejected:{refusal[0]}'
            self._post(session.client_id, [self._error(request.orderId, *refusal)])
            return None

        self._perm += 1
        order = SimOrder(
            seq=frame.seq, client_id=session.client_id, order_id=request.orderId, perm_id=self._perm,
            contract=request.contract, order=request.order, conid=frame.conid, action=frame.action,
            quantity=self._size(frame), order_type=frame.order_type, parent_id=frame.parent_id,
            transmit=frame.transmit, oca_group=frame.oca_group, oca_type=frame.oca_type, ref=frame.order_ref,
            limit=frame.limit, aux=frame.aux, outside_rth=frame.outside_rth, arrived_at=frame.at, tag=self.tag,
            frame=frame, parent=parent)
        frame.kind = 'child' if parent is not None else 'new'
        frame.outcome = 'accepted'
        self.book.append(order)
        self.orders[key] = order

        if order.outside_rth and order.order_type in ('MKT', 'STP', 'TRAIL'):
            self._note('order.warning-2109')
            self._note('order.warning-2109-timing')
            self._post(order.client_id, [self._error(
                order.order_id, 2109, 'Order Event Warning: Attribute "Outside Regular Trading Hours" is ignored '
                                      'based on the order type and destination. PlaceOrder is now being processed.')])
        if not order.transmit:
            self._note('order.staged-until-transmit')
            return order                                    # staged: held until a transmitting order of its family
        self._transmit(order)
        return order

    @staticmethod
    def _size(frame: OrderFrame) -> Decimal:
        """The quantity of a frame that has passed validation."""
        quantity = frame.quantity
        if quantity is None:
            raise ValueError(f'order {frame.order_id} passed validation with no readable quantity')
        return quantity

    def _tws_validation(self, frame: OrderFrame) -> Optional[tuple]:
        """What TWS refuses outright, and the code it uses."""
        if not frame.exchange:
            self._note('order.blank-exchange-321')
            return 321, "Error validating request.-'bN' : cause - Missing order exchange"
        if not frame.tif:
            self._note('order.no-tif-10052')
            return 10052, 'Invalid time in force:Empty'
        if frame.conid not in self.instruments:
            self._note('order.unknown-contract-200')
            return NO_SUCH_SECURITY
        malformed = None
        quantity = frame.quantity
        if frame.action not in ('BUY', 'SELL'):
            malformed = 321, "Error validating request.-'bS' : cause - Invalid order action"
        elif quantity is None or quantity <= 0:
            malformed = 321, f"Error validating request.-'bS' : cause - Invalid order size: {frame.quantity_text!r}"
        elif frame.order_type not in ORDER_TYPES:
            malformed = 321, f"Error validating request.-'bS' : cause - Invalid order type: {frame.order_type}"
        elif frame.order_type in ('LMT', 'STP LMT') and not (frame.limit is not None and 0 < frame.limit < 1e12):
            malformed = 110, 'The price does not conform to the minimum price variation for this contract.'
        elif frame.order_type in ('STP', 'STP LMT') and not (frame.aux is not None and 0 < frame.aux < 1e12):
            malformed = 110, 'The price does not conform to the minimum price variation for this contract.'
        elif frame.account != self.account:
            malformed = 321, "Error validating request.-'bS' : cause - Invalid account code"
        if malformed is not None:
            self._note('order.validation-codes')
        return malformed

    def _family(self, order: SimOrder) -> list:
        """The orders transmitted together: an entry, then the orders attached to it that are still staged."""
        root = self.parent(order) or order
        return [member for member in [root] + self.children(root) if member.state == 'STAGED' or member is order]

    def _transmit(self, order: SimOrder) -> None:
        family = self._family(order)
        for member in family:
            member.transmitted = True
        rejection, self._reject_next = self._reject_next, None
        if rejection is not None:
            self._note('order.rejected-on-arrival')
            self._reject_family(family, rejection)          # at once: inside the call that placed it
            # What the broker did with these frames is now known, and it was not to accept them.
            family[0].frame.outcome = f'rejected:{rejection[0]}'
            for member in family[1:]:
                member.frame.outcome = 'cancelled:202'
            return
        for member in family:
            member.state = 'WORKING'
            if self.disposition.ack is not None:
                self._late('latency.ack-and-execution', self.disposition.ack)
                self._post(member.client_id, self._acknowledgement(member), after=self.disposition.ack)

    def _reject_family(self, family: list, rejection: tuple) -> None:
        """The broker refuses ``family[0]`` and says so; what is attached to it goes with it."""
        for member in family:
            member.state = 'REJECTED'
        first, attached = family[0], family[1:]

        def frames(_session: Session) -> list:
            for member in family:
                member.end_told = True
            return [self._error(first.order_id, *rejection)] + [
                self._error(member.order_id, 202, 'Order Canceled - reason:') for member in attached]
        self._post(first.client_id, frames)

    def _acknowledgement(self, order: SimOrder) -> Callable[[Session], list]:
        def frames(session: Session) -> list:
            if not order.live:
                return []                                   # it ended first: its end is reported by what ended it
            self._note('order.ack')
            out = [self._open_order_frame(order), self._status_frame(order, session)]
            if self.waits_for_the_open(order) and order.order_type not in STOPS:
                self._note('order.held-399')
                self._note('order.held-399-details')
                instrument = self.instruments[order.conid]
                out.append(self._error(
                    order.order_id, 399,
                    f'Order Message: {order.action} {decimal_text(order.quantity)} {instrument.symbol} '
                    f'{instrument.listing} Warning: Your order will not be placed at the exchange until '
                    f'2026-12-09 09:30:00 US/Eastern'))
            return out
        return frames

    def _modify(self, session: Session, request, frame: OrderFrame, existing: SimOrder, refusal) -> None:
        """A PlaceOrderRequest under an id the broker already holds."""
        if existing.done:
            frame.kind, frame.outcome = 'duplicate', 'rejected:103'
            self._note('order.duplicate-id-103')
            self._post(session.client_id, [self._error(request.orderId, 103, 'Duplicate order id')])
            return
        frame.kind = 'modify'
        if (frame.action, frame.conid) != (existing.action, existing.conid):
            # Not a change to this order at all: another side, or another instrument, under its id.
            frame.outcome = 'rejected:105'
            self._note('modify.another-order-105')
            self._post(session.client_id,
                       [self._error(request.orderId, 105, 'Order being modified does not match original order')])
            return
        if (frame.oca_group, frame.oca_type) != (existing.oca_group, existing.oca_type):
            frame.outcome = 'rejected:10327'
            self._note('modify.oca-group-10327')
            self._post(session.client_id,
                       [self._error(request.orderId, 10327, 'OCA group type revision is not allowed')])
            return
        if refusal is None and self._size(frame) <= existing.filled:
            refusal = (321, "Error validating request.-'bS' : cause - Invalid order size")
        if refusal is not None:
            frame.outcome = f'rejected:{refusal[0]}'
            self._post(session.client_id, [self._error(request.orderId, *refusal)])
            return
        frame.outcome = 'modified'
        self._note('modify.applied')
        existing.order, existing.contract = request.order, request.contract
        existing.quantity, existing.order_type = self._size(frame), frame.order_type
        existing.limit, existing.aux, existing.outside_rth = frame.limit, frame.aux, frame.outside_rth
        if self.disposition.ack is not None:
            self._post(existing.client_id, self._acknowledgement(existing), after=self.disposition.ack)

    def _what_if(self, session: Session, request, frame: OrderFrame, refusal) -> None:
        self._note('whatif.reply')
        if refusal is not None:
            frame.outcome = f'refused:{refusal[0]}'
            self._post(session, [self._error(request.orderId, *refusal)])
            return
        if self.what_if == 'silent':
            frame.outcome = 'unanswered'
            return
        if self.what_if == 'refused':
            frame.outcome = 'refused:201'
            self._post(session, [self._error(request.orderId, 201, 'Order rejected - reason:Margin calculation '
                                                                   'is not supported for this contract')])
            return
        frame.outcome = 'answered'
        notional = float(self._size(frame)) * self.instruments[frame.conid].price
        equity = self.net_liquidation if self.net_liquidation is not None else 1_000_000.0
        echoed = Order_pb2.Order()
        echoed.CopyFrom(request.order)
        echoed.clientId, echoed.orderId = session.client_id, request.orderId
        state = OrderState_pb2.OrderState(
            status='PreSubmitted', initMarginBefore=1000.0, maintMarginBefore=1000.0, equityWithLoanBefore=equity,
            initMarginChange=notional * 0.25, maintMarginChange=notional * 0.25, equityWithLoanChange=0.0,
            initMarginAfter=1000.0 + notional * 0.25, maintMarginAfter=1000.0 + notional * 0.25,
            equityWithLoanAfter=equity, commissionAndFees=1.0)
        self._post(session, [(IN.OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=request.orderId, contract=request.contract, order=echoed, orderState=state))])

    # ------------------------------------------------------------------ cancels

    def _cancel_order(self, session: Session, request) -> None:
        self._seq += 1
        frame = CancelFrame(seq=self._seq, at=self._at(), session=session.number, client_id=session.client_id,
                            order_id=request.orderId, tag=self.tag)
        self.cancels.append(frame)
        order = self.orders.get((session.client_id, request.orderId))
        if order is None:
            frame.outcome = 'refused:10147'
            self._note('cancel.unknown-10147')
            self._post(session.client_id, [self._error(
                request.orderId, 10147, f'OrderId {request.orderId} that needs to be cancelled is not found.')])
            return
        frame.outcome = self._request_cancel(order)

    def _global_cancel(self, session: Session, request) -> None:
        self._seq += 1
        self.cancels.append(CancelFrame(seq=self._seq, at=self._at(), session=session.number,
                                        client_id=session.client_id, order_id=None, outcome='global', tag=self.tag))
        self._note('cancel.global')
        for order in self.live_orders():
            if not order.cancel_requested:
                self._request_cancel(order)

    def _request_cancel(self, order: SimOrder) -> str:
        """A cancel request for an order the broker holds; returns what became of the request."""
        if order.done:
            self._note('cancel.already-done-10148')
            self._post(order.client_id, lambda _session: [self._refused_cancel(order)])
            return 'refused:10148'
        if not order.transmitted:
            self._note('cancel.staged-is-silent')
            for member in self._retire(order):
                member.end_told = True                      # it never left the gateway: nothing to report
            return 'staged'
        self._note('cancel.is-a-request')
        order.cancel_requested = True
        if self._fill_on_cancel is not None and self._fill_on_cancel[0] in (None, order):
            _order, seconds = self._fill_on_cancel
            self._fill_on_cancel = None
            self.loop.call_later(seconds, self._fill_under_cancel, order)
        if self.disposition.cancel is not None:
            self._late('latency.late', self.disposition.cancel)
            # The broker has the request. What it does with it, it does when this falls due,
            # whether or not the client that asked is still connected by then.
            self.loop.call_at(self.loop.time() + self.disposition.cancel, self._cancel_falls_due, order,
                              order.cancel_epoch)
        return 'requested'

    def _cancel_falls_due(self, order: SimOrder, epoch: int) -> None:
        """The broker gets to a cancel request it was sent."""
        if order.cancel_epoch != epoch:
            return                                          # answered meanwhile: refused, or confirmed early
        if order.done:
            # It filled, or was ended, before the broker got to the request.
            self._note('cancel.already-done-10148')
            self._hand(order.client_id, lambda _session: [self._refused_cancel(order)])
            return
        self._cancel(order, self._hand)

    def _fill_under_cancel(self, order: SimOrder) -> None:
        if order.live and self.fill(order):
            self._note('fill.during-cancel')

    def _refused_cancel(self, order: SimOrder):
        state = {'FILLED': 'Filled', 'CANCELLED': 'Cancelled', 'REJECTED': 'Cancelled'}.get(order.state, 'Submitted')
        order.end_told = order.done or order.end_told
        return self._error(order.order_id, 10148,
                           f'OrderId {order.order_id} that needs to be cancelled cannot be cancelled, state: {state}.')

    def _retire(self, order: SimOrder) -> list:
        """``order`` leaves the book, and with it whatever its end ends: the orders attached to
        it, the other legs of its entry, the other members of its OCA group. Returns those that changed."""
        changed = []

        def end(member: SimOrder) -> None:
            if member.live:
                member.state = 'CANCELLED'
                changed.append(member)

        end(order)
        attached = [child for child in self.children(order) if child.live]
        if attached:
            self._note('bracket.parent-cancel-takes-children')
        for child in attached:
            end(child)
        for sibling in self._alternatives(order):
            end(sibling)
        return changed

    def _alternatives(self, order: SimOrder) -> list:
        """The live orders the broker ends when ``order`` ends: one-cancels-all."""
        parent = self.parent(order)
        if parent is not None:
            siblings = [leg for leg in self.children(parent) if leg is not order and leg.live]
            if siblings:
                self._note('bracket.legs-are-one-oca-group')
            return siblings
        if order.oca_group:
            members = [other for other in self.live_orders(order.conid)
                       if other is not order and other.oca_group == order.oca_group]
            if members:
                self._note('oca.explicit-group')
            return members
        return []

    def _cancel(self, order: SimOrder, tell: Callable) -> None:
        """The broker cancels ``order``: it leaves the book NOW, with whatever its end ends.

        That is the fact, and it does not depend on anybody hearing of it. The news follows
        by ``tell`` (``_hand``: in this loop callback; ``_post``: when the loop next runs), to
        the client each cancelled order belongs to, and is lost for a client that is not
        connected: its next session finds the orders among the completed ones."""
        if self._session_of_client(order.client_id) is None:
            self._note('events.while-disconnected')
        owners: dict = {}
        for member in self._retire(order):
            owners.setdefault(member.client_id, []).append(member)
        for client_id, members in owners.items():
            tell(client_id, self._cancelled(members))

    def _cancelled(self, members: list) -> Callable[[Session], list]:
        """The news that ``members`` were cancelled, for the session of the client that owns them."""
        def frames(session: Session) -> list:
            out = []
            for member in members:
                if member.transmitted:
                    out += [self._status_frame(member, session),
                            self._error(member.order_id, 202, 'Order Canceled - reason:')]
                member.end_told = True
            if out:
                self._note('cancel.confirmed-202')
            return out
        return frames

    # ------------------------------------------------------------------ what the broker does

    def acknowledge(self, order: SimOrder) -> bool:
        """Deliver an acknowledgement the gateway was holding back. It is news and nothing else:
        with the order's client not connected there is nobody to deliver it to, and it does
        not apply (the client's next session hears of the order from its own open-orders answer)."""
        if not order.live or not order.transmitted or order.acknowledged:
            return False
        if self._session_of_client(order.client_id) is None:
            return False
        self._post(order.client_id, self._acknowledgement(order))
        return True

    def confirm_cancel(self, order: SimOrder) -> bool:
        """The broker cancels ``order`` NOW: the confirmation of a cancel request it was holding
        back, or, for an order nobody asked to cancel, of its own accord. The order has left
        the book when this returns, like the position after ``fill``; the news of it goes to
        the order's client when the loop next runs, if that client is connected."""
        if not order.live:
            return False
        order.cancel_epoch += 1                             # this IS the answer to whatever request was outstanding
        self._cancel(order, self._post)
        return True

    def refuse_cancel(self, order: SimOrder) -> bool:
        """The broker refuses an outstanding cancel request: the order keeps working."""
        if not order.live or not order.cancel_requested:
            return False
        self._note('cancel.refused-while-working')
        order.cancel_requested = False
        order.cancel_epoch += 1                             # the request that was on its way to being confirmed is over
        self._post(order.client_id, lambda _session: [self._refused_cancel(order)])
        return True

    def reject(self, order: SimOrder, code: int = 201, text: Optional[str] = None) -> bool:
        """The broker rejects an order it has not acknowledged yet (201 margin, 321 validation, 10052 ...)."""
        if not order.live or not order.transmitted or order.acknowledged:
            return False
        text = text or {201: 'Order rejected - reason:simulated', 10052: 'Invalid time in force:Empty',
                        321: "Error validating request.-'bN' : cause - simulated"}.get(code, 'Order rejected')
        self._note('order.rejected-later')
        self._reject_family([order] + [child for child in self.children(order) if child.live], (code, text))
        return True

    def reject_next(self, code: int = 201, text: Optional[str] = None) -> bool:
        """Arm the gateway: the next order transmitted is rejected, at once, inside the call that placed it."""
        text = text or {201: 'Order rejected - reason:simulated',
                        321: "Error validating request.-'bN' : cause - simulated"}.get(code, 'Order rejected')
        self._reject_next = (code, text)
        return True

    def fill_on_cancel(self, order: Optional[SimOrder] = None, after: float = 0.2) -> bool:
        """Arm the gateway: the next cancel request (for ``order``, or for any order) is followed,
        ``after`` seconds later, by the order filling. With a prompt confirmation the cancel wins."""
        if order is not None and not order.live:
            return False
        self._fill_on_cancel = (order, after)
        return True

    def blank_status(self, order: SimOrder) -> bool:
        """Send the order's status with no quantities in it."""
        if not order.transmitted or self._session_of_client(order.client_id) is None:
            return False
        self._note('status.blank')
        self._post(order.client_id, lambda session: [self._status_frame(order, session, quantities=False)])
        return True

    def fill(self, order: SimOrder, quantity=None, price: Optional[float] = None) -> Decimal:
        """The market trades ``quantity`` of ``order`` (everything it can, by default).

        The truth changes at once. The execution reaches the client after the
        disposition's ``execution`` latency; the broker SHOWS the new position (reports it,
        and answers a positions request with it) its ``position`` latency after that. Either
        may be held (``report_executions``, ``report_positions``)."""
        available = self.fillable(order)
        shares = available if quantity is None else min(Decimal(str(quantity)), available)
        if shares <= 0:
            return Decimal(0)
        if price is None:
            price = self._fill_price(order)
        if not self.regular_session and order.order_type == 'LMT':
            self._note('order.limit-trades-outside-rth')
        if self.parent(order) is not None:
            self._note('bracket.child-waits-for-parent')
        order.filled += shares
        order.cost += float(shares) * price
        history = self.history[order.conid]
        history.append(history[-1] + order.sign * shares)
        self._exec += 1
        execution = Execution(
            order=order, exec_id=f'0000e0d5.{self._exec:08x}.01.01', shares=shares, price=price,
            cumulative=order.filled, average=order.cost / float(order.filled), time=self._stamp(), at=self._at(),
            position_after=history[-1])
        self.executions.append(execution)
        ended: list = []
        if order.remaining == 0:
            order.state = 'FILLED'
            for other in self._alternatives(order):         # one cancels all
                ended += self._retire(other)
        self._report_fill(execution, ended)
        return shares

    def _fill_price(self, order: SimOrder) -> float:
        """The instrument's price; or the order's own price where the market must have moved to
        reach it: a limit trades at its limit or better, a stop once the market has gone
        THROUGH its trigger."""
        self._note('fill.price')
        market = self.instruments[order.conid].price
        buying = order.action == 'BUY'
        if order.order_type == 'LMT' and order.limit:
            return min(order.limit, market) if buying else max(order.limit, market)
        if order.order_type in ('STP', 'STP LMT') and order.aux:
            return max(order.aux, market) if buying else min(order.aux, market)
        return market

    def _report_fill(self, execution: Execution, ended: list) -> None:
        order, disposition = execution.order, self.disposition
        conid = order.conid
        # What the fill ended (one cancels all) is reported with it to the client that owns the
        # filled order, as far as those orders are its own. Another client's order is that
        # client's news: it is told, at once, that its order was cancelled.
        execution.ended = [other for other in ended if other.client_id == order.client_id]
        others: dict = {}
        for other in ended:
            if other.client_id != order.client_id:
                others.setdefault(other.client_id, []).append(other)
        for client_id, members in others.items():
            self._post(client_id, self._cancelled(members))

        due = None
        if disposition.execution is not None:
            self._late('latency.ack-and-execution', disposition.execution)
            execution.scheduled = True
            due = self._post(order.client_id, self._fill_report(execution), after=disposition.execution,
                             lane=('executions', order.client_id), lost=lambda: self._report_lost(execution))
        if self._session_of_client(order.client_id) is None:
            self._note('drop.orders-survive')
        if disposition.position is None:
            self._positions_owed.add(conid)                 # the broker goes on showing the old position
            return
        self._note('fill.execution-before-position')
        self._late('latency.late', disposition.position)
        after = disposition.position + (due - self.loop.time() if due is not None else 0.0)
        # The broker's position service catches up then, whoever is connected: every session
        # that follows positions is told, and a positions request made before that is
        # answered with the position as it was.
        self.loop.call_at(self.loop.time() + max(0.0, after), self._book, conid)

    def _fill_report(self, execution: Execution) -> Callable[[Session], list]:
        """The report of one fill, built when it is delivered: the execution (unless its client
        has learned of it meanwhile from an executions answer), the order's status as it then
        is, and the status of every order of the same client that the fill ended or woke.
        The same report whether it is prompt, late, or was held back."""
        order = execution.order

        def frames(session: Session) -> list:
            self._note('fill.report')
            out = [] if execution.delivered else self._execution_frames(execution)
            execution.delivered = True
            out.append(self._status_frame(order, session))
            for other in execution.ended:
                out.append(self._status_frame(other, session))
            for child in self.children(order):
                if child.live and child.transmitted:
                    out.append(self._status_frame(child, session))     # an attached order wakes as its entry fills
            return out
        return frames

    def report_executions(self) -> bool:
        """Deliver what the gateway was holding back about fills, oldest first: the reports that
        were held (or lost on their way), and the report of a fill its client learned of another
        way (the answer to an executions request) without being sent the statuses that go with it."""
        applied = False
        for execution in self.executions:
            order = execution.order
            if execution.scheduled or self._session_of_client(order.client_id) is None:
                continue
            if execution.delivered and not self._status_owed(execution):
                continue
            execution.scheduled = True
            self._post(order.client_id, self._fill_report(execution), lane=('executions', order.client_id),
                       lost=lambda execution=execution: self._report_lost(execution))
            applied = True
        return applied

    def _status_owed(self, execution: Execution) -> bool:
        """Is this the newest fill of its order, and has the order's client never been sent a
        status that shows what has filled? (Asked of a fill the client already knows of. An
        earlier fill's report would say nothing the newest one's does not.)"""
        order = execution.order
        newest = [each for each in self.executions if each.order is order][-1]
        return newest is execution and order.told_filled != order.filled

    @staticmethod
    def _report_lost(execution: Execution) -> None:
        execution.scheduled = False

    # ------------------------------------------------------------------ the link, and the gateway itself

    def drop(self, session: Optional[Session] = None) -> bool:
        """The socket dies. Nothing changes at the broker: orders keep working, and what the
        broker had been asked to do (a cancel) is still done when it is due."""
        sessions = [session] if session is not None else list(self.sessions)
        dropped = False
        for each in sessions:
            if self._close(each):
                each.transport.drop()
                dropped = True
        return dropped

    def stop(self) -> None:
        """The gateway goes down: every session drops and connections are refused."""
        self.listening = False
        self.drop()

    def start(self) -> None:
        self.listening = True

    def restart(self, down_for: float = 0.0) -> None:
        """The gateway is restarted. The BROKER keeps every position and every order it was ever
        sent; an order still staged lived only in the gateway and is gone.

        The new gateway hands out order ids from 1 again. It still knows the ids of the orders
        that are working (it lists them to their client, which keeps clear of them), and it has
        forgotten the ids of everything that ended: a PlaceOrder under one of those is a NEW
        order, and from then on the id names two broker orders (2026-11-14: 1946 and 1950-1952
        were issued twice in one day). Connections are accepted again after ``down_for`` seconds."""
        self._note('ids.restart-reissues')
        self.stop()
        self.next_valid_id = 1
        for order in self.live_orders():
            if not order.transmitted:
                order.state = 'CANCELLED'
        for key in [key for key, order in self.orders.items() if order.done]:
            del self.orders[key]
        if down_for > 0:
            self.loop.call_later(down_for, self.start)
        else:
            self.start()

    # ------------------------------------------------------------------ self-checks and the record

    def check(self, *clients) -> None:
        """Raise ``GatewayFault`` if the simulation itself went wrong: a client message it does
        not handle, bytes it could not read, or (given the real ``IB`` objects) a frame the
        client could not decode or did not know."""
        problems = list(self.faults)
        if self.unhandled:
            names = sorted({OUT_NAMES.get(message_id, str(message_id)) for message_id in self.unhandled})
            problems.append(f'the client sent message(s) the simulated gateway does not handle: {names}')
        for client in clients:
            tally = client.wrapper.tally
            if tally.decodeFailures or tally.unknownMessages:
                problems.append(f'ib_async could not decode {tally.decodeFailures} frame(s) the simulated gateway '
                                f'sent and did not know {tally.unknownMessages}')
        if problems:
            raise GatewayFault('; '.join(problems))

    def unverified_exercised(self) -> list:
        """The behaviours this run rested on that nobody has measured (UNVERIFIED.md)."""
        return sorted(key for key in self.exercised if not BEHAVIOURS[key].verified)

    def transcript_lines(self, since: int = 0) -> list:
        """Every message in both directions as text: time, direction, session, name, present fields."""
        lines = []
        for at, direction, session, name, message in self.transcript[since:]:
            body = '' if message is None else ' ' + one_line(message)
            lines.append(f'{at:.6f} {direction} #{session} {name}{body}')
        return lines

    def digest(self) -> str:
        """A SHA-256 over everything this gateway received and sent, in order."""
        return hashlib.sha256('\n'.join(self.transcript_lines()).encode()).hexdigest()
