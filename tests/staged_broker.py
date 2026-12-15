"""A recording fake broker with IB's staging rule, under the real order stack.

Not a test module: the helper the order-construction tests share
(test_leg_construction, test_bracket_fault_matrix, test_multileg_verdict,
test_displaced_record_lifetime, test_displaced_state_machine,
test_standalone_boundaries and the wiring half of invariants/test_exit_geometry).

What is REAL here is everything that decides: ``Trader`` (both order paths, the
standalone path, restore), ``TradeExecutioner`` (the placement chokepoint and
reduction coordination), the durable intent journal (SQLite sidecar in the
test's tmp directory), the lifecycle tracker, the risk gate and the RPC layer
(``TraderServiceApi``). They come from the review harness
(``tests/review/test_review_order_contract.py::_coordinated_trader``).

What is FAKE is the far side of the IB adapter, and it is a different fake
from the review harness's: that one acknowledges every order as ``Submitted``
the moment it is sent, so it cannot tell a bracket whose entry went live
before its stop existed from one that was staged correctly. This one keeps
IB's rule for attached orders:

  * an order sent with ``transmit=False`` is STAGED at the gateway: there is a
    receipt (``PendingSubmit``, as ib_async creates it) and nothing else. It is
    not at the exchange and cannot trade;
  * the group (a parent and the orders whose ``parentId`` names it) goes to the
    exchange when one of its members arrives with ``transmit=True``;
  * cancelling a parent removes its children, staged or working.

Every send and every cancel is recorded, with the order's fields as they were
when they crossed the adapter, so a test asserts on what the broker was SENT
and on what is left there afterwards (``working`` / ``staged``), not on what
the reply says.

Nothing here reads a wall clock for an assertion, reaches a network, or
touches ~/.config/mmr or ~/.local/share/mmr.
"""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from typing import Callable, Optional

import reactivex as rx
from ib_async import Option, Position, Stock, Trade
from ib_async.objects import TradeLogEntry
from ib_async.order import OrderStatus

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader
from trader.common.ib_compat import num_or_none

ACCOUNT = 'DU_REVIEW_FAKE'            # the review harness's pinned account
OTHER_ACCOUNT = 'U_SOMEONE_ELSE'      # a second account on the same login
CLIENT_ID = 7                         # the review harness's API client id

TERMINAL = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})


def audit() -> Stock:
    """The review harness's instrument (conId 100)."""
    return Stock('AUDIT', 'SMART', 'USD', conId=100)


def other() -> Stock:
    """A second instrument, so 'this placement touched only its own' can fail."""
    return Stock('OTHER', 'SMART', 'USD', conId=200)


def audit_call() -> Option:
    """An option on the first instrument: multiplier 100, its own conId."""
    return Option('AUDIT', '20270115', 12, 'C', 'SMART', multiplier='100', currency='USD', conId=300)


@dataclass(frozen=True)
class Sent:
    """One order as it crossed the IB adapter (fields frozen at that instant)."""
    order_id: int
    con_id: int
    symbol: str
    action: str
    quantity: float
    order_type: str
    limit_price: Optional[float]
    aux_price: Optional[float]
    trailing_percent: Optional[float]
    parent_id: int
    transmit: bool
    tif: str
    good_till_date: str
    outside_rth: bool
    order_ref: str
    account: str
    oca_group: str

    @property
    def owner(self) -> str:
        """The owner name the order carries (its orderRef without the intent suffix)."""
        return self.order_ref.split('|mmr:', 1)[0]

    @property
    def intent(self) -> str:
        return self.order_ref.split('|mmr:', 1)[1] if '|mmr:' in self.order_ref else ''


def _number(value) -> Optional[float]:
    return num_or_none(value)


def names_order(reply, order_id: int) -> bool:
    """Does a reply name this broker order?

    ``reply`` is a server result - its warnings AND its error text are read, wherever a
    reply chooses to say it - or a text, or a list of lines. An order is named as
    ``(order N)`` or as N in a bracketed list of order ids, the two forms the server uses.
    A bare number is not enough: it would also match a quantity or a price."""
    if hasattr(reply, 'is_success'):
        reply = [*(getattr(reply, 'warnings', None) or []), getattr(reply, 'error', None) or '']
    text = ' '.join(str(line) for line in reply) if isinstance(reply, (list, tuple)) else str(reply or '')
    return re.search(rf'\(order {int(order_id)}\)|\[(?:\d+, )*{int(order_id)}(?:, \d+)*\]', text) is not None


class StagedBroker:
    """The far side of the IB adapter, with staging, a book and scripted faults."""

    def __init__(self, trader, positions: dict):
        self.trader = trader
        self.sent: list[Sent] = []
        self.cancels: list[int] = []                 # order ids, in the order cancelOrder was called
        self.trades: dict[int, Trade] = {}
        self._transmitted: set[int] = set()
        # (event, order id, ids at the exchange, ids staged) after every send, cancel and fill:
        # what the broker held at each instant, not only when the call returned.
        self.timeline: list[tuple[str, int, frozenset, frozenset]] = []
        # conId -> (contract, signed quantity, average cost)
        self.positions: dict[int, list] = {
            contract.conId: [contract, quantity, cost] for contract, quantity, cost in positions.values()}
        self.foreign_positions: list[Position] = []  # rows for OTHER_ACCOUNT
        self.quotes: dict[int, SimpleNamespace] = {}
        # Scripts. Each is a list of (predicate(Sent), behaviour); the FIRST match is used once
        # per order. Without a match an order is acknowledged as IB does: Submitted once its
        # group is at the exchange.
        self._send_faults: list[tuple[Callable[[Sent], bool], BaseException, bool]] = []
        self._verdicts: list[tuple[Callable[[Sent], bool], Callable[[Trade], None]]] = []
        self._cancel_script: Optional[Callable[[Trade], bool]] = None
        self._fills_on_cancel: set[int] = set()
        self._cancelled_as = 'Cancelled'
        self._ids = iter(range(1, 100_000))
        self._allocated = 0                          # order ids handed out so far
        self._dark_after_cancel = False              # see position_unreadable_after_cancel
        self._dark_reads = 0                         # position requests still to fail
        self._id_refusals: dict[int, int] = {}       # 1-based allocation -> zeros still to answer

    # ------------------------------------------------------------------ wiring
    def install(self) -> 'StagedBroker':
        trader, ib = self.trader, self.trader.client.ib
        trader.placed = []                                    # the review helpers read this list
        trader.client.subscribe_place_order.side_effect = self._place
        ib.cancelOrder.side_effect = self._cancel
        ib.openTrades = self.open_trades
        ib.client = SimpleNamespace(getReqId=self._next_id)
        ib.reqOpenOrdersAsync.side_effect = lambda: self.open_trades()
        ib.reqPositionsAsync.side_effect = lambda: self._position_rows(every_account=True)
        trader.get_positions = self._account_positions
        ib.tickers = lambda: list(self.quotes.values())
        trader.client.get_snapshot.side_effect = self._snapshot
        trader.client.get_snapshot.return_value = None
        return self

    def _next_id(self) -> int:
        position = self._allocated + 1
        if self._id_refusals.get(position, 0) > 0:
            self._id_refusals[position] -= 1
            return 0
        self._allocated += 1
        return next(self._ids)

    def _account_positions(self) -> list:
        if self._dark_reads > 0:
            self._dark_reads -= 1
            raise ConnectionError('positions unavailable')
        return self._position_rows(every_account=False)

    def _position_rows(self, every_account: bool) -> list:
        rows = [Position(ACCOUNT, contract, quantity, cost)
                for contract, quantity, cost in self.positions.values() if quantity]
        return rows + list(self.foreign_positions) if every_account else rows

    def _snapshot(self, contract, *args, **kwargs):
        quote = self.quotes.get(int(getattr(contract, 'conId', 0) or 0))
        if quote is None:
            raise ConnectionError(f'no market data for {getattr(contract, "symbol", "?")}')
        return live_now(quote)        # received at this read, live (tests/quote_support.py)

    # ------------------------------------------------------------------ set-up
    def quote(self, contract, *, bid: float, ask: float, last: float, close: Optional[float] = None):
        """A two-sided quote whose three prices differ (bid != ask != last)."""
        self.quotes[contract.conId] = SimpleNamespace(
            contract=contract, bid=bid, ask=ask, last=last, close=last if close is None else close)

    def hold(self, contract, quantity: float, cost: float = 10.0):
        self.positions[contract.conId] = [contract, quantity, cost]

    def held(self, contract) -> float:
        row = self.positions.get(contract.conId)
        return float(row[1]) if row else 0.0

    # ------------------------------------------------------------------ scripted faults
    def no_order_id(self, nth: Optional[int] = None):
        """The gateway hands out no usable order id for the ``nth`` order from now on (default:
        the next one). The allocator asks twice and then refuses, BEFORE anything is journaled
        or sent - the cleanest refusal a single leg of a group can meet. An allocation after
        the refusal (a restore, a retry) gets an id again."""
        self._id_refusals[self._allocated + (nth or 1)] = 2

    def position_unreadable_after_cancel(self):
        """The position request FAILS once: the first one made after the next confirmed cancel,
        which is the read reduction coordination makes once it has cancelled the caller's own
        exits. Every read before that cancel and after that one read answers as usual (a restore
        can clamp). The placement then fails AFTER the cancel, having reserved and sent nothing -
        what ``no_order_id`` was a device for until that refusal was asked before the first cancel
        (owner decision 4: a refusal that can be known in advance now precedes every cancel)."""
        self._dark_after_cancel = True

    def lose_receipt(self, match: Callable[[Sent], bool], *, error: Optional[BaseException] = None,
                     reaches_broker: bool = False):
        """The send raises instead of returning a receipt. ``reaches_broker`` decides the
        half of the ambiguity the caller cannot see: whether the order arrived anyway."""
        self._send_faults.append((match, error or ConnectionError('socket dropped during the send'),
                                  reaches_broker))

    def on_exchange(self, match: Callable[[Sent], bool], verdict: Callable[[Trade], None]):
        """What the broker reports for a matching order once its group is at the exchange,
        instead of ``Submitted``. See ``reject`` / ``silent`` / ``fill`` / ``part_fill_then_cancel``."""
        self._verdicts.append((match, verdict))

    def pending_cancels(self, confirm: Callable[[Trade], bool] = lambda trade: False):
        """cancelOrder leaves the order ``PendingCancel`` unless ``confirm(trade)`` says the
        broker confirms it at once."""
        self._cancel_script = confirm

    def confirms_cancels_as(self, status: str):
        """The status word a confirmed cancel ends an order with: ``Cancelled`` (the default),
        ``ApiCancelled`` (an order the broker had not yet acknowledged) or ``Inactive``."""
        assert status in TERMINAL and status != 'Filled'
        self._cancelled_as = status

    def fills_before_its_cancel(self, order_id: int):
        """The exchange fills what is left of this order in the instant before a cancel for it
        arrives: the cancel loses the race and finds the order ``Filled``."""
        self._fills_on_cancel.add(int(order_id))

    # verdicts ---------------------------------------------------------------
    def reject(self, status: str = 'Inactive', code: int = 201, message: str = 'Order rejected - reason: test',
               end_children: bool = True):
        """The broker refuses the order after its receipt. IB ends the attached orders of a dead
        parent itself; ``end_children=False`` is the instant before it has (or a broker that
        does not), which is when it matters what MMR cancels."""
        def verdict(trade: Trade):
            self._end(trade, status, code=code, message=message)
            if end_children:
                self._end_children(trade)
        return verdict

    def report(self, status: str):
        """The broker reports ``status`` for the order - any word of ib_async's vocabulary."""
        def verdict(trade: Trade):
            if status in TERMINAL:
                self._end(trade, status)
                return
            trade.orderStatus.status = status
            trade.orderStatus.filled = Decimal(0)
            trade.orderStatus.remaining = trade.order.totalQuantity
            self.trader.order_tracker.on_trade(trade)
        return verdict

    def filled(self, trade: Trade):
        """The exchange fills the order completely the moment it arrives."""
        self.fill(trade.order.orderId)

    @staticmethod
    def silent(trade: Trade):
        """The broker never answers: the order stays as ib_async created it."""

    def part_fill_then_cancel(self, filled: float, status: str = 'Cancelled'):
        def verdict(trade: Trade):
            self.fill(trade.order.orderId, filled, notify=False)
            self._end(trade, status)
        return verdict

    # ------------------------------------------------------------------ the adapter's far side
    async def _place(self, contract, order):
        record = Sent(
            order_id=int(order.orderId or 0), con_id=int(contract.conId or 0),
            symbol=str(contract.symbol), action=str(order.action),
            quantity=float(order.totalQuantity), order_type=str(order.orderType),
            limit_price=_number(order.lmtPrice), aux_price=_number(order.auxPrice),
            trailing_percent=_number(order.trailingPercent), parent_id=int(order.parentId or 0),
            transmit=bool(order.transmit), tif=str(order.tif), good_till_date=str(order.goodTillDate or ''),
            outside_rth=bool(order.outsideRth), order_ref=str(order.orderRef or ''),
            account=str(order.account or ''), oca_group=str(order.ocaGroup or ''))
        for index, (match, error, reaches_broker) in enumerate(self._send_faults):
            if match(record):
                del self._send_faults[index]
                if reaches_broker:
                    self._accept(contract, order, record)
                raise error
        return rx.of(self._accept(contract, order, record))

    def _accept(self, contract, order, record: Sent) -> Trade:
        if not order.orderId:
            order.orderId = self._next_id()
            record = Sent(**{**record.__dict__, 'order_id': order.orderId})
        order.clientId = CLIENT_ID
        self.sent.append(record)
        trade = Trade(contract, order, OrderStatus(orderId=order.orderId, status='PendingSubmit'))
        self.trades[order.orderId] = trade
        self.trader.placed.append(trade)
        self.trader.order_tracker.on_trade(trade)
        if order.transmit:
            group = order.parentId or order.orderId
            arriving = [t for t in self.trades.values()
                        if (t.order.parentId or t.order.orderId) == group
                        and t.order.orderId not in self._transmitted
                        and t.orderStatus.status not in TERMINAL]
            for member in sorted(arriving, key=lambda t: t.order.orderId):
                self._transmitted.add(member.order.orderId)
            for member in sorted(arriving, key=lambda t: t.order.orderId):
                if member.orderStatus.status not in TERMINAL:
                    self._verdict_for(member)(member)
        self._mark('sent', order.orderId)
        return trade

    def _mark(self, event: str, order_id: int):
        self.timeline.append((event, order_id,
                              frozenset(s.order_id for s in self.working()),
                              frozenset(s.order_id for s in self.staged())))

    def _verdict_for(self, trade: Trade) -> Callable[[Trade], None]:
        record = self.record(trade.order.orderId)
        for index, (match, verdict) in enumerate(self._verdicts):
            if match(record):
                del self._verdicts[index]
                return verdict
        return self.acknowledge

    def acknowledge(self, trade: Trade):
        trade.orderStatus.status = 'Submitted'
        trade.orderStatus.filled = Decimal(0)
        trade.orderStatus.remaining = trade.order.totalQuantity
        self.trader.order_tracker.on_trade(trade)

    def _end(self, trade: Trade, status: str, *, code: int = 0, message: str = ''):
        if trade.orderStatus.status in TERMINAL:
            return
        trade.orderStatus.status = status
        if trade.orderStatus.filled is None:
            trade.orderStatus.filled = Decimal(0)
        trade.orderStatus.remaining = Decimal(str(float(trade.order.totalQuantity) - float(trade.orderStatus.filled)))
        if code or message:
            trade.log.append(TradeLogEntry(dt.datetime.now(dt.timezone.utc), status, message, code))
        self.trader.order_tracker.on_trade(trade)

    def _end_children(self, parent: Trade):
        for child in self.trades.values():
            if child.order.parentId == parent.order.orderId:
                self._end(child, 'Cancelled')

    def _cancel(self, order):
        self.cancels.append(int(order.orderId or 0))
        trade = self.trades.get(order.orderId)
        if trade is None or trade.orderStatus.status in TERMINAL:
            return trade
        if order.orderId in self._fills_on_cancel:
            self.fill(order.orderId)
            return trade
        if self._cancel_script is not None and not self._cancel_script(trade):
            trade.orderStatus.status = 'PendingCancel'
            self.trader.order_tracker.on_trade(trade)
            return trade
        self._end(trade, self._cancelled_as)
        self._end_children(trade)
        self._mark('cancel', int(order.orderId))
        if self._dark_after_cancel:
            self._dark_after_cancel, self._dark_reads = False, 1
        return trade

    # ------------------------------------------------------------------ the market acting on the book
    def fill(self, order_id: int, quantity: Optional[float] = None, *, notify: bool = True):
        """The exchange fills ``quantity`` (default: everything left) of a working order and the
        position moves with it."""
        trade = self.trades[order_id]
        done = float(trade.orderStatus.filled or 0)
        left = float(trade.order.totalQuantity) - done
        quantity = left if quantity is None else min(float(quantity), left)
        trade.orderStatus.filled = Decimal(str(done + quantity))
        trade.orderStatus.remaining = Decimal(str(left - quantity))
        contract = trade.contract
        row = self.positions.setdefault(contract.conId, [contract, 0.0, 10.0])
        row[1] = float(row[1]) + (quantity if trade.order.action == 'BUY' else -quantity)
        if left - quantity <= 0:
            trade.orderStatus.status = 'Filled'
            for sibling in self.trades.values():          # a filled bracket leg cancels its sibling
                if (trade.order.parentId and sibling is not trade
                        and sibling.order.parentId == trade.order.parentId):
                    self._end(sibling, 'Cancelled')
        if notify:
            self.trader.order_tracker.on_trade(trade)
        self._mark('fill', order_id)

    # ------------------------------------------------------------------ what is at the broker now
    def open_trades(self) -> list[Trade]:
        """ib_async's openTrades(): every order it still considers active (staged included)."""
        return [t for t in self.trades.values() if t.orderStatus.status not in TERMINAL]

    def record(self, order_id: int) -> Sent:
        return next(s for s in self.sent if s.order_id == order_id)

    def working(self, contract=None) -> list[Sent]:
        """Orders AT THE EXCHANGE: transmitted and not ended. These can trade."""
        return [self.record(t.order.orderId) for t in self.trades.values()
                if t.order.orderId in self._transmitted and t.orderStatus.status not in TERMINAL
                and (contract is None or t.contract.conId == contract.conId)]

    def staged(self, contract=None) -> list[Sent]:
        """Orders held at the gateway: sent, never transmitted, not cancelled. They cannot trade,
        and nothing will ever send them unless a later order of their group transmits."""
        return [self.record(t.order.orderId) for t in self.trades.values()
                if t.order.orderId not in self._transmitted and t.orderStatus.status not in TERMINAL
                and (contract is None or t.contract.conId == contract.conId)]

    def status(self, order_id: int) -> str:
        return self.trades[order_id].orderStatus.status

    def working_reduction(self, contract) -> float:
        """Shares the working orders on the reducing side could still trade away."""
        side = 'SELL' if self.held(contract) > 0 else 'BUY'
        total = 0.0
        for record in self.working(contract):
            if record.action != side:
                continue
            trade = self.trades[record.order_id]
            total += float(trade.order.totalQuantity) - float(trade.orderStatus.filled or 0)
        return total


@dataclass
class Stack:
    """The real order stack over a ``StagedBroker``."""
    trader: object
    broker: StagedBroker
    api: object

    def journal(self, intent_id: str) -> Optional[dict]:
        """The durable intent row (status, reserved broker ids, error, outcome)."""
        return self.trader.server_order_journal().get(intent_id)

    def close(self):
        tracker = self.trader.order_tracker
        tracker.close(timeout=1)
        journal = getattr(self.trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def staged_stack(tmp_path, *, held: float = 0, other_held: float = 0, gate: bool = False,
                 verdict_wait: float = 0.25) -> Stack:
    """The real stack for one test.

    ``held`` / ``other_held``: signed positions in AUDIT (conId 100) and OTHER (conId 200),
    both in the pinned account; a row for a second account is always present and must never
    count. ``gate=True`` installs the real ``RiskGate`` on the real ``EventStore`` (the review
    harness's in-memory event list raises on a naive/aware timestamp comparison once the
    tracker has recorded anything, so a refusal seen there can be an exception in disguise).

    ``verdict_wait`` caps the time the expressive path waits for the entry's broker verdict
    (8 s in production). It shortens a wait, never a decision: a decisive status that arrives
    inside the cap is still what the placement acts on, and a cap of 0 stays 0.
    """
    from trader.messaging.trader_service_api import TraderServiceApi

    trader = _coordinated_trader(tmp_path, held=held)
    trader.ACCEPTANCE_TIMEOUT_S = 0.2                      # standalone / restore: the broker's verdict
    trader.startup_time = trader.last_connect_time = dt.datetime.now()
    first, second = audit(), other()
    broker = StagedBroker(trader, {
        first.conId: (first, held, 10.0), second.conId: (second, other_held, 20.0)}).install()
    broker.foreign_positions = [Position(OTHER_ACCOUNT, first, 5000, 10.0),
                                Position(OTHER_ACCOUNT, second, -5000, 20.0)]
    broker.quote(first, bid=9.98, ask=10.02, last=10.0)
    broker.quote(second, bid=19.9, ask=20.1, last=20.0)
    broker.quote(audit_call(), bid=1.9, ask=2.1, last=2.0)

    rows = [SimpleNamespace(tag='NetLiquidation', currency='USD', account=ACCOUNT, value='100000'),
            SimpleNamespace(tag='NetLiquidation', currency='USD', account=OTHER_ACCOUNT, value='9000000')]
    trader.client.ib.accountValues = lambda: rows

    if gate:
        from trader.data.event_store import EventStore
        from trader.trading.order_lifecycle import OrderLifecycleTracker
        from trader.trading.risk_gate import RiskGate, RiskLimits
        previous = trader.order_tracker
        previous.close(timeout=1)
        if previous._journal is not None:
            previous._journal.close()
        if previous._temporary is not None:
            previous._temporary.cleanup()
        trader.event_store = EventStore(trader.duckdb_path)
        trader.order_tracker = OrderLifecycleTracker(trader.event_store)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)

    tracker = trader.order_tracker
    wait_decisive = tracker.wait_decisive

    async def bounded_wait(order_id, timeout=10.0, *, trade=None):
        return await wait_decisive(order_id, timeout=min(timeout, verdict_wait), trade=trade)

    tracker.wait_decisive = bounded_wait
    return Stack(trader=trader, broker=broker, api=TraderServiceApi(trader))
