"""MMR's real order stack on a real ib_async ``IB``, with a scripted gateway at the socket.

``tests/ib3_harness.py`` makes a real ``IB`` API-ready without a socket. This
module adds the two things the IB-boundary tests need on top of it:

* ``Gateway`` - the far end of the socket. It keeps every frame ib_async
  WRITES (so a test can decode what really went out) and answers in IBKR's own
  protobuf frames, pushed through ib_async's decoder. Nothing of ib_async is
  replaced except the transport's output: framing, decoding, the wrapper's
  status table, the request registry and the order-id sequence are the
  library's own, which is the point - a test built on a hand-made ``Trade``
  says what MMR does with a shape somebody imagined.
* ``trader_on_real_ib`` - the review harness's ``Trader`` (real runtime, real
  chokepoint, real reduction coordination, real order-lifecycle tracker)
  re-seated on that ``IB`` through the real ``IBAIORx`` adapter, reading
  positions and working orders from the wrapper's own tables.

Not a test module: no test lives here.
"""
from __future__ import annotations

import asyncio
import struct
from decimal import Decimal
from typing import Any, Callable, Optional

from ib_async import Contract
from ib_async._pb import (
    AccountValue_pb2, CancelOrderRequest_pb2, CompletedOrdersEnd_pb2, Contract_pb2, ErrorMessage_pb2,
    ExecutionDetailsEnd_pb2, ExecutionRequest_pb2, OpenOrder_pb2, OpenOrdersEnd_pb2, Order_pb2,
    OrderState_pb2, OrderStatus_pb2, PlaceOrderRequest_pb2, PortfolioValue_pb2, Position_pb2,
    PositionEnd_pb2,
)

from ib3_harness import PLACE_ORDER, PROTOBUF_MSG_ID, make_ready, proto_frame, sent_messages

# IBKR's canonical message ids. Outbound (what ib_async writes) ...
CANCEL_ORDER, REQ_OPEN_ORDERS, REQ_EXECUTIONS, REQ_ALL_OPEN_ORDERS = 4, 5, 7, 16
REQ_POSITIONS, REQ_COMPLETED_ORDERS = 61, 99
# ... and inbound (what the gateway answers with).
IN_ORDER_STATUS, IN_ERROR, IN_OPEN_ORDER, IN_ACCOUNT_VALUE, IN_PORTFOLIO_VALUE = 3, 4, 5, 6, 7
IN_OPEN_ORDERS_END, IN_EXECUTIONS_END = 53, 55
IN_POSITION, IN_POSITION_END, IN_COMPLETED_ORDERS_END = 61, 62, 102

ACCOUNT = 'DU_REVIEW_FAKE'       # the account the review harness pins
OTHER_ACCOUNT = 'DU_SOMEONE_ELSE'


def frame_message_id(frame: bytes) -> Optional[int]:
    """The canonical message id of a protobuf frame ib_async wrote, or None."""
    (length,), body = struct.unpack('>I', frame[:4]), frame[4:]
    if len(body) != length or len(body) < 4:
        return None
    (wire_id,) = struct.unpack('>I', body[:4])
    return wire_id - PROTOBUF_MSG_ID


def contract_proto(contract: Contract) -> Contract_pb2.Contract:
    return Contract_pb2.Contract(
        conId=int(contract.conId or 0), symbol=contract.symbol or '', secType=contract.secType or '',
        exchange=contract.exchange or '', primaryExch=contract.primaryExchange or '',
        currency=contract.currency or '')


class Gateway:
    """The gateway's side of the socket of one real ``IB``.

    ``sent`` is every frame ib_async wrote, in order. Answers go in through
    ``ib.client._onSocketHasData`` - the same entry point the transport uses -
    so they are decoded by ib_async's own decoder.

    Requests that only end when the gateway says so (positions, open orders,
    completed orders, executions) are answered automatically, on the next
    turn of the event loop, unless ``silent`` names them: an unanswered
    request is something tests need too.
    """

    def __init__(self, ib: Any, *, client_id: int = 7, next_valid_id: int = 100, account: str = ACCOUNT):
        self.ib = ib
        self.account = account
        self.client_id = client_id
        self.sent: list = make_ready(ib, client_id=client_id, next_valid_id=next_valid_id, account=account)
        # No request pacing: a property that places hundreds of orders must
        # not find its later frames queued behind ib_async's 45-per-second cap.
        ib.client.MaxRequests = 0
        self.silent: set = set()
        self.position_rows: list = []            # [(account, Contract, size text | None, avg cost)]
        self.open_order_rows: list = []          # [(PlaceOrderRequest, status, permId, clientId)]
        self.on_place: Optional[Callable[[Any], None]] = None     # called with each PlaceOrderRequest
        self.on_cancel: Optional[Callable[[int], None]] = None    # called with each cancelled order id
        self._perm_id = 9000
        ib.client.conn.sendMsg = self._written

    # -- what ib_async wrote ------------------------------------------------
    def _written(self, frame: bytes) -> None:
        self.sent.append(frame)
        message_id = frame_message_id(frame)
        if message_id in self.silent:
            return
        if message_id == REQ_POSITIONS:
            self._soon(self.answer_positions)
        elif message_id in (REQ_OPEN_ORDERS, REQ_ALL_OPEN_ORDERS):
            self._soon(self.answer_open_orders)
        elif message_id == REQ_COMPLETED_ORDERS:
            self._soon(lambda: self.push(IN_COMPLETED_ORDERS_END, CompletedOrdersEnd_pb2.CompletedOrdersEnd()))
        elif message_id == REQ_EXECUTIONS:
            self._soon(self._end_executions)
        elif message_id == PLACE_ORDER and self.on_place is not None:
            request = self.place_requests()[-1]
            self._soon(lambda: self.on_place(request))
        elif message_id == CANCEL_ORDER and self.on_cancel is not None:
            order_id = self.cancel_requests()[-1]
            self._soon(lambda: self.on_cancel(order_id))

    @staticmethod
    def _soon(callback: Callable[[], None]) -> None:
        try:
            asyncio.get_running_loop().call_soon(callback)
        except RuntimeError:
            callback()      # no loop: a synchronous test - answer at once

    def _end_executions(self) -> None:
        request = ExecutionRequest_pb2.ExecutionRequest.FromString(sent_messages(self.sent, REQ_EXECUTIONS)[-1])
        self.push(IN_EXECUTIONS_END, ExecutionDetailsEnd_pb2.ExecutionDetailsEnd(reqId=request.reqId))

    def place_requests(self) -> list:
        """Every ``PlaceOrderRequest`` written, decoded."""
        return [PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
                for payload in sent_messages(self.sent, PLACE_ORDER)]

    def cancel_requests(self) -> list:
        """The order id of every ``CancelOrderRequest`` written."""
        return [CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId
                for payload in sent_messages(self.sent, CANCEL_ORDER)]

    def count(self, message_id: int) -> int:
        return len(sent_messages(self.sent, message_id))

    # -- what the gateway says ----------------------------------------------
    def push(self, message_id: int, message: Any) -> None:
        self.ib.client._onSocketHasData(proto_frame(message_id, message))

    def status(self, order_id: int, status: str, *, filled: Any = 0, remaining: Any = None,
               perm_id: Optional[int] = None, client_id: Optional[int] = None) -> None:
        """An ``orderStatus`` message. ``remaining`` defaults to the order's
        own quantity less ``filled``; the permanent id is stable per order."""
        client_id = self.client_id if client_id is None else client_id
        trade = self.ib.wrapper.trades.get((client_id, order_id))
        if remaining is None:
            total = Decimal(str(trade.order.totalQuantity)) if trade is not None else Decimal(0)
            remaining = total - Decimal(str(filled))
        if perm_id is None:
            perm_id = (trade.orderStatus.permId or trade.order.permId) if trade is not None else 0
            if not perm_id:
                self._perm_id += 1
                perm_id = self._perm_id
        self.push(IN_ORDER_STATUS, OrderStatus_pb2.OrderStatus(
            orderId=order_id, status=status, filled=str(filled), remaining=str(remaining),
            avgFillPrice=0.0, permId=perm_id, parentId=0, lastFillPrice=0.0,
            clientId=client_id, whyHeld='', mktCapPrice=0.0))

    def accept(self, order_id: int, status: str = 'PreSubmitted') -> None:
        """TWS takes an order: it sends the order back (``openOrder``) and
        then its status. The echo is what makes ib_async treat a later
        ``placeOrder`` on the same id as a modification TWS has seen."""
        request = [r for r in self.place_requests() if r.orderId == order_id][-1]
        trade = self.ib.wrapper.trades.get((self.client_id, order_id))
        perm_id = trade.orderStatus.permId if trade is not None else 0
        if not perm_id:
            self._perm_id += 1
            perm_id = self._perm_id
        self.open_order(request, status, perm_id=perm_id)

    def open_order(self, request: Any, status: str, *, perm_id: int, client_id: Optional[int] = None,
                   filled: Any = 0) -> None:
        """An ``openOrder`` message and the ``orderStatus`` TWS sends with it,
        for the order of ``request`` (a ``PlaceOrderRequest`` - of this
        session, or of an earlier one when the gateway lists an order the
        current session never placed)."""
        client_id = self.client_id if client_id is None else client_id
        echoed = Order_pb2.Order()
        echoed.CopyFrom(request.order)
        echoed.orderId, echoed.clientId, echoed.permId = request.orderId, client_id, perm_id
        self.push(IN_OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=request.orderId, contract=request.contract, order=echoed,
            orderState=OrderState_pb2.OrderState(status=status)))
        self.push(IN_ORDER_STATUS, OrderStatus_pb2.OrderStatus(
            orderId=request.orderId, status=status, filled=str(filled),
            remaining=str(Decimal(request.order.totalQuantity) - Decimal(str(filled))),
            avgFillPrice=0.0, permId=perm_id, parentId=0, lastFillPrice=0.0, clientId=client_id,
            whyHeld='', mktCapPrice=0.0))

    def foreign_order(self, order_id: int, contract: Contract, *, action: str = 'SELL', quantity: Any = 100,
                      order_type: str = 'LMT', limit: Optional[float] = 12.0, stop: Optional[float] = None,
                      account: Optional[str] = None, owner: str = 'orb_other', client_id: int = 3,
                      status: str = 'Submitted', perm_id: Optional[int] = None) -> Any:
        """An order this session did not place - another API client's, or one
        typed into TWS (``order_id=0, client_id=0``) - as the gateway reports
        it: ``openOrder`` plus ``orderStatus``. Returns ib_async's Trade."""
        if perm_id is None:
            self._perm_id += 1
            perm_id = self._perm_id
        order = Order_pb2.Order(action=action, totalQuantity=str(quantity), orderType=order_type, tif='GTC',
                                account=self.account if account is None else account, orderRef=owner)
        if limit is not None and order_type in ('LMT', 'STP LMT'):
            order.lmtPrice = limit
        if stop is not None:
            order.auxPrice = stop
        request = PlaceOrderRequest_pb2.PlaceOrderRequest(
            orderId=order_id, contract=contract_proto(contract), order=order)
        self.open_order(request, status, perm_id=perm_id, client_id=client_id)
        return self.ib.wrapper.trades[self.ib.wrapper.orderKey(client_id, order_id, perm_id)]

    def error(self, request_id: int, code: int, text: str = 'message from the broker') -> None:
        """An error / warning message naming ``request_id`` (an order id here)."""
        self.push(IN_ERROR, ErrorMessage_pb2.ErrorMessage(id=request_id, errorCode=code, errorMsg=text))

    def position(self, account: str, contract: Contract, size: Optional[str], avg_cost: Optional[float] = 10.0) -> None:
        """A ``position`` message. ``size`` is the TEXT on the wire (IBKR sends
        a position's size as a string); ``None`` leaves the field off."""
        message = Position_pb2.Position(account=account, contract=contract_proto(contract))
        if size is not None:
            message.position = size
        if avg_cost is not None:
            message.avgCost = avg_cost
        self.push(IN_POSITION, message)

    def answer_positions(self) -> None:
        for account, contract, size, avg_cost in self.position_rows:
            self.position(account, contract, size, avg_cost)
        self.push(IN_POSITION_END, PositionEnd_pb2.PositionEnd())

    def answer_open_orders(self) -> None:
        """The answer to an open-orders request: every order in
        ``open_order_rows`` (orders the gateway has that this session did not
        place), then the end marker. The session's own orders need no row -
        ib_async lists the ones it tracks."""
        for request, status, perm_id, client_id in self.open_order_rows:
            self.open_order(request, status, perm_id=perm_id, client_id=client_id)
        self.push(IN_OPEN_ORDERS_END, OpenOrdersEnd_pb2.OpenOrdersEnd())

    def portfolio(self, account: str, contract: Contract, size: Optional[str], *, price: float = 10.0) -> None:
        """An ``updatePortfolio`` message (what ``ib.portfolio()`` is built from)."""
        message = PortfolioValue_pb2.PortfolioValue(
            contract=contract_proto(contract), marketPrice=price, averageCost=price,
            unrealizedPNL=0.0, realizedPNL=0.0, accountName=account)
        if size is not None:
            message.position = size
            try:
                message.marketValue = float(Decimal(size)) * price
            except Exception:
                pass
        self.push(IN_PORTFOLIO_VALUE, message)

    def account_value(self, tag: str, value: str, currency: str, account: Optional[str] = None) -> None:
        """An ``updateAccountValue`` message: one row of ``ib.accountValues()``.
        ``value`` is text, as IBKR sends every account value."""
        self.push(IN_ACCOUNT_VALUE, AccountValue_pb2.AccountValue(
            key=tag, value=value, currency=currency, accountName=self.account if account is None else account))

    def drop_socket(self) -> None:
        """The socket drops, as ib_async's transport reports it."""
        self.ib.client._onSocketDisconnected('test: socket dropped')

    # -- a gateway that behaves ----------------------------------------------
    def acknowledge_orders(self, status: str = 'Submitted') -> None:
        """Take every placed order (``accept``) and confirm every cancel with
        ``Cancelled`` - an ordinary, healthy gateway."""
        self.on_place = lambda request: self.accept(request.orderId, status)
        self.on_cancel = lambda order_id: self.status(order_id, 'Cancelled')


def real_ib(*, client_id: int = 7, next_valid_id: int = 100, account: str = ACCOUNT, informational: bool = True):
    """``(ib, gateway)``: a real, API-ready ``IB`` built as MMR builds one
    (``new_ib``; the 10349 interception ``IBAIORx`` installs on every
    connection) and the gateway on the other end of its socket."""
    from trader.common.ib_compat import new_ib
    from trader.listeners import ib_informational
    ib = new_ib()
    gateway = Gateway(ib, client_id=client_id, next_valid_id=next_valid_id, account=account)
    if informational:
        ib_informational.install(ib)
    return ib, gateway


def reader_on(ib: Any, *, account: str = ACCOUNT, synced: bool = True):
    """A ``Trader`` that only READS ``ib``: the position and portfolio readers
    over ib_async's own tables, with MMR's cache (``Trader.portfolio``) fed by
    the session's events exactly as ``Trader.setup_subscriptions`` feeds it.

    ``synced`` states that this connection has completed its positions sync
    (the marker ``setup_subscriptions`` sets after the round trip).
    """
    from types import SimpleNamespace

    from trader.trading.portfolio import Portfolio
    from trader.trading.trading_runtime import Trader

    trader = object.__new__(Trader)
    trader.ib_account = account
    trader.client = SimpleNamespace(ib=ib)
    trader.portfolio = Portfolio()                 # as Trader.__init__ builds it: no account filter
    trader.pnl = SimpleNamespace(cache={})
    feed_cache(trader, ib)
    if synced:
        trader._positions_synced_ib = ib
    return trader


def positions_synced(trader: Any) -> None:
    """The connection ``trader`` is on has completed its positions sync: the
    marker ``Trader.setup_subscriptions`` sets after the round trip. The one
    place a test states it, so that a test reads "the sync completed" and not
    the name of the attribute that records it."""
    trader._positions_synced_ib = trader.client.ib


def feed_cache(trader: Any, ib: Any) -> None:
    """Wire ``trader``'s cache to ``ib``'s position and portfolio events
    (``Trader.__update_positions`` / ``Trader.__update_portfolio``)."""
    ib.positionEvent.connect(trader.portfolio.add_position, keep_ref=True)
    ib.updatePortfolioEvent.connect(trader.portfolio.add_portfolio_item, keep_ref=True)


def reconnect(trader: Any, *, synced: bool = True):
    """MMR reconnects after a socket drop: a FRESH ``IB`` (as ``IBAIORx.connect``
    builds on every reconnect), the same Trader and the same cache. Returns
    ``(ib, gateway)`` of the new connection."""
    from types import SimpleNamespace

    ib, gateway = real_ib(account=trader.ib_account)
    trader.client = SimpleNamespace(ib=ib)
    feed_cache(trader, ib)
    if synced:
        trader._positions_synced_ib = ib
    return ib, gateway


def trader_on_real_ib(tmp_path, *, held: Any = 100, client_id: int = 7, next_valid_id: int = 100):
    """``(trader, ib, gateway)``: the review harness's coordinated ``Trader``
    on a real ``IB``.

    What is real: ``Trader`` and ``TradeExecutioner`` (chokepoint, reduction
    coordination, acceptance wait, displaced-order restore), ``IBAIORx.
    subscribe_place_order``, ``IB.placeOrder`` / ``cancelOrder`` /
    ``openTrades`` / ``trades`` / ``positions`` and the wrapper behind them,
    the durable order journal and the order-lifecycle tracker (fed from
    ``orderStatusEvent`` as ``setup_subscriptions`` wires it).

    What is scripted: the gateway's answers, and the two inputs the review
    harness also fixes (risk inputs and the margin preview), which are not
    this boundary. ``held`` is delivered as a ``position`` message, so the
    position the trader sees is what ib_async made of the wire.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from quote_support import live_at_each_read
    from review.test_review_order_contract import _coordinated_trader, _stock
    from trader.common.reactivex import EventSubject
    from trader.listeners.ibreactive import IBAIORx
    from trader.trading.portfolio import Portfolio

    trader = _coordinated_trader(tmp_path, held=0)
    quote = trader.client.get_snapshot.return_value
    ib, gateway = real_ib(client_id=client_id, next_valid_id=next_valid_id, account=trader.ib_account)
    adapter = IBAIORx.__new__(IBAIORx)
    adapter.ib = ib
    adapter.trades_subject = EventSubject(ib.orderStatusEvent)
    adapter.get_snapshot = live_at_each_read(AsyncMock(return_value=quote))
    trader.client = adapter
    trader.trading_runtime_ib_client_id = client_id
    # Positions: the real reader over the wrapper's own table. The review
    # harness replaced it with a lambda; removing that instance attribute
    # brings Trader.get_positions back.
    del trader.get_positions
    trader.portfolio = Portfolio()
    trader.pnl = SimpleNamespace(cache={})
    feed_cache(trader, ib)
    trader._positions_synced_ib = ib
    # The tracker, wired as Trader.setup_subscriptions wires it.
    ib.orderStatusEvent.connect(trader.order_tracker.on_trade, keep_ref=True)
    ib.execDetailsEvent.connect(trader.order_tracker.on_execution, keep_ref=True)
    # The account's base currency (the review harness's one account value).
    gateway.account_value('NetLiquidation', '100000', 'USD')
    if held:
        gateway.position_rows.append((trader.ib_account, _stock(), str(held), 10.0))
        gateway.position(trader.ib_account, _stock(), str(held))
    return trader, ib, gateway


def close_trader(trader) -> None:
    """Release what ``trader_on_real_ib`` (and the review harness) opened."""
    trader.order_tracker.close(timeout=1)
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()
    subject = getattr(trader.client, 'trades_subject', None)
    if subject is not None:
        subject.dispose()
