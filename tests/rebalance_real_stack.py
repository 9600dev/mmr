"""One sleeve and its operator on MMR's real order stack (not collected: no test_ prefix).

The rebalancer's own tests end at its ports: a ``FakeGateway`` answers for the broker. That is right
for what the rebalancer decides and says nothing about what happens to ORDERS around it. This module
puts both command lines an operator types - ``python -m trader.rebalance ...`` and ``mmr ...`` - on one
account, with production code all the way to the broker's socket:

    python -m trader.rebalance  ->  SdkGateway  ->  trader.sdk.MMR  ->  the RPC  ->  TraderServiceApi
    mmr (parser + dispatch)     ->                  trader.sdk.MMR  ->  the RPC  ->  TraderServiceApi
        ->  Trader  ->  TradeExecutioner (the chokepoint, reduction coordination)  ->  IBAIORx
        ->  ib_async's IB  ->  the frames it writes

What is real: everything named above, the proposal store and the ``sleeve_fills`` journal on a DuckDB
file, the order-lifecycle tracker (so ``execution_snapshot`` - the rebalancer's broker evidence - is
what the runtime really answers), the order book behind ``mmr cancel``, and the risk gate an opening
order meets. The Trader is the review harness's, on a real ``IB`` (``ib_boundary_harness``).

What is scripted: the far end of the socket (``ib_boundary_harness.Gateway`` keeps every frame ib_async
writes and answers in IBKR's own messages); the RPC transport (a call is bound against the real
endpoint's signature and run on the Trader's event loop, the caller waiting in its own thread, as an
RPC client waits for the server); and the reads that are not about an order - the catalogue, quotes,
the portfolio summary - which ``command_harness.Desk`` answers from the book the test wrote down.

``Stack.sent()`` is what reached the broker: every order placed and every cancel, decoded from the
frames ib_async wrote, in the order it wrote them.
"""
from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import inspect
import io
import threading
from decimal import Decimal
from typing import Any, Mapping, Optional

from ib_async import Execution
from ib_async._pb import CancelOrderRequest_pb2, PlaceOrderRequest_pb2

from command_harness import ORDER_CHANGING, Desk, Holding, Listing, run_cli, sdk_over
from ib3_harness import PLACE_ORDER
from ib_boundary_harness import CANCEL_ORDER, close_trader, frame_message_id, trader_on_real_ib
from rebalance_fakes import history_database, make_doc, write_targets
from review.test_review_order_contract import _stock
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.rebalance.__main__ import main as rebalance_main
from trader.rebalance.plan import PositionLimits
from trader.rebalance.sdk_gateway import SdkGateway
from trader.trading.book import BookSubject
from trader.trading.risk_gate import RiskGate, RiskLimits

# The review harness's instrument, as the catalogue and a position row know it.
AUDIT = Listing(100, 'AUDIT', 'SMART', 'NASDAQ', 'USD')
PRICE = 10.0
TODAY = ['--today', '2026-09-29']
HELD_FOR_THE_OPEN = (399, 'Order Message:\nBUY 25 AUDIT NASDAQ.NMS\nWarning: your order will not be placed at '
                          'the exchange until 2026-09-29 09:30:00 US/Eastern')

# RPC calls that reach the real handlers. Every other call is a read the Desk answers.
ON_THE_TRADER = ('place_order_simple', 'place_expressive_order', 'place_standalone_order', 'cancel_order',
                 'emergency_close_position', 'execution_snapshot', 'get_positions', 'get_snapshot')


class _Server(Desk):
    """trader_service as the SDK sees it: orders, cancels, the execution snapshot and the positions are
    the real ``TraderServiceApi`` over the real ``Trader``; the other reads are the Desk's."""

    def bind(self, api: TraderServiceApi, loop: asyncio.AbstractEventLoop) -> '_Server':
        self._api, self._loop, self._loop_thread = api, loop, threading.get_ident()
        return self

    def __getattribute__(self, name: str):
        if name in ON_THE_TRADER:
            return lambda **arguments: self._on_the_trader(name, arguments)
        return super().__getattribute__(name)

    def _on_the_trader(self, method: str, arguments: dict):
        """Run the real handler on the Trader's event loop and wait for its reply - from the thread the
        command line runs in, as an RPC client waits for the server."""
        if threading.get_ident() == self._loop_thread:
            raise AssertionError('an SDK call made on the event loop would wait for itself: '
                                 'use Stack.rebalance / Stack.mmr / Stack.rpc_call')

        async def call():
            reply = getattr(self._api, method)(**arguments)
            return await reply if inspect.isawaitable(reply) else reply
        return asyncio.run_coroutine_threadsafe(call(), self._loop).result(timeout=60)


class _SleeveGateway(SdkGateway):
    """The production adapter. Quotes are the test's (one price per name); the IB book, the proposals,
    the journal and the broker evidence are read through the SDK as in production."""

    def __init__(self, mmr, prices: Mapping[str, float]):
        super().__init__(mmr)
        self._prices = dict(prices)

    def price(self, ticker: str) -> Optional[float]:
        return self._prices.get(ticker)

    def price_many(self, tickers):
        return {ticker: self._prices.get(ticker) for ticker in tickers}

    def account_net_liquidation(self) -> Optional[float]:
        return 100_000.0


class Stack:
    """An account holding ``held`` AUDIT (signed), a sleeve ``s2p`` whose targets file asks for ``target``
    shares of it, and the operator's two command lines. Build with ``await Stack.start(tmp_path, ...)``
    inside a test's event loop; ``stop()`` when done."""

    def __init__(self, tmp_path, trader, ib, gateway, loop):
        self.tmp_path, self.trader, self.ib, self.gateway, self.loop = tmp_path, trader, ib, gateway, loop
        self.duckdb_path = str(tmp_path / 'main.duckdb')
        self.taken_as: Optional[str] = 'PreSubmitted'       # what the broker says of an order it takes

    @classmethod
    async def start(cls, tmp_path, *, held: float = 0, target: int = 25) -> 'Stack':
        trader, ib, gateway = trader_on_real_ib(tmp_path, held=held)
        self = cls(tmp_path, trader, ib, gateway, asyncio.get_running_loop())
        # An opening order meets a real gate (the review harness has none, and refuses every open).
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        # `mmr cancel` looks the order up in the book, fed as Trader.setup_subscriptions feeds it.
        trader.book = BookSubject()
        await trader.book.subscribe_to_eventkit_event([
            ib.orderStatusEvent, ib.orderModifyEvent, ib.newOrderEvent, ib.cancelOrderEvent, ib.openOrderEvent])
        gateway.on_place = self._taken
        gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled')
        self.server = _Server(holdings=[Holding(AUDIT, held, PRICE)] if held else [],
                              listings=(AUDIT,)).bind(TraderServiceApi(trader), self.loop)
        self.sdk, self.rpc = sdk_over(self.server)
        # The split history the adapter reads: a history database that records no split.
        self.sdk._container.config.return_value = {
            'duckdb_path': self.duckdb_path,
            'history_duckdb_path': history_database(tmp_path / 'history.duckdb')}
        self.targets = write_targets(tmp_path / 'targets', make_doc(weights={'AUDIT': target * PRICE / 10_000.0}))
        return self

    def stop(self) -> None:
        close_trader(self.trader)

    # -- the broker's side ---------------------------------------------------------------------
    def _taken(self, request) -> None:
        if self.taken_as is not None:                       # None: the broker has not answered (yet)
            self.gateway.accept(request.orderId, self.taken_as)

    async def settle(self) -> None:
        """Let the gateway's answers be read and the tracker's worker write what it observed (on a busy
        machine that can take a while: what the next command reads must not depend on it)."""
        for _ in range(5):
            await asyncio.sleep(0)
        assert await asyncio.to_thread(self.trader.order_tracker.flush, 60.0), 'the order tracker did not drain'

    async def says(self, order_id: int, status: str) -> None:
        """The broker reports ``status`` for the order."""
        self.gateway.status(order_id, status)
        await self.settle()

    async def warns(self, order_id: int, warning: tuple = HELD_FOR_THE_OPEN) -> None:
        """The broker sends a warning about the order (ib_async marks it ``ValidationError``)."""
        self.gateway.error(order_id, *warning)
        await self.settle()

    async def fills(self, order_id: int, shares: float) -> None:
        """The order trades: IB's execution receipt, then its status, then the position."""
        trade = self.ib.wrapper.trades[(self.gateway.client_id, order_id)]
        order = trade.order
        done = Decimal(str(trade.orderStatus.filled or 0)) + Decimal(str(shares))
        self.ib.wrapper.execDetails(-1, trade.contract, Execution(
            execId=f'0000e.{order_id}.{len(trade.fills) + 1:02d}',
            time=dt.datetime(2026, 9, 29, 14, 31, tzinfo=dt.timezone.utc), acctNumber=order.account,
            exchange='SCRIPTED', side='BOT' if order.action == 'BUY' else 'SLD', shares=Decimal(str(shares)),
            price=Decimal(str(PRICE)), permId=trade.orderStatus.permId or order.permId,
            clientId=self.gateway.client_id, orderId=order_id, cumQty=done, avgPrice=Decimal(str(PRICE)),
            orderRef=order.orderRef))
        self.gateway.status(order_id, 'Filled' if done >= Decimal(str(order.totalQuantity)) else 'Submitted',
                            filled=done)
        self.holds(self.position() + (1 if order.action == 'BUY' else -1) * float(shares))
        await self.settle()

    def position(self) -> float:
        return float(sum(float(p.position) for p in self.trader.get_positions()
                         if int(p.contract.conId) == AUDIT.con_id))

    def holds(self, quantity: float) -> None:
        """The account's AUDIT position: on the wire, and in the portfolio summary the SDK reads."""
        self.gateway.position_rows[:] = [(self.trader.ib_account, _stock(), str(quantity), PRICE)]
        self.gateway.position(self.trader.ib_account, _stock(), str(quantity))
        self.server.holdings[:] = [Holding(AUDIT, quantity, PRICE)] if quantity else []

    # -- the operator's two command lines ------------------------------------------------------
    async def rebalance(self, command: str, *flags: str) -> tuple:
        """``python -m trader.rebalance <command>``: (exit code, stdout, stderr)."""
        argv = ([command, '--sleeve', 's2p', *flags] if command == 'reconcile'
                else [command, 's2p', '--targets-file', str(self.targets), *flags] if command == 'status'
                else [command, str(self.targets), *TODAY, *flags])

        def typed():
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stderr(err):
                code = rebalance_main(argv, gateway_factory=lambda: _SleeveGateway(self.sdk, {'AUDIT': PRICE}),
                                      limits=PositionLimits(), out=out)
            return code, out.getvalue(), err.getvalue()

        answer = await asyncio.to_thread(typed)
        await self.settle()
        return answer

    async def mmr(self, *argv: Any) -> list:
        """``mmr <argv>`` through the production parser and dispatcher. Returns the RPC calls it made
        that can place, change or cancel an order."""
        before = len(self.rpc.calls)
        with contextlib.redirect_stdout(io.StringIO()):
            await asyncio.to_thread(run_cli, self.sdk, [str(word) for word in argv])
        await self.settle()
        return [call for call in self.rpc.calls[before:] if call.method in ORDER_CHANGING]

    async def call(self, function, *args, **kwargs) -> Any:
        """A call a SERVICE makes through the SDK (the strategy executor has no command line):
        ``await stack.call(stack.sdk.approve, 3)``."""
        reply = await asyncio.to_thread(lambda: function(*args, **kwargs))
        await self.settle()
        return reply

    def proposals(self) -> list:
        """(id, status, action, quantity, symbol, broker order ids) of every stored proposal, oldest first."""
        return sorted((p.id, p.status, p.action, p.quantity, p.symbol, list(p.order_ids or []))
                      for p in ProposalStore(self.duckdb_path).query(limit=100))

    # -- what reached the broker ---------------------------------------------------------------
    def mark(self) -> int:
        """A position in what was written to the socket: ``sent(mark)`` is everything after it."""
        return len(self.gateway.sent)

    def frames(self, since: int = 0) -> list:
        """``('place', PlaceOrderRequest)`` / ``('cancel', order id)`` for every order frame ib_async
        wrote from ``since`` on, in the order it wrote them."""
        found = []
        for frame in self.gateway.sent[since:]:
            message_id = frame_message_id(frame)
            if message_id == PLACE_ORDER:
                found.append(('place', PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(frame[8:])))
            elif message_id == CANCEL_ORDER:
                found.append(('cancel', CancelOrderRequest_pb2.CancelOrderRequest.FromString(frame[8:]).orderId))
        return found

    def sent(self, since: int = 0) -> list:
        """The same, as an operator would read it: ``'SELL 100 AUDIT MKT DAY'`` (with a limit or stop
        price where there is one) for an order placed, ``'cancel 101'`` for a cancel."""
        lines = []
        for kind, what in self.frames(since):
            if kind == 'cancel':
                lines.append(f'cancel {what}')
                continue
            order = what.order
            price = ''.join(f' {name} {getattr(order, field):g}'
                            for name, field in (('limit', 'lmtPrice'), ('stop', 'auxPrice'))
                            if order.HasField(field) and getattr(order, field) < 1e300)
            lines.append(f'{order.action} {float(order.totalQuantity):g} {what.contract.symbol} '
                         f'{order.orderType} {order.tif}{price}')
        return lines
