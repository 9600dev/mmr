"""Shared harness for the risk-gate / trading-filter verification tests.

Not a test file. Everything here sits ON TOP of the review harness
(``tests/review/test_review_order_contract.py::_trader``): the real ``Trader``
methods, the real ``RiskGate``, the real flip splitter, the real
``TradeExecutioner`` chokepoint and its audit writer, the real lifecycle
tracker. Only the broker is fake — it acknowledges orders and never fills.

What this adds to ``_trader``, because the gaps these tests close all lived in
fixtures that were too plain to tell a right implementation from a wrong one:

  * ``Books`` — more than one instrument, quotes with bid != ask != last, a base
    currency that is not the instrument's (so every notional crosses an FX rate
    that is not 1), a contract multiplier of 100, long AND short holdings, and
    rows of a SECOND account that a scoped read must ignore;
  * ``GateClock`` — one clock for the gate's two windows (the last hour, since
    local midnight) and for the audit writer's timestamps, so a test can cross
    an hour and a midnight without sleeping and without the wall clock;
  * ``place`` — the same opening order through either order path, entered at
    the RPC handler exactly as the CLI and the AutoExecutor enter it.
"""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace
from typing import Dict, Iterable, Optional
from unittest.mock import AsyncMock

import reactivex as rx
from ib_async import Contract, Option, Position, Stock, Trade

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader, _submitted, _trader
from trader.data.event_store import EventStore, EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner as executioner_module
from trader.trading import risk_gate as risk_gate_module
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits

PATHS = ('expressive', 'direct')

OTHER_ACCOUNT = 'DU_SOMEONE_ELSE'


# --------------------------------------------------------------------------
# Instruments. None is a unit fixture: two currencies, a multiplier, a
# listing venue that is not the route.
# --------------------------------------------------------------------------

def audit() -> Stock:
    """The review harness's own instrument: a US stock routed SMART."""
    return Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ')


def kite() -> Stock:
    """A second instrument in a second currency, listed where it is routed."""
    return Stock('KITE', 'TSEJ', 'JPY', conId=101)


def bhp() -> Stock:
    """An ASX listing routed SMART: the route says nothing about the venue."""
    return Stock('BHP', 'SMART', 'AUD', conId=102, primaryExchange='ASX')


def audit_call() -> Option:
    """An option on AUDIT: one contract is 100 shares."""
    return Option('AUDIT', '20270115', 100, 'C', 'SMART', multiplier='100', currency='USD',
                  conId=200)


# --------------------------------------------------------------------------
# The clock
# --------------------------------------------------------------------------

class GateClock:
    """The instant the gate and the audit writer believe it is.

    ``install`` replaces the ``dt`` name inside ``risk_gate`` (the order-rate
    window and the turnover day) and inside ``executioner`` (the timestamp of
    every ORDER_SUBMITTED row) with the real module's types, except that
    ``datetime.now()`` and ``date.today()`` answer from here.
    """

    def __init__(self, instant: dt.datetime):
        assert instant.tzinfo is None, 'the gate reads a naive local clock'
        self.instant = instant

    def now(self) -> dt.datetime:
        return self.instant

    def advance(self, **delta) -> dt.datetime:
        self.instant = self.instant + dt.timedelta(**delta)
        return self.instant

    def set(self, instant: dt.datetime) -> None:
        self.instant = instant

    def namespace(self) -> SimpleNamespace:
        clock = self

        class _DateTime(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                assert tz is None, 'the gate and the audit writer read a naive local clock'
                return clock.now()

        class _Date(dt.date):
            @classmethod
            def today(cls):
                return clock.now().date()

        return SimpleNamespace(datetime=_DateTime, date=_Date, time=dt.time,
                               timedelta=dt.timedelta, timezone=dt.timezone)

    def install(self, monkeypatch) -> 'GateClock':
        namespace = self.namespace()
        monkeypatch.setattr(risk_gate_module, 'dt', namespace)
        monkeypatch.setattr(executioner_module, 'dt', namespace)
        return self


# --------------------------------------------------------------------------
# The fake broker's books
# --------------------------------------------------------------------------

class Books:
    """Quotes, holdings and account rows a test can set on a harness trader.

    The account's base currency is CAD by default and USD converts at 1.42, so
    a USD notional is never numerically its own base value. Rows of
    ``OTHER_ACCOUNT`` are always present and always absurd: a read that forgets
    the account filter changes the outcome of the test that made it.
    """

    def __init__(self, trader, net_liquidation: float, base_currency: str = 'CAD',
                 fx: Optional[Dict[str, float]] = None):
        self.trader = trader
        self.net_liquidation = net_liquidation
        self.base_currency = base_currency
        self.fx = dict({'USD': 1.42, 'JPY': 0.0094, 'AUD': 0.91} if fx is None else fx)
        self.fx.pop(base_currency, None)
        self.tickers: Dict[int, SimpleNamespace] = {}
        # Instruments with a quote on request but NO live stream: a snapshot
        # answers, ib.tickers() (what the audit writer reads) does not list them.
        self.unstreamed: set = set()
        self.holdings: Dict[int, tuple] = {}
        # Raw NetLiquidation text, when a test wants the reader to parse something odd.
        self.net_liquidation_text: Optional[str] = None
        trader.client.get_snapshot = AsyncMock(side_effect=self._snapshot)
        trader.client.ib.tickers = lambda: [
            ticker for con_id, ticker in self.tickers.items() if con_id not in self.unstreamed]
        trader.client.ib.accountValues = self.account_values
        trader.get_positions = self.positions

    # quotes ---------------------------------------------------------------
    def quote(self, contract: Contract, bid: float, ask: float, last: Optional[float] = None,
              close: Optional[float] = None) -> SimpleNamespace:
        """bid < last < ask unless told otherwise, so the three are never confused.

        The quote says when it was received and of what type - just now, live
        (tests/quote_support.py) - here, and again at every read of it."""
        last = round((bid + ask) / 2, 6) if last is None else last
        ticker = live_now(SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last,
                                          close=last if close is None else close))
        self.tickers[int(contract.conId)] = ticker
        return ticker

    def no_quote(self, contract: Contract) -> None:
        self.tickers.pop(int(contract.conId), None)

    def quote_without_stream(self, contract: Contract, bid: float, ask: float,
                             last: Optional[float] = None) -> SimpleNamespace:
        """A snapshot can price it (so the gate can value an order) but nothing
        is streaming (so the audit writer, which never awaits a snapshot, has
        no price to hand)."""
        self.unstreamed.add(int(contract.conId))
        return self.quote(contract, bid, ask, last)

    async def _snapshot(self, contract):
        ticker = self.tickers.get(int(contract.conId or 0))
        if ticker is None:
            raise ConnectionError(f'10197 no market data for conId {contract.conId}')
        return live_now(ticker)

    # holdings -------------------------------------------------------------
    def hold(self, contract: Contract, quantity: float, average_cost: float = 10.0) -> None:
        """A signed position: negative is short."""
        self.holdings[int(contract.conId)] = (contract, quantity, average_cost)

    def positions(self):
        return [Position(self.trader.ib_account, contract, quantity, cost)
                for contract, quantity, cost in self.holdings.values() if quantity]

    # account --------------------------------------------------------------
    def account_values(self):
        account = self.trader.ib_account
        text = str(self.net_liquidation) if self.net_liquidation_text is None else self.net_liquidation_text
        rows = [
            SimpleNamespace(account=OTHER_ACCOUNT, tag='NetLiquidation', currency=self.base_currency,
                            value='900000000000'),
            SimpleNamespace(account=account, tag='NetLiquidation', currency='BASE', value='1'),
            SimpleNamespace(account=account, tag='NetLiquidation', currency=self.base_currency, value=text),
        ]
        for currency, rate in self.fx.items():
            rows.append(SimpleNamespace(account=OTHER_ACCOUNT, tag='ExchangeRate', currency=currency,
                                        value='99'))
            rows.append(SimpleNamespace(account=account, tag='ExchangeRate', currency=currency,
                                        value=str(rate)))
        return rows

    def base(self, value: float, currency: str) -> float:
        """``value`` of ``currency`` in the account's base currency."""
        return value if currency == self.base_currency else value * self.fx[currency]


def gate_trader(*, net_liquidation: float = 250_000.0, limits: Optional[RiskLimits] = None,
                base_currency: str = 'CAD', fx: Optional[Dict[str, float]] = None,
                durable_dir=None):
    """A harness trader with a real gate, flat, on a CAD account, AUDIT quoted
    9.98 / 10.02 (last 10.00). Returns ``(trader, books)``.

    ``durable_dir`` (a directory): build on the review harness's
    ``_coordinated_trader`` instead — the production branch, where every order
    runs under a durable intent in a real server order journal, its broker
    order id is reserved BEFORE the audit row is written, and the broker's
    working set is what was placed.
    """
    if durable_dir is None:
        trader = _trader(held=0, gate_enabled=True, portfolio_value=net_liquidation)
    else:
        trader = _coordinated_trader(durable_dir, held=0)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    trader.startup_time = dt.datetime(2026, 12, 8, 9, 0)        # trader_exception() reports it
    if limits is not None:
        trader.risk_gate.limits = limits
    books = Books(trader, net_liquidation, base_currency, fx)
    books.quote(audit(), bid=9.98, ask=10.02, last=10.00)
    # The margin preview a healthy account sees for a small order.
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 0.01 * net_liquidation, 'equityWithLoanAfter': net_liquidation})
    trader.gather_risk_inputs = lambda: RiskInputs(
        open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
        portfolio_value=books.net_liquidation, portfolio_value_evaluable=True)
    return trader, books


def use_real_account_reader(trader, daily_pnl=(0.0, True), open_orders: int = 0) -> None:
    """Put the REAL ``Trader.gather_risk_inputs`` back (the review harness
    replaces it), so NetLiquidation is parsed from the account rows by
    production code. The daily-PnL receipt and the book are stood in for: each
    has its own reader and its own tests."""
    if 'gather_risk_inputs' in vars(trader):
        del trader.gather_risk_inputs
    trader.book = SimpleNamespace(get_open_order_count=lambda *_: open_orders)
    trader._read_account_daily_pnl = lambda: daily_pnl


def use_real_event_store(trader, path: str, first_order_id: Optional[int] = 1) -> EventStore:
    """Swap the harness's in-memory event list for the real DuckDB EventStore
    at ``path`` (and a lifecycle tracker and a gate over it). Calling it again
    with the same path on a NEW trader is a restart on the same file.

    ``first_order_id``: a restarted service never re-issues an order id
    (``Trader._floor_order_ids``); the review fake numbers its orders from 1,
    so a restarted trader is told where the sequence goes on. The broker fake
    below is the review harness's own, with only that changed. ``None`` keeps
    the trader's own broker fake (a durable trader allocates ids itself).
    """
    limits = trader.risk_gate.limits
    trading_filter = trader.risk_gate.trading_filter
    trader.order_tracker.close(timeout=2)
    store = EventStore(path)
    trader.event_store = store
    trader.order_tracker = OrderLifecycleTracker(store)
    trader.risk_gate = RiskGate(limits, store)
    trader.risk_gate.trading_filter = trading_filter

    if first_order_id is None:
        return store

    async def place_order(contract, order):
        order.orderId = first_order_id + len(trader.placed)
        trade = Trade(contract, order, _submitted(order))
        trader.placed.append(trade)
        trader.order_tracker.on_trade(trade)
        return rx.of(trade)

    trader.client.subscribe_place_order = AsyncMock(side_effect=place_order)
    return store


def shut_down(trader) -> None:
    trader.order_tracker.close(timeout=2)


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------

async def place(trader, path: str, contract: Contract, action: str, quantity: float, *,
                limit: Optional[float] = None, algo_name: Optional[str] = None):
    """One order through ``path`` at the RPC handler. ``limit=None`` is a
    market order. Returns the handler's ``SuccessFail``."""
    api = TraderServiceApi(trader)
    owner = {} if algo_name is None else {'algo_name': algo_name}
    if path == 'expressive':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await api.place_expressive_order(contract, action, quantity, spec, **owner)
    assert path == 'direct', path
    return await api.place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, **owner)


def placed(trader) -> list:
    """What reached the broker: (conId, action, quantity, order type, limit)."""
    rows = []
    for trade in trader.placed:
        limit = trade.order.lmtPrice
        rows.append((int(trade.contract.conId), str(trade.order.action), float(trade.order.totalQuantity),
                     str(trade.order.orderType), None if limit is None else float(limit)))
    return rows


def submissions(events: Iterable) -> list:
    """The ORDER_SUBMITTED rows of an event list, oldest first."""
    rows = [e for e in events if e.event_type == EventType.ORDER_SUBMITTED]
    return sorted(rows, key=lambda e: (e.timestamp, e.order_id))


def opening_submissions(events: Iterable) -> list:
    return [e for e in submissions(events) if not (e.metadata or {}).get('exit_class')]
