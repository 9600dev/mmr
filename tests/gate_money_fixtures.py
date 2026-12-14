"""Non-unit fixtures for the tests of what the gates value an order at.

The review harness (``tests/review/test_review_order_contract.py``) is the real
``Trader`` / ``TraderServiceApi`` / ``TradeExecutioner`` / ``RiskGate`` over a
fake broker, and it is what these tests run on. Its numbers, though, are all
units: a USD account trading a USD stock (FX rate 1.0), a multiplier of 1, a
quote whose bid, ask, last and close are all 10.00, one account, one
instrument. A scaling error is invisible there: dividing by the FX rate
instead of multiplying, dropping the multiplier and swapping bid for ask all
give the same number.

This module keeps the harness and replaces the numbers:

  * the account's base currency is CAD and one USD is worth 1.40 CAD, read
    from the account rows the production code reads (``$LEDGER-ExchangeRate``),
    so the same rows carry NetLiquidation and the FX rate;
  * every quote has four different prices (bid < last < ask, close apart);
  * positions are read through the real ``Trader.get_positions`` from a broker
    record list that also holds rows of ANOTHER account;
  * a second stock, a stock in an unknown currency and an option (x100) exist
    beside the harness's own stock.

THE OTHER ACCOUNT IS ONE THIS LOGIN MANAGES
    IB reports positions, orders and account values only for accounts the
    login manages, so rows of an account it does not manage cannot occur at a
    broker. Rows of a SECOND MANAGED account can: one login can manage
    several accounts (an advisor or master login does), and that is the case
    the service pins ``ib_account`` for. So ``managedAccounts()`` here
    answers with both, the other one first (as a master account is listed),
    and the pinned account is told apart from "an account of ours" and from
    "the first account of ours":

        ours = the pinned ``ib_account``                       (right)
        ours = any account in ``managedAccounts()``            reads 5,000,000
                                                               shares and a
                                                               USD rate of 77
        ours = ``managedAccounts()[0]``                        reads only the
                                                               other account

    With ``managedAccounts()`` answering the pinned account alone (as this
    fixture did until a review, 2026-12-10) the second reading passed every
    test built on it.

    The account rows are ordered against the reader that forgets the account
    altogether: the other account's NetLiquidation comes FIRST (the gate takes
    the first row it accepts) and its exchange rate LAST (the FX table keeps
    the last row it accepts).

Nothing here decides anything: it is all input.
"""

import datetime as dt
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from ib_async import Option, Order, OrderStatus, Position, Stock, Trade

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader, _stock, _trader
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.portfolio import Portfolio
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.trading_runtime import Trader

OTHER_ACCOUNT = 'DU_SOMEONE_ELSE'
USD_IN_CAD = 1.40
NAN = float('nan')
# The servers here are "started" at one fixed instant (it is only ever printed
# in an error message): nothing in these fixtures reads the wall clock.
STARTED = dt.datetime(2026, 12, 8, 9, 30)


def stock():
    """The harness's own instrument: a USD stock, conId 100."""
    return _stock()


def second_stock():
    """Another USD stock: orders and positions on it must never touch conId 100."""
    return Stock('OTHER', 'SMART', 'USD', conId=101)


def option(multiplier='100'):
    """A USD option on the harness's stock: one contract is 100 shares."""
    return Option('AUDIT', '20261218', 200, 'C', 'SMART',
                  multiplier=multiplier, currency='USD', conId=200)


def base_stock():
    """A stock quoted in the account's base currency (CAD)."""
    return Stock('MAPLE', 'SMART', 'CAD', conId=300)


def orphan_stock():
    """A stock in a currency the account holds no exchange rate for."""
    return Stock('KRONA', 'SMART', 'SEK', conId=400)


def quote(contract, bid=9.90, ask=10.10, last=10.00, close=9.50):
    """A quote-shaped object with four DIFFERENT prices.

    ``ib_async.Ticker`` resets supplied quote fields in ``__post_init__``, so,
    like the review harness, this is a plain record with the four fields the
    production code reads.
    """
    return SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=close)


def dark(contract):
    """No usable price at all: what a snapshot looks like with market data dark."""
    return SimpleNamespace(contract=contract, bid=NAN, ask=NAN, last=None, close=None)


def account_rows(trader, net_liquidation, base='CAD', rates=None):
    """The account values IB reports: NetLiquidation in the base currency and
    one ``$LEDGER-ExchangeRate`` row per foreign currency (value = base units
    per one unit of that currency), plus the same rows for another account
    this login manages, which must never be read.

    The other account's rows stand where a reader that forgets the account
    would take them: its NetLiquidation before the pinned account's (the
    first row accepted is the account's worth), its exchange rate after the
    pinned account's (the last row accepted is the rate)."""
    rates = {'USD': USD_IN_CAD} if rates is None else rates
    rows = [SimpleNamespace(account=OTHER_ACCOUNT, tag='NetLiquidation',
                            currency=base, value='987654321'),
            SimpleNamespace(account=trader.ib_account, tag='NetLiquidation',
                            currency=base, value=str(net_liquidation))]
    rows += [SimpleNamespace(account=trader.ib_account, tag='$LEDGER-ExchangeRate',
                             currency=currency, value=str(rate))
             for currency, rate in rates.items()]
    rows += [SimpleNamespace(account=OTHER_ACCOUNT, tag='$LEDGER-ExchangeRate',
                             currency='USD', value='77.0')]
    return rows


def money_trader(tmp_path=None, *, positions=None, net_liquidation=100_000.0, base='CAD',
                 rates=None, quotes=None, limits=None, other_account_rows=True):
    """The review harness with non-unit money.

    ``tmp_path`` given: the production branch (a durable intent journal beside
    a temporary database, the real reservation reader). Without it: the
    journal-less branch of the plain harness.

    ``positions`` is a list of ``(contract, signed quantity)`` the pinned
    account holds. The broker's record list also carries a large position of
    ANOTHER account in every one of those instruments (and in the harness's
    stock), because a reader that forgets the account is otherwise
    indistinguishable from one that remembers it. That account is one this
    login manages (see the module docstring): "ours" has to mean the pinned
    account, not any account of ours.
    """
    if tmp_path is not None:
        tmp_path.mkdir(parents=True, exist_ok=True)
    trader = _coordinated_trader(tmp_path, held=0) if tmp_path is not None else _trader(held=0)
    trader.startup_time = STARTED
    trader.risk_gate = RiskGate(limits or RiskLimits(), trader.event_store)
    broker = trader.client.ib

    # One source for NetLiquidation and the FX rates: the account rows.
    rows = account_rows(trader, net_liquidation, base, rates)
    broker.accountValues = lambda: rows
    # The login manages two accounts and the pinned one is not the first.
    broker.managedAccounts = lambda: [OTHER_ACCOUNT, trader.ib_account]
    trader.book.get_open_order_count = lambda *_: 0
    # The account PnL feed is I/O; "read, and flat on the day" is its value here.
    trader._read_account_daily_pnl = lambda: (0.0, True)
    trader.gather_risk_inputs = Trader.gather_risk_inputs.__get__(trader)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 100, 'equityWithLoanAfter': net_liquidation})

    # Quotes per instrument, each with four different prices.
    contracts = [stock(), second_stock(), option(), base_stock(), orphan_stock()]
    book = {c.conId: quote(c) for c in contracts}
    book[option().conId] = quote(option(), bid=4.90, ask=5.10, last=5.00, close=4.50)
    book[base_stock().conId] = quote(base_stock(), bid=13.90, ask=14.10, last=14.00, close=13.50)
    for conid, value in (quotes or {}).items():
        book[conid] = value
    trader.quotes = book

    async def snapshot(contract, *args, **kwargs):
        if contract.conId not in book:
            raise RuntimeError(f'no market data for conId {contract.conId}')
        return live_now(book[contract.conId])        # received at this read, live (tests/quote_support.py)

    trader.client.get_snapshot = AsyncMock(side_effect=snapshot)
    broker.tickers = lambda: list(book.values())

    # Positions: the broker's records for every account, read by the real
    # Trader.get_positions (which owns the account filter).
    held = list(positions or [])
    trader.rows = [Position(trader.ib_account, contract, quantity, 10.0)
                   for contract, quantity in held if quantity]
    if other_account_rows:
        instruments = {c.conId: c for c in [stock(), *(contract for contract, _ in held)]}
        for contract in instruments.values():
            trader.rows.append(Position(OTHER_ACCOUNT, contract, 5_000_000.0, 10.0))
    broker.positions = lambda account='': list(trader.rows)
    broker.isConnected = lambda: True
    broker.reqPositionsAsync = AsyncMock(side_effect=lambda: list(trader.rows))
    trader.portfolio = Portfolio()
    trader._positions_synced_ib = broker
    trader.get_positions = Trader.get_positions.__get__(trader)
    return trader


def resting_order(trader, contract, action, quantity, *, account=None, status='Submitted',
                  limit=9.00, order_id=950):
    """A limit order already working at the broker when the test begins, as an
    open-orders answer reports it - for the pinned account, or for the other
    account this login manages (``account=OTHER_ACCOUNT``)."""
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=quantity,
                  orderType='LMT', lmtPrice=limit, account=account or trader.ib_account, tif='GTC')
    trade = Trade(contract, order, OrderStatus(orderId=order_id, status=status,
                                               filled=Decimal(0), remaining=Decimal(quantity)))
    trader.placed.append(trade)
    return trade


async def direct_order(trader, contract, action, quantity, limit=None, *, amount=None,
                       market=None, **kwargs):
    """The direct path, as ``mmr buy`` / ``mmr sell`` reach it: the RPC handler,
    the durable intent, the executioner's gates, the chokepoint. A MARKET order
    without a limit, a LIMIT order with one, unless ``market`` says otherwise."""
    return await TraderServiceApi(trader).place_order_simple(
        contract, action, amount, quantity, limit,
        market_order=(limit is None) if market is None else market, **kwargs)


async def proposal_path_order(trader, contract, action, quantity, limit=None, *,
                              spec=None, **kwargs):
    """The expressive path, as ``approve`` and the AutoExecutor reach it, under
    the same owner name as the direct path so both count in one rate bucket."""
    if spec is None:
        spec = ({'order_type': 'MARKET'} if limit is None
                else {'order_type': 'LIMIT', 'limit_price': limit})
    kwargs.setdefault('algo_name', 'global')
    return await TraderServiceApi(trader).place_expressive_order(
        contract, action, quantity, spec, **kwargs)


ORDER_PATHS = {'direct': direct_order, 'proposal': proposal_path_order}


def close_trader(trader):
    """Stop the lifecycle worker and close the journals a test opened.

    A property builds one trader per example; without this every example
    would leave two threads, two SQLite files and a temporary directory behind.
    """
    tracker = trader.order_tracker
    for release in (
        lambda: tracker.close(timeout=1),
        lambda: tracker._journal is not None and tracker._journal.close(),
        lambda: getattr(trader, '_server_order_journal', None) is not None
        and trader._server_order_journal.journal.close(),
        lambda: tracker._temporary is not None and tracker._temporary.cleanup(),
    ):
        try:
            release()
        except Exception:
            pass


def placed(trader):
    """What reached the broker: (action, quantity, order type, limit price)."""
    return [(t.order.action, float(t.order.totalQuantity), t.order.orderType,
             None if t.order.lmtPrice is None else float(t.order.lmtPrice))
            for t in trader.placed]


def sent(trader):
    """What reached the broker, without prices: (action, quantity)."""
    return [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed]


def submissions(trader):
    """The ORDER_SUBMITTED audit rows, oldest first."""
    return [e for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
