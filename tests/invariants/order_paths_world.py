"""The world the order-path properties run in. Support for the spec files beside
it (``test_direct_gate_moving_position``, ``test_expressive_gate_split``,
``test_gates_both_paths``); it holds no test.

WHAT IS REAL
    Everything that decides: ``TraderServiceApi`` (the RPC handlers), ``Trader``
    with its durable intent journal on a temp database - the branch production
    takes; a Trader without ``duckdb_path`` runs a branch production never
    does -, ``Trader.get_positions`` and every reader built on it, the splitter
    and the exit-class kernel, the real ``TradeExecutioner`` (gates, reduction
    coordination, the placement chokepoint), ``RiskGate``, ``TradingFilter``,
    the order-lifecycle tracker. The Trader is the review harness's
    (``tests/review/test_review_order_contract.py::_coordinated_trader``).

WHAT IS FAKE
    The broker and its account feed, and nothing else. The broker acknowledges
    every order and never fills one. Its answers are deliberately not the unit
    case, because a scaling or identity error is invisible in a world where
    everything is 1:

      * the account's base currency is CAD and the instruments trade in USD at
        1.25, so an amount that is not converted buys a visibly wrong size;
      * bid, ask and last differ (8 / 10 / 9 for the stock), so the wrong side
        of the quote sizes a visibly wrong order;
      * a second instrument shares the stock's ticker: an option on it, with a
        multiplier of 100 and its own conId. A position or a working order in
        one must never count for the other;
      * a second account holds the same instruments, larger, and has working
        orders in them. None of it is ours;
      * three orders are already working at the broker when the order under
        test arrives. They have nothing to do with it and must be left alone.

POSITIONS MOVE
    ``server(held_per_read)`` scripts what the broker reports PER READ: the
    i-th position read sees ``held_per_read[i]``, and the last value from then
    on. Where a caller looks at the position before the server does - the RPC
    gate with ``require_proposal_approval`` on, the emergency close - the first
    read is that caller's and the rest are the server's, taken after the order
    lock, the journal claim and the snapshot wait: the widest window a
    position has to change in.
"""
import asyncio
import datetime as dt
import math
import pathlib
import tempfile
from contextlib import contextmanager
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from hypothesis import strategies as st
from ib_async import Option, Order, OrderStatus, Position, Stock, Trade

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import ExecutionSpec
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits

OTHER_ACCOUNT = 'DU_NOT_OURS'
BASE_PER_USD = 1.25                      # CAD, the account's base currency, per USD
NET_LIQUIDATION = 100_000_000.0          # CAD: no order in this world comes near its 10% position cap
STARTED = dt.datetime(2026, 12, 8, 9, 0)

# conId -> the quote the broker answers with.
QUOTES = {100: dict(bid=8.0, ask=10.0, last=9.0, close=9.5),
          200: dict(bid=1.5, ask=2.5, last=2.0, close=2.25)}


class WorldBroken(Exception):
    """The world itself was disturbed, or an order nobody asked for was sent.
    Deliberately not an AssertionError: a property marked as an expected
    failure must fail for ITS reason, never for one of these."""


def stock():
    return Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ')


def option():
    """Same ticker as the stock, another instrument: 100 shares per contract."""
    return Option('AUDIT', '20271217', 20, 'C', 'SMART', multiplier='100', currency='USD', conId=200)


def multiplier(contract):
    return float(contract.multiplier or 1)


def reducible(action, held):
    """Shares of ``held`` that ``action`` can reduce. Written out here, independently of the
    production splitter: an oracle that asks the code under test cannot fail when it is wrong."""
    return abs(held) if (action == 'SELL' and held > 0) or (action == 'BUY' and held < 0) else 0.0


# Signed positions: flat, whole shares, and fractional ones (down to the smallest float).
positions = st.one_of(
    st.just(0.0),
    st.integers(min_value=-300, max_value=300).map(float),
    st.floats(min_value=-300.0, max_value=300.0, allow_nan=False, allow_infinity=False))

# Order sizes: whole shares and fractional ones.
quantities = st.one_of(
    st.integers(min_value=1, max_value=400).map(float),
    st.floats(min_value=0.01, max_value=1000.0, allow_nan=False, allow_infinity=False))

actions = st.sampled_from(['BUY', 'SELL'])
instruments = st.sampled_from([stock, option])


def _row(account, contract, quantity):
    # As ib_async 3 delivers a position: Decimals.
    return Position(account, contract, Decimal(str(quantity)), Decimal('7'))


def _standing_order(order_id, client_id, account, contract, action, quantity, owner):
    order = Order(orderId=order_id, clientId=client_id, action=action, totalQuantity=quantity, orderType='STP',
                  auxPrice=1.0, account=account, orderRef=owner, tif='GTC')
    return Trade(contract, order, OrderStatus(orderId=order_id, status='Submitted',
                                              filled=Decimal(0), remaining=Decimal(quantity)))


@contextmanager
def server(held_per_read, contract=None, *, elsewhere=0.0):
    """A trading server with every gate open, whose broker reports ``held_per_read[i]`` of
    ``contract`` (the stock unless given) on its i-th position read, and ``elsewhere`` of the
    other instrument throughout."""
    held_in = contract or stock()
    other = option() if held_in.conId == 100 else stock()
    with tempfile.TemporaryDirectory(prefix='mmr-order-paths-') as directory:
        trader = _coordinated_trader(pathlib.Path(directory), held=0)
        trader.startup_time = STARTED                    # every refusal formats it
        del trader.get_positions                         # the fixture's stub: use Trader.get_positions
        broker = trader.client.ib
        trader._positions_synced_ib = broker             # this connection has synced: empty means flat
        trader.position_reads = []

        def report_positions(account=''):
            held = held_per_read[min(len(trader.position_reads), len(held_per_read) - 1)]
            trader.position_reads.append(held)
            rows = [_row(OTHER_ACCOUNT, held_in, 5000), _row(OTHER_ACCOUNT, other, -40)]
            if held:
                rows.append(_row(trader.ib_account, held_in, held))
            if elsewhere:
                rows.append(_row(trader.ib_account, other, elsewhere))
            return [row for row in rows if not account or row.account == account]

        broker.positions = report_positions
        quotes = {conid: SimpleNamespace(contract=stock() if conid == 100 else option(), **quote)
                  for conid, quote in QUOTES.items()}
        broker.tickers = lambda: list(quotes.values())

        async def snapshot(contract, delayed=False):
            # ... which says, at every read, that it was received just now and is live data
            # (tests/quote_support.py): what a Ticker filled by IBKR's ticks says of itself.
            return live_now(quotes[contract.conId])

        trader.client.get_snapshot = snapshot
        broker.accountValues = lambda: [
            SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='CAD',
                            value=str(NET_LIQUIDATION)),
            SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='USD',
                            value=str(BASE_PER_USD)),
            SimpleNamespace(account=OTHER_ACCOUNT, tag='NetLiquidation', currency='USD', value='1'),
            SimpleNamespace(account=OTHER_ACCOUNT, tag='ExchangeRate', currency='USD', value='99'),
        ]
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
            portfolio_value=NET_LIQUIDATION, portfolio_value_evaluable=True)
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': 100.0, 'equityWithLoanAfter': NET_LIQUIDATION})
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        # Already working when the order under test arrives: the other account's stops in the
        # SAME instrument, on both sides, and one of ours in the OTHER instrument.
        trader.placed.extend([
            _standing_order(9001, 99, OTHER_ACCOUNT, held_in, 'SELL', 500, 'global'),
            _standing_order(9002, 99, OTHER_ACCOUNT, held_in, 'BUY', 500, 'global'),
            _standing_order(9003, 7, trader.ib_account, other, 'SELL', 3, 'orb_bystander'),
        ])
        trader.standing = len(trader.placed)
        try:
            yield trader
            _check_undisturbed(trader)
        finally:
            _shut_down(trader)


def _check_undisturbed(trader):
    if any(trade.orderStatus.status != 'Submitted' for trade in trader.placed[:trader.standing]):
        raise WorldBroken('a working order that had nothing to do with this request was touched')
    if trader.client.ib.cancelOrder.called:
        raise WorldBroken('an order was cancelled; nothing in this world competes with the request')
    if any(trade.order.account != trader.ib_account for trade in trader.placed[trader.standing:]):
        raise WorldBroken('an order was sent for an account that is not the pinned one')
    # The in-memory event store compares naive and aware timestamps once the lifecycle
    # tracker has written to it (any cancel or fill); from then on every gate evaluation
    # raises, and a raise reads like a refusal. Nothing here cancels or fills - make sure.
    if any(event.timestamp.tzinfo is not None for event in trader.event_store.events):
        raise WorldBroken('the event store holds a tracker event: later gate verdicts are not to be trusted')


def _shut_down(trader):
    tracker = trader.order_tracker
    try:
        tracker.close(timeout=2)
    finally:
        if getattr(tracker, '_journal', None) is not None:
            tracker._journal.close()
        journal = trader.__dict__.get('_server_order_journal')
        if journal is not None:
            journal.journal.close()
        if getattr(tracker, '_temporary', None) is not None:
            tracker._temporary.cleanup()


def shares_sent(trader, contract, action):
    """Total quantity handed to the broker for ``action`` on ``contract`` - and nothing else may
    have been: no other side, no other instrument."""
    orders = [(trade.contract.conId, trade.order.action, float(trade.order.totalQuantity))
              for trade in trader.placed[trader.standing:]]
    unrequested = [order for order in orders if order[:2] != (contract.conId, action)]
    if unrequested:
        raise WorldBroken(f'orders nobody asked for reached the broker: {unrequested} '
                          f'(the request was {action} on conId {contract.conId})')
    return math.fsum(quantity for _, _, quantity in orders)


def direct(trader, contract, action, quantity, amount=None, limit=None, **more):
    """`mmr buy` / `sell` / `close`: the direct RPC."""
    return asyncio.run(TraderServiceApi(trader).place_order_simple(
        contract, action, equity_amount=amount, quantity=quantity, limit_price=limit,
        market_order=limit is None, **more))


def execution(limit=None):
    """The execution spec as the SDK puts it on the wire."""
    return ExecutionSpec(order_type='MARKET' if limit is None else 'LIMIT', limit_price=limit).to_dict()


def expressive(trader, contract, action, quantity, limit=None, **more):
    """`approve`, the AutoExecutor: the expressive RPC."""
    return asyncio.run(TraderServiceApi(trader).place_expressive_order(
        contract, action, quantity, execution(limit), **more))
