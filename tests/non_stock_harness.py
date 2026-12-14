"""Fixtures shared by the tests of orders on instruments that are not stocks.

An option, a future, an option on a future and a currency pair, each with the
properties that make it different from a share: a multiplier (100 and 50), a
quote currency that is not the account's, a quote whose bid, ask and last all
differ, and no last trade at all for the pair. Each also has NEIGHBOURS -
other instruments that carry its symbol (the underlying beside its option,
another strike, another contract month, another pair with the same base
currency): a book can hold them beside the instrument being ordered.

Nothing here decides anything. The SDK under test is the real ``MMR`` with its
RPC client replaced by the object a test supplies; the server under test is
the review harness's real ``Trader`` (``tests/review/test_review_order_contract.py``:
real gate, splitter, executioner and placement chokepoint over a fake broker).
"""
import asyncio
import atexit
import datetime as dt
import inspect
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Contract, ContractDetails, Forex, Option, Position, Stock

from quote_support import live_at_each_read, live_now
from review.test_review_order_contract import _coordinated_trader, _trader
from trader.data.data_access import SecurityDefinition
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits

ACCOUNT_CURRENCY = 'USD'
# What an account built here is worth when a test states nothing else.
ACCOUNT_VALUE = 100_000
# One GBP is 1.25 USD and one EUR is 1.10 USD in every account built here.
FX_TO_BASE = {'GBP': 1.25, 'EUR': 1.10}


# --------------------------------------------------------------------------
# Instruments
# --------------------------------------------------------------------------

def stock() -> Contract:
    return Stock('AUDIT', 'SMART', 'USD', conId=100)


def option(right: str = 'C', con_id: int = 200, strike: float = 200.0) -> Contract:
    return Option('AUDIT', '20261218', strike, right, 'SMART', multiplier='100', currency='USD', conId=con_id)


def future(con_id: int = 300, multiplier: str = '50') -> Contract:
    return Contract(conId=con_id, symbol='AUDITF', secType='FUT', exchange='CME', currency='USD',
                    multiplier=multiplier, lastTradeDateOrContractMonth='20261218')


def future_option(con_id: int = 400, multiplier: str = '50') -> Contract:
    return Contract(conId=con_id, symbol='AUDITF', secType='FOP', exchange='CME', currency='USD',
                    multiplier=multiplier, lastTradeDateOrContractMonth='20261218', strike=5000.0, right='P')


def pair() -> Contract:
    """EUR.GBP: neither currency is the account's."""
    contract = Forex('EURGBP', conId=12087797)
    assert (contract.symbol, contract.currency, contract.secType, contract.exchange) == (
        'EUR', 'GBP', 'CASH', 'IDEALPRO')
    return contract


INSTRUMENTS = {'STK': stock, 'OPT': option, 'FUT': future, 'FOP': future_option, 'CASH': pair}


def _named_alike() -> dict:
    """symbol -> every instrument of this harness that carries it. A symbol
    is not an identity: only the conId tells these apart."""
    return {
        'AUDIT': [
            stock(),
            Stock('AUDIT', 'LSE', 'GBP', conId=101),                    # the same ticker, listed elsewhere
            option(),
            option(con_id=201, strike=210.0),                           # another strike of the same expiry
        ],
        'AUDITF': [
            future(),
            Contract(conId=301, symbol='AUDITF', secType='FUT', exchange='CME', currency='USD',
                     multiplier='50', lastTradeDateOrContractMonth='20270319'),     # the next contract month
            future_option(),
            Contract(conId=401, symbol='AUDITF', secType='FOP', exchange='CME', currency='USD',
                     multiplier='50', lastTradeDateOrContractMonth='20261218', strike=5100.0, right='P'),
        ],
        'EUR': [
            pair(),
            Forex('EURUSD', conId=12087792),                            # the same base currency, another pair
        ],
    }


def same_name_as(contract: Contract) -> list:
    """Every OTHER instrument that carries ``contract``'s symbol: what an
    account can hold beside it without holding it."""
    return [other for other in _named_alike()[contract.symbol] if other.conId != contract.conId]


# bid, ask, last. A pair has no last trade (IDEALPRO sends none).
QUOTES = {
    'STK': (9.98, 10.02, 10.00),
    'OPT': (0.45, 0.55, 0.50),
    'FUT': (4.90, 5.10, 5.00),
    'FOP': (1.90, 2.10, 2.00),
    'CASH': (0.8599, 0.8601, float('nan')),
}


def multiplier_of(contract: Contract) -> float:
    return float(contract.multiplier) if contract.multiplier else 1.0


def base_per_unit(contract: Contract) -> float:
    """Account-currency value of one unit of the contract's own currency."""
    return 1.0 if contract.currency == ACCOUNT_CURRENCY else FX_TO_BASE[contract.currency]


def definition(min_tick: float = 0.01, **fields) -> SecurityDefinition:
    """What trader_service answers a resolution with for ``Contract(**fields)``."""
    return SecurityDefinition.from_contract_details(
        ContractDetails(contract=Contract(**fields), minTick=min_tick))


# --------------------------------------------------------------------------
# The SDK over a test-supplied RPC
# --------------------------------------------------------------------------

def sdk_over(rpc) -> MMR:
    """The real SDK; every ``self._rpc.rpc(...)`` call lands on ``rpc``."""
    sdk = MMR.__new__(MMR)
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: rpc)
    sdk._contract_map = {}
    sdk._position_map = {}
    sdk._contract_by_conid = {}
    sdk._ambiguous_symbols = set()
    return sdk


def as_sent(call_args, call_kwargs) -> dict:
    """An RPC call's arguments by the SERVER's parameter names, whichever way
    the SDK spelt them (positional or keyword)."""
    signature = inspect.signature(TraderServiceApi.place_order_simple)
    bound = signature.bind(None, *call_args, **call_kwargs)
    bound.apply_defaults()
    arguments = dict(bound.arguments)
    arguments.pop('self')
    return arguments


class OptionDesk:
    """A trader_service that answers option resolutions with ``rows`` and
    records every resolution request and every order it is handed."""

    def __init__(self, rows, reply=None):
        self.rows = list(rows)
        self.asked: list = []
        self.orders: list = []
        self.reply = reply

    def resolve_contract(self, contract):
        self.asked.append(contract)
        return list(self.rows)

    def place_order_simple(self, *args, **kwargs):
        from trader.common.reactivex import SuccessFail
        self.orders.append(as_sent(args, kwargs))
        return self.reply if self.reply is not None else SuccessFail.success()


class ListingDesk:
    """A trader_service whose local catalogue is ``local`` and whose IB knows
    the listings in ``ib``. It answers the two resolution RPCs the way the
    real ones do for the questions these tests ask - an int is a conId, text
    is a ticker, and a contract's stated fields are requirements - and records
    every question and every order."""

    def __init__(self, ib=(), local=(), reply=None):
        self.ib = list(ib)
        self.local = list(local)
        self.asked_local: list = []
        self.asked_ib: list = []
        self.orders: list = []
        self.reply = reply

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        self.asked_local.append((symbol, exchange, universe, sec_type))
        if type(symbol) is int:
            return [row for row in self.local if row.conId == symbol][:1]
        return [row for row in self.local
                if row.symbol == symbol and (not sec_type or row.secType == sec_type)
                and (not exchange or exchange in (row.exchange, row.primaryExchange))]

    def resolve_contract(self, contract):
        self.asked_ib.append(contract)

        def answers(row):
            if contract.conId:
                return row.conId == contract.conId
            return ((not contract.symbol or row.symbol == contract.symbol)
                    and (not contract.secType or row.secType == contract.secType)
                    and (not contract.currency or row.currency == contract.currency)
                    and (not contract.exchange or contract.exchange in (row.exchange, row.primaryExchange)))

        return [row for row in self.ib if answers(row)]

    def place_order_simple(self, *args, **kwargs):
        from trader.common.reactivex import SuccessFail
        self.orders.append(as_sent(args, kwargs))
        return self.reply if self.reply is not None else SuccessFail.success()


# --------------------------------------------------------------------------
# The server: the review harness's real Trader
# --------------------------------------------------------------------------

# Every Trader built here, until it is retired. The review harness's Trader
# owns an order tracker that runs two daemon threads and holds a SQLite
# journal open until it is closed; a table of 1,300 orders would otherwise
# leave 2,600 threads and as many open files behind in the test process.
_OPEN: list = []


def retire(trader) -> None:
    """Stop a Trader's order tracker and remove its scratch journal. The audit
    outbox is not waited for - the test has already read what it needs - so
    this costs well under a millisecond. Safe to call twice."""
    if trader in _OPEN:
        _OPEN.remove(trader)
    tracker = getattr(trader, 'order_tracker', None)
    if tracker is None:
        return
    tracker.close(timeout=0.0)                      # signal both threads; do not flush
    for thread in (getattr(tracker, '_worker', None), getattr(tracker, '_delivery_worker', None)):
        if thread is not None:
            thread.join(1.0)                        # they leave their loops as soon as they are signalled
    scratch = getattr(tracker, '_temporary', None)
    if scratch is not None:
        scratch.cleanup()                           # otherwise: a ResourceWarning whenever it is collected


@pytest.fixture(autouse=True)
def retire_traders():
    """Import this name into a test module to retire, after each of its
    tests, every Trader the test built through this harness."""
    yield
    while _OPEN:
        retire(_OPEN[-1])


@pytest.fixture(autouse=True)
def one_calendar_day(monkeypatch):
    """Import this name into a test module that counts orders "today": every
    order of a test then falls on the calendar day the test started on,
    whatever the clock does meanwhile.

    The daily turnover cap sums the opening orders recorded since local
    midnight (``RiskGate._daily_open_notional`` asks ``date.today()`` each time
    it is consulted). A test that sends a sequence of orders under such a cap
    would otherwise pass or fail by the wall clock: started a few
    milliseconds before midnight, its first order is yesterday's by the time
    the second is judged, and the cap has a fresh budget.

    Only the gate's reading of the DATE is held still. Times of day, the
    stamps on the recorded orders and the one-hour window of the order-rate
    check are the real clock's.
    """
    import trader.trading.risk_gate as risk_gate
    started_on = dt.date.today()

    class _TheDayTheTestStarted(dt.date):
        @classmethod
        def today(cls):
            return started_on

    class _Clock:
        """The ``datetime`` module as the gate sees it, with that one answer replaced."""
        date = _TheDayTheTestStarted

        def __getattr__(self, name):
            return getattr(dt, name)

    monkeypatch.setattr(risk_gate, 'dt', _Clock())


def _instrumented(trader, contract: Contract, held: float, portfolio_value: float, quote, beside=()):
    """Point a review-harness Trader at ``contract``: the broker position, the
    quote, the account's value and FX rates, and a margin preview that passes.

    ``beside`` is what else the account holds: ``(contract, signed quantity)``
    or ``(contract, signed quantity, (bid, ask, last))`` for each other
    instrument. Each has its own position and its own quote - seven times its
    type's usual price unless one is given, so a price read from the wrong
    instrument is never a plausible one - and is listed BEFORE the instrument
    being ordered wherever the broker lists things.

    ``startup_time`` is set because every direct-path refusal is built by
    ``trader_exception()``, which reads it: without it a refusal surfaces as
    an AttributeError and a test that only expects "nothing was placed" passes
    for the wrong reason.
    """
    _OPEN.append(trader)
    trader.startup_time = dt.datetime(2026, 12, 8)
    trader.contracts = {int(contract.conId): contract}
    # What the broker holds, by conId. A test changes it to change the position.
    trader.held = {}
    elsewhere = []
    for other, quantity, *own_quote in beside:
        assert int(other.conId) != int(contract.conId), 'a neighbour is another instrument'
        trader.contracts[int(other.conId)] = other
        if quantity:
            trader.held[int(other.conId)] = float(quantity)
        o_bid, o_ask, o_last = own_quote[0] if own_quote else (price * 7 for price in QUOTES[other.secType])
        elsewhere.append(SimpleNamespace(contract=other, bid=o_bid, ask=o_ask, last=o_last, close=o_last))
    if held:
        trader.held[int(contract.conId)] = float(held)
    trader.get_positions = lambda: [
        Position(trader.ib_account, trader.contracts[con_id], quantity, 1.0)
        for con_id, quantity in trader.held.items() if quantity]
    bid, ask, last = quote if quote is not None else QUOTES[contract.secType]
    ticker = SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last)
    trader.client.ib.tickers = lambda: [*elsewhere, ticker]
    if elsewhere:
        quoted = {int(each.contract.conId): each for each in (*elsewhere, ticker)}

        async def snapshot(asked, *args, **kwargs):
            con_id = int(getattr(asked, 'conId', 0) or 0)
            if con_id not in quoted:
                raise RuntimeError(f'no market data for conId {con_id}')
            return live_now(quoted[con_id])

        trader.client.get_snapshot = AsyncMock(side_effect=snapshot)
    else:
        trader.client.get_snapshot = live_at_each_read(AsyncMock(return_value=ticker))
    trader.client.ib.accountValues = lambda: [
        SimpleNamespace(tag='NetLiquidation', currency=ACCOUNT_CURRENCY, account=trader.ib_account,
                        value=str(portfolio_value)),
        *[SimpleNamespace(tag='ExchangeRate', currency=currency, account=trader.ib_account, value=str(rate))
          for currency, rate in FX_TO_BASE.items()]]
    trader.gather_risk_inputs = lambda: RiskInputs(
        open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
        portfolio_value=portfolio_value, portfolio_value_evaluable=True)
    # 1% of the account as initial margin: inside the leverage limit and the
    # cushion whatever the account's size.
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': portfolio_value * 0.01, 'equityWithLoanAfter': portfolio_value})
    return trader


def started_trader(contract: Contract = None, held: float = 0, gate_enabled: bool = True,
                   portfolio_value: float = ACCOUNT_VALUE, quote=None, beside=()):
    """The review harness's Trader (no durable journal), holding ``held`` of
    ``contract`` and quoting it at ``quote`` (bid, ask, last); ``beside`` is
    what else the account holds (see ``_instrumented``)."""
    contract = contract if contract is not None else stock()
    trader = _trader(held=0, gate_enabled=gate_enabled, portfolio_value=portfolio_value)
    return _instrumented(trader, contract, held, portfolio_value, quote, beside)


def coordinated_trader(tmp_path, contract: Contract = None, held: float = 0, gate_enabled: bool = False,
                       portfolio_value: float = ACCOUNT_VALUE, quote=None, beside=()):
    """The review harness's Trader WITH its durable intent journal and real
    reservation reader - the branch production takes, and the one an order
    that carries a client intent id needs."""
    contract = contract if contract is not None else stock()
    trader = _coordinated_trader(tmp_path, held=0)
    if gate_enabled:
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    return _instrumented(trader, contract, held, portfolio_value, quote, beside)


# --------------------------------------------------------------------------
# Gate states: one thing wrong with the account, the order or the policy
# --------------------------------------------------------------------------

def floor_value(contract: Contract, quantity: float, limit: float = None) -> float:
    """The LOWEST account-currency value either order path can put on an
    opening order for ``quantity`` of ``contract`` at this harness's quote: at
    the bid, or at the client's limit when that is lower still."""
    bid = QUOTES[contract.secType][0]
    price = bid if limit is None else min(bid, limit)
    return quantity * price * multiplier_of(contract) * base_per_unit(contract)


def _risk_inputs(trader, **changes):
    current = trader.gather_risk_inputs()
    fields = dict(open_order_count=current.open_order_count, daily_pnl=current.daily_pnl,
                  daily_pnl_evaluable=current.daily_pnl_evaluable, portfolio_value=current.portfolio_value,
                  portfolio_value_evaluable=current.portfolio_value_evaluable)
    fields.update(changes)
    trader.gather_risk_inputs = lambda: RiskInputs(**fields)


def _no_gate(trader, contract, value):
    trader.risk_gate = None


def _filter_denies_the_type(trader, contract, value):
    from trader.trading.trading_filter import TradingFilter
    trader.risk_gate.trading_filter = TradingFilter(deny_sec_types=[contract.secType])


def _preview_raises(trader, contract, value):
    trader.check_order_margin = AsyncMock(side_effect=RuntimeError('whatIf failed'))


def _preview_empty(trader, contract, value):
    trader.check_order_margin = AsyncMock(return_value={})


def _preview_over_leverage(trader, contract, value):
    account = trader.gather_risk_inputs().portfolio_value
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': account * 2.5, 'equityWithLoanAfter': account})


def _preview_under_cushion(trader, contract, value):
    account = trader.gather_risk_inputs().portfolio_value
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': account * 0.95, 'equityWithLoanAfter': account})


def _account_value_unreadable(trader, contract, value):
    _risk_inputs(trader, portfolio_value=0.0, portfolio_value_evaluable=False)


def _daily_pnl_unreadable(trader, contract, value):
    _risk_inputs(trader, daily_pnl_evaluable=False)


def _no_quote(trader, contract, value):
    trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('no market data'))
    trader.client.ib.tickers = lambda: []


def _size_cap_exceeded(trader, contract, value):
    account = trader.gather_risk_inputs().portfolio_value
    trader.risk_gate.limits.max_position_size_pct = (value / account) / 2


def _daily_loss_limit_hit(trader, contract, value):
    _risk_inputs(trader, daily_pnl=-(trader.risk_gate.limits.max_daily_loss + 1.0))


def _open_order_limit_hit(trader, contract, value):
    _risk_inputs(trader, open_order_count=trader.risk_gate.limits.max_open_orders)


def _turnover_cap_spent(trader, contract, value):
    trader.risk_gate.limits.max_daily_open_notional = value / 2


def _tier_without_the_key(trader, contract, value):
    trader.approver_required_above_usd = value / 2          # the account's currency is USD
    trader.approver_key = 'held-by-the-approver-only'


def _approval_required(trader, contract, value):
    trader.require_proposal_approval = True


# name -> setup(trader, contract, lowest value of the order). Each makes ONE
# check refuse an opening order in a stock; what it does to an order in
# another security type is what the tests state.
GATE_STATES = {
    'no risk gate object': _no_gate,
    'trading filter denies the type': _filter_denies_the_type,
    'margin preview raises': _preview_raises,
    'margin preview is empty': _preview_empty,
    'margin preview over the leverage limit': _preview_over_leverage,
    'margin preview under the cushion': _preview_under_cushion,
    'account value unreadable': _account_value_unreadable,
    'daily PnL unreadable': _daily_pnl_unreadable,
    'no quote': _no_quote,
    'size cap exceeded': _size_cap_exceeded,
    'daily loss limit hit': _daily_loss_limit_hit,
    'open-order limit hit': _open_order_limit_hit,
    'daily turnover cap spent': _turnover_cap_spent,
    'approver tier above the threshold, no key': _tier_without_the_key,
    'proposal approval required': _approval_required,
}


def placed_orders(trader) -> list:
    """(action, quantity, order type) of every order the fake broker was sent."""
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
            for trade in trader.placed]


def limits_at_the_broker(trader) -> list:
    """The limit price of every LIMIT order the fake broker was sent, as the
    broker received it - which is not necessarily the price the client gave:
    the server builds the order."""
    return [float(trade.order.lmtPrice) for trade in trader.placed if trade.order.orderType == 'LMT']


def broker_drops_the_first_order(trader) -> list:
    """Make the fake broker lose the FIRST order it is handed - the link drops
    under it and no receipt comes back - and take every later one as usual.
    Returns the list that records, in order, (action, quantity, order type)
    of every order the broker is handed, whether or not it takes it: what was
    SENT, where ``placed_orders`` is what arrived."""
    take = trader.client.subscribe_place_order.side_effect
    handed: list = []

    async def place(contract, order):
        handed.append((order.action, float(order.totalQuantity), order.orderType))
        if len(handed) == 1:
            raise ConnectionError('socket closed')
        return await take(contract, order)

    trader.client.subscribe_place_order.side_effect = place
    return handed


async def send(trader, path: str, contract: Contract, action: str, quantity: float,
               limit: float = None, **kwargs):
    """One order through the RPC handler, on the direct or the expressive path."""
    api = TraderServiceApi(trader)
    if path == 'direct':
        return await api.place_order_simple(contract, action, None, quantity, limit, limit is None, 0.0, **kwargs)
    spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
    return await api.place_expressive_order(contract, action, quantity, spec, **kwargs)


_LOOP = None


def run(coroutine):
    """Run one coroutine to completion on this module's own event loop.

    One loop for the whole run, not ``asyncio.run`` per call: the order path
    hands its audit writes to the loop's default thread pool, and closing a
    loop joins that pool - about 15 ms per order, which is most of the cost of
    a table of 1,300 of them. Each Trader carries its own order lock, so
    sharing the loop shares nothing between tests.
    """
    global _LOOP
    if _LOOP is None or _LOOP.is_closed():
        _LOOP = asyncio.new_event_loop()
        atexit.register(_LOOP.close)
    return _LOOP.run_until_complete(coroutine)


__all__ = [
    'ACCOUNT_CURRENCY', 'ACCOUNT_VALUE', 'FX_TO_BASE', 'GATE_STATES', 'INSTRUMENTS', 'QUOTES', 'ListingDesk',
    'OptionDesk',
    'as_sent', 'base_per_unit', 'broker_drops_the_first_order', 'coordinated_trader', 'definition', 'floor_value',
    'future', 'future_option', 'limits_at_the_broker', 'multiplier_of', 'one_calendar_day', 'option', 'pair',
    'placed_orders', 'retire', 'retire_traders', 'run', 'same_name_as', 'sdk_over', 'send', 'started_trader',
    'stock',
]
