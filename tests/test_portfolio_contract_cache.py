"""What `portfolio()` remembers about each position is what `close` trades.

``MMR.portfolio()`` caches one Contract per position, by its display key and
by its conId, and ``close_position`` / ``buy`` / ``sell`` / ``protect`` build
orders from that cache instead of resolving again. Every test that used those
caches seeded them by hand, so nothing read what ``portfolio()`` itself
stores: the cached contract could lose its conId, its currency, its multiplier
or its security type - and either cache write could be removed - without a
failing test. A close built from such a contract is an order on another
instrument, or a 100-lot option valued as one share.

The book here is mixed on purpose: a stock, a SHORT option on that same
stock, a future, and two currency pairs with the same base currency. The
summaries cross the real wire encoding before the SDK reads them, so they
arrive in the shape production sees (a plain list around a Contract).
"""
import pytest
from ib_async import Contract

from non_stock_harness import as_sent, definition, sdk_over
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary
from trader.messaging.clientserver import pack, unpack
from trader.sdk import MMR

STOCK = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='NASDAQ', currency='USD', localSymbol='AAPL')
SHORT_CALL = Contract(secType='OPT', conId=999, symbol='AAPL', lastTradeDateOrContractMonth='20260320',
                      strike=250.0, right='C', multiplier='100', exchange='CBOE', currency='USD',
                      localSymbol='AAPL  260320C00250000')
FUTURE = Contract(secType='FUT', conId=495512563, symbol='ES', lastTradeDateOrContractMonth='20261218',
                  multiplier='50', exchange='CME', currency='USD', localSymbol='ESZ6')
EURGBP = Contract(secType='CASH', conId=12087797, symbol='EUR', exchange='IDEALPRO', currency='GBP',
                  localSymbol='EUR.GBP')
EURUSD = Contract(secType='CASH', conId=12087792, symbol='EUR', exchange='IDEALPRO', currency='USD',
                  localSymbol='EUR.USD')

# contract, position (the option and one pair are SHORT), mark, average cost
BOOK = [
    (STOCK, 100.0, 250.0, 200.0),
    (SHORT_CALL, -2.0, 5.10, 512.0),
    (FUTURE, 1.0, 5001.25, 250_000.0),
    (EURGBP, 20_000.0, 0.86, 0.85),
    (EURUSD, -5_000.0, 1.085, 1.09),
]
KEYS = ['AAPL', 'AAPL  260320C00250000', 'ESZ6', 'EUR.GBP', 'EUR.USD']


class _Service:
    def __init__(self):
        self.orders: list = []
        self.resolutions: list = []

    def get_portfolio_summary(self):
        rows = [PortfolioSummary(contract, position, mark, position * mark * float(contract.multiplier or 1),
                                 cost, 1.0, 0.0, 'DU_BOOK', float(index))
                for index, (contract, position, mark, cost) in enumerate(BOOK)]
        return unpack(pack(rows))                 # as the SDK receives it

    def list_strategy_holdings(self, conid=None):
        return []                                 # no strategy owns any of it

    def resolve_symbol(self, *args, **kwargs):
        self.resolutions.append(('local', args, kwargs))
        return []

    def resolve_contract(self, contract):
        self.resolutions.append(('ib', contract))
        return []

    def place_order_simple(self, *args, **kwargs):
        self.orders.append(as_sent(args, kwargs))
        return SuccessFail.success()


@pytest.fixture
def book():
    service = _Service()
    sdk = sdk_over(service)
    frame = sdk.portfolio()
    return sdk, service, frame


def _identity(contract):
    return (contract.conId, contract.secType, contract.currency, contract.multiplier, contract.exchange)


# --------------------------------------------------------------------------
# The rows and their keys
# --------------------------------------------------------------------------

def test_every_position_has_its_own_row_under_its_own_name(book):
    _, _, frame = book
    rows = {row['symbol']: (int(row['conId']), row['position'], row['currency']) for _, row in frame.iterrows()}
    assert rows == {key: (contract.conId, position, contract.currency)
                    for key, (contract, position, _mark, _cost) in zip(KEYS, BOOK)}
    # a stock and an option on it, two pairs with one base currency: five names, not three
    assert len(set(frame['symbol'])) == len(BOOK)


# --------------------------------------------------------------------------
# What is cached for each position
# --------------------------------------------------------------------------

@pytest.mark.parametrize('key, held', list(zip(KEYS, BOOK)), ids=KEYS)
def test_the_contract_cached_for_a_position_is_that_position_s_own(book, key, held):
    sdk, _, _ = book
    contract = held[0]
    by_name, by_conid = sdk._contract_map[key], sdk._contract_by_conid[contract.conId]
    assert _identity(by_name) == _identity(contract)
    assert _identity(by_conid) == _identity(contract)
    assert by_name.symbol == by_conid.symbol == contract.symbol


def test_nothing_else_is_cached(book):
    sdk, _, _ = book
    assert sorted(sdk._contract_map) == sorted(KEYS)
    assert sorted(sdk._contract_by_conid) == sorted(contract.conId for contract, *_ in BOOK)
    assert sdk._ambiguous_symbols == set()


# --------------------------------------------------------------------------
# What `close` reads back
# --------------------------------------------------------------------------

@pytest.mark.parametrize('key, held', list(zip(KEYS, BOOK)), ids=KEYS)
def test_closing_a_position_by_name_orders_its_own_contract_on_the_closing_side(book, key, held):
    sdk, service, _ = book
    contract, position, _mark, _cost = held

    result = sdk.close_position(key)

    assert result.is_success(), result.error
    order, = service.orders
    assert _identity(order['contract']) == _identity(contract)
    assert order['action'] == ('SELL' if position > 0 else 'BUY')        # a short is closed by buying
    assert (order['quantity'], order['equity_amount']) == (abs(position), None)
    assert (order['market_order'], order['limit_price']) == (True, None)
    assert service.resolutions == [], 'the cached contract is used; nothing is resolved again'


@pytest.mark.parametrize('key, held', list(zip(KEYS, BOOK)), ids=KEYS)
def test_closing_a_position_by_conid_orders_that_contract_whatever_its_type(book, key, held):
    sdk, service, _ = book
    contract, position, _mark, _cost = held

    result = sdk.close_position('', con_id=contract.conId)

    assert result.is_success(), result.error
    order, = service.orders
    assert _identity(order['contract']) == _identity(contract)
    assert (order['action'], order['quantity']) == ('SELL' if position > 0 else 'BUY', abs(position))
    assert service.resolutions == []


def test_a_partial_close_of_the_short_option_buys_back_only_what_was_asked(book):
    sdk, service, _ = book
    assert sdk.close_position('AAPL  260320C00250000', quantity=1).is_success()
    order, = service.orders
    assert (order['contract'].conId, order['action'], order['quantity']) == (999, 'BUY', 1)


# --------------------------------------------------------------------------
# A typed order and the cache: only for the type that was asked for
# --------------------------------------------------------------------------

AAPL_STOCK = dict(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', primaryExchange='NASDAQ',
                  currency='USD')


class _Catalogue(_Service):
    """Knows AAPL the stock; the option is known only from the cache."""

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        self.resolutions.append(('local', symbol, sec_type))
        return [definition(**AAPL_STOCK)] if (symbol, sec_type) == ('AAPL', 'STK') else []


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_a_cached_option_is_never_traded_when_the_stock_was_asked_for(side, action):
    """An option reported with no local symbol is cached under its
    underlying's ticker. `mmr buy AAPL` means the stock."""
    service = _Catalogue()
    sdk = sdk_over(service)
    sdk._contract_map = {'AAPL': SHORT_CALL}

    assert getattr(sdk, side)('AAPL', quantity=1, market=True).is_success()

    order, = service.orders
    assert (order['contract'].conId, order['contract'].secType) == (265598, 'STK')
    assert order['action'] == action


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_today_a_typed_option_order_trades_whichever_option_is_cached_under_the_ticker(side, action):
    """Pin of today's behaviour, by name - not a statement of what is right.
    `buy AAPL --sectype OPT` has no words for an expiry, a strike or a right,
    so "the option" is whichever option the cache holds under the
    underlying's ticker: nothing is resolved and nothing is compared. Every
    option on one underlying shares that key (the register's G54, read for
    non-stocks in correction 20); the portfolio cache escapes the collision
    only when IB reports a local symbol. What the test does protect: the
    order goes out on the cached contract with all of its fields, on the
    side that was typed."""
    service = _Catalogue()
    sdk = sdk_over(service)
    sdk._contract_map = {'AAPL': SHORT_CALL}

    assert getattr(sdk, side)('AAPL', quantity=1, market=True, sec_type='OPT').is_success()

    order, = service.orders
    assert _identity(order['contract']) == _identity(SHORT_CALL)
    assert order['action'] == action
    assert service.resolutions == []


# --------------------------------------------------------------------------
# The same fields from the other encoding of a contract
# --------------------------------------------------------------------------

@pytest.mark.parametrize('contract', [held[0] for held in BOOK], ids=KEYS)
def test_a_contract_that_arrives_as_a_mapping_is_cached_with_the_same_fields(contract):
    as_mapping = dict(conId=contract.conId, symbol=contract.symbol, secType=contract.secType,
                      exchange=contract.exchange, primaryExchange=contract.primaryExchange,
                      currency=contract.currency, multiplier=contract.multiplier,
                      localSymbol=contract.localSymbol)
    cached = MMR._to_contract(as_mapping)
    assert _identity(cached) == _identity(contract)
    assert cached.symbol == contract.symbol
    assert MMR._extract_contract(as_mapping) == MMR._extract_contract(contract)
    assert MMR._extract_contract(contract)['symbol'] == contract.localSymbol
