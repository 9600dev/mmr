"""A real SDK and a real CLI dispatcher over a recording trader_service.

What an operator types becomes an order in three steps: the CLI parses it,
``trader.sdk.MMR`` turns it into RPC arguments, and trader_service acts on
them. The tests that use this module assert on the middle of that path: the
side, size, price, listing and currency conversion that REACH the RPC.

Nothing here is a stand-in for the code under test. ``MMR`` and
``trader.mmr_cli.dispatch`` are the production objects; the catalogue lookup
is production's ``UniverseAccessor.resolve_symbol`` over an in-memory
catalogue; every RPC call is bound against the real ``TraderServiceApi``
signature (a call the server would reject with a ``TypeError`` fails here the
same way) and recorded under the SERVER's parameter names. What is replaced is
the far side of the RPC: ``Desk`` answers as a trader_service would, from a
book the test wrote down.

The fixtures are deliberately not unit: a CAD-base account, three foreign
currencies at rates of 1.40, 0.90 and 0.0095, an option with a multiplier of
100, a ticker that is a number, short positions, and one ticker (BHP) held as
two different listings.

A book has two reads, as the server has: the portfolio summary and the
positions. They are answered from the same holdings and need not list the
same ones (``Holding.in_summary``): IB reports a holding as a position and,
on another feed, as the portfolio item that values it, the two do not
arrive together, and `mmr close` looks in the positions when the summary has
no row for what was typed.
"""
from __future__ import annotations

import asyncio
import contextlib
import inspect
import re
import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from ib_async import ContractDetails
from ib_async.contract import Contract
from ib_async.objects import Position

from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary, SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR

ACCOUNT = 'DU_COMMANDS'
BASE_CURRENCY = 'CAD'

# RPC methods that can put an order at the broker, change one or cancel one.
ORDER_PLACING = ('place_order_simple', 'place_expressive_order', 'place_standalone_order',
                 'resize_position', 'emergency_close_position')
ORDER_CHANGING = ORDER_PLACING + ('cancel_order', 'cancel_all', 'close_strategy_holding')


# --------------------------------------------------------------------------- listings

@dataclass(frozen=True)
class Listing:
    """One instrument as the local catalogue and the broker know it."""
    con_id: int
    symbol: str
    exchange: str               # the route stored in the catalogue
    primary_exchange: str       # the listing venue
    currency: str
    sec_type: str = 'STK'
    multiplier: str = ''
    valid_exchanges: str = 'SMART'
    local_symbol: str = ''      # how a position row names it; the ticker when blank

    def definition(self) -> SecurityDefinition:
        contract = Contract(conId=self.con_id, symbol=self.symbol, secType=self.sec_type,
                            exchange=self.exchange, primaryExchange=self.primary_exchange,
                            currency=self.currency, multiplier=self.multiplier)
        return SecurityDefinition.from_contract_details(ContractDetails(
            contract=contract, validExchanges=self.valid_exchanges, longName=f'{self.symbol} listing'))

    def held_contract(self) -> Contract:
        """The contract a position row carries (what ``ib.portfolio()`` reports)."""
        return Contract(conId=self.con_id, symbol=self.symbol, localSymbol=self.local_symbol or self.symbol,
                        secType=self.sec_type, exchange=self.exchange,
                        primaryExchange=self.primary_exchange, currency=self.currency,
                        multiplier=self.multiplier)


AMD = Listing(4391, 'AMD', 'SMART', 'NASDAQ', 'USD')
SHOP = Listing(100003, 'SHOP', 'SMART', 'TSE', 'CAD')
# One ticker, two instruments: the Australian listing and its New York ADR.
BHP_ASX = Listing(4036812, 'BHP', 'ASX', 'ASX', 'AUD', valid_exchanges='SMART,ASX')
BHP_ADR = Listing(4165466, 'BHP', 'SMART', 'NYSE', 'USD')
# A derivative: one contract is 100 shares.
AMD_CALL = Listing(700001, 'AMD', 'SMART', '', 'USD', sec_type='OPT', multiplier='100',
                   local_symbol='AMD   270115C00200000')

# A Tokyo listing: the ticker is a number, and one yen is a small fraction of a
# base-currency unit.
TOYOTA = Listing(27270915, '7203', 'TSEJ', 'TSEJ', 'JPY', valid_exchanges='SMART,TSEJ')

LISTINGS = (AMD, SHOP, BHP_ASX, BHP_ADR, AMD_CALL, TOYOTA)

# A contract for difference on AMD: not the stock, and - unlike the option - a
# position row that carries the bare ticker (the fixture's choice; what IB puts
# in a share CFD's localSymbol was not checked against a gateway). What matters
# is the case itself: a holding that is not the stock, shown under the stock's
# name in every table and filed under it in the SDK's symbol-keyed cache.
# Deliberately NOT in ``LISTINGS``: held beside the stock it would make "AMD"
# two positions, which is BHP's job. A test that wants it says so:
# ``Desk(holdings=[...], listings=LISTINGS + (AMD_CFD,))``.
AMD_CFD = Listing(800002, 'AMD', 'SMART', '', 'USD', sec_type='CFD')

# A currency pair, as IBKR's position rows name it. In no universe: what it is is asked of IBKR.
AUDUSD = Listing(14433401, 'AUD', 'IDEALPRO', '', 'USD', sec_type='CASH', local_symbol='AUD.USD')

# Base currency per unit of local currency (base -> 1.0). None of them is 1
# except the base itself, so a conversion that is skipped, inverted or applied
# twice changes every number below.
FX_RATES = {'CAD': 1.0, 'USD': 1.40, 'AUD': 0.90, 'JPY': 0.0095}


@dataclass
class Holding:
    listing: Listing
    position: float
    price: float
    daily_pnl: float = 0.0
    account: str = ACCOUNT
    # IB reports a holding on two feeds: as a position (size and cost) and as a
    # portfolio item (the same with a price, a value and P&L). The server's
    # positions read answers from the first, its portfolio summary from the
    # second. False is the state in between - the position has been reported
    # and the portfolio item has not: the positions read lists the holding and
    # the portfolio summary does not.
    in_summary: bool = True
    # The other two P&L columns of the portfolio table. Zero unless a test
    # says otherwise - which a test about the ORDER of the table's rows has
    # to: a column that is the same for every row cannot tell a table sorted
    # by it from one that is not sorted at all.
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0
    # What a unit of the position cost; the price it is at now, unless a test
    # says otherwise. For the same reason: both tables show the cost, and the
    # portfolio table the return it makes with the price, and with a cost
    # equal to the price that return is nothing for every row.
    avg_cost: Optional[float] = None

    @property
    def market_value(self) -> float:
        multiplier = float(self.listing.multiplier or 1)
        return self.position * self.price * multiplier

    @property
    def cost(self) -> float:
        return self.price if self.avg_cost is None else self.avg_cost

    def summary(self) -> PortfolioSummary:
        return PortfolioSummary(
            contract=self.listing.held_contract(), position=self.position, marketPrice=self.price,
            marketValue=self.market_value, averageCost=self.cost, unrealizedPNL=self.unrealized_pnl,
            realizedPNL=self.realized_pnl, account=self.account, dailyPNL=self.daily_pnl)


# --------------------------------------------------------------------------- the far side of the RPC

class _MemoryLibrary:
    """The object store behind ``UniverseAccessor``, without a database file."""

    def __init__(self, universes):
        self._universes = {universe.name: universe for universe in universes}

    def list_symbols(self):
        return list(self._universes)

    def read(self, name):
        return self._universes.get(name)


def catalogue(listings=LISTINGS) -> UniverseAccessor:
    """Production's universe resolver over an in-memory catalogue."""
    accessor = object.__new__(UniverseAccessor)
    accessor.duckdb_path = ''
    accessor.universe_library = 'Universes'
    accessor.library = _MemoryLibrary([Universe('commands', [l.definition() for l in listings])])
    accessor.sorted_names = ['LSE', 'ASX', 'NYSE', 'NASDAQ']
    accessor.sorted_types = ['STK', 'OPT', 'FUT', 'EFT']
    accessor._resolver_cache = {}
    accessor._resolver_lock = threading.RLock()
    accessor._resolver_changes = 0
    accessor._writer_lock = threading.RLock()
    return accessor


@dataclass
class Call:
    method: str
    arguments: dict

    def __getitem__(self, name):
        return self.arguments[name]

    @property
    def con_id(self) -> Optional[int]:
        contract = self.arguments.get('contract')
        return None if contract is None else int(contract.conId)


@dataclass
class Desk:
    """A trader_service as the SDK sees it: a book, a catalogue, FX rates.

    Order-placing calls are answered with a submission receipt and recorded;
    nothing is simulated beyond the reply. Any attribute can be replaced on an
    instance to script a different answer.
    """
    holdings: list = field(default_factory=list)
    fx_rates: dict = field(default_factory=lambda: dict(FX_RATES))
    listings: tuple = LISTINGS
    net_liquidation: float = 100_000.0
    trades: dict = field(default_factory=dict)
    strategy_holdings: list = field(default_factory=list)
    # Currency pairs that are held as the own fills say and that IBKR's list of positions leaves out.
    unlisted_pairs: list = field(default_factory=list)
    require_proposal_approval: bool = False
    next_order_id: int = 9001

    def __post_init__(self):
        self.catalogue = catalogue(self.listings)

    # -- reads ---------------------------------------------------------------
    def get_status(self):
        return {'ib_upstream_connected': True, 'require_proposal_approval': self.require_proposal_approval}

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        # Trader.resolve_symbol: a local catalogue lookup, first hit only for a conId.
        return self.catalogue.resolve_symbol(symbol=symbol, exchange=exchange, universe=universe,
                                             sec_type=sec_type, first_only=type(symbol) is int)

    def resolve_contract(self, contract):
        """IB contract discovery: every listing matching the fields that were given."""
        def matches(listing):
            return ((not contract.conId or listing.con_id == contract.conId)
                    and (not contract.symbol or listing.symbol == contract.symbol)
                    and (not contract.secType or listing.sec_type == contract.secType)
                    and (not contract.currency or listing.currency == contract.currency)
                    and (not contract.exchange
                         or contract.exchange in (listing.exchange, listing.primary_exchange)))
        return [listing.definition() for listing in self.listings if matches(listing)]

    def get_portfolio_summary(self):
        return [holding.summary() for holding in self.holdings if holding.in_summary]

    def get_positions(self):
        # Every holding, whether or not IB has sent a portfolio item for it yet.
        return [Position(holding.account, holding.listing.held_contract(), holding.position, holding.cost)
                for holding in self.holdings]

    def get_pairs_held(self):
        return [Position(pair.account, pair.listing.held_contract(), pair.position, pair.cost)
                for pair in [*self.holdings, *self.unlisted_pairs] if pair.listing.sec_type == 'CASH']

    def get_fx_rates(self):
        return dict(self.fx_rates)

    def get_account_values(self):
        return {'NetLiquidation': {'value': str(self.net_liquidation), 'currency': BASE_CURRENCY}}

    def get_trades(self):
        return self.trades

    def list_strategy_holdings(self, conid=None):
        return [row for row in self.strategy_holdings if conid is None or row['conid'] == conid]

    # -- writes: a receipt, nothing more ---------------------------------------
    def _receipt(self, contract, action, quantity, order_type):
        from ib_async import Order, OrderStatus, Trade
        order_id, self.next_order_id = self.next_order_id, self.next_order_id + 1
        order = Order(orderId=order_id, action=action, totalQuantity=quantity or 0, orderType=order_type)
        return SuccessFail.success(obj=Trade(contract, order, OrderStatus(orderId=order_id, status='Submitted')))

    def place_order_simple(self, contract, action, equity_amount, quantity, limit_price, market_order=False,
                           **_):
        return self._receipt(contract, action, quantity, 'MKT' if market_order else 'LMT')

    def place_standalone_order(self, contract, action, quantity, order_type, **_):
        return self._receipt(contract, action, quantity, order_type)

    def place_expressive_order(self, contract, action, quantity, execution_spec, **_):
        return SuccessFail.success(obj=[self._receipt(contract, action, quantity, 'MKT').obj])

    def resize_position(self, contract, target_quantity, client_intent_id=''):
        return SuccessFail.success(obj={'status': 'SUBMITTED', 'order_ids': [self.next_order_id]})

    def close_strategy_holding(self, strategy, conid, reason=''):
        return SuccessFail.success(obj={'strategy': strategy, 'conid': conid, 'status': 'SUBMITTED',
                                        'order_ids': [self.next_order_id], 'detail': ''})

    def cancel_order(self, order_id):
        return SuccessFail.success()

    def cancel_all(self):
        return SuccessFail.success(obj=[])


class RecordingRpc:
    """Stands where ``RPCClient[TraderServiceApi]`` stands inside the SDK.

    ``rpc().<method>(...)`` exists only for real ``@rpcmethod`` endpoints, binds
    its arguments against the real endpoint signature, records them under the
    server's parameter names (defaults applied: what the server will read),
    and hands them to ``server``.
    """
    is_setup = True

    def __init__(self, server):
        self.server = server
        self.calls: list = []

    def rpc(self, return_type=None):
        return _Endpoints(self)

    def invoke(self, method: str, args: tuple, kwargs: dict):
        endpoint = getattr(TraderServiceApi, method, None)
        if endpoint is None or not getattr(endpoint, '_is_rpc_method', False):
            raise AttributeError(f'TraderServiceApi has no RPC method {method!r}')
        bound = inspect.signature(endpoint).bind(None, *args, **kwargs)     # TypeError as the server would
        bound.apply_defaults()
        arguments = {name: value for name, value in bound.arguments.items() if name != 'self'}
        self.calls.append(Call(method, arguments))
        handler = getattr(self.server, method, None)
        if handler is None:
            raise AssertionError(f'the SDK called {method}(), which this test did not expect')
        reply = handler(**arguments)
        # The RPC client hands back values, never coroutines; a real (async)
        # endpoint standing behind this recorder is run to completion here.
        return asyncio.run(reply) if inspect.iscoroutine(reply) else reply

    # -- what the tests ask ----------------------------------------------------
    def sent(self, *methods: str) -> list:
        return [call for call in self.calls if call.method in methods]

    def orders(self) -> list:
        """Every call that can place an order, in the order it was made."""
        return self.sent(*ORDER_PLACING)

    def changes(self) -> list:
        """Every call that can place, change or cancel an order."""
        return self.sent(*ORDER_CHANGING)

    def only(self, method: str) -> Call:
        calls = self.sent(method)
        assert len(calls) == 1, f'expected one {method} call, got {[c.arguments for c in calls]}'
        return calls[0]


class _Endpoints:
    def __init__(self, client: RecordingRpc):
        self._client = client

    def __getattr__(self, method: str):
        if method.startswith('__'):
            raise AttributeError(method)
        return lambda *args, **kwargs: self._client.invoke(method, args, kwargs)


# --------------------------------------------------------------------------- the near side: SDK and CLI

def sdk_over(server) -> tuple:
    """A production ``MMR`` whose trader_service is ``server``. Returns ``(mmr, rpc)``."""
    from unittest.mock import MagicMock
    rpc = RecordingRpc(server)
    mmr = MMR.__new__(MMR)
    mmr._client = rpc
    mmr._data_client = None
    mmr._massive_rest_client = None
    mmr._twelvedata_rest_client = None
    mmr._timeout = 5
    mmr._subscriptions = []
    mmr._position_map = {}
    mmr._contract_map = {}
    mmr._contract_by_conid = {}
    mmr._ambiguous_symbols = set()
    mmr._container = MagicMock()
    return mmr, rpc


def book_of(mmr) -> list:
    """The holdings behind an SDK that ``sdk_over(Desk(...))`` built."""
    return mmr._client.server.holdings


_PARSER = None


def _the_cli():
    """``trader.mmr_cli``, imported without reading the operator's configuration.

    At import the module looks up two defaults that have nothing to do with an
    order - which vendor a quote is asked from first, and how a backtest's
    equity curve is thinned - in the environment and, failing that, in
    ``~/.config/mmr/trader.yaml``. When this harness is what imports the
    module (a run of these files alone), both are given through the
    environment for the duration of the import, at the values the module
    uses when there is no configuration: the run then neither opens that file
    nor depends on what it says. When another test module imported it first,
    this does nothing.
    """
    import os
    import sys
    if 'trader.mmr_cli' not in sys.modules:
        given = {name: value for name, value in (('MMR_DEFAULT_DATA_SOURCE', 'massive'),
                                                 ('MMR_EQUITY_DECIMATION', 'daily'))
                 if name not in os.environ}
        os.environ.update(given)
        try:
            import trader.mmr_cli  # noqa: F401
        finally:
            for name in given:                  # only what was put there, nothing the import set
                os.environ.pop(name, None)
    return sys.modules['trader.mmr_cli']


def run_cli(mmr, argv: list, *, json_mode: bool = True, interactive: bool = False) -> bool:
    """Parse ``argv`` with the production parser and run the production dispatcher.

    Module state the dispatcher writes (JSON mode, the exit code, the REPL
    flag) is put back afterwards. The parser is built once: building it takes
    longer than everything else a generated test case does.
    """
    global _PARSER
    cli = _the_cli()
    if _PARSER is None:
        _PARSER = cli.build_parser()
    saved = (cli._json_mode, cli._exit_code, cli._interactive)
    cli._interactive = interactive
    try:
        args = _PARSER.parse_args((['--json'] if json_mode else []) + [str(a) for a in argv])
        return cli.dispatch(mmr, args)
    finally:
        cli._json_mode, cli._exit_code, cli._interactive = saved


@contextlib.contextmanager
def a_wide_screen(columns: int = 400, lines: int = 200):
    """The CLI's console, for the duration, at a size at which a table is
    drawn with every cell in full.

    A table printed into a test's captured output is as wide as the console
    believes the screen to be: 80 columns, or whatever ``COLUMNS`` said when
    the console was BUILT (Rich reads it then and keeps it). At 80 the
    thirteen columns of the portfolio table do not fit, and a cell that does
    not fit is cut short. The size is set on the console itself and put back
    as it was - unset, or the number it had.
    """
    console = _the_cli().console
    saved = (console._width, console._height)
    console._width, console._height = columns, lines
    try:
        yield
    finally:
        console._width, console._height = saved


def rows_on_the_screen(text: str) -> list:
    """The rows of a table as it was DRAWN: one ``{column: cell}`` per row, top
    to bottom, every cell the text that is on the screen.

    Read off the characters, not off the frame the table was drawn from: what
    an operator types `close N` from is the number beside a row on the screen.
    """
    drawn = [[cell.strip() for cell in re.split('[│┃|]', re.sub(r'\x1b\[[0-9;?]*[A-Za-z]', '', line))[1:-1]]
             for line in text.splitlines()]
    header = next((cells for cells in drawn if '#' in cells), None)
    assert header is not None, f'no table with a "#" column was drawn:\n{text}'
    numbered = header.index('#')
    return [dict(zip(header, cells)) for cells in drawn
            if cells is not header and len(cells) == len(header) and cells[numbered].isdigit()]


@contextlib.contextmanager
def no_role_and_no_key():
    """An operator's shell: no ``MMR_ROLE`` restriction, no approver key in the environment."""
    import os
    from unittest.mock import patch
    with patch.dict(os.environ):
        os.environ.pop('MMR_ROLE', None)
        os.environ.pop('MMR_APPROVER_KEY', None)
        yield


def number(value: Any) -> str:
    """A number as an operator types it; parses back to exactly ``value``."""
    return repr(float(value))


def names_the_number(text: str, value: Any) -> bool:
    """A reply SAYS a number: ``value`` stands in ``text`` as a number of its
    own, with its sign - not as some digits of another one (a 0 inside 100003,
    4391 inside -4391 or inside 14391.5)."""
    return re.search(rf'(?<![\d.-]){re.escape(str(value))}(?![\d.]*\d)', text) is not None
