"""One account, one catalogue and the whole path from a typed command to the broker.

Support for tests/test_catalogue_writers_exits_at_the_broker.py; it holds no test.

A catalogue writer (`mmr universe add`, `mmr data migrate-symbols`, the conId
registration of `mmr strategies deploy`) places no order. What it changes is
what a LATER command - or a strategy's executor - resolves a symbol or a conId
to. So the only honest way to say what a writer does to orders is to run the
writer, then the order, and look at what the broker was sent. That needs both
halves in one world, which no other harness has: ``catalogue_harness`` stops at
the order RPC, the order harnesses resolve nothing.

WHAT IS REAL
    The CLI (the production parser and ``dispatch``), ``trader.sdk.MMR`` - a
    new one for every command, as a one-shot `mmr` process has - the RPC
    handlers (``TraderServiceApi``), resolution (``Trader.resolve_symbol`` /
    ``resolve_contract`` over a real ``UniverseAccessor`` on a DuckDB file,
    which is also the file the writers' own accessor opens), the proposal
    store, and the order stack of ``tests/staged_broker.py``: ``Trader`` with
    both order paths, the risk gate, the flip split, the placement chokepoint,
    reduction coordination and the durable intent journal. Arguments and
    replies cross the real wire codec. A strategy's ``AutoExecutor`` is the
    real one too, when a test attaches one (``World.attach``).

WHAT IS SCRIPTED
    IB's contract details (``listings`` of ``catalogue_harness``: every row
    that satisfies what a question states), the broker (``StagedBroker``:
    acknowledges, and fills when a test says so), and what the review Trader
    has no feed for and is answered from the broker's own book: the portfolio
    summary, a quote, the working orders the order book would hold. The two
    calls trader_service forwards to strategy_service - who holds an
    instrument, and an operator's close of a strategy's holding - run the
    bodies of ``StrategyServiceApi`` over the attached executor, their replies
    through the wire codec twice, as in production.

WHAT IS RECORDED
    Every order as it crossed the IB adapter, WITH its contract - conId,
    route, listing venue, currency, security type - because which instrument
    an order is for is the whole question here; every cancel; what each
    command answered; every question put to IB.
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import inspect
import io
import json
import re
import threading
from types import SimpleNamespace
from typing import Optional

from ib_async import Contract

from catalogue_harness import LIBRARY, catalogue_config, definition, details, quiet_logs
from command_harness import run_cli, sdk_over
from staged_broker import ACCOUNT, TERMINAL, staged_stack
from trader.common.ib_compat import new_ticker, num_or_none
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary
from trader.data.proposal_store import ProposalStore
from trader.data.universe import Universe, UniverseAccessor
from trader.messaging.clientserver import pack, unpack
from trading_identity_support import paper_identity

# One unit of each currency in the account's (USD), as IB's account rows state it.
FX_TO_BASE = {'AUD': 0.65, 'GBP': 1.25, 'EUR': 1.10}

_LOOP: Optional[asyncio.AbstractEventLoop] = None


def on_the_service_loop(awaitable):
    """Run one RPC handler to completion on the service's event loop (one loop for the whole
    run: the order path hands its audit writes to the loop's thread pool, and closing a loop
    joins that pool)."""
    global _LOOP
    if _LOOP is None or _LOOP.is_closed():
        _LOOP = asyncio.new_event_loop()
        atexit.register(_LOOP.close)
    return _LOOP.run_until_complete(awaitable)


def held_contract(spec: dict) -> Contract:
    """The contract a position row carries for an instrument: IB reports a holding with its
    listing venue in ``exchange`` and no ``primaryExchange``."""
    return Contract(conId=spec['con_id'], symbol=spec['symbol'], secType=spec.get('sec_type', 'STK'),
                    exchange=spec['primary'] or spec['exchange'], currency=spec['currency'],
                    multiplier=spec.get('multiplier', ''))


def _order_row(contract, order) -> dict:
    return dict(
        conId=int(contract.conId or 0), symbol=str(contract.symbol), secType=str(contract.secType),
        exchange=str(contract.exchange), primaryExchange=str(contract.primaryExchange),
        currency=str(contract.currency), action=str(order.action), quantity=float(order.totalQuantity),
        type=str(order.orderType), limit=num_or_none(order.lmtPrice), stop=num_or_none(order.auxPrice),
        trailing=num_or_none(order.trailingPercent), tif=str(order.tif), parent=int(order.parentId or 0),
        transmit=bool(order.transmit), outsideRth=bool(order.outsideRth),
        owner=str(order.orderRef or '').split('|mmr:', 1)[0], account=str(order.account or ''))


class _TraderService:
    """trader_service as the SDK reaches it. Every call lands on the real RPC handler, run on
    the service's loop, its arguments and its reply through the wire codec - except the reads
    and the two forwarded calls named in the module docstring."""

    def __init__(self, world: 'World'):
        self._world = world

    def get_status(self):
        return {'ib_upstream_connected': True,
                'require_proposal_approval': bool(self._world.trader.require_proposal_approval)}

    def get_portfolio_summary(self):
        broker = self._world.broker
        rows = []
        for contract, quantity, cost in broker.positions.values():
            if not quantity:
                continue
            price = float(broker.quotes[contract.conId].last)
            multiplier = float(contract.multiplier or 1)
            rows.append(PortfolioSummary(
                contract=contract, position=quantity, marketPrice=price, marketValue=quantity * price * multiplier,
                averageCost=cost, unrealizedPNL=0.0, realizedPNL=0.0, account=ACCOUNT, dailyPNL=0.0))
        return rows

    def get_snapshot(self, contract, delayed):
        if self._world.dark:
            raise ConnectionError('market data is dark')
        quote = self._world.broker.quotes.get(int(getattr(contract, 'conId', 0) or 0))
        if quote is None:
            raise ConnectionError(f'no market data for {getattr(contract, "symbol", "?")}')
        return new_ticker(contract, bid=quote.bid, ask=quote.ask, last=quote.last, close=quote.close)

    # -- the two calls trader_service forwards to strategy_service ------------------------------
    def list_strategy_holdings(self, conid=None):
        """``StrategyServiceApi.list_strategy_holdings`` over the attached executor (no executor:
        a strategy service that holds nothing)."""
        executor = self._world.executor
        if executor is None:
            return []
        return unpack(pack(unpack(pack(
            [dict(strategy=str(row['strategy_name']), conid=int(row['conid']), quantity=float(row['quantity']),
                  protective_order_id=row.get('protective_order_id'))
             for row in executor.managed_positions() if conid is None or int(row['conid']) == int(conid)]))))

    def close_strategy_holding(self, strategy, conid, reason=''):
        """``StrategyServiceApi.close_strategy_holding`` and ``Trader.close_strategy_holding``,
        their bodies, with the attached executor in the place of the strategy service."""
        executor = self._world.executor
        if executor is None:
            return unpack(pack(SuccessFail.fail(error='auto-executor is not running in this strategy service')))
        try:
            reply = SuccessFail.success(obj=executor.operator_close(str(strategy), int(conid), str(reason or '')))
        except Exception as ex:
            reply = SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)
        try:
            reply = unpack(pack(reply))                  # strategy_service -> trader_service
        except Exception as ex:
            reply = SuccessFail.fail(
                error=(f'UNKNOWN: the close of {strategy}/{conid} was handed to strategy_service and its '
                       f'answer was lost ({str(ex) or type(ex).__name__}); check `mmr strategies intents '
                       f'--strategy {strategy}` before closing again'), exception=ex)
        return unpack(pack(reply))                       # trader_service -> SDK

    def __getattr__(self, name: str):
        if name.startswith('_'):
            raise AttributeError(name)
        handler = getattr(self._world.api, name)

        def call(**arguments):
            sent = unpack(pack(arguments))
            reply = handler(**sent)
            if inspect.isawaitable(reply):
                reply = on_the_service_loop(reply)
            return unpack(pack(reply))
        return call


class World:
    """An account, the catalogue, a running trader_service and its broker.

    ``holdings``: ``[(instrument spec, signed quantity, price)]`` - the specs are
    ``catalogue_harness``'s (``con_id``, ``symbol``, ``exchange``, ``primary``, ``currency``, ...).
    ``catalogue``: universe name -> specs, as stored before anything is typed.
    ``ib``: a function Contract -> [ContractDetails] (``catalogue_harness.listings(...)``).
    ``quoted``: every instrument an order could be valued for, ``(spec, price)``.
    """

    def __init__(self, tmp_path, monkeypatch, *, holdings=(), catalogue=None, ib=None, quoted=(),
                 proposal_gate: bool = False):
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.db = str(tmp_path / 'catalogue.duckdb')
        self.history = str(tmp_path / 'history.duckdb')
        catalogue_config(monkeypatch, self.db, history_duckdb_path=self.history,
                         strategy_config_file=str(tmp_path / 'strategy_runtime.yaml'),
                         zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1)
        operator = UniverseAccessor(self.db, LIBRARY)
        for name, specs in (catalogue or {}).items():
            operator.update(Universe(name, [definition(**spec) for spec in specs]))

        self.stack = staged_stack(tmp_path, held=0, gate=True)
        self.trader, self.broker, self.api = self.stack.trader, self.stack.broker, self.stack.api
        self.trader.require_proposal_approval = proposal_gate
        # The service's OWN accessor: what it has answered it remembers until it writes itself.
        self.trader.universe_accessor = UniverseAccessor(self.db, LIBRARY)
        self.ib_script = ib or (lambda contract: [])
        self.ib_requests: list = []

        async def contract_details(contract):
            self.ib_requests.append(contract)
            return list(self.ib_script(contract))

        self.trader.client.ib.reqContractDetailsAsync = contract_details
        for spec, quantity, price in holdings:
            self.broker.hold(held_contract(spec), quantity, price)
        for spec, price in list(quoted) + [(spec, price) for spec, _, price in holdings]:
            self.broker.quote(held_contract(spec), bid=round(price * 0.999, 4), ask=round(price * 1.001, 4),
                              last=price)
        values = self.trader.client.ib.accountValues()
        rates = [SimpleNamespace(tag='ExchangeRate', currency=currency, account=ACCOUNT, value=str(rate))
                 for currency, rate in FX_TO_BASE.items()]
        self.trader.client.ib.accountValues = lambda: [*values, *rates]

        self.orders: list = []
        place = self.trader.client.subscribe_place_order.side_effect

        async def recorded(contract, order):
            self.orders.append(_order_row(contract, order))
            return await place(contract, order)

        self.trader.client.subscribe_place_order.side_effect = recorded
        # The trader's order book is a stand-in in the review Trader. `mmr cancel N` and an
        # executor's own cancels look an order up in it, `cancel-all` walks it, and a quote read
        # for `propose` asks it for the account's own working orders: it answers from the
        # broker's trades, as the real book does from the order events.
        self.trader.book.get_order = lambda order_id: (
            self.broker.trades[int(order_id)].order if int(order_id) in self.broker.trades else None)
        self.trader.book.get_orders = lambda: {
            int(order_id): [trade.order] for order_id, trade in self.broker.trades.items()
            if trade.orderStatus.status not in TERMINAL}
        self.trader.book.get_trades = lambda: {
            int(order_id): [trade] for order_id, trade in self.broker.trades.items()}
        self.dark = False
        self.executor = None
        self.service = _TraderService(self)

        # `data migrate-symbols` and `strategies deploy` open a short-lived SDK of their own
        # (``trader.sdk.MMR(rpc_address=..., ...)`` then ``connect()``): it reaches this service.
        # The CLI module is imported BEFORE the name is replaced: it binds the real class at its
        # own top (`from trader.sdk import MMR`) and reads class attributes of it - `mmr cancel`
        # asks `MMR._ENDED_ORDER_STATUSES` (BUG-235). Imported for the first time after the
        # replacement it bound the stand-in function below instead, and `cancel` of a strategy's
        # stop answered "AttributeError: 'function' object has no attribute ..." - in every run
        # where no earlier test file had happened to import the CLI (integration of batch 9).
        import trader.mmr_cli  # noqa: F401
        import trader.sdk

        def connected(*args, **kwargs):
            own = self.sdk()
            own.connect = lambda *a, **k: own
            own.close = lambda: None
            return own

        monkeypatch.setattr(trader.sdk, 'MMR', connected)

    # -- what an operator types --------------------------------------------------------------
    def sdk(self):
        """A new SDK over the running service: no cache of any earlier command. Its proposals
        are in the service's database, where `propose` and `approve` of two processes meet."""
        sdk = sdk_over(self.service)[0]
        sdk._prop_store = ProposalStore(self.trader.duckdb_path)
        # The trader behind this SDK states paper (decision 14a): an executor handed this SDK asks
        # before each opening, and a trader that states nothing is one it does not open beside.
        sdk.trading_identity = paper_identity
        return sdk

    def mmr(self, *argv) -> dict:
        """One `mmr --json <argv>`, as a new process runs it. Returns the last JSON document it
        printed on stdout (``{}`` if it printed none)."""
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()), quiet_logs():
            run_cli(self.sdk(), [str(word) for word in argv])
        documents = []
        for line in out.getvalue().splitlines():
            with contextlib.suppress(ValueError):
                documents.append(json.loads(line))
        return documents[-1] if documents and isinstance(documents[-1], dict) else {}

    def command(self, *argv) -> dict:
        """Run one command and say what it did: its answer, the orders and the cancels it put
        at the broker, and how many questions it had the service ask IB."""
        orders, cancels, asked = len(self.orders), len(self.broker.cancels), len(self.ib_requests)
        document = self.mmr(*argv)
        said = str(document.get('error') or document.get('message') or '')
        return dict(command=' '.join(str(word) for word in argv), success=document.get('success'),
                    said=re.sub(r'[0-9a-f]{32}', '<intent>', said), data=document.get('data'),
                    orders=self.orders[orders:], cancels=self.broker.cancels[cancels:],
                    asked_ib=len(self.ib_requests) - asked)

    # -- what else happens to a catalogue, and to the market ---------------------------------
    def trader_restarts(self):
        """What ``Trader.connect()`` does to the catalogue at every start: the `portfolio`
        universe is emptied (and the service forgets what it had answered). Holdings come back
        into it one by one as IB reports them; this is the moment before."""
        type(self.trader).clear_portfolio_universe(self.trader)

    def holding_is_reported_again(self, spec: dict):
        """... and IB has reported one: the trader has put its row back into `portfolio`."""
        self.trader.universe_accessor.insert('portfolio', definition(**spec))

    def go_dark(self):
        """No quote can be had for anything (a 10197 outage, a delayed-only venue); the marks of
        the positions stay."""
        def no_quote(*args, **kwargs):
            raise ConnectionError('market data is dark')
        self.dark = True
        self.trader.client.get_snapshot.side_effect = no_quote

    def attach(self, executor):
        """A strategy's executor: `mmr close` asks who holds the instrument and hands a
        strategy's holding to it. In production the call runs on the executor's worker thread;
        here the test's thread is that worker."""
        executor._worker = threading.current_thread()
        self.executor = executor

    # -- what is there afterwards ------------------------------------------------------------
    def catalogue(self) -> dict:
        """universe -> [(conId, route, listing venue, currency)], as a new process reads it."""
        accessor = UniverseAccessor(self.db, LIBRARY)
        return {name: [(d.conId, d.exchange, d.primaryExchange, d.currency)
                       for d in accessor.get(name).security_definitions]
                for name in accessor.list_universes()}

    def working(self) -> list:
        """(conId, action, quantity, type) of every order still at the exchange."""
        return [(sent.con_id, sent.action, sent.quantity, sent.order_type) for sent in self.broker.working()]

    def close(self):
        self.stack.close()


__all__ = ['FX_TO_BASE', 'World', 'definition', 'details', 'held_contract', 'on_the_service_loop']
