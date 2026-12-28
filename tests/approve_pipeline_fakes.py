"""Fakes shared by the approve-pipeline tests (not collected: no test_ prefix).

What runs for real in every test that uses this module: ``MMR.propose``,
``MMR.approve``, ``MMR.reject``, ``MMR.proposal_detail``, the SDK's contract
matching (``MMR._resolve_contract``) and FX step (``MMR._to_base``), the
``ProposalStore`` on a temporary DuckDB file, the proposal state machine and the
``order_math`` kernel. What is replaced is the RPC transport and what sits
behind it: a catalogue of instruments, a quote per instrument, the account's FX
table, and a trader that claims each intent once and records every order it
sends on (the fake broker).

The fixtures are deliberately not unit: seven instruments with distinct conIds
(two of them share a ticker), three instrument currencies none of which is the
account's base currency, multipliers 1 / 50 / 100, and a quote whose bid, ask
and last all differ.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import math
import os
import shutil
import tempfile
import time
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Optional
from uuid import uuid4

from opening_quote_support import opening_quote_answer
from quote_support import live_now
from trader.common.reactivex import SuccessFail
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec

NAN = float('nan')
INF = float('inf')


# --------------------------------------------------------------------------
# The catalogue
# --------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Instrument:
    symbol: str
    con_id: int
    sec_type: str = 'STK'
    exchange: str = 'SMART'
    primary: str = 'NASDAQ'
    currency: str = 'USD'
    multiplier: str = ''
    valid_exchanges: str = 'SMART'

    @property
    def unit(self) -> float:
        """Units of the underlying one contract controls (1 for a stock)."""
        return float(self.multiplier) if self.multiplier else 1.0


    @property
    def hints(self) -> dict:
        """The propose() arguments that name this listing and no other."""
        return dict(sec_type=self.sec_type, exchange=self.primary or self.exchange, currency=self.currency)


AMD = Instrument('AMD', 4391)
NVDA = Instrument('NVDA', 4815747)
# One ticker, two listings: the Sydney line and the New York ADR.
BHP = Instrument('BHP', 4036812, exchange='ASX', primary='ASX', currency='AUD', valid_exchanges='SMART,ASX')
BHP_ADR = Instrument('BHP', 4036818, exchange='NYSE', primary='NYSE')
SHOP = Instrument('SHOP', 195014116, exchange='TSE', primary='TSE', currency='CAD', valid_exchanges='SMART,TSE')
AAPL_CALL = Instrument('AAPL', 700100, sec_type='OPT', primary='', multiplier='100')
ES_FUTURE = Instrument('ES', 495512563, sec_type='FUT', exchange='CME', primary='CME', multiplier='50',
                       valid_exchanges='CME')
CATALOGUE = (AMD, NVDA, BHP, BHP_ADR, SHOP, AAPL_CALL, ES_FUTURE)

# A EUR account: no instrument above is quoted in the base currency, so no
# conversion in these tests happens at a rate of one. Values are base-currency
# units per unit of the instrument's currency (what get_fx_rates answers).
BASE_CURRENCY = 'EUR'
FX = {'EUR': 1.0, 'USD': 0.92, 'AUD': 0.61, 'CAD': 0.68}


def definition(instrument: Instrument) -> SecurityDefinition:
    """The real catalogue row type, every required field present."""
    values: dict[str, Any] = {}
    for field in dataclasses.fields(SecurityDefinition):
        if field.default is not dataclasses.MISSING:
            continue
        kind = field.type if isinstance(field.type, str) else getattr(field.type, '__name__', '')
        values[field.name] = {'int': 0, 'float': 0.0, 'bool': False}.get(kind, '')
    values.update(symbol=instrument.symbol, exchange=instrument.exchange, conId=instrument.con_id,
                  secType=instrument.sec_type, primaryExchange=instrument.primary,
                  currency=instrument.currency, validExchanges=instrument.valid_exchanges,
                  tradingClass=instrument.symbol, longName=f'{instrument.symbol} test listing')
    return SecurityDefinition(multiplier=instrument.multiplier, **values)


@dataclasses.dataclass
class Quote:
    """What IB's snapshot carries. -1, 0 and NaN are its ways of saying 'none'."""
    last: Any = 100.0
    ask: Any = 100.5
    bid: Any = 99.5

    def scaled(self, factor: float) -> 'Quote':
        """A quote ``factor`` times this one, side by side. A side that holds
        no price here ("none") gets a usable one: the result always prices."""
        def side(value, otherwise):
            is_a_price = (isinstance(value, (int, float)) and not isinstance(value, bool)
                          and math.isfinite(value) and value > 0)
            return (value if is_a_price else otherwise) * factor
        return Quote(last=side(self.last, 41.0), ask=side(self.ask, 41.5), bid=side(self.bid, 40.5))


# --------------------------------------------------------------------------
# Orders that are not the default one
# --------------------------------------------------------------------------

def execution_specs_for(side: str, market: float) -> tuple[ExecutionSpec, ...]:
    """Six execution specs for ``side`` on a listing that trades at ``market``.

    The first is the default one: at the market, no exit legs, DAY. A proposal
    that carries it cannot show that approval sent the order that was
    reviewed - take the exit legs, the limit or the time in force away from it
    and it is the same dict. The other five differ from the default in every
    field an order is built from, between them: the order type and its limit,
    each kind of exit and its legs, the time in force and its date, the
    outside-regular-hours and the overnight flags.

    Every leg is on its own side of the entry - of the limit for a LIMIT entry
    (so the three LIMIT specs are acceptable whatever the quote is), of
    ``market`` for an entry at the market - and ``propose`` accepts each of
    them for a proposal that opens. At a price so low that a cent is no longer
    small against it the rounding can put a leg on the entry; a caller that
    lets the price fall that far asks
    ``spec.validate(action=side, reference_price=market)`` first.
    """
    below, above = round(market * 0.83, 2), round(market * 1.27, 2)
    stop, target = (below, above) if side == 'BUY' else (above, below)
    limit = round(market * (0.97 if side == 'BUY' else 1.04), 2)
    # A trail is stated as a percentage or as an amount, never both: a BUY's
    # here is the one, a SELL's the other.
    trail = dict(trailing_stop_percent=2.5) if side == 'BUY' else dict(trailing_stop_amount=round(market * 0.031, 2))
    return (
        ExecutionSpec(),
        ExecutionSpec(order_type='LIMIT', limit_price=limit, tif='GTC', outside_rth=False),
        ExecutionSpec(exit_type='STOP_LOSS', stop_loss_price=stop),
        ExecutionSpec(exit_type='BRACKET', take_profit_price=target, stop_loss_price=stop, tif='GTC'),
        ExecutionSpec(order_type='LIMIT', limit_price=limit, exit_type='BRACKET', take_profit_price=target,
                      stop_loss_price=stop, tif='GTD', good_till_date='20261231 16:00:00'),
        ExecutionSpec(order_type='LIMIT', limit_price=limit, exit_type='TRAILING_STOP', allow_overnight=True,
                      **trail),
    )


# --------------------------------------------------------------------------
# A proposal as a strategy's executor writes it
# --------------------------------------------------------------------------

def executor_proposal(instrument: Instrument, side: str, *, quantity: Optional[float] = None,
                      amount: Optional[float] = None, strategy: str = 'orb_bhp', reason: Optional[str] = None,
                      probability: float = 0.8, risk: float = 0.0,
                      bar_ts: str = '2026-12-08T15:31:00+00:00', intent_id: Optional[str] = None) -> dict:
    """The keyword arguments of the one ``propose`` call a strategy's executor
    makes (``auto_executor.py::AutoExecutor._submit_intent``), argument for
    argument: ``sdk.propose(**executor_proposal(BHP, 'BUY', quantity=40.0))``.

    An executor does not only tag its proposal with a strategy name. It signs
    the row - ``source`` is ``strategy:<name>``, the reasoning begins
    "auto-executed open / close for <name>" - passes the signal's probability
    as the confidence, pins the conId of the listing under BOTH spellings,
    and brings the intent id it journals the submission under. A BUY is its
    opening, a SELL its close (``reason`` is then the reason of the exit). It
    never passes an execution spec: its orders are plain market orders.

    ``tests/test_approve_pipeline_citations.py`` reads the call out of the
    executor's source and fails when the two stop agreeing on which
    arguments are passed or which metadata keys are written.
    """
    kind = 'open' if side == 'BUY' else 'close'
    return dict(
        symbol=instrument.symbol, action=side, quantity=quantity, amount=amount, confidence=probability,
        reasoning=f"auto-executed {kind} for {strategy}: {reason or 'signal'}",
        source=f'strategy:{strategy}',
        metadata={'auto_executed': True, 'strategy': strategy, 'conid': instrument.con_id,
                  'con_id': instrument.con_id, 'risk_level': risk, 'bar_ts': bar_ts, 'close_reason': reason,
                  'client_intent_id': intent_id or f'{strategy}:{kind}:7c1'},
        sec_type=instrument.sec_type, exchange=instrument.primary or instrument.exchange,
        currency=instrument.currency)


# --------------------------------------------------------------------------
# The trader behind the RPC seam
# --------------------------------------------------------------------------

def _trade(order: dict) -> Any:
    """The shape of an ib_async Trade as far as the SDK reads it."""
    return SimpleNamespace(
        contract=SimpleNamespace(conId=order['con_id'], symbol=order['symbol']),
        order=SimpleNamespace(orderId=order['order_id'], action=order['action'],
                              totalQuantity=order['quantity'], lmtPrice=None,
                              orderRef=f"{order['owner']}|mmr:{order['intent_id']}"),
        orderStatus=SimpleNamespace(status=order['status']))


class FakeTrader:
    """Claims each intent once and records every order it sends on.

    A miniature of ``Trader._run_order_intent`` and its journal, as seen by a
    client that retries: the first request under an intent id is judged and,
    unless refused, placed; a repeat is answered from the journal - the stored
    refusal when the first was refused, ``UNKNOWN`` when an order was
    reserved, an error when the payload differs (credentials are not part of
    the payload, as in the trader). It decides nothing about what the SDK does
    with those answers.
    """

    def __init__(self, first_order_id: int = 41):
        self.orders: list[dict] = []          # every order that reached the fake broker
        self.requests: list[dict] = []        # every request that reached the trader
        self.journal: dict[str, dict] = {}    # intent id -> its claim
        self.refusal: Optional[str] = None    # the gates refuse every NEW intent with this text
        self._next_order_id = first_order_id

    def place_expressive_order(self, *, contract, action, quantity, execution_spec,
                               algo_name='proposal', approver_key='', client_intent_id='',
                               proposal_id=None) -> SuccessFail:
        self.requests.append(dict(
            contract=contract, action=action, quantity=quantity, execution_spec=dict(execution_spec),
            algo_name=algo_name, approver_key=approver_key, client_intent_id=client_intent_id,
            proposal_id=proposal_id))
        fingerprint = (int(contract.conId), str(action), float(quantity),
                       tuple(sorted((key, repr(value)) for key, value in execution_spec.items())),
                       str(algo_name))
        prior = self.journal.get(client_intent_id)
        if prior is not None:
            if prior['fingerprint'] != fingerprint:
                return SuccessFail.fail(error='intent ID reused with a different account or payload')
            if prior['status'] == 'REJECTED':
                return SuccessFail.fail(error=prior['error'])
            return SuccessFail.fail(
                error=f'UNKNOWN: intent {client_intent_id} already claimed; '
                      f'reconcile reserved broker orders {prior["orders"]}')
        if self.refusal is not None:
            self.journal[client_intent_id] = dict(
                fingerprint=fingerprint, status='REJECTED', orders=[], error=self.refusal)
            reply = SuccessFail.fail(error=self.refusal)
            reply.not_submitted = True           # the trader's own statement: nothing reserved
            return reply
        order = dict(order_id=self._next_order_id, intent_id=client_intent_id, proposal_id=proposal_id,
                     con_id=int(contract.conId), symbol=contract.symbol, action=str(action),
                     quantity=float(quantity), owner=str(algo_name), status='Submitted',
                     execution_spec=dict(execution_spec))
        self._next_order_id += 1
        self.orders.append(order)
        self.journal[client_intent_id] = dict(
            fingerprint=fingerprint, status='SUBMITTED', orders=[order['order_id']], error='')
        return SuccessFail.success(obj=[_trade(order)])

    def orders_for(self, proposal_id: int) -> list[dict]:
        return [order for order in self.orders if order['proposal_id'] == proposal_id]

    def execution_snapshot(self, intent_id: str = '', order_ids=None) -> dict:
        prior = self.journal.get(intent_id)
        ids = list(prior['orders']) if prior else []
        return {'orders': [{'orderId': order_id, 'clientId': 7} for order_id in ids],
                'executions': [], 'orders_complete': True, 'positions_complete': True}

    def get_trades(self) -> dict:
        return {order['order_id']: [_trade(order)] for order in self.orders}


# --------------------------------------------------------------------------
# The RPC seam
# --------------------------------------------------------------------------

class RecordingRpc:
    """The RPC client surface the proposal pipeline touches, recorded.

    ``calls`` holds every ``(method, args, kwargs)`` in order; ``placements``
    the keyword arguments of every ``place_expressive_order`` request that
    left the SDK, whether or not the trader ever saw it.

    ``received`` is when this world's quotes arrived: ONE instant for every
    quote of one ``RecordingRpc``, taken when it is built. ``MMR.propose``
    stores the quote it read, receive time included, so a quote dated at each
    read made two proposals of one test differ in something neither of them
    did. A test that needs a quote received later says ``quotes_arrive()``.
    """

    def __init__(self, catalogue=CATALOGUE, *, trader: Optional[FakeTrader] = None,
                 fx: Optional[dict] = None):
        self.is_setup = True
        self.catalogue = tuple(catalogue)
        self.trader = trader if trader is not None else FakeTrader()
        self.fx: dict = dict(FX) if fx is None else fx
        self.quote = Quote()                              # every instrument, unless overridden below
        self.quotes: dict[int, Quote] = {}                # per conId
        self.quotes_arrive()                              # ... all received now, and at no later read
        self.positions: list = []
        self.account_values: dict = {}                    # tag -> {'value': str, 'currency': str}
        self.portfolio: list = []                         # PortfolioSummary-shaped tuples
        self.calls: list[tuple[str, tuple, dict]] = []
        # method name -> exception raised instead of an answer (the request never arrives)
        self.price_steps: list = []
        self.faults: dict[str, BaseException] = {}
        # Runs at the seam after the request left the SDK and before the trader sees it.
        self.before_place: Optional[Callable[[dict], None]] = None
        # Replaces the trader for one-off server answers (or raises a transport error).
        self.place: Optional[Callable[..., Any]] = None
        # Raised AFTER the trader acted on the request: the reply is lost. One per placement.
        self.lose_replies: list[BaseException] = []

    def quotes_arrive(self) -> None:
        """Every quote of this world was received at this instant - until a
        test says this again. The clock is ``time.time()``: the one
        ``quote_support.live_now`` reads, and the one a test moves."""
        self.received = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)

    def rpc(self, return_type=None):
        outer = self

        class _Chain:
            def __getattr__(self, name):
                def call(*args, **kwargs):
                    return outer._dispatch(name, args, kwargs)
                return call
        return _Chain()

    @property
    def placements(self) -> list[dict]:
        return [kwargs for name, _args, kwargs in self.calls if name == 'place_expressive_order']

    def _dispatch(self, name: str, args: tuple, kwargs: dict):
        self.calls.append((name, args, kwargs))
        fault = self.faults.get(name)
        if fault is not None:
            raise fault
        handler = getattr(self, f'_rpc_{name}', None)
        return handler(*args, **kwargs) if handler is not None else None

    # -- catalogue -----------------------------------------------------------

    def _rpc_resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        """The local universe lookup: an int is a conId, a str is a ticker."""
        if type(symbol) is int:
            return [definition(i) for i in self.catalogue if i.con_id == symbol]
        return [definition(i) for i in self.catalogue
                if i.symbol == symbol and (not sec_type or i.sec_type == sec_type)
                and (not exchange or exchange in (i.exchange, i.primary))]

    def _rpc_resolve_contract(self, contract):
        """IB discovery: by exact conId when one is given, else by ticker and hints."""
        con_id = int(getattr(contract, 'conId', 0) or 0)
        if con_id:
            return [definition(i) for i in self.catalogue if i.con_id == con_id]
        return [definition(i) for i in self.catalogue
                if i.symbol == contract.symbol
                and (not contract.secType or i.sec_type == contract.secType)
                and (not contract.exchange or contract.exchange in (i.exchange, i.primary))
                and (not contract.currency or i.currency == contract.currency)]

    # -- market and account ----------------------------------------------------

    def _rpc_get_snapshot(self, contract, delayed=False):
        quote = self.quotes.get(int(getattr(contract, 'conId', 0) or 0), self.quote)
        # As it arrives from the server: live data (tests/quote_support.py), received when this
        # world's quotes arrived - not at this read (``received``, above).
        snapshot = live_now(SimpleNamespace(contract=contract, last=quote.last, ask=quote.ask, bid=quote.bid))
        snapshot.time = self.received
        return snapshot

    def _rpc_get_opening_quote(self, contract):
        """The server's answer about the SAME quote ``get_snapshot`` hands out: its
        prices, and whether an opening may be sized on it - the production rule's own
        verdict (tests/opening_quote_support.py). ``approve`` asks this, and not
        ``get_snapshot``, for an amount whose entry does not reduce a position. A
        read of the quote that a test has made fail (``faults['get_snapshot']``)
        fails here as well: it is one quote, whichever call reads it."""
        fault = self.faults.get('get_snapshot')
        if fault is not None:
            raise fault
        return opening_quote_answer(self._rpc_get_snapshot(contract))

    def _rpc_get_price_steps(self, _contract):
        """No schedule, unless a test states one: IBKR judges every price then."""
        return {'steps': self.price_steps, 'magnifier': 1} if self.price_steps else {'why': 'none is stated'}

    def _rpc_get_fx_rates(self):
        return dict(self.fx)

    def _rpc_get_account_values(self):
        return dict(self.account_values)

    def _rpc_get_portfolio_summary(self):
        return list(self.portfolio)

    def _rpc_get_positions(self):
        return list(self.positions)

    def _rpc_get_status(self):
        return {'require_proposal_approval': False}

    # -- the trader --------------------------------------------------------------

    def _rpc_place_expressive_order(self, **kwargs):
        if self.before_place is not None:
            self.before_place(kwargs)
        reply = self.place(**kwargs) if self.place is not None else self.trader.place_expressive_order(**kwargs)
        if self.lose_replies:
            raise self.lose_replies.pop(0)
        return reply

    def _rpc_execution_snapshot(self, **kwargs):
        return self.trader.execution_snapshot(**kwargs)

    def _rpc_get_working_trades(self):
        from trader.trading.book import BookSubject
        book = BookSubject()
        for history in self.trader.get_trades().values():
            for trade in reversed(history):
                book.add_update_trade(trade)
        return [trade for _, trade in book.working_orders()]

    def _rpc_get_trades(self):
        return self.trader.get_trades()


# --------------------------------------------------------------------------
# The SDK under test
# --------------------------------------------------------------------------

class _Config:
    """Stands in for the DI container: ``config()`` is all the pipeline reads."""

    config_file = '<approve-pipeline test>'

    def __init__(self, values: dict):
        self.values = dict(values)

    def config(self) -> dict:
        return self.values


def make_sdk(duckdb_path: str, rpc: Optional[RecordingRpc] = None, **config) -> MMR:
    """A real ``MMR`` wired to a real ProposalStore file and a recording RPC seam."""
    sdk = MMR.__new__(MMR)
    sdk._client = rpc if rpc is not None else RecordingRpc()
    sdk._data_client = None
    sdk._massive_rest_client = None
    sdk._twelvedata_rest_client = None
    sdk._subscriptions = []
    sdk._position_map = {}
    sdk._contract_map = {}
    sdk._contract_by_conid = {}
    sdk._ambiguous_symbols = set()
    sdk._container = _Config({'duckdb_path': duckdb_path, **config})
    return sdk


@contextlib.contextmanager
def scratch_duckdb() -> Iterator[str]:
    """A DuckDB path that lives for one ``with`` block.

    Hypothesis runs many examples inside one pytest test, where pytest's own
    ``tmp_path`` (and the autouse connection-cache reset) happen once; a
    property that wants an empty store per example takes one of these.
    """
    folder = tempfile.mkdtemp(prefix='mmr_approve_pipeline_')
    path = os.path.join(folder, f'proposals_{uuid4().hex[:8]}.duckdb')
    try:
        yield path
    finally:
        DuckDBConnection._instances.pop(path, None)
        shutil.rmtree(folder, ignore_errors=True)


def backdate(store: ProposalStore, proposal_id: int, age: dt.timedelta, *,
             fields: tuple = ('created_at', 'updated_at')) -> None:
    """Make a stored proposal ``age`` old (time passes; nothing else changes)."""
    stamp = dt.datetime.now() - age
    for field in fields:
        store.db.execute(f'UPDATE trade_proposals SET {field} = ? WHERE id = ?',
                         [stamp, proposal_id], fetch='none')


def sent(rpc: RecordingRpc) -> list[dict]:
    """What left the SDK for the trader, one dict per placement request."""
    return rpc.placements


def quote_each_listing(rpc: RecordingRpc, traded: Instrument, quote: Quote) -> None:
    """Give every listing a quote of its own; ``traded`` trades at ``quote``.

    With one quote for every instrument a test cannot tell WHICH listing's
    price sized an order. After this:

      * ``traded`` answers with ``quote`` - which may hold no price at all;
      * every other listing of the catalogue (the one that shares ``traded``'s
        ticker among them) answers with a multiple of it, three times and up:
        sized from one of those, an amount buys a third of what it should or
        less - and a quote with no price becomes one that has a price;
      * a request that names NO listing, or one the catalogue does not hold,
        answers with a decoy at a tenth of the price: sized from it, an amount
        buys ten times too much.
    """
    rpc.quote = quote.scaled(0.1)
    others = [instrument for instrument in rpc.catalogue if instrument.con_id != traded.con_id]
    rpc.quotes = {other.con_id: quote.scaled(3.0 + index) for index, other in enumerate(others)}
    rpc.quotes[traded.con_id] = quote
