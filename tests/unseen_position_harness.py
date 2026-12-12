"""One proposal from ``propose`` to the broker while the SDK is told something
else about the book than the broker holds (not collected: no test_ prefix).

``MMR.propose`` asks trader_service for the positions to decide whether an
entry reduces one; the server asks the broker again when the proposal is
approved. Between those two reads the answers can differ: the first read
fails, answers a number that is not one, is behind the broker, or lists
another instrument with the same symbol. ``tests/non_stock_harness.py``, on
which this is built, gives both readers one book. This keeps them apart:

  * the SERVER is the review harness's real ``Trader`` behind the real
    ``TraderServiceApi`` (proposal authorization, splitter, risk gate, durable
    intent journal, reduction coordination, placement chokepoint) over
    ``tests/non_stock_harness.py``'s fake broker - it always reads the broker;
  * the SDK is the real ``MMR`` (``propose`` and ``approve``) over a ``Desk``
    whose position answer is chosen by the test (``POSITION_READS``); its
    quotes are the server's, and those can be switched off.

``play`` runs one proposal and reports what can be observed from outside:
what the broker holds, what the SDK's own question "does this entry reduce a
position?" answers under the chosen read, whether ``propose`` stored the
proposal or the words of its refusal, every quote the SDK asked for before
the row was stored, what ``approve`` answered, every order the broker was
handed after the proposal was made, and every cancel. It decides nothing.

The instruments are ``non_stock_harness``'s: a stock, an option, a future, an
option on a future and a currency pair, each beside the instruments that
share its symbol and that its type, venue or currency tells apart from it
(the stock beside the option, the London line beside the New York one,
EUR.USD beside EUR.GBP). Each is quoted at a price of its own and a namesake
at seven times its type's usual price, so a price read from the wrong
instrument is never a plausible one.
"""
from __future__ import annotations

import math
from typing import Any, Optional
from unittest.mock import AsyncMock

from ib_async import Contract, ContractDetails, Position

from non_stock_harness import ACCOUNT_VALUE, FX_TO_BASE, INSTRUMENTS, coordinated_trader, run, same_name_as, sdk_over
from trader.data.data_access import SecurityDefinition
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import ExecutionSpec

# What the SDK is told when it asks for the positions. The broker's own book -
# what the SERVER reads - is never affected.
POSITION_READS = (
    'the book',                 # what the broker holds
    'no answer',                # the request times out
    'flat',                     # an answer from before the position existed: nothing is held
    'not a number',             # every row is there, each size NaN
    'only the namesake',        # one row: 500 of another instrument with the same symbol
)

# How a proposal names its instrument.
NAMINGS = (
    'by symbol',                # symbol + type + venue + currency; propose resolves and pins the conId
    'pinned',                   # the caller pins metadata['con_id'] and states type, venue and currency
    'pinned as conId',          # the same under the other spelling of the key
    'pinned, no venue',         # metadata['con_id'] and the type only: the pin is the whole identity
)


def _definition(contract: Contract) -> SecurityDefinition:
    return SecurityDefinition.from_contract_details(ContractDetails(contract=contract, minTick=0.01))


class Desk:
    """trader_service as the SDK sees it: the real handler for everything that
    places an order, a local catalogue for resolution, the fake broker's
    quotes - and a position answer the test chooses."""

    def __init__(self, trader, contract: Contract, namesakes: list):
        self.trader = trader
        self.api = TraderServiceApi(trader)
        self.namesakes = list(namesakes)
        self.catalogue = [_definition(each) for each in (contract, *namesakes)]
        self.position_read = 'the book'
        self.quoted: list = []                   # conId of every quote the SDK asked for, in order

    # -- resolution ---------------------------------------------------------
    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        if type(symbol) is int:
            return [row for row in self.catalogue if row.conId == symbol][:1]
        return [row for row in self.catalogue
                if row.symbol == symbol and (not sec_type or row.secType == sec_type)
                and (not exchange or exchange in (row.exchange, row.primaryExchange))]

    def resolve_contract(self, contract):
        """IB knows nothing the catalogue does not."""
        return []

    # -- the book, as the SDK is told ---------------------------------------
    def get_positions(self):
        read = self.position_read
        assert read in POSITION_READS, read
        if read == 'no answer':
            raise TimeoutError('get_positions: no reply within the RPC timeout')
        if read == 'flat':
            return []
        if read == 'only the namesake':
            return [Position(self.trader.ib_account, self.namesakes[0], 500.0, 1.0)]
        book = self.trader.get_positions()
        if read == 'not a number':
            return [Position(row.account, row.contract, float('nan'), row.avgCost) for row in book]
        return book

    # -- market and account -------------------------------------------------
    def get_snapshot(self, contract, delayed):
        self.quoted.append(int(contract.conId))
        return run(self.trader.client.get_snapshot(contract))

    def get_trades(self):
        return {trade.order.orderId: [trade] for trade in self.trader.placed}

    def get_account_values(self):
        value = {'value': str(ACCOUNT_VALUE), 'currency': 'USD'}
        return {'NetLiquidation': value, 'AvailableFunds': value, 'BuyingPower': value,
                'GrossPositionValue': {'value': '0', 'currency': 'USD'}}

    def get_portfolio_summary(self):
        return []

    def get_fx_rates(self):
        return dict(FX_TO_BASE, USD=1.0)

    def get_status(self):
        return {'require_proposal_approval': bool(self.trader.require_proposal_approval)}

    # -- the trader ---------------------------------------------------------
    def place_expressive_order(self, **kwargs):
        return run(self.api.place_expressive_order(**kwargs))

    def execution_snapshot(self, **kwargs):
        return run(self.api.execution_snapshot(**kwargs))


class Stage:
    """One instrument: the server that holds ``held`` of it (and
    ``namesake_held`` of the first instrument that shares its symbol), the
    ``Desk`` in front of that server, and the SDK over the desk. The server
    requires an approved proposal for an opening order - the setting the
    review of 2026-12-13 measured under. Nothing a test states depends on it:
    every order here comes from an approved proposal."""

    def __init__(self, directory, kind: str, held: float, namesake_held: float = 0.0):
        self.contract = INSTRUMENTS[kind]()
        self.con_id = int(self.contract.conId)
        self.namesakes = [other for other in same_name_as(self.contract)
                          if (other.secType, other.exchange, other.currency)
                          != (self.contract.secType, self.contract.exchange, self.contract.currency)]
        beside = [(other, namesake_held if index == 0 else 0) for index, other in enumerate(self.namesakes)]
        self.trader = coordinated_trader(directory, self.contract, held=held, gate_enabled=True, beside=beside)
        self.trader.require_proposal_approval = True
        self.desk = Desk(self.trader, self.contract, self.namesakes)
        self.sdk = sdk_over(self.desk)
        self.sdk._prop_store = ProposalStore(self.trader.duckdb_path)

    def book(self) -> list:
        """(conId, signed quantity) of everything the BROKER holds."""
        return sorted((int(row.contract.conId), float(row.position)) for row in self.trader.get_positions())

    def go_dark(self) -> None:
        """No market data anywhere: every quote request fails (the SDK's are
        the server's), and the server has no streaming quote either."""
        self.trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError(
            'IB error 10197: no market data during competing live session'))
        self.trader.client.ib.tickers = lambda: []


def _number(value: Any) -> Optional[float]:
    """An order field as a plain number; None for unset (ib_async 3 writes None)."""
    if value is None:
        return None
    number = float(value)
    return number if math.isfinite(number) and abs(number) < 1e300 else None


def _as_received(trade) -> dict:
    """An order as the broker received it; ``stop`` is its trigger price (None for a market order)."""
    return dict(con_id=int(trade.contract.conId), action=trade.order.action,
                quantity=float(trade.order.totalQuantity), order_type=trade.order.orderType,
                stop=_number(trade.order.auxPrice), parent=int(trade.order.parentId or 0),
                status=trade.orderStatus.status)


def naming_arguments(contract: Contract, naming: str) -> dict:
    """The keyword arguments that name ``contract`` to ``propose`` in the way ``naming`` says."""
    con_id = int(contract.conId)
    stated = dict(sec_type=contract.secType, exchange=contract.primaryExchange or contract.exchange,
                  currency=contract.currency)
    if naming == 'by symbol':
        return dict(stated, metadata=None)
    if naming == 'pinned':
        return dict(stated, metadata={'con_id': con_id})
    if naming == 'pinned as conId':
        return dict(stated, metadata={'conId': con_id})
    assert naming == 'pinned, no venue', naming
    return dict(sec_type=contract.secType, metadata={'con_id': con_id})


def play(directory, *, kind: str, held: float, action: str, quantity: Optional[float] = None,
         spec: Optional[dict] = None, naming: str = 'pinned', position_read: str = 'the book',
         working_stop: Optional[float] = None, namesake_held: float = 0.0, dark: bool = False) -> dict:
    """Run one proposal from ``propose`` to the broker and report what happened.

    ``held`` is the broker's signed position in the instrument, and
    ``namesake_held`` its position in the first instrument that shares the
    symbol. ``working_stop`` first places the operator's protective stop for
    the whole position at that trigger (a BUY stop over a short, a SELL stop
    under a long). ``position_read`` is what the SDK is told about the book
    from then on (``POSITION_READS``); the server reads the broker
    throughout. ``dark`` switches all market data off (``Stage.go_dark``).
    With no ``quantity`` propose sizes the proposal itself.
    """
    assert position_read in POSITION_READS and naming in NAMINGS
    stage = Stage(directory, kind, held, namesake_held)
    trader, desk, sdk, contract = stage.trader, stage.desk, stage.sdk, stage.contract

    if working_stop is not None:
        placed = run(desk.api.place_standalone_order(
            contract, 'BUY' if held < 0 else 'SELL', abs(held), 'STP', aux_price=working_stop))
        assert placed.is_success(), placed.error
    already = len(trader.placed)
    if dark:
        stage.go_dark()
    desk.position_read = position_read

    def working() -> list:
        return [_as_received(trade) for trade in trader.placed[:already]]

    def orders() -> list:
        return [_as_received(trade) for trade in trader.placed[already:]]

    def cancelled() -> list:
        by_id = {int(trade.order.orderId): trade for trade in trader.placed}
        return [_as_received(by_id[int(call.args[0].orderId)])
                for call in trader.client.ib.cancelOrder.call_args_list]

    report: dict = dict(book=stage.book())
    # propose's own question - does this entry reduce a position? - asked once
    # more through the method propose asks it with, so that a test can state
    # what the SDK saw instead of assuming it. (It asks for positions only.)
    report['propose_sees_a_reduction'] = bool(sdk._entry_reduces_position(stage.con_id, action))
    try:
        proposal_id, _leverage, _snapshot = sdk.propose(
            contract.symbol, action, quantity=quantity,
            execution=ExecutionSpec.from_dict(dict(spec)) if spec else None, **naming_arguments(contract, naming))
    except ValueError as refusal:
        report.update(stored=False, refusal=str(refusal), quoted=list(desk.quoted), approved=None, error=None,
                      working=working(), orders=orders(), cancelled=cancelled())
        return report
    report.update(stored=True, refusal=None, quoted=list(desk.quoted))

    reply = sdk.approve(proposal_id)
    report.update(approved=bool(reply.is_success()), error=None if reply.is_success() else str(reply.error),
                  working=working(), orders=orders(), cancelled=cancelled())
    return report


__all__ = ['NAMINGS', 'POSITION_READS', 'Desk', 'Stage', 'naming_arguments', 'play']
