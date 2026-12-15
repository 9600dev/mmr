"""The world the in-memory-journal tests run in. Support for
``test_no_opening_under_the_in_memory_journal.py`` and
``test_exits_under_the_in_memory_journal.py``; it holds no test.

WHAT IS REAL
    Everything that decides: ``TraderServiceApi`` (the RPC handlers), ``Trader``
    with its intent claim, flip split and gates, the placement chokepoint, the
    reduction coordinator, the lifecycle tracker, and BOTH journals - the
    durable SQLite sidecar on a temp database and the in-memory
    ``EmergencyOrderJournal`` the Trader falls back to. The Trader is the review
    harness's (``tests/review/test_review_order_contract.py::_coordinated_trader``).

WHAT IS FAKE
    The broker, which acknowledges every order and never fills one, and storage
    trouble, which is injected at one named journal operation at a time
    (``Desk.storage``) - the journal's own code runs for everything else.

    Three instruments, so that a size or an identity error shows: a stock, an
    option on it (multiplier 100, its own conId) and a currency pair. Bid, ask
    and last differ.

WHAT IS RECORDED
    Every order handed to the broker, with every field that differs from a
    blank ``Order`` (``Desk.orders``), every cancel sent (``Desk.cancels``), and
    what each journal holds (``Desk.in_memory`` / ``Desk.durable``).
"""
import asyncio
import contextlib
import dataclasses
import datetime as dt
import pathlib
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from ib_async import Forex, Option, Order, OrderStatus, Position, Stock, Trade

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

CLIENT_ID = 7                   # the review harness's trading_runtime_ib_client_id
ACCOUNT = 'DU_REVIEW_FAKE'      # ...and its account
MARKET = {'order_type': 'MARKET'}


def stock():
    return Stock('AUDIT', 'SMART', 'USD', conId=100)


def option():
    """Same ticker as the stock, another instrument: 100 shares per contract."""
    return Option('AUDIT', '20271217', 20, 'P', 'SMART', multiplier='100', currency='USD', conId=300)


def forex():
    return Forex('EURUSD', conId=400)


INSTRUMENTS = {100: stock, 300: option, 400: forex}
# conId -> (last, close, bid, ask)
_QUOTES = {100: (10.0, 9.9, 9.98, 10.02), 300: (2.0, 1.9, 1.95, 2.05), 400: (1.1, 1.09, 1.0998, 1.1002)}

# Where storage fails, for the duration of one ``with desk.storage(...)``.
HEALTHY = 'healthy'
UNREACHABLE = 'the journal cannot be reached'
NO_CLAIM = 'the claim cannot be written'
NO_RESERVATION = 'no reservation can be written'
NO_EXIT_RESERVATION = "an exit's reservation cannot be written"
NO_OPENING_RESERVATION = "an opening's reservation cannot be written"
_RESERVATIONS_THAT_FAIL = {NO_RESERVATION: (True, False), NO_EXIT_RESERVATION: (True,),
                           NO_OPENING_RESERVATION: (False,)}


def reducible(action, held):
    """Shares of ``held`` that ``action`` can reduce. Written out here, independently of the
    production splitter: an oracle that asks the code under test cannot fail when it is wrong."""
    return float(abs(held)) if (action == 'SELL' and held > 0) or (action == 'BUY' and held < 0) else 0.0


def _order_fields(order):
    blank = Order()
    return {field.name: getattr(order, field.name) for field in dataclasses.fields(order)
            if getattr(order, field.name) != getattr(blank, field.name)}


class Desk:
    """One trader process, its broker and its two journals."""

    def __init__(self, directory, held=None, proposal_gate=False):
        server = self.server = _coordinated_trader(pathlib.Path(directory), held=0)
        self.held = dict(held or {})                    # conId -> signed position; tests may change it
        server.get_positions = lambda: [Position(server.ib_account, INSTRUMENTS[conid](), quantity, 10.0)
                                        for conid, quantity in self.held.items() if quantity]
        server.require_proposal_approval = proposal_gate
        server.risk_gate = RiskGate(RiskLimits(), server.event_store)
        server.startup_time = dt.datetime(2026, 12, 8, 15, 0)       # read only when a refusal is formatted
        # The harness's in-memory event store compares naive with aware
        # timestamps once the lifecycle tracker has written to it; the gates
        # only need WHICH submissions exist.
        events = server.event_store
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        quotes = {conid: SimpleNamespace(contract=INSTRUMENTS[conid](), last=last, close=close, bid=bid, ask=ask)
                  for conid, (last, close, bid, ask) in _QUOTES.items()}
        server.client.ib.tickers = lambda: list(quotes.values())
        # ... each of which says, when it is read, that it was received just now and is live data
        server.client.get_snapshot = AsyncMock(side_effect=lambda contract: live_now(quotes[contract.conId]))
        self.orders, self.cancels = [], []
        place = server.client.subscribe_place_order.side_effect

        async def recorded_place(contract, order):
            self.orders.append(dict(_order_fields(order), conId=contract.conId))
            return await place(contract, order)

        server.client.subscribe_place_order.side_effect = recorded_place
        cancel = server.client.ib.cancelOrder.side_effect

        def recorded_cancel(order):
            self.cancels.append(order.orderId)
            return cancel(order)

        server.client.ib.cancelOrder.side_effect = recorded_cancel
        self.api = TraderServiceApi(server)

    async def books_are_read(self):
        """A running service has read its reservations before any outage; a
        fresh process with an unreadable journal must not invent free capacity."""
        for factory in INSTRUMENTS.values():
            await self.server.unobserved_reduction_quantity(factory(), 'SELL')

    # -- storage trouble ------------------------------------------------------

    @contextlib.contextmanager
    def storage(self, state, failure=None):
        failure = failure or OSError('database or disk is full')
        if state == HEALTHY:
            yield
            return
        if state == UNREACHABLE:
            target, name, stand_in = self.server, 'server_order_journal', MagicMock(side_effect=failure)
        else:
            target = self.server.server_order_journal()
            if state == NO_CLAIM:
                name, stand_in = 'claim', MagicMock(side_effect=failure)
            else:
                name, written, fails_for = 'reserve_order', target.reserve_order, _RESERVATIONS_THAT_FAIL[state]

                def stand_in(*identity, **scope):
                    if scope.get('is_exit') in fails_for:
                        raise failure
                    return written(*identity, **scope)

        setattr(target, name, stand_in)
        try:
            yield
        finally:
            delattr(target, name)

    # -- what callers ask -----------------------------------------------------

    def expressive(self, action, quantity, intent='', contract=None, spec=None, owner='orb_wds'):
        """approve, the auto-executor's orders."""
        return self.server.place_expressive_order(contract or stock(), action, quantity, spec or MARKET,
                                                  algo_name=owner, client_intent_id=intent)

    def rpc_expressive(self, action, quantity, intent='', contract=None, spec=None, owner='orb_wds'):
        """The same through its RPC handler (the proposal gate, when it is on)."""
        return self.api.place_expressive_order(contract or stock(), action, quantity, spec or MARKET,
                                               algo_name=owner, client_intent_id=intent)

    def simple(self, action, quantity, intent='', contract=None, owner='orb_wds', limit=None):
        """mmr buy / sell / close."""
        return self.api.place_order_simple(contract or stock(), action, equity_amount=None, quantity=quantity,
                                           limit_price=limit, market_order=limit is None, algo_name=owner,
                                           client_intent_id=intent)

    def standalone(self, action, quantity, order_type, intent='', contract=None, owner='orb_wds', **prices):
        """mmr protect, the disaster stop."""
        return self.api.place_standalone_order(contract or stock(), action, quantity, order_type, order_ref=owner,
                                               client_intent_id=intent, **prices)

    def resize(self, target, intent='', contract=None):
        return self.api.resize_position(contract or stock(), target, client_intent_id=intent)

    def emergency_close(self, conid, quantity, strategy, intent):
        """The executor's reduction-only recovery path."""
        return self.api.emergency_close_position(conid, quantity, strategy, intent)

    def ask(self, path, action, quantity, intent='', **more):
        return getattr(self, path)(action, quantity, intent, **more)

    # -- the world moves ------------------------------------------------------

    def foreign_working_stop(self, quantity, order_id=900, owner='other_strategy', action='SELL', contract=None):
        """Another owner's protective stop, working at the broker."""
        trade = Trade(contract or stock(),
                      Order(orderId=order_id, clientId=CLIENT_ID, action=action, totalQuantity=quantity,
                            orderType='STP', auxPrice=8, account=self.server.ib_account, orderRef=owner),
                      OrderStatus(orderId=order_id, status='Submitted', filled=0, remaining=quantity))
        self.server.placed.append(trade)
        return trade

    def broker_finishes_every_order(self, status='Cancelled'):
        """The broker reports every working order finished with nothing filled."""
        for trade in self.server.placed:
            if trade.orderStatus.status not in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive'):
                trade.orderStatus.status = status
                self.server.order_tracker.on_trade(trade)

    # -- what is left ---------------------------------------------------------

    def sent(self):
        """(side, size) of every order handed to the broker, in order."""
        return [(order['action'], float(order['totalQuantity'])) for order in self.orders]

    @property
    def memory(self):
        return getattr(self.server, '_emergency_order_journal', None)

    @staticmethod
    def _reservations(journal):
        return sorted((row['order_id'], row['action'], row['quantity'], row['is_exit'])
                      for row in journal.list_reservations(None, True))

    def in_memory(self):
        """(order id, side, size, is_exit) of every reservation the in-memory journal holds."""
        return [] if self.memory is None else self._reservations(self.memory)

    def durable(self):
        """...and of every reservation the durable journal holds."""
        return self._reservations(self.server.server_order_journal())

    def next_order_id(self):
        """The id the gateway hands out next (this takes it)."""
        return self.server.client.ib.client.getReqId()

    def close(self):
        tracker = self.server.order_tracker
        tracker.close(timeout=1)
        if tracker._journal is not None:
            tracker._journal.close()
        if tracker._temporary is not None:
            tracker._temporary.cleanup()
        journal = getattr(self.server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


@contextlib.contextmanager
def desk(held=None, **options):
    """A desk on its own temp database, closed and removed afterwards."""
    with tempfile.TemporaryDirectory(prefix='mmr-in-memory-journal-') as directory:
        made = Desk(directory, held, **options)
        try:
            yield made
        finally:
            made.close()


def outcome_of(result):
    """The structured outcome of a position-crossing order, which the two order
    paths carry in different places."""
    return result.obj if isinstance(result.obj, dict) else getattr(result, 'execution_outcome', None)


def run(awaitable_factory):
    """Run one coroutine on a loop of its own (for generated runs, which are not async tests)."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(awaitable_factory())
    finally:
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()
