"""Invariant of record: every share the broker executed is in the ledger once.

The PnL ledger, the turnover caps and every strategy's attributed inventory are
sums of ORDER_FILLED rows. A fill journaled twice doubles a position on paper;
a fill never journaled leaves shares the books do not know about; a fill
journaled at the wrong price misstates realized PnL. The order tracker learns
of a fill from evidence that arrives in no particular order and often more
than once - an order status, an execution report, a completed-order report, a
replay after a reconnect, the same things again after a restart - and until
this file "recorded exactly once" was true for the sequences somebody had
written down, all of them with small round quantities.

A Hypothesis ``RuleBasedStateMachine`` drives a REAL ``OrderLifecycleTracker``
(its SQLite journal and outbox, a real DuckDB event store, the real
``replay_execution_history``) with every interleaving of that evidence it can
generate, for three orders at once:

* a strategy's buy (client 7, order 17) that starts without its permanent id;
* ANOTHER client's sell with the same order number (client 9, order 17), also
  provisional at first;
* a manual buy placed in TWS on the first order's instrument (no API order id).

Each order executes in up to five pieces whose sizes are deliberately not
round: odd lots, blocks of thousands, fractions of a share (IB reports
quantities as Decimals, and that is how they are delivered here).

The model is the broker: the largest cumulative quantity any delivered
evidence has PROVEN for an order. Whether the tracker calls itself healthy is
not part of this property: it may refuse an echo it cannot place (that only
suspends opens) - what it may never do is get the shares wrong. After every
step, for every order:

1. the ledger's shares add up to exactly that - never more, never less;
2. no row has a quantity that is not positive;
3. no cumulative checkpoint is journaled twice;
4. when every row of the order states a price, the rows cost what the
   broker's executions cost;
5. the tracker's own rows for the order hold those same shares between
   them;
6. an order the broker never cancelled has no cancellation row, and a
   cancelled one has exactly one.

Two things are deliberately NOT generated, because the broker does not do them:

* two orders of the SAME client with the same order number. The tracker
  refuses to guess between them until one shows a permanent id (and MMR's
  order ids no longer repeat across gateway restarts); that refusal has its
  own tests (tests/test_order_identity_promotion.py);
* evidence of a fill that carries no permanent id. TWS assigns the id when it
  accepts an order, so every order status and execution it sends has one; only
  the client's own echo (PendingSubmit / PendingCancel, nothing filled) lacks
  it. The first version of this machine did generate such evidence and found
  that it is journaled twice - pinned at the end of this file as a latent gap.

The other examples at the end are pinned too: they are the smallest sequences
on which a ledger keyed by a ROUNDED cumulative quantity loses a fill.
"""
import asyncio
import dataclasses
import datetime as dt
import os
import shutil
import tempfile
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import pytest
from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule
from ib_async import Contract
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from trader.data.duckdb_store import DuckDBConnection
from trader.data.event_store import EventStore, EventType
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

ACCOUNT = 'DU_LEDGER'
AAA = Contract(conId=111, symbol='AAA', secType='STK', currency='USD')
BBB = Contract(conId=222, symbol='BBB', secType='STK', currency='USD')
TRADED_AT = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)

# name, contract, side, client id, order id, permanent id, order reference, ledger owner, provisional at first
SLOTS = (
    ('the strategy\'s buy', AAA, 'BUY', 7, 17, 1717, 'orb|mmr:intent-a', 'orb', True),
    ('another client\'s sell with the same number', BBB, 'SELL', 9, 17, 9917, 'desk|mmr:intent-b', 'desk', True),
    ('a manual buy placed in TWS', AAA, 'BUY', 0, 0, 5005, '', 'order', False),
)

_lots = st.one_of(
    st.integers(1, 9),                                              # an odd lot
    st.integers(10, 999),
    st.integers(1000, 250_000),                                     # a block
    st.decimals(min_value=D('0.01'), max_value=D('0.99'), places=2),    # a fraction of a share
    st.decimals(min_value=D('1.01'), max_value=D('99.99'), places=2),
).map(lambda value: D(str(value)))
_prices = st.decimals(min_value=D('0.50'), max_value=D('900'), places=2)
_schedules = st.lists(st.tuples(_lots, _prices), min_size=1, max_size=5)
_picks = st.integers(0, 2 ** 16)


class _BrokerOrder:
    """One order as the broker knows it, and the session's Trade object for it.

    Which evidence carries the permanent id is modelled on IB: TWS assigns the
    id when it accepts an order, and everything TWS says afterwards - every
    order status, every execution - carries it. What can lack it is the
    client's own echo (``PendingSubmit`` / ``PendingCancel`` written before
    TWS has answered) and the session's ``Order`` object, which only learns
    its id from an openOrder message that can come after the first status.
    """

    def __init__(self, slot, schedule):
        (self.name, self.contract, self.action, self.client_id, self.order_id, self.perm_id,
         self.reference, self.owner, provisional) = slot
        self.schedule = schedule
        self.endpoints, cumulative, cost = [], D(0), D(0)
        for shares, price in schedule:
            cumulative += shares
            cost += shares * price
            self.endpoints.append((cumulative, cost))
        self.total = cumulative
        self.executed = 0                   # executions that have happened AT THE BROKER
        self.cancel_requested = False       # the client has asked; TWS has not confirmed
        self.cancelled = False
        self.raced = False                  # one execution landed after the cancel
        self.acknowledged = not provisional     # TWS has said something about the order
        self.listed = not provisional           # the session's Order object carries the permanent id
        self.proven = D(0)                  # the largest cumulative quantity delivered evidence has shown
        self.trade = self.session_trade()

    # -- the broker's truth --------------------------------------------------
    def cumulative(self, executions=None) -> D:
        executions = self.executed if executions is None else executions
        return self.endpoints[executions - 1][0] if executions else D(0)

    def cost_of(self, cumulative: D) -> D:
        return next(cost for quantity, cost in self.endpoints if quantity == cumulative)

    @property
    def complete(self) -> bool:
        return self.executed == len(self.schedule)

    @property
    def finished(self) -> bool:
        return self.complete or self.cancelled

    def can_execute(self) -> bool:
        return not self.finished

    # -- what the client is handed -------------------------------------------
    def order(self, **changes) -> Order:
        fields = dict(orderId=self.order_id, clientId=self.client_id,
                      permId=self.perm_id if self.listed else 0, account=ACCOUNT, action=self.action,
                      orderType='LMT', totalQuantity=self.total, orderRef=self.reference)
        fields.update(changes)
        return Order(**fields)

    def word(self, executions) -> str:
        if self.cumulative(executions) == self.total:
            return 'Filled'
        if self.cancelled:
            return 'Cancelled'
        return 'PendingCancel' if self.cancel_requested else 'Submitted'

    def status(self, executions, *, word=None) -> OrderStatus:
        """An order status as TWS sends it: with the permanent id."""
        filled = self.cumulative(executions)
        return OrderStatus(orderId=self.order_id, clientId=self.client_id, permId=self.perm_id,
                           status=word or self.word(executions), filled=filled, remaining=self.total - filled,
                           avgFillPrice=self.cost_of(filled) / filled if filled else D(0))

    def echo(self) -> OrderStatus:
        """What ib_async writes itself when the order is placed: nothing from TWS in it."""
        return OrderStatus(orderId=self.order_id, status='PendingSubmit')

    def session_trade(self) -> Trade:
        return Trade(self.contract, self.order(),
                     self.status(self.executed) if self.acknowledged else self.echo())

    def receipt(self, number) -> Fill:
        shares, price = self.schedule[number - 1]
        cumulative, cost = self.endpoints[number - 1]
        return Fill(self.contract, Execution(
            execId=f'{self.perm_id}.{number}', time=TRADED_AT, acctNumber=ACCOUNT,
            side='BOT' if self.action == 'BUY' else 'SLD', shares=shares, price=price, permId=self.perm_id,
            clientId=self.client_id, orderId=self.order_id, cumQty=cumulative, avgPrice=cost / cumulative,
            orderRef=self.reference), CommissionReport(), TRADED_AT)

    def completed_report(self, *, with_quantity) -> Trade:
        """As TWS lists a finished order: by permanent id only."""
        order = self.order(orderId=0, clientId=0, permId=self.perm_id)
        if with_quantity:
            order.filledQuantity = self.cumulative()
        return Trade(self.contract, order, OrderStatus(status='Filled' if self.complete else 'Cancelled'))


def _frozen(trade: Trade) -> Trade:
    return Trade(trade.contract, dataclasses.replace(trade.order), dataclasses.replace(trade.orderStatus))


def _shown(trade: Trade, fill, completed: bool) -> D:
    """The cumulative quantity one piece of evidence proves."""
    shown = D(trade.orderStatus.filled or 0)
    if fill is not None:
        shown = max(shown, D(fill.execution.cumQty))
    if completed and trade.order.filledQuantity is not None:
        shown = max(shown, D(trade.order.filledQuantity))
    return shown


class FillAccountingMachine(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.directory = tempfile.mkdtemp(prefix='mmr_invariant_fills_')
        self.path = os.path.join(self.directory, 'ledger.duckdb')
        self.store = EventStore(self.path)
        # One open handle for the life of the example keeps DuckDB from
        # re-opening the file on every write and read (a 3x speed-up); the
        # store's own short-lived connections are unchanged.
        self.keeper = duckdb.connect(self.path)
        self.tracker = OrderLifecycleTracker(self.store)
        self.loop = asyncio.new_event_loop()
        self.orders: list[_BrokerOrder] = []
        self.sequence: list[tuple[_BrokerOrder, int]] = []      # executions in the order they happened
        self.delivered: list[tuple[_BrokerOrder, Trade, object, bool]] = []

    def teardown(self):
        self.tracker.close(timeout=2)
        self.loop.close()
        self.keeper.close()
        DuckDBConnection._instances.pop(self.path, None)
        shutil.rmtree(self.directory, ignore_errors=True)

    # ------------------------------------------------------------------ plumbing
    def deliver(self, *evidence, record=True):
        """Hand evidence to the tracker the way IB does: on the event loop,
        several pieces in one turn, with no wait for the journal in between."""
        async def on_the_loop():
            for order, trade, fill, completed in evidence:
                if fill is None:
                    self.tracker.on_trade(trade, completed=completed)
                else:
                    self.tracker.on_execution(trade, fill, completed=completed)

        self.loop.run_until_complete(on_the_loop())
        for order, trade, fill, completed in evidence:
            order.proven = max(order.proven, _shown(trade, fill, completed))
            if record:
                self.delivered.append((order, _frozen(trade), fill, completed))

    def live_status(self, order):
        """TWS reports the order's state; ib_async updates the session's Trade in place."""
        order.acknowledged = True
        status = order.status(order.executed)
        for field in dataclasses.fields(status):
            setattr(order.trade.orderStatus, field.name, getattr(status, field.name))
        return order, order.trade, None, False

    def pick(self, number, wanted):
        candidates = [order for order in self.orders if wanted(order)]
        return candidates[number % len(candidates)]

    def some(wanted):                                           # noqa: N805 - a precondition factory
        return precondition(lambda self: any(wanted(order) for order in self.orders))

    def ledger(self, order=None) -> list:
        rows = sorted(self.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED),
                      key=lambda event: event.id)
        if order is None:
            return rows
        return [row for row in rows
                if (row.conid, row.action, row.strategy_name) == (order.contract.conId, order.action, order.owner)]

    def restart_session(self, *, new_tracker):
        if new_tracker:
            self.tracker.close(timeout=5)
            self.tracker = OrderLifecycleTracker(self.store)
        for order in self.orders:
            order.acknowledged = order.listed = True            # a new session lists every order with its id
            order.trade = order.session_trade()

    # ------------------------------------------------------------------ the book
    @initialize(schedules=st.tuples(_schedules, _schedules, _schedules))
    def open_the_book(self, schedules):
        self.orders = [_BrokerOrder(slot, schedule) for slot, schedule in zip(SLOTS, schedules)]

    # ------------------------------------------------------------------ executions
    @some(_BrokerOrder.can_execute)
    @rule(number=_picks)
    def an_execution_is_heard_as_an_order_status(self, number):
        order = self.pick(number, _BrokerOrder.can_execute)
        order.executed += 1
        self.sequence.append((order, order.executed))
        self.deliver(self.live_status(order))

    @some(_BrokerOrder.can_execute)
    @rule(number=_picks)
    def an_execution_is_heard_as_an_execution_report(self, number):
        order = self.pick(number, _BrokerOrder.can_execute)
        order.executed += 1
        self.sequence.append((order, order.executed))
        self.deliver((order, order.trade, order.receipt(order.executed), False))

    @some(_BrokerOrder.can_execute)
    @rule(number=_picks, report_first=st.booleans())
    def an_execution_is_heard_both_ways_in_one_turn(self, number, report_first):
        order = self.pick(number, _BrokerOrder.can_execute)
        order.executed += 1
        self.sequence.append((order, order.executed))
        report = (order, order.trade, order.receipt(order.executed), False)
        if report_first:
            self.deliver(report)
            self.deliver(self.live_status(order))
        else:
            self.deliver(self.live_status(order), report)

    @some(_BrokerOrder.can_execute)
    @rule(number=_picks)
    def an_execution_is_heard_by_nobody(self, number):
        order = self.pick(number, _BrokerOrder.can_execute)
        order.executed += 1
        self.sequence.append((order, order.executed))

    # ------------------------------------------------------------------ late, repeated and regressing evidence
    @some(lambda order: order.executed > 0)
    @rule(number=_picks, which=_picks)
    def an_earlier_execution_report_arrives(self, number, which):
        order = self.pick(number, lambda order: order.executed > 0)
        self.deliver((order, order.trade, order.receipt(1 + which % order.executed), False))

    @some(lambda order: order.executed > 0)
    @rule(number=_picks, which=_picks)
    def an_old_order_status_is_reported_again(self, number, which):
        """On a different Trade object, as a replayed openOrder / orderStatus pair is."""
        order = self.pick(number, lambda order: order.executed > 0)
        executions = which % (order.executed + 1)
        word = 'Filled' if order.cumulative(executions) == order.total else 'Submitted'     # what TWS said then
        stale = Trade(order.contract, order.order(), order.status(executions, word=word))
        self.deliver((order, stale, None, False))

    @rule(number=_picks)
    def the_current_order_status_is_reported(self, number):
        self.deliver(self.live_status(self.pick(number, lambda order: True)))

    @some(lambda order: not order.acknowledged)
    @rule(number=_picks)
    def the_client_s_own_echo_is_observed(self, number):
        """Before TWS has said anything: PendingSubmit, no permanent id, nothing filled."""
        order = self.pick(number, lambda order: not order.acknowledged)
        self.deliver((order, order.trade, None, False))

    @some(lambda order: not order.listed)
    @rule(number=_picks)
    def tws_lists_the_order_with_its_permanent_id(self, number):
        """openOrder: the session's Order object learns its id (a status comes with it)."""
        order = self.pick(number, lambda order: not order.listed)
        order.listed = True
        order.trade.order.permId = order.perm_id
        self.deliver(self.live_status(order))

    # ------------------------------------------------------------------ the end of an order
    @some(lambda order: order.can_execute() and not order.cancel_requested)
    @rule(number=_picks)
    def the_client_asks_to_cancel(self, number):
        """ib_async marks the session's Trade PendingCancel itself, before TWS answers."""
        order = self.pick(number, lambda order: order.can_execute() and not order.cancel_requested)
        order.cancel_requested = True
        order.trade.orderStatus.status = 'PendingCancel'
        self.deliver((order, order.trade, None, False))

    @some(_BrokerOrder.can_execute)
    @rule(number=_picks)
    def the_remainder_is_cancelled(self, number):
        order = self.pick(number, _BrokerOrder.can_execute)
        order.cancelled = True
        self.deliver(self.live_status(order))

    @some(lambda order: order.cancelled and not order.raced and not order.complete)
    @rule(number=_picks)
    def an_execution_lands_after_the_cancel(self, number):
        """The fill raced the cancel: its report arrives on an order already Cancelled."""
        order = self.pick(number, lambda order: order.cancelled and not order.raced and not order.complete)
        order.raced = True
        order.executed += 1
        self.sequence.append((order, order.executed))
        self.deliver((order, order.trade, order.receipt(order.executed), False))

    @some(lambda order: order.finished)
    @rule(number=_picks, with_quantity=st.booleans())
    def a_completed_order_report_arrives(self, number, with_quantity):
        order = self.pick(number, lambda order: order.finished)
        self.deliver((order, order.completed_report(with_quantity=with_quantity), None, True))

    # ------------------------------------------------------------------ replays, restarts, crashes
    @rule(restart_first=st.booleans(), answered=st.lists(st.booleans(), max_size=15))
    def the_broker_s_history_is_replayed(self, restart_first, answered):
        """A reconnect (or a restart and a connect): the real replay, fed what
        the broker would answer - every working order with its current status,
        every finished one with its executed quantity, and whatever part of
        the execution history the answer happens to hold (IB's is bounded)."""
        self.restart_session(new_tracker=restart_first)
        working = [order.trade for order in self.orders if not order.finished]
        finished = [order.completed_report(with_quantity=True) for order in self.orders if order.finished]
        answered = answered + [True] * len(self.sequence)
        receipts = [order.receipt(number) for (order, number), kept in zip(self.sequence, answered) if kept]
        broker = SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=finished),
                                 reqExecutionsAsync=AsyncMock(return_value=receipts),
                                 trades=lambda: working + finished)
        self.loop.run_until_complete(replay_execution_history(broker, self.tracker))
        assert self.tracker.flush(10.0), self.tracker.health
        self.tracker.mark_replay_complete()
        for order in self.orders:
            order.proven = order.cumulative()               # everything the broker did has now been shown

    @rule()
    def the_process_restarts(self):
        self.restart_session(new_tracker=True)

    @rule(heard=st.lists(st.booleans(), min_size=len(SLOTS), max_size=len(SLOTS)))
    def the_process_restarts_and_hears_the_broker_before_its_journal_is_attached(self, heard):
        """Trader builds its tracker with no store and wires one in later; what
        arrives in between must be reconciled with what the journal holds."""
        self.tracker.close(timeout=5)
        self.tracker = OrderLifecycleTracker(None)
        for order in self.orders:
            order.acknowledged = order.listed = True
            order.trade = order.session_trade()
        self.deliver(*[self.live_status(order) for order, told in zip(self.orders, heard) if told])
        self.tracker.set_event_store(self.store)

    @rule(then_restart=st.booleans())
    def the_ledger_write_is_acknowledged_too_late(self, then_restart):
        """The crash window: DuckDB committed the rows, the journal never
        learned of it. They are delivered again - and must not be written again."""
        assert self.tracker.flush(10.0), self.tracker.health
        with self.tracker._journal.transaction() as journal:
            journal.execute('UPDATE broker_event_outbox SET delivered=0')
        if then_restart:
            self.restart_session(new_tracker=True)

    @precondition(lambda self: self.delivered)
    @rule(length=_picks)
    def everything_heard_so_far_is_heard_again(self, length):
        """Replaying any prefix of the evidence adds nothing."""
        assert self.tracker.flush(10.0), self.tracker.health
        before = [(row.id, row.quantity, row.price) for row in self.ledger()]
        prefix = self.delivered[:1 + length % len(self.delivered)]
        self.deliver(*[(order, _frozen(trade), fill, completed) for order, trade, fill, completed in prefix],
                     record=False)
        assert self.tracker.flush(10.0), self.tracker.health
        assert [(row.id, row.quantity, row.price) for row in self.ledger()] == before

    # ------------------------------------------------------------------ the invariants
    @invariant()
    def the_ledger_holds_what_the_broker_has_proven(self):
        assert self.tracker.flush(10.0), self.tracker.health
        everything = self.ledger()
        checkpoints = [(row.metadata['broker_identity'], row.metadata['cumulative_filled']) for row in everything]
        assert len(checkpoints) == len(set(checkpoints)), 'a cumulative checkpoint was journaled twice'
        assert sum(len(self.ledger(order)) for order in self.orders) == len(everything), 'a row belongs to no order'
        cancellations = self.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
        rows_by_order = {}
        for row in self.tracker.snapshot():
            rows_by_order.setdefault((row['conId'], row['action'], row['orderRef']), []).append(row)

        for order in self.orders:
            where = f'{order.name}: schedule {order.schedule}, executed {order.executed}'
            fills = self.ledger(order)
            proven = float(order.proven)
            assert all(row.quantity > 0 for row in fills), where
            assert sum(row.quantity for row in fills) == pytest.approx(proven, rel=1e-12, abs=1e-12), where
            if fills and all(row.metadata['price_evaluable'] for row in fills):
                assert sum(row.quantity * row.price for row in fills) == pytest.approx(
                    float(order.cost_of(order.proven)), rel=1e-9), where

            # The tracker's own view. Its rows for the order hold the same shares
            # between them (an order known only by the client's echo and later
            # listed as completed can be two rows; they must not both claim a fill).
            tracked = rows_by_order.get((order.contract.conId, order.action, order.owner), [])
            assert sum(row['filled'] for row in tracked) == pytest.approx(proven, rel=1e-12, abs=1e-12), where

            cancelled = [row for row in cancellations
                         if (row.conid, row.action, row.strategy_name) == (order.contract.conId, order.action,
                                                                           order.owner)]
            assert len(cancelled) == (1 if order.cancelled else 0), where


FillAccountingMachine.TestCase.settings = settings(
    max_examples=25,
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large, HealthCheck.filter_too_much],
    # A failing sequence is reported as it was generated, not minimised. One
    # example drives a real journal and a real ledger (about half a second),
    # and Hypothesis works on a failure for up to five minutes - longer than
    # the suite's per-test timeout, so a red run ended in a timeout that showed
    # no sequence at all, and each mutant that only this machine kills cost
    # the mutation pass minutes. What is generated, and so what is caught, is
    # the same. To have a failure minimised, delete this line and run this
    # file alone with --timeout=0.
    phases=(Phase.explicit, Phase.reuse, Phase.generate, Phase.target),
)

TestFillAccounting = FillAccountingMachine.TestCase


# ---------------------------------------------------------------------------------------------
# Pinned: the smallest sequences that lose a fill when the checkpoint key is a rounded quantity.
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def book(tmp_path):
    store = EventStore(str(tmp_path / 'ledger.duckdb'))
    tracker = OrderLifecycleTracker(store)
    yield SimpleNamespace(
        tracker=tracker,
        quantities=lambda: [row.quantity for row in sorted(
            store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED), key=lambda event: event.id)])
    tracker.close(timeout=2)


def _report(book, schedule):
    order = _BrokerOrder(SLOTS[2], schedule)
    for executed in range(1, len(schedule) + 1):
        order.executed = executed
        book.tracker.on_trade(Trade(order.contract, order.order(), order.status(executed)))


def test_three_shares_after_a_block_of_1231_are_journaled(book):
    """1,231 then 1,234 executed: both print as 1.23e+03 to three significant digits."""
    _report(book, [(D(1231), D('10.00')), (D(3), D('10.02'))])
    assert book.quantities() == [1231, 3]


def test_a_quarter_share_after_a_whole_one_is_journaled(book):
    """1 then 1.25 executed: both are 1 to the nearest share."""
    _report(book, [(D(1), D('10.00')), (D('0.25'), D('10.02')), (D('0.2'), D('10.04'))])
    assert book.quantities() == [1, 0.25, pytest.approx(0.2)]


def test_twelve_significant_digits_separate_a_hundredth_of_a_share_in_a_million(book):
    """The key as it is today keeps twelve significant digits: enough for a
    hundredth of a share on top of a position of a hundred million."""
    _report(book, [(D(100_000_000), D('1.00')), (D('0.01'), D('1.00')), (D('0.01'), D('1.00'))])
    assert book.quantities() == [100_000_000, pytest.approx(0.01, rel=1e-6), pytest.approx(0.01, rel=1e-6)]


def test_a_receipt_for_part_of_what_the_order_status_already_shows_does_not_shrink_the_fill(book):
    """After a reconnect the order's status says 60 executed and the bounded
    execution history holds only the first receipt, for 40. Sixty shares
    traded; a ledger that took the receipt's cumulative for the whole fill
    would lose twenty. (The machine reaches this through its replay rule about
    one run in three; pinned so that it is reached every time.)"""
    order = _BrokerOrder(SLOTS[2], [(D(40), D('10.00')), (D(20), D('10.30')), (D(40), D('10.10'))])
    order.executed = 2
    book.tracker.on_execution(Trade(order.contract, order.order(), order.status(2)), order.receipt(1))
    assert sum(book.quantities()) == 60


def test_two_orders_with_the_same_number_that_have_executed_the_same_quantity_are_both_journaled(book):
    """Order numbers are per client: the strategy's buy and another client's
    sell are both numbered 17, and each has executed 100 shares. Two hundred
    shares traded, in two orders. A ledger that knew a fill by its order's
    NUMBER and cumulative quantity would take the second for the first told
    again, and keep one. (The machine reaches such a pair in fewer than half
    of its runs; pinned so that it is reached every time.)"""
    buy = _BrokerOrder(SLOTS[0], [(D(100), D('10.00'))])        # client 7, order 17, AAA
    sell = _BrokerOrder(SLOTS[1], [(D(100), D('20.00'))])       # client 9, order 17, BBB
    for order in (buy, sell):
        order.executed = 1
        book.tracker.on_trade(Trade(order.contract, order.order(), order.status(1)))
    assert book.quantities() == [100, 100]


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP07-C (latent): a fill journaled from evidence that carries no permanent id is journaled AGAIN when '
    'the completed-order report (permanent id only, no order id) arrives - nothing links the two identities'))
def test_a_fill_heard_without_a_permanent_id_is_not_counted_again_by_the_completed_order_report(book):
    """The counterexample the first version of the machine shrank to: one share,
    reported by an order status that carries no permanent id, then listed as a
    completed order. One share traded; the ledger must not say two.

    Latent: ib_async 3.1 gives no sign that TWS reports a fill without the
    order's permanent id. The tracker's own identity tests do treat such
    evidence as reachable, and a fix (link by the order reference, which
    carries MMR's intent id) costs nothing - so the gap is pinned, not waved
    through."""
    order = _BrokerOrder(SLOTS[0], [(D(1), D('0.50'))])
    order.executed = 1
    heard = Trade(order.contract, order.order(), order.status(1))
    heard.orderStatus.permId = 0
    book.tracker.on_trade(heard)
    book.tracker.on_trade(order.completed_report(with_quantity=True), completed=True)
    assert book.quantities() == [1]
