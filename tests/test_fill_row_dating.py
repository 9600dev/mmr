"""How a fill row is dated - stated, because until now nothing did.

Every reader of the ledger works by time: the PnL ledger pairs fills in
timestamp order, "realized today" and the daily turnover cap cut at a day
boundary, the order-rate limit counts back one hour. An ORDER_FILLED row whose
timestamp was stripped of its zone, a day early or eleven hours late passed
all 1,511 tests that reach the order tracker: no assertion in the suite named
the time or the zone of a fill row (the only uses were as a sort key).

The rule as the code has it today, and as these tests pin it:

1. A fill row is dated at the instant MMR OBSERVED the fill - not at the
   execution's own time. For a live fill the two are milliseconds apart. For a
   fill learned in a reconnect replay they can be a day apart: yesterday's stop
   is then "realized today". Whether the row should carry the execution time
   instead is the owner's decision (register, decision 13); the execution time
   itself is kept, in the receipt.
2. Nor is it dated when the row is WRITTEN. Between the hearing and the row
   there are two writes - the tracker's own journal, then the ledger - and
   either can be late: a busy journal, a ledger held by a bulk writer, a
   process that dies in between and delivers its outbox at the next start.
   The row says when the fill was heard, however long the writing took.
   Nor when its TURN came: before the first write an observation waits - in
   the queue behind whatever the worker is held on, for a journal that
   refused it, or for a journal that is not attached yet - and the instant
   the worker reaches it is as far from the hearing as that wait was long.
   Nor by its ORDER: when several things said about one order wait together
   - two pieces of a fill, a cancellation - each row reads the hearing of
   the thing it records, not the last that was heard about the order.
3. It is stored in the ledger's own clock: the naive wall time of the writing
   process's zone, to the microsecond. That is the clock of a row stamped
   ``datetime.now()`` - which is how the executioner stamps an ORDER_SUBMITTED
   row before it hands it to the tracker (read from executioner.py, not tested
   here). What IS tested: a submission stamped so and a fill heard at the same
   instant leave the tracker's outbox with the same timestamp, so one day
   window fits both.

The clock is the test's (no assertion reads the wall clock): it stands still
unless a test moves it, and where "observed" and "written" are told apart it
is moved three hours between the two. The process zone is pinned per test; a
zone other than UTC is what tells "converted" from "stripped".
"""
import asyncio
import datetime as dt
import itertools
import os
import sqlite3
import threading
import time
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from hypothesis import HealthCheck, Phase, example, given, settings, strategies as st
from ib_async import Contract
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.trading import order_lifecycle
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

OBSERVED = dt.datetime(2026, 12, 8, 20, 0, 0, 123456, tzinfo=dt.timezone.utc)       # Tuesday 15:00 New York
ZONES = ['America/New_York', 'Asia/Kolkata', 'Australia/Sydney', 'UTC']
ACCOUNT = 'DU_DATING'
BBB = Contract(conId=222, symbol='BBB', secType='STK', currency='USD')


def wall(instant: dt.datetime, zone: str) -> dt.datetime:
    """The reading of a clock on the wall in ``zone`` at ``instant``."""
    return instant.astimezone(ZoneInfo(zone)).replace(tzinfo=None)


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    """A tracker whose clock the test sets, in a process zone the test sets."""
    before = os.environ.get('TZ')
    clock = SimpleNamespace(now=OBSERVED)

    class Frozen(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.now.astimezone(tz)

    monkeypatch.setattr(order_lifecycle, 'dt', SimpleNamespace(datetime=Frozen, timezone=dt.timezone))
    opened = []

    def open_in(zone):
        os.environ['TZ'] = zone
        time.tzset()
        store = EventStore(str(tmp_path / 'events.duckdb'))
        tracker = OrderLifecycleTracker(store)
        opened.append(tracker)
        return SimpleNamespace(
            tracker=tracker, store=store, clock=clock,
            fills=lambda: sorted(store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED),
                                 key=lambda event: (event.timestamp, event.id)))

    try:
        yield open_in
    finally:
        for tracker in opened:
            tracker.close(timeout=2)
        if before is None:
            os.environ.pop('TZ', None)
        else:
            os.environ['TZ'] = before
        time.tzset()


def sell(order_id, perm_id, *, total='12.5', filled=0, average=0, status='Submitted'):
    order = Order(orderId=order_id, permId=perm_id, clientId=7, account=ACCOUNT, totalQuantity=D(total),
                  action='SELL', orderType='STP', orderRef='vwap|mmr:i-exit')
    return Trade(BBB, order, OrderStatus(orderId=order_id, clientId=7, permId=perm_id, status=status,
                                         filled=D(filled), remaining=D(total) - D(filled),
                                         avgFillPrice=D(average)))


def receipt(exec_id, order_id, perm_id, *, at, shares='12.5', cum='12.5', price='20.125'):
    return Fill(BBB, Execution(execId=exec_id, time=at, orderId=order_id, clientId=7, permId=perm_id,
                               acctNumber=ACCOUNT, side='SLD', shares=D(shares), cumQty=D(cum), price=D(price),
                               avgPrice=D(price), orderRef='vwap|mmr:i-exit'), CommissionReport(), at)


@pytest.mark.parametrize('zone', ZONES)
def test_a_fill_row_carries_the_instant_it_was_observed_on_the_ledger_s_clock(ledger, zone):
    """Stripped of its zone the row would sit hours away from the submission
    beside it (and on the other side of midnight for half the day); a day
    early or eleven hours late it leaves "today" altogether."""
    book = ledger(zone)
    book.tracker.on_trade(sell(31, 3131, filled='12.5', average='20.125', status='Filled'))
    row, = book.fills()
    assert row.timestamp == wall(OBSERVED, zone)
    assert row.timestamp.tzinfo is None and row.timestamp.microsecond == 123456
    assert (row.action, row.quantity, row.price) == ('SELL', 12.5, 20.125)
    # The day window a reader cuts on this clock holds the row; the next day's does not.
    midnight = wall(OBSERVED, zone).replace(hour=0, minute=0, second=0, microsecond=0)
    assert [event.id for event in book.store.query_since(midnight, EventType.ORDER_FILLED)] == [row.id]
    assert book.store.query_since(midnight + dt.timedelta(days=1), EventType.ORDER_FILLED) == []


@pytest.mark.parametrize('zone', ['America/New_York', 'Asia/Kolkata'])
@pytest.mark.parametrize('path', ['live execution', 'replayed execution'])
def test_a_fill_is_dated_when_it_was_learned_not_when_it_traded(ledger, zone, path):
    """The stop traded 27 hours before MMR heard of it (a reconnect after an
    outage). TODAY the row is dated at the hearing; the execution's own time
    survives in the receipt. Pinned as found - see the module docstring."""
    book = ledger(zone)
    traded = OBSERVED - dt.timedelta(hours=27)
    fill = receipt('stop-fill', 31, 3131, at=traded)
    if path == 'live execution':
        book.tracker.on_execution(sell(31, 3131), fill)
    else:
        done = sell(0, 3131, status='Filled')
        done.order.clientId, done.order.filledQuantity = 0, D('12.5')
        ib = SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=[done]),
                             reqExecutionsAsync=AsyncMock(return_value=[fill]), trades=lambda: [])
        asyncio.run(replay_execution_history(ib, book.tracker))
        assert book.tracker.flush(10.0)
    row, = book.fills()
    assert row.timestamp == wall(OBSERVED, zone)
    assert row.timestamp != wall(traded, zone)
    assert row.metadata['execId'] == 'stop-fill'
    stored, = book.tracker.execution_receipts()
    assert dt.datetime.fromisoformat(stored['time']) == traded, 'the execution time is kept, in the receipt'


LATE_WRITES = ['the tracker\'s journal is busy', 'the ledger is locked',
               'the process dies before the ledger is written']


def heard_on_the_loop(tracker, trade) -> None:
    """As IB delivers it: on a running event loop, where the tracker hands the
    observation to its worker and does not wait for any write."""
    async def hear():
        tracker.on_trade(trade)

    asyncio.run(hear())


@pytest.mark.parametrize('late', LATE_WRITES)
def test_a_fill_row_that_is_written_late_is_still_dated_when_the_fill_was_heard(ledger, late):
    """The fill is heard at 15:00:00.123456 New York. Three hours pass on the
    clock before its row can stand in the ledger, for one of three reasons:

    * the tracker's own journal is busy, so the observation waits in memory;
    * the ledger refuses the row (another writer holds DuckDB) and takes it
      on a later attempt;
    * the ledger refuses the row and the process dies; the row is in the
      journal's outbox, and the NEXT process delivers it.

    In all three the row reads 15:00:00.123456. Dated at the write it would
    read 18:00 - a lag that is zero on a quiet day and unbounded on the day
    the ledger was locked or the service was down, which is the day somebody
    reads "realized today" and the turnover window most carefully."""
    zone = 'America/New_York'
    book = ledger(zone)
    fill = sell(31, 3131, filled='12.5', average='20.125', status='Filled')
    if late == 'the tracker\'s journal is busy':
        with book.tracker._journal.transaction():           # held: the worker cannot journal the observation
            heard_on_the_loop(book.tracker, fill)
            book.clock.now = OBSERVED + dt.timedelta(hours=3)
    else:
        write, refused = book.store.append_once, threading.Event()

        def locked(event, identity):
            if refused.is_set() and late == 'the ledger is locked':
                return write(event, identity)
            if not refused.is_set():
                book.clock.now = OBSERVED + dt.timedelta(hours=3)       # time passes before it can be written
                refused.set()
            raise OSError('the ledger is held by another writer')

        book.store.append_once = locked
        heard_on_the_loop(book.tracker, fill)
        assert refused.wait(10.0), 'the row was due, and the ledger refused it'
        if late == 'the process dies before the ledger is written':
            assert book.fills() == []
            book.tracker.close(timeout=0)                   # nothing more is written by this process
            book = ledger(zone)                             # the next start: same journal, same ledger

    assert book.tracker.flush(10.0), book.tracker.health
    assert book.clock.now == OBSERVED + dt.timedelta(hours=3)
    row, = book.fills()
    assert row.timestamp == wall(OBSERVED, zone)
    assert (row.action, row.quantity, row.price, row.timestamp.microsecond) == ('SELL', 12.5, 20.125, 123456)


# ---------------------------------------------------------------------------------------------
# Before the first write: an observation that waits its turn
# ---------------------------------------------------------------------------------------------
DRESSES = ['its order status', 'its execution']


def a_whole_fill_is_heard(tracker, dress, order_id, perm_id, shares, price) -> None:
    """An order fills in one piece and the tracker hears of it on the event
    loop, in one of the two dresses IB delivers a fill in. The execution
    itself happened seven minutes before: no row may be dated by that."""
    if dress == 'its order status':
        return heard_on_the_loop(tracker, sell(order_id, perm_id, total=shares, filled=shares, average=price,
                                               status='Filled'))
    fill = receipt(f'exec-{perm_id}', order_id, perm_id, at=OBSERVED - dt.timedelta(minutes=7), shares=shares,
                   cum=shares, price=price)

    async def hear():
        tracker.on_execution(sell(order_id, perm_id, total=shares), fill)

    asyncio.run(hear())


@pytest.mark.parametrize('waiting', DRESSES)
def test_what_waits_behind_a_busy_journal_is_dated_when_it_was_heard_not_when_its_turn_came(ledger, waiting):
    """In the case above ONE fill is heard while the journal is busy, and
    nothing waits for anything: the worker takes the observation up at once
    and is then held inside the write. The instant it took it up is the
    instant it was heard, so a row dated at the first cannot be told from a
    row dated at the second.

    Here three things are heard while the journal is busy, each at its own
    instant: 15 of an order of 40 fill at 15:00:00, another order fills two
    seconds later, and what remains of the first is cancelled at 15:00:05.
    The worker is held on the first; the other two wait in the queue behind
    it. Three hours later the journal is free and the worker reaches them.

    Every row reads the instant it was HEARD: the fill that waited - in
    either dress a fill arrives in - and the cancellation alike. Dated when
    the worker took them up, both would read 18:00: every fill of a burst
    behind one slow write would be moved to the end of it."""
    zone = 'America/New_York'
    book = ledger(zone)
    heard_second, heard_last = OBSERVED + dt.timedelta(seconds=2), OBSERVED + dt.timedelta(seconds=5)
    with book.tracker._journal.transaction():               # held: the worker cannot journal anything
        heard_on_the_loop(book.tracker, sell(31, 3131, total=40, filled=15, average='20.125'))
        book.clock.now = heard_second
        a_whole_fill_is_heard(book.tracker, waiting, 32, 3232, '7.5', '19.875')
        book.clock.now = heard_last
        heard_on_the_loop(book.tracker, sell(31, 3131, total=40, filled=15, average='20.125', status='Cancelled'))
        assert book.tracker.health['pending'] == 3, 'heard and held: one in the worker\'s hands, two in the queue'
        book.clock.now = OBSERVED + dt.timedelta(hours=3)

    assert book.tracker.flush(10.0), book.tracker.health
    assert book.clock.now == OBSERVED + dt.timedelta(hours=3)
    fills = {row.order_id: row for row in book.fills()}
    cancellation, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
    assert fills[32].timestamp == wall(heard_second, zone)
    assert cancellation.timestamp == wall(heard_last, zone)
    assert fills[31].timestamp == wall(OBSERVED, zone)
    assert [(row.order_id, row.action, row.quantity, row.price) for row in fills.values()] == [
        (31, 'SELL', 15, 20.125), (32, 'SELL', 7.5, 19.875)]
    assert cancellation.order_id == 31


def test_a_fill_the_journal_refused_at_first_is_dated_when_it_was_heard(ledger):
    """A busy journal does not only make the worker wait. Held by another
    process for longer than SQLite will wait, it REFUSES the write, and the
    worker tries the same observation again later. The row it finally writes
    reads the instant the fill was heard - not the instant of the attempt
    that got through."""
    zone = 'America/New_York'
    book = ledger(zone)
    write, refused = book.tracker._persist_observation, threading.Event()

    def locked(row):
        if not refused.is_set():
            book.clock.now = OBSERVED + dt.timedelta(hours=3)       # time passes before the journal takes it
            refused.set()
            raise sqlite3.OperationalError('database is locked')
        return write(row)

    book.tracker._persist_observation = locked
    heard_on_the_loop(book.tracker, sell(31, 3131, filled='12.5', average='20.125', status='Filled'))
    assert refused.wait(10.0), 'the observation was due, and the journal refused it'

    assert book.tracker.flush(10.0), book.tracker.health
    assert book.clock.now == OBSERVED + dt.timedelta(hours=3)
    row, = book.fills()
    assert row.timestamp == wall(OBSERVED, zone)
    assert (row.action, row.quantity, row.price, row.timestamp.microsecond) == ('SELL', 12.5, 20.125, 123456)


@pytest.mark.parametrize('zone', ['America/New_York', 'Asia/Kolkata'])
def test_a_fill_heard_before_the_journal_is_attached_is_dated_when_it_was_heard(ledger, zone):
    """Trader.connect() opens the socket before it attaches the tracker's
    journal, so the first things the broker says reach a tracker that can
    only hold them in memory. They wait there for the journal, and are
    written when it comes - with the instant they were heard, not the instant
    the journal arrived."""
    book = ledger(zone)
    book.tracker.close(timeout=2)                           # the tracker under test is the one below
    waiting = OrderLifecycleTracker(None)                   # as Trader.__init__ leaves it: no journal yet
    try:
        heard_on_the_loop(waiting, sell(31, 3131, filled='12.5', average='20.125', status='Filled'))
        assert waiting.health['pending'] == 1 and book.fills() == [], 'heard and held; nothing is written yet'
        book.clock.now = OBSERVED + dt.timedelta(hours=3)
        waiting.set_event_store(book.store)                 # Trader.connect(), further down

        assert waiting.flush(10.0), waiting.health
        row, = book.fills()
        assert row.timestamp == wall(OBSERVED, zone)
        assert (row.action, row.quantity, row.price, row.timestamp.microsecond) == ('SELL', 12.5, 20.125, 123456)
    finally:
        waiting.close(timeout=2)


@pytest.fixture(params=['America/New_York', 'Asia/Kolkata'])
def one_book(request, ledger):
    """One tracker, one journal and one ledger for every example of a
    generated test, in a process zone that is not UTC."""
    book = ledger(request.param)
    book.zone = request.param
    return book


_order_numbers = itertools.count(1000)
_a_wait = st.lists(
    st.tuples(st.sampled_from(DRESSES),
              st.integers(0, 6 * 3600 * 10 ** 6),                                   # microseconds since the last one
              st.decimals(min_value=D('0.01'), max_value=D('25000'), places=2),     # shares
              st.decimals(min_value=D('0.5'), max_value=D('900'), places=3)),       # price
    min_size=2, max_size=6)


# One tracker and one ledger serve every example, deliberately (the fixture is
# function-scoped): each example hears orders that no example before it has
# heard of, and sets the clock itself.
@settings(max_examples=20, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(hearings=_a_wait, written_after=st.integers(1, 3 * 86400 * 10 ** 6))
@example(hearings=[('its order status', 0, D('12.5'), D('20.125')), ('its execution', 0, D('7.5'), D('19.875')),
                   ('its order status', 0, D('3'), D('21.5'))], written_after=1)
@example(hearings=[('its execution', 0, D('250'), D('0.515')),
                   ('its order status', 5400 * 10 ** 6, D('0.75'), D('899.5')),
                   ('its execution', 1, D('13'), D('20.125'))], written_after=3 * 3600 * 10 ** 6)
def test_however_many_fills_wait_behind_a_busy_journal_each_is_dated_at_its_own_hearing(
        one_book, hearings, written_after):
    """The rule of the test above, generated. Between two and six orders
    fill, each heard in one of the two dresses and at its own instant - the
    same microsecond as the one before, or hours after it - all while the
    journal is busy, so that all but the first wait in the queue. The journal
    is free a microsecond later, or three days later. Every row reads the
    instant its OWN fill was heard: not the instant the worker reached it,
    and not the instant of the fill heard before or after it.

    (The first named example is the boundary: three fills in one microsecond,
    written one microsecond later. A row that is one microsecond late is
    dated wrongly.)"""
    book, heard_at, now = one_book, {}, OBSERVED
    with book.tracker._journal.transaction():               # held: nothing heard in here can be journaled yet
        for dress, after, shares, price in hearings:
            now += dt.timedelta(microseconds=after)
            book.clock.now = now
            order_id = next(_order_numbers)
            a_whole_fill_is_heard(book.tracker, dress, order_id, 100000 + order_id, shares, price)
            heard_at[order_id] = now
        book.clock.now = now + dt.timedelta(microseconds=written_after)

    assert book.tracker.flush(10.0), book.tracker.health
    dated = {row.order_id: row.timestamp for row in book.fills() if row.order_id in heard_at}
    assert dated == {order_id: wall(instant, book.zone) for order_id, instant in heard_at.items()}


# ---------------------------------------------------------------------------------------------
# Several things said about ONE order wait
# ---------------------------------------------------------------------------------------------
def test_two_fills_of_one_order_and_a_rejection_that_wait_are_each_dated_when_they_were_heard(ledger):
    """In the tests above no order has more than one observation waiting in
    the queue: each order is heard of once, or its first observation is
    already in the worker's hands when the second is heard. So a row dated by
    its ORDER - "when this order was last heard of" - reads the same as a row
    dated by its own hearing, and passes all of them.

    Here an order fills 10 of 40 at 15:00:02 and 15 more at 15:00:05, both
    while the journal is busy with another order's fill, and a third order is
    rejected at 15:00:09. Three hours later the journal is free. The first
    piece reads 15:00:02 and not the hearing of the second; the second reads
    15:00:05 and not the instant it was written, although by then the order
    has a fill in the journal; and the rejection reads 15:00:09."""
    zone = 'America/New_York'
    book = ledger(zone)
    first_piece, second_piece, rejected_at = (OBSERVED + dt.timedelta(seconds=s) for s in (2, 5, 9))
    with book.tracker._journal.transaction():               # held: the worker cannot journal anything
        heard_on_the_loop(book.tracker, sell(31, 3131, total=40, filled=15, average='20.125'))
        book.clock.now = first_piece
        heard_on_the_loop(book.tracker, sell(32, 3232, total=40, filled=10, average='19.875'))
        book.clock.now = second_piece
        heard_on_the_loop(book.tracker, sell(32, 3232, total=40, filled=25, average='19.925'))
        book.clock.now = rejected_at
        heard_on_the_loop(book.tracker, sell(33, 3333, total=7, status='Inactive'))
        assert book.tracker.health['pending'] == 4, 'heard and held: one in the worker\'s hands, three in the queue'
        book.clock.now = OBSERVED + dt.timedelta(hours=3)

    assert book.tracker.flush(10.0), book.tracker.health
    assert [(row.order_id, row.quantity, row.timestamp) for row in book.fills()] == [
        (31, 15, wall(OBSERVED, zone)), (32, 10, wall(first_piece, zone)), (32, 15, wall(second_piece, zone))]
    rejection, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_REJECTED)
    assert (rejection.order_id, rejection.timestamp) == (33, wall(rejected_at, zone))
    assert book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED) == []


ENDINGS = ['is left as it is', 'is cancelled', 'is rejected']
_halves = st.integers(1, 20000).map(lambda n: D(n) / 2)                 # 0.5 .. 10,000 shares, exact in binary
_an_order = st.tuples(st.sampled_from(DRESSES),
                      st.lists(_halves, max_size=3),                    # the pieces it fills in
                      st.one_of(st.just(D(0)), _halves),                # what is left of it after them
                      st.sampled_from(ENDINGS),
                      st.decimals(min_value=D('0.5'), max_value=D('900'), places=3))        # its price
# Whose turn it is to be heard (an index into the orders that still have something
# to say, modulo how many there are) and how many microseconds after the last.
_turns = st.lists(st.tuples(st.integers(0, 2), st.integers(0, 3 * 3600 * 10 ** 6)), min_size=12, max_size=12)


def said_about(order_id, dress, pieces, left, ending, price) -> list:
    """What the broker says about one order, in order. Each entry is the kind
    of row it has to leave in the ledger, the shares of that row, and the
    call that delivers it to a tracker."""
    if not pieces and not left:
        left = D('0.5')                                     # an order is for something
    perm_id, total, done, said = 100000 + order_id, sum(pieces, D(0)) + left, D(0), []
    for number, piece in enumerate(pieces):
        done += piece
        if dress == 'its order status':
            trade = sell(order_id, perm_id, total=total, filled=done, average=price,
                         status='Filled' if done == total else 'Submitted')
            said.append(('fill', float(piece), lambda tracker, trade=trade: tracker.on_trade(trade)))
        else:
            fill = receipt(f'exec-{perm_id}-{number}', order_id, perm_id, at=OBSERVED - dt.timedelta(minutes=7),
                           shares=piece, cum=done, price=price)
            said.append(('fill', float(piece), lambda tracker, fill=fill: tracker.on_execution(
                sell(order_id, perm_id, total=total), fill)))
    if done == total or ending == 'is left as it is':
        return said                                         # filled, or still working: nothing more is said
    if ending == 'is rejected' and not pieces:
        trade = sell(order_id, perm_id, total=total, status='Inactive')
        said.append(('rejection', None, lambda tracker: tracker.on_trade(trade)))
    else:                                                   # what is left of it is cancelled
        trade = sell(order_id, perm_id, total=total, filled=done, average=price if pieces else 0, status='Cancelled')
        said.append(('cancellation', None, lambda tracker: tracker.on_trade(trade)))
    return said


# As above: one tracker and one ledger serve every example, and every example
# hears of orders no example before it has heard of. No shrink phase: a failing
# example is replayed with the journal held and released dozens of times while
# it is minimised (minutes, measured); the named examples are the small ones.
@settings(max_examples=20, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture],
          phases=[Phase.explicit, Phase.reuse, Phase.generate])
@given(orders=st.lists(_an_order, min_size=1, max_size=3), turns=_turns,
       written_after=st.integers(1, 3 * 86400 * 10 ** 6))
@example(orders=[('its order status', [D(15)], D(25), 'is left as it is', D('20.125')),
                 ('its order status', [D(10), D(15)], D(15), 'is left as it is', D('19.875')),
                 ('its order status', [], D(7), 'is rejected', D('18.5'))],
         turns=[(0, 0), (0, 2 * 10 ** 6), (0, 3 * 10 ** 6), (0, 4 * 10 ** 6)] + [(0, 0)] * 8,
         written_after=3 * 3600 * 10 ** 6)
@example(orders=[('its execution', [D('7.5')], D(0), 'is left as it is', D('0.515')),
                 ('its execution', [D(10), D(15), D('0.5')], D('14.5'), 'is cancelled', D('899.5'))],
         turns=[(0, 0)] * 12, written_after=1)
def test_whatever_is_said_about_the_orders_that_wait_every_row_is_dated_at_its_own_hearing(
        one_book, orders, turns, written_after):
    """The rule of the example above, generated. One to three orders; each
    fills in up to three pieces - heard by the order's status or by its
    executions - and is then left as it is, or what remains of it is
    cancelled, or (an order that never filled) it is rejected. What is said
    about the different orders arrives interleaved, each thing at its own
    instant, all while the journal is busy. Afterwards every row in the
    ledger - every piece, every cancellation, every rejection - reads the
    instant the thing it records was heard: not the instant it was written,
    and not the instant anything else was heard about the same order.

    (The second named example is the boundary: an order's three pieces and
    its cancellation, all heard in one microsecond and written one
    microsecond later.)"""
    book, now, expected = one_book, OBSERVED, []
    waiting = []
    for dress, pieces, left, ending, price in orders:
        order_id = next(_order_numbers)
        waiting.append([(order_id,) + item for item in said_about(order_id, dress, pieces, left, ending, price)])
    waiting, turns = [queue for queue in waiting if queue], iter(turns)
    with book.tracker._journal.transaction():               # held: nothing heard in here can be journaled yet
        while waiting:
            whose, later = next(turns)
            order_id, kind, shares, hear = waiting[whose % len(waiting)].pop(0)
            waiting = [queue for queue in waiting if queue]
            now += dt.timedelta(microseconds=later)
            book.clock.now = now

            async def on_the_loop():
                hear(book.tracker)

            asyncio.run(on_the_loop())
            expected.append((kind, order_id, shares, wall(now, book.zone)))
        book.clock.now = now + dt.timedelta(microseconds=written_after)

    assert book.tracker.flush(10.0), book.tracker.health
    ours = {order_id for _kind, order_id, _shares, _heard in expected}
    rows = [('fill', row.order_id, row.quantity, row.timestamp) for row in book.fills() if row.order_id in ours]
    for kind, event_type in (('cancellation', EventType.ORDER_CANCELLED), ('rejection', EventType.ORDER_REJECTED)):
        rows += [(kind, row.order_id, None, row.timestamp)
                 for row in book.store.query_since(dt.datetime(2000, 1, 1), event_type) if row.order_id in ours]
    assert sorted(rows, key=repr) == sorted(expected, key=repr)


def test_ledger_order_is_the_order_of_hearing_whatever_order_the_executions_happened_in(ledger):
    """Two exits. The second one MMR hears of traded first (it is learned in a
    replay two seconds later). The ledger lists them in the order they were
    heard, and a restart in between changes nothing about either date."""
    book = ledger('America/New_York')
    heard_first = receipt('today', 31, 3131, at=OBSERVED - dt.timedelta(minutes=5))
    book.tracker.on_execution(sell(31, 3131), heard_first)

    book.tracker.close(timeout=2)
    book = ledger('America/New_York')                     # a restart: same journal, same store
    book.clock.now = OBSERVED + dt.timedelta(seconds=2)
    heard_second = receipt('yesterday', 32, 3232, at=OBSERVED - dt.timedelta(days=1), shares='7', cum='7')
    book.tracker.on_execution(sell(32, 3232, total='7'), heard_second)

    rows = book.fills()
    assert [row.metadata['execId'] for row in rows] == ['today', 'yesterday']
    assert [row.timestamp for row in rows] == [wall(OBSERVED, 'America/New_York'),
                                              wall(OBSERVED + dt.timedelta(seconds=2), 'America/New_York')]


@pytest.mark.parametrize('zone', ['America/New_York', 'Australia/Sydney'])
def test_a_fill_and_the_cancellation_of_its_remainder_are_dated_on_the_same_clock(ledger, zone):
    """Every row the tracker writes - fill, cancel, reject - goes through the
    same dating, so a fill and the cancel that follows it one second later are
    one second apart in the ledger too."""
    book = ledger(zone)
    book.tracker.on_trade(sell(31, 3131, total=40, filled=15, average='20.125'))
    book.clock.now = OBSERVED + dt.timedelta(seconds=1)
    book.tracker.on_trade(sell(31, 3131, total=40, filled=15, average='20.125', status='Cancelled'))
    fill, = book.fills()
    cancel, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
    assert fill.timestamp == wall(OBSERVED, zone)
    assert cancel.timestamp - fill.timestamp == dt.timedelta(seconds=1)


@pytest.mark.parametrize('zone', ['America/New_York', 'Asia/Kolkata'])
def test_a_submission_and_a_fill_of_the_same_instant_are_the_same_instant_in_the_ledger(ledger, zone):
    """The order-rate limit and the daily turnover cap count ORDER_SUBMITTED
    rows; "realized today" and the PnL pairing read ORDER_FILLED rows. Both
    kinds reach the ledger through the tracker's outbox, and they arrive in
    different dress: a submission carries the process's wall clock with no
    zone (``datetime.now()``), a fill the tracker's own zone-aware instant.
    For one and the same instant the two rows must read the same - hours
    apart, a fill would stand before the submission of its own order, and the
    two windows would cut different days."""
    book = ledger(zone)
    stamped_by_the_executioner = wall(OBSERVED, zone)       # what datetime.now() reads at that instant, in this zone
    book.tracker.record_submission(TradingEvent(
        event_type=EventType.ORDER_SUBMITTED, timestamp=stamped_by_the_executioner, strategy_name='vwap', conid=222,
        symbol='BBB', action='SELL', quantity=12.5, order_id=31,
        metadata={'submission_identity': f'submission:{ACCOUNT}:7:i-exit:31'}))
    book.tracker.on_trade(sell(31, 3131, filled='12.5', average='20.125', status='Filled'))

    submission, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    fill, = book.fills()
    assert submission.timestamp == fill.timestamp == wall(OBSERVED, zone)
    assert submission.timestamp.tzinfo is None and fill.timestamp.tzinfo is None
