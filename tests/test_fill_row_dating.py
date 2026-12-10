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
2. It is stored in the ledger's own clock: the naive wall time of the writing
   process's zone, to the microsecond - the same clock ORDER_SUBMITTED rows are
   stamped with (``datetime.now()``), so one day window fits both.

The clock is frozen (no assertion reads the wall clock) and the process zone
is pinned per test; a zone other than UTC is what tells "converted" from
"stripped".
"""
import asyncio
import datetime as dt
import os
import time
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from ib_async import Contract
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from trader.data.event_store import EventStore, EventType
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
