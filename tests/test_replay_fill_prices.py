"""A replay journals each execution of a completed order at its own price.

Owner decision 73 (BUG-147): "replay journals each execution at its price".

An order that completed in several executions while MMR was not listening - a
stop that filled during a restart, as a rule - is learned from the history
replay: the completed order (its executed quantity) and one receipt per
execution, oldest first. The tracker used to take the completed quantity as
the fill on the FIRST receipt and journal one row for all of it at price 0,
``price_evaluable`` False, although the answer carried every price.

The rules, as numbered in the unit's brief:

1. listed oldest first, one ledger row per receipt, its shares at its price;
2. in every listing order and for every subset of the receipts the rows add
   up to the completed quantity, no checkpoint is journaled twice, and rows
   that all state a price cost what the executions cost; with the newest
   receipt listed first the rows are what they were before;
3. what the receipts do not cover is journaled once, when the replay ends -
   also a replay that ends in an exception;
4. after every journal write of the replay, and after a restart on the
   journal as it stands after any of them, the tracker's row reads as it
   always did (the broker's status, the completed quantity, known) - and a
   tracker that starts on such a journal journals the rest when it starts;
5. (the hand-over: tests/test_execution_replay_session.py, unchanged);
6. evidence delivered outside a replay is journaled exactly as before.

And the one thing the change newly PERMITS, pinned by name at the end: with a
turnover cap switched on (both are off by default), a day on which such a fill
left a submission that could not be valued at placement unvalued refused every
further opening; the fill now has a price, so the opening is judged against
the cap.

The orders are a real ib_async ``Trade`` / ``Order`` / ``Fill``; the tracker,
its SQLite journal and the DuckDB event store are real.
"""
import asyncio
import datetime as dt
import itertools
import json
import threading
import types
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Contract
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

ACCOUNT = 'DU_REPLAY'
AAA = Contract(conId=111, symbol='AAA', secType='STK', currency='USD')
TRADED_AT = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)
# The stop sold 100 in three executions, none of them round.
LOTS = [(D(37), D('9.41')), (D(50), D('9.30')), (D(13), D('9.28'))]
QUANTITY = sum(shares for shares, _price in LOTS)
COST = float(sum(shares * price for shares, price in LOTS))            # 934.81
AVERAGE = COST / float(QUANTITY)
# What a tracker row holds: nothing of how its fill was journaled.
ROW_KEYS = {'orderId', 'status', 'brokerStatus', 'filled', 'fillQuantityKnown', 'remaining', 'totalQuantity',
            'avgFillPrice', 'orderRef', 'brokerOrderRef', 'clientIntentId', 'action', 'orderType', 'conId',
            'symbol', 'account', 'clientId', 'permId', 'observed_at', 'identity', 'execution'}


@pytest.fixture
def book(tmp_path):
    """A tracker on an empty journal, and a way to restart it on that journal."""
    store = EventStore(str(tmp_path / 'events.duckdb'))
    trackers = [OrderLifecycleTracker(store)]

    def restart(timeout=2.0):
        trackers[-1].close(timeout=timeout)
        trackers.append(OrderLifecycleTracker(store))
        return trackers[-1]

    yield SimpleNamespace(store=store, tracker=lambda: trackers[-1], restart=restart)
    trackers[-1].close(timeout=2)


def done(quantity=QUANTITY, *, status='Filled') -> Trade:
    """The stop as TWS lists a finished order: by permanent id only, with its executed quantity."""
    return Trade(AAA, Order(orderId=0, clientId=0, permId=1818, account=ACCOUNT, totalQuantity=QUANTITY,
                            action='SELL', orderType='STP', orderRef='orb|mmr:i-stop', filledQuantity=D(quantity)),
                 OrderStatus(status=status))


def receipt(number: int, *, with_average=True) -> Fill:
    """The ``number``-th execution (1-based), with or without the broker's running average."""
    shares, price = LOTS[number - 1]
    cumulative = sum(lot for lot, _price in LOTS[:number])
    average = sum(lot * at for lot, at in LOTS[:number]) / cumulative if with_average else D(0)
    return Fill(AAA, Execution(execId=f'e{number}', time=TRADED_AT, orderId=18, clientId=7, permId=1818,
                               acctNumber=ACCOUNT, side='SLD', shares=shares, cumQty=cumulative, price=price,
                               avgPrice=average, orderRef='orb|mmr:i-stop'), CommissionReport(), TRADED_AT)


def answer(*, completed=(), fills=(), session=None):
    """``session``: what ``ib.trades()`` lists; by default the completed orders, as before."""
    return SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=list(completed)),
                           reqExecutionsAsync=AsyncMock(return_value=list(fills)),
                           trades=lambda: list(completed if session is None else session))


def replay(tracker, listing=(), *, with_average=True, quantity=QUANTITY, status='Filled') -> None:
    fills = [receipt(number, with_average=with_average) for number in listing]
    asyncio.run(replay_execution_history(answer(completed=[done(quantity, status=status)], fills=fills), tracker))
    assert tracker.flush(10.0), tracker.health


def ledger(store) -> list:
    """Every fill row, oldest first: (shares, price, price_evaluable, execution id)."""
    rows = sorted(store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED), key=lambda event: event.id)
    assert all((e.action, e.strategy_name, e.conid, e.order_id) == ('SELL', 'orb', 111, 18) or e.order_id == 0
               for e in rows)
    return [(e.quantity, e.price, e.metadata['price_evaluable'], e.metadata.get('execId')) for e in rows]


def checkpoints(store) -> list:
    return [(e.metadata['broker_identity'], e.metadata['cumulative_filled'])
            for e in store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED)]


def the_row(tracker) -> dict:
    row, = tracker.snapshot()
    return row


def as_it_always_read(row) -> bool:
    """The tracker's row of the finished stop: what the executor and the
    reduction coordinator read."""
    assert set(row) <= ROW_KEYS, f'a row carries something new: {set(row) - ROW_KEYS}'
    return (row['status'], row['brokerStatus'], row['filled'], row['fillQuantityKnown'], row['remaining'],
            row['permId'], row['action'], row['orderType']) == ('Filled', 'Filled', 100, True, 0, 1818, 'SELL', 'STP')


def journal_row(tracker) -> tuple:
    with tracker._journal.transaction() as conn:
        (cumulative, payload), = conn.execute('SELECT cumulative, snapshot FROM broker_order_progress').fetchall()
    return cumulative, json.loads(payload)


# =============================================================================================
# Rule 1
# =============================================================================================
def test_three_unequal_executions_listed_oldest_first_are_three_rows_each_at_its_own_price(book):
    replay(book.tracker(), (1, 2, 3))
    assert ledger(book.store) == [(37, 9.41, True, 'e1'), (50, 9.30, True, 'e2'), (13, 9.28, True, 'e3')]
    assert as_it_always_read(the_row(book.tracker()))
    assert book.tracker().mark_replay_complete() is True and book.tracker().health['healthy'] is True


def test_the_rows_between_them_say_how_much_of_the_order_was_left(book):
    """A reader of the ledger (a proposal's outcome) takes an order for done
    when a fill row says nothing remains. The row of an execution that was
    not the last one does not say so."""
    replay(book.tracker(), (1, 2, 3))
    rows = sorted(book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED), key=lambda e: e.id)
    assert [(e.metadata['cumulative_filled'], e.metadata['remaining']) for e in rows] == [(37, 63), (87, 13), (100, 0)]


# =============================================================================================
# Rule 2: every subset of the receipts, in every order, with and without the broker's average
# =============================================================================================
LISTINGS = [listing for size in range(4) for listing in itertools.permutations((1, 2, 3), size)]


@pytest.mark.parametrize('with_average', [True, False], ids=['the broker\'s average', 'no average'])
@pytest.mark.parametrize('listing', LISTINGS, ids=lambda listing: '-'.join(map(str, listing)) or 'none')
def test_whatever_the_answer_holds_the_ledger_has_the_completed_quantity_once(book, listing, with_average):
    replay(book.tracker(), listing, with_average=with_average)
    rows = ledger(book.store)
    assert sum(row[0] for row in rows) == 100 and all(row[0] > 0 for row in rows)
    assert len(checkpoints(book.store)) == len(set(checkpoints(book.store)))
    if all(row[2] for row in rows):
        assert sum(row[0] * row[1] for row in rows) == pytest.approx(COST, rel=1e-9)
    assert all(row[1] == 0 for row in rows if not row[2])
    assert as_it_always_read(the_row(book.tracker()))

    replay(book.tracker(), listing, with_average=with_average)                 # the same answer again
    assert ledger(book.store) == rows
    replay(book.tracker(), (1, 2, 3))                                           # every receipt, for the first time
    assert ledger(book.store) == rows, 'a receipt that arrives in a later replay adds no share and no row'
    assert book.tracker().mark_replay_complete() is True


@pytest.mark.parametrize('listing,with_average,rows', [
    # the newest receipt first: one row for the whole quantity, as before the change
    ((3, 2, 1), True, [(100, pytest.approx(AVERAGE), True, 'e3')]),
    ((3, 2, 1), False, [(100, 0, False, 'e3')]),
    ((3, 1), True, [(100, pytest.approx(AVERAGE), True, 'e3')]),
    ((3,), True, [(100, pytest.approx(AVERAGE), True, 'e3')]),
    ((), True, [(100, 0, False, None)]),
    # a receipt prices its own shares, and only those
    ((1,), True, [(37, 9.41, True, 'e1'), (63, 0, False, None)]),
    ((2,), True, [(87, 0, False, 'e2'), (13, 0, False, None)]),
    ((2, 3), True, [(87, 0, False, 'e2'), (13, 9.28, True, 'e3')]),
    ((2, 3), False, [(87, 0, False, 'e2'), (13, 9.28, True, 'e3')]),
    ((1, 3), True, [(37, 9.41, True, 'e1'), (63, pytest.approx((COST - 37 * 9.41) / 63), True, 'e3')]),
    ((1, 3), False, [(37, 9.41, True, 'e1'), (63, 0, False, 'e3')]),
    ((2, 1), True, [(87, 0, False, 'e2'), (13, 0, False, None)]),
], ids=lambda value: '-'.join(map(str, value)) or 'none' if isinstance(value, tuple) else None)
def test_what_each_listing_leaves_in_the_ledger(book, listing, with_average, rows):
    replay(book.tracker(), listing, with_average=with_average)
    assert ledger(book.store) == rows


# The listing table goes on, for the same stop in FOUR executions that is still in the session's own
# list of trades: Filled, 100, with the broker's average for all of it - and no completed-order
# report. The answer lists two of the four.
FOUR = [(D(20), D('9.50')), (D(17), D('9.41')), (D(50), D('9.30')), (D(13), D('9.28'))]
STATED_AVERAGE = D('9.3559')


def one_of_four(number: int) -> Fill:
    shares, price = FOUR[number - 1]
    cumulative = sum(lot for lot, _price in FOUR[:number])
    return Fill(AAA, Execution(execId=f'f{number}', time=TRADED_AT, orderId=18, clientId=7, permId=1818,
                               acctNumber=ACCOUNT, side='SLD', shares=shares, cumQty=cumulative, price=price,
                               avgPrice=D(0), orderRef='orb|mmr:i-stop'), CommissionReport(), TRADED_AT)


@pytest.mark.parametrize('listing,rows', [
    # a receipt that is its own shares, then one that is not: the 67 between them have no price, so
    # the cost of the first 87 is NOT KNOWN and the average of all 100 cannot price the last 13
    # (taken as the 190.00 the first row cost, it would: 13 at 57.35, marked priced)
    ((1, 3), [(20, 9.50, True, 'f1'), (67, 0, False, 'f3'), (13, 0, False, None)]),
    # the other way round: the first 37 have no price, the next 50 are that receipt's own. The cost
    # of the first 87 is not the 465.00 of the 50 (that would price the last 13 at 36.20)
    ((2, 3), [(37, 0, False, 'f2'), (50, 9.30, True, 'f3'), (13, 0, False, None)]),
], ids=['its own shares, then not', 'not its own shares, then its own'])
def test_the_broker_s_average_prices_nothing_once_an_earlier_cost_is_unknown(book, listing, rows):
    """The notional checkpoint beside a receipt journaled below its row is
    known only while every share before it was priced. The rest of the order
    is journaled when the replay ends, from the broker's average for the
    whole quantity LESS that checkpoint - so a checkpoint that claimed to be
    known after an unpriced delta would put a wrong price in the ledger and
    call it evaluable."""
    working = Trade(AAA, Order(orderId=18, clientId=7, permId=1818, account=ACCOUNT, totalQuantity=QUANTITY,
                               action='SELL', orderType='STP', orderRef='orb|mmr:i-stop'),
                    OrderStatus(orderId=18, clientId=7, permId=1818, status='Filled', filled=QUANTITY,
                                remaining=D(0), avgFillPrice=STATED_AVERAGE))
    tracker = book.tracker()
    asyncio.run(replay_execution_history(
        answer(session=[working], fills=[one_of_four(number) for number in listing]), tracker))
    assert tracker.flush(10.0), tracker.health
    assert ledger(book.store) == rows
    assert as_it_always_read(the_row(tracker))
    assert tracker.mark_replay_complete() is True


def test_a_cancelled_order_s_executions_keep_their_prices_and_it_is_cancelled_once(book):
    """Cancelled after 87 of 100: the two executions are two priced rows and
    the cancellation is journaled once, with the order's executed quantity."""
    replay(book.tracker(), (1, 2), quantity=87, status='Cancelled')
    assert ledger(book.store) == [(37, 9.41, True, 'e1'), (50, 9.30, True, 'e2')]
    cancelled, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
    assert cancelled.metadata['cumulative_filled'] == 87
    row = the_row(book.tracker())
    assert (row['status'], row['filled'], row['fillQuantityKnown'], row['remaining']) == ('Cancelled', 87, True, 13)


def test_only_the_first_execution_of_a_cancelled_order_in_the_answer(book):
    replay(book.tracker(), (1,), quantity=87, status='Cancelled')
    assert ledger(book.store) == [(37, 9.41, True, 'e1'), (50, 0, False, None)]
    cancelled, = book.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
    assert cancelled.metadata['cumulative_filled'] == 87


# =============================================================================================
# Rule 3: the rest is journaled when the replay ends - however it ends
# =============================================================================================
def test_a_replay_that_raises_between_two_receipts_still_journals_the_rest(book):
    """The second fill of the answer cannot be read. The replay raises; the
    first receipt was journaled as its own 37 shares, and the other 63 the
    completed order reports are in the ledger all the same."""
    tracker = book.tracker()
    unreadable = SimpleNamespace(contract=AAA)                  # no ``execution``
    broker = answer(completed=[done()], fills=[receipt(1), unreadable, receipt(3)])
    with pytest.raises(AttributeError):
        asyncio.run(replay_execution_history(broker, tracker))
    assert tracker.flush(10.0), tracker.health
    assert ledger(book.store) == [(37, 9.41, True, 'e1'), (63, 0, False, None)]
    assert as_it_always_read(the_row(tracker))
    assert tracker.health['replay_required'] is True, 'the replay did not finish: one is still owed'


def test_a_replay_that_raises_before_any_hand_over_leaves_no_window_open(book):
    """The executions request fails. Evidence that arrives afterwards, outside
    any replay, is journaled as it always was: whole, in one row."""
    tracker = book.tracker()
    broker = answer(completed=[done()])
    broker.reqExecutionsAsync = AsyncMock(side_effect=ConnectionError('socket down'))
    with pytest.raises(ConnectionError):
        asyncio.run(replay_execution_history(broker, tracker))
    tracker.on_execution(done(), receipt(1), completed=True)
    assert ledger(book.store) == [(100, 0, False, 'e1')]


def test_acknowledging_a_replay_closes_a_window_nobody_closed(book):
    """``begin_replay()`` with no ``replay_execution_history`` around it."""
    tracker = book.tracker()
    tracker.begin_replay()
    tracker.on_execution(done(), receipt(1), completed=True)
    assert ledger(book.store) == [(37, 9.41, True, 'e1')]
    tracker.mark_replay_complete()
    assert tracker.flush(10.0)
    assert ledger(book.store) == [(37, 9.41, True, 'e1'), (63, 0, False, None)]
    assert tracker.mark_replay_complete() is True


# =============================================================================================
# Rule 4: the tracker's row after every journal write, and after a restart on that journal
# =============================================================================================
def stop_after(tracker, writes: int) -> threading.Event:
    """The process "dies" after that many journal writes: every later one fails."""
    real, done_writes, stopped = tracker._persist_observation, [], threading.Event()

    def write(*args):
        if len(done_writes) >= writes:
            stopped.set()
            raise OSError('the process has stopped')
        real(*args)
        done_writes.append(args)

    tracker._persist_observation = write
    return stopped


@pytest.mark.parametrize('writes,journaled,after_the_restart', [
    (1, 37, [(37, 9.41, True, 'e1'), (63, 0, False, None)]),
    (2, 87, [(37, 9.41, True, 'e1'), (50, 9.30, True, 'e2'), (13, 0, False, None)]),
    (3, 100, [(37, 9.41, True, 'e1'), (50, 9.30, True, 'e2'), (13, 9.28, True, 'e3')]),
])
def test_a_process_that_stops_after_any_journal_write_of_the_replay(book, writes, journaled, after_the_restart):
    tracker = book.tracker()
    stopped = stop_after(tracker, writes)
    asyncio.run(replay_execution_history(answer(completed=[done()], fills=[receipt(1), receipt(2), receipt(3)]),
                                         tracker))
    assert stopped.wait(10.0), 'the journal took the writes it was allowed'

    # between two writes: the row a reader gets, and the row a restart would start on
    assert as_it_always_read(the_row(tracker))
    cumulative, stored = journal_row(tracker)
    assert cumulative == journaled
    assert as_it_always_read(stored), 'the journal\'s snapshot is the row, with nothing withdrawn and nothing added'

    restarted = book.restart(timeout=0.2)                       # no replay: the journal alone
    assert restarted.flush(10.0), restarted.health
    assert as_it_always_read(the_row(restarted))
    assert ledger(book.store) == after_the_restart, 'the ledger is not short once the tracker has started'
    assert journal_row(restarted)[0] == 100

    replay(restarted, ())                                       # a replay that has no receipt for the order
    assert ledger(book.store) == after_the_restart
    again = book.restart()
    assert again.flush(10.0) and ledger(book.store) == after_the_restart
    assert as_it_always_read(the_row(again))


# =============================================================================================
# The same rules for what was heard before the journal was attached
# =============================================================================================
@pytest.fixture
def late(tmp_path):
    """A tracker built with NO event store - how Trader builds it - and the
    store it is given later. What it hears meanwhile waits in its queue."""
    store = EventStore(str(tmp_path / 'events.duckdb'))
    tracker = OrderLifecycleTracker(None)
    yield SimpleNamespace(store=store, tracker=tracker)
    tracker.close(timeout=2)


def test_a_whole_replay_heard_before_the_journal_is_attached_is_journaled_by_the_same_rules(late):
    """The window opened and closed with nothing to write to. Attached
    afterwards, the journal takes each receipt as its own shares at its own
    price (rule 1) and, the window being closed already, the 13 no receipt
    covered at once (rule 3): not one row of 100 at no price, and not 87 of
    100."""
    tracker = late.tracker
    fills = [receipt(1, with_average=False), receipt(2, with_average=False)]
    asyncio.run(replay_execution_history(answer(completed=[done()], fills=fills), tracker))
    assert late.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED) == []

    tracker.set_event_store(late.store)
    assert tracker.flush(10.0), tracker.health
    assert ledger(late.store) == [(37, 9.41, True, 'e1'), (50, 9.30, True, 'e2'), (13, 0, False, None)]
    assert len(checkpoints(late.store)) == len(set(checkpoints(late.store)))
    assert as_it_always_read(the_row(tracker))
    assert journal_row(tracker)[0] == 100
    assert tracker.mark_replay_complete() is True


def test_a_journal_attached_inside_the_window_leaves_the_rest_to_the_window_s_end(late):
    """One receipt of a completed 100, then the journal, then the end of the
    replay: the receipt's 37 at its price when the journal is attached, and
    the other 63 when the window closes - the order is still remembered as
    one whose receipts stopped short."""
    tracker = late.tracker
    tracker.begin_replay()
    tracker.on_execution(done(), receipt(1, with_average=False), completed=True)
    tracker.set_event_store(late.store)                         # inside the window
    assert tracker.flush(10.0), tracker.health
    assert ledger(late.store) == [(37, 9.41, True, 'e1')]
    assert as_it_always_read(the_row(tracker))

    tracker.end_replay()
    assert tracker.flush(10.0), tracker.health
    assert ledger(late.store) == [(37, 9.41, True, 'e1'), (63, 0, False, None)]
    assert as_it_always_read(the_row(tracker))
    assert journal_row(tracker)[0] == 100
    assert tracker.mark_replay_complete() is True


# =============================================================================================
# Rule 6: outside a replay nothing changes
# =============================================================================================
def test_a_receipt_handed_over_as_completed_outside_a_replay_is_journaled_as_before(book):
    tracker = book.tracker()
    tracker.on_execution(done(), receipt(1), completed=True)
    tracker.on_execution(done(), receipt(2), completed=True)
    assert ledger(book.store) == [(100, 0, False, 'e1')]
    cumulative, stored = journal_row(tracker)
    assert cumulative == stored['filled'] == 100, 'no journal written this way is short of its row'


def test_a_live_receipt_during_a_replay_is_journaled_as_before(book):
    """While the replay waits for the broker's answer the session goes on: a
    working order whose status shows 60 executed and a receipt for the first
    37. Sixty shares, in one row at the status's average - not a receipt of a
    completed order, so not journaled as one."""
    tracker = book.tracker()
    working = Trade(AAA, Order(orderId=18, clientId=7, permId=1818, account=ACCOUNT, totalQuantity=QUANTITY,
                               action='SELL', orderType='STP', orderRef='orb|mmr:i-stop'),
                    OrderStatus(orderId=18, clientId=7, permId=1818, status='Submitted', filled=D(60),
                                remaining=D(40), avgFillPrice=D('9.35')))
    tracker.begin_replay()
    tracker.on_execution(working, receipt(1))
    assert ledger(book.store) == [(60, 9.35, True, 'e1')]
    tracker.mark_replay_complete()
    assert tracker.flush(10.0) and ledger(book.store) == [(60, 9.35, True, 'e1')]


# =============================================================================================
# Newly permitted, with a turnover cap switched on
# =============================================================================================
def test_with_a_turnover_cap_on_an_open_after_such_a_fill_is_judged_against_the_cap(book, monkeypatch):
    """An opening order that could not be valued at placement (no price to
    hand) and then filled in two executions while MMR was not listening. The
    turnover cap values such a submission by the price it filled at. The fill
    used to be journaled at price 0, the submission stayed unvalued and every
    further opening of the day was refused ('unevaluable:turnover-history').
    It is priced now: the day's opening notional is known and the next
    opening is judged against the cap - approved under it, refused over it."""
    from trader.objects import Action
    from trader.trading import risk_gate
    from trader.trading.risk_gate import RiskGate, RiskLimits
    from trader.trading.strategy import Signal

    # "today" for the gate is every event of this test, whatever the hour and zone it runs in
    monkeypatch.setattr(risk_gate, 'dt', types.SimpleNamespace(
        **{**vars(dt), 'date': types.SimpleNamespace(today=lambda: dt.date(2000, 1, 1))}))
    book.store.append(TradingEvent(
        event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime.now(), strategy_name='orb', conid=111,
        symbol='AAA', action='SELL', quantity=100.0, price=0.0, order_id=18,
        metadata={'notional': None, 'notional_evaluable': False}))
    replay(book.tracker(), (1, 2, 3))

    def verdict(cap):
        gate = RiskGate(limits=RiskLimits(max_daily_open_notional=cap), event_store=book.store)
        return gate.evaluate(Signal(source_name='orb', action=Action.BUY, probability=0.8, risk=0.2, conid=111),
                             open_order_count=0, daily_pnl=0.0, portfolio_value=1_000_000.0, position_value=500.0)

    under = verdict(10_000.0)
    assert under.checks['daily_turnover'] == 'pass' and under.approved is True
    over = verdict(1_200.0)                                      # some 930 spent (100 shares at a fill price), 500 asked
    assert over.checks['daily_turnover'] == 'fail' and over.approved is False
