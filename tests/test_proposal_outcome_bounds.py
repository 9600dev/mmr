"""An EXECUTED proposal reports what happened to ITS orders, not to another
order that was later (or earlier) given the same id.

Register gap G64 (S15-D26, D44, D58). IB re-issues order ids: 1946 and
1950-1952 were handed out twice on one day after a gateway recreate, and a
paper-account reset restarts the sequence. A proposal stores bare order ids,
so the events it reads from the journal are bounded in time:

    sdk._proposal_fill_outcomes   since = oldest proposal - 1 day, and a
                                  per-proposal floor of its own creation - 1 day
    Trader.reconcile_with_broker  since = oldest proposal - 1 day, and the same
                                  floor (it had none until 2026-12-14: BUG-45)
    EventStore.query_by_order_ids applies `since`

None of the three was reached by a test whose events were not stamped "now":
`since=None` in either caller, the floor removed, and the SQL clause never
applied each passed everything.

Two defects sat beside the guard (BUG-45). There is no UPPER bound, so an old
proposal reads a newer order's fill: still pinned as a strict xfail, for the
owner's decision N14. And reconcile had no per-proposal floor, so one old
EXECUTED proposal in the batch let a recent one be settled from a 90-day-old
order: repaired, both readers now select through
``proposal_outcome.events_for_proposal`` (tests/test_proposal_event_selection.py),
and its test here is a plain one.

Instants are fixed. `reconcile` reads the clock to decide which EXECUTED
proposals are recent enough to check; it is pinned for those tests.
"""
import asyncio
import datetime as dt
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading import reconciliation
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.trading_runtime import Trader

NOW = dt.datetime(2026, 11, 13, 10, 0)
OLD = NOW - dt.timedelta(days=90)
REUSED = 1946                           # the id IB handed out twice


class _Book:
    """A proposal store and an event journal in one temporary database."""

    def __init__(self, tmp_path):
        self.db = str(tmp_path / 'mmr.duckdb')
        self.proposals = ProposalStore(self.db)
        self.events = EventStore(self.db)
        self.mmr = object.__new__(MMR)
        self.mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': self.db})
        self.mmr._prop_store = self.proposals
        self.mmr._proposal_ttl = lambda: None

    def executed(self, created, order_ids=(REUSED,), *, symbol='F', action='BUY', quantity=5.0):
        proposal_id = self.proposals.add(TradeProposal(
            symbol=symbol, action=action, quantity=quantity,
            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.0)))
        self.proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
        self.proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=list(order_ids))
        self.proposals.db.execute(
            'UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
            [created, created, proposal_id])
        return proposal_id

    def record(self, kind, when, quantity, price=0.0, *, order_id=REUSED, action='BUY',
               symbol='F', **metadata):
        self.events.append(TradingEvent(
            event_type=kind, timestamp=when, strategy_name='manual', order_id=order_id,
            symbol=symbol, action=action, quantity=quantity, price=price, metadata=metadata))

    def filled(self, when, quantity, price, **kwargs):
        self.record(EventType.ORDER_SUBMITTED, when, quantity, **kwargs)
        self.record(EventType.ORDER_FILLED, when + dt.timedelta(seconds=1), quantity, price,
                    cumulative_filled=quantity, remaining=0.0, **kwargs)

    def cancelled_unfilled(self, when, quantity, **kwargs):
        self.record(EventType.ORDER_SUBMITTED, when, quantity, **kwargs)
        self.record(EventType.ORDER_CANCELLED, when + dt.timedelta(seconds=30), quantity,
                    cumulative_filled=0.0, remaining=quantity, **kwargs)

    def detail(self, proposal_id):
        return self.mmr.proposal_detail(proposal_id)['fill']

    def listing(self):
        frame = self.mmr.proposals(status='EXECUTED')
        return dict(zip(frame['id'], frame['outcome']))

    def reconcile(self, monkeypatch, at=NOW + dt.timedelta(hours=1)):
        class _Clock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return at
        monkeypatch.setattr(reconciliation, 'dt', SimpleNamespace(
            datetime=_Clock, timedelta=dt.timedelta))
        trader = object.__new__(Trader)
        trader.duckdb_path = self.db
        trader.client = SimpleNamespace(get_open_orders=AsyncMock(return_value=[]),
                                        get_executions=AsyncMock(return_value=[]))
        trader.get_positions = lambda: []
        report = asyncio.run(trader.reconcile_with_broker())
        return {finding['proposal_id']: finding for finding in report['findings']}


@pytest.fixture
def book(tmp_path):
    return _Book(tmp_path)


# ---------------------------------------------------------------------------
# The guard that exists: a proposal does not read an OLDER order's events
# ---------------------------------------------------------------------------

def test_a_proposal_does_not_report_the_fill_of_an_older_order_that_had_its_id(book):
    """Order 1946 filled 5 @ 8 ninety days ago under another proposal. Today's
    proposal got the same id and was cancelled unfilled. It did not fill."""
    old = book.executed(OLD)
    book.filled(OLD + dt.timedelta(seconds=1), 5.0, 8.0)
    new = book.executed(NOW)
    book.cancelled_unfilled(NOW + dt.timedelta(seconds=1), 5.0)
    # An unrelated proposal in the same batch keeps its own two orders.
    other = book.executed(NOW - dt.timedelta(days=3), (3001, 3002), symbol='BHP', action='SELL',
                          quantity=7.0)
    book.filled(NOW - dt.timedelta(days=3), 3.0, 41.0, order_id=3001, action='SELL', symbol='BHP')
    book.filled(NOW - dt.timedelta(days=3, seconds=-5), 4.0, 42.0, order_id=3002, action='SELL',
                symbol='BHP')

    fill = book.detail(new)
    assert fill['outcome'] == 'cancelled_unfilled', fill
    assert fill['filled_quantity'] == 0.0 and fill['avg_fill_price'] is None
    assert fill['orders'][REUSED] == {'filled_quantity': 0.0, 'state': 'cancelled', 'role': 'entry'}

    listing = book.listing()
    assert listing[new] == 'cancelled_unfilled'
    assert listing[old] == 'filled'
    assert listing[other] == 'filled'
    sold = book.detail(other)
    assert sold['filled_quantity'] == 7.0
    assert sold['avg_fill_price'] == pytest.approx((3 * 41.0 + 4 * 42.0) / 7)


def test_a_proposal_with_no_event_of_its_own_is_unknown_not_the_older_order_s_outcome(book):
    book.executed(OLD)
    book.filled(OLD + dt.timedelta(seconds=1), 5.0, 8.0)
    new = book.executed(NOW)

    fill = book.detail(new)
    assert fill['outcome'] == 'unknown' and fill['filled_quantity'] == 0.0
    assert fill['orders'][REUSED]['state'] == 'no_events'
    assert book.listing()[new] == 'unknown'


@pytest.mark.parametrize('hours_before, counted', [(0, True), (23, True), (24, True), (25, False),
                                                   (24 * 90, False)])
def test_an_event_up_to_a_day_before_the_proposal_was_created_is_its_own(book, hours_before, counted):
    """The proposal table and the journal are stamped by different processes; a
    day of slack absorbs their zone difference. Beyond it the event is a
    stranger's, even when an older proposal in the batch reaches further back."""
    book.executed(OLD - dt.timedelta(days=30), (4001,))        # widens the batch's `since`
    proposal = book.executed(NOW)
    book.filled(NOW - dt.timedelta(hours=hours_before, seconds=1), 5.0, 9.5)

    fill = book.detail(proposal)
    assert (fill['outcome'], fill['filled_quantity']) == (('filled', 5.0) if counted else ('unknown', 0.0))
    assert book.listing()[proposal] == ('filled' if counted else 'unknown')


def test_the_slack_applies_when_the_proposal_is_the_only_one_read(book):
    """`proposal_detail` reads one proposal: the bound is then the query's."""
    proposal = book.executed(NOW)
    book.filled(NOW - dt.timedelta(hours=25, seconds=1), 5.0, 9.5)
    assert book.detail(proposal)['outcome'] == 'unknown'
    book.record(EventType.ORDER_FILLED, NOW - dt.timedelta(hours=23), 2.0, 9.0,
                cumulative_filled=2.0, remaining=3.0)
    fill = book.detail(proposal)
    assert (fill['outcome'], fill['filled_quantity'], fill['avg_fill_price']) == ('partially_filled', 2.0, 9.0)


# ---------------------------------------------------------------------------
# reconcile: the same guard, through Trader.reconcile_with_broker
# ---------------------------------------------------------------------------

def test_reconcile_does_not_settle_a_proposal_from_an_older_order_that_had_its_id(book, monkeypatch):
    """IB no longer reports order 1946 and the journal has nothing for the
    proposal. A direct order that carried the same id ninety days ago filled;
    that is not this proposal's outcome, so the finding stays a warning."""
    book.filled(OLD, 5.0, 8.0)                       # no proposal: `mmr buy` at the time
    proposal = book.executed(NOW)

    finding = book.reconcile(monkeypatch)[proposal]
    assert (finding['kind'], finding['severity']) == ('executed_no_broker_record', 'warning'), finding


def test_reconcile_settles_a_proposal_from_its_own_journal(book, monkeypatch):
    proposal = book.executed(NOW)
    book.cancelled_unfilled(NOW + dt.timedelta(seconds=1), 5.0)
    other = book.executed(NOW - dt.timedelta(hours=30), (3001,), symbol='BHP', action='SELL', quantity=7.0)
    book.filled(NOW - dt.timedelta(hours=30), 7.0, 41.0, order_id=3001, action='SELL', symbol='BHP')

    findings = book.reconcile(monkeypatch)
    assert (findings[proposal]['kind'], findings[proposal]['severity']) == ('executed_outcome_known', 'info')
    assert findings[proposal]['detail'].endswith('the outcome: cancelled_unfilled')
    assert findings[other]['detail'].endswith('the outcome: filled')


def test_reconcile_counts_an_event_within_the_day_of_slack(book, monkeypatch):
    proposal = book.executed(NOW)
    book.filled(NOW - dt.timedelta(hours=23), 5.0, 9.5)
    finding = book.reconcile(monkeypatch)[proposal]
    assert finding['kind'] == 'executed_outcome_known'
    assert finding['detail'].endswith('the outcome: filled')


@pytest.mark.parametrize('hours_before, kind, severity', [
    (0, 'executed_outcome_known', 'info'),
    (23, 'executed_outcome_known', 'info'),
    (24, 'executed_outcome_known', 'info'),                  # a day of slack, inclusive
    (25, 'executed_no_broker_record', 'warning'),            # one hour beyond it
    (24 * 30, 'executed_no_broker_record', 'warning'),
    (24 * 90, 'executed_no_broker_record', 'warning'),
])
def test_reconcile_reads_an_order_s_events_from_a_day_before_the_proposal_and_no_earlier(
        book, monkeypatch, hours_before, kind, severity):
    """The bound from both sides, as for the SDK above. A fill of an order with
    this id, `hours_before` the proposal was created: up to a day before, it
    is the proposal's own and settles the finding; an hour more and it is a
    stranger's, and the finding stays a warning to verify by hand. With the
    day widened to sixty, a month-old order of the same number downgraded the
    warning and nothing failed."""
    proposal = book.executed(NOW)
    book.filled(NOW - dt.timedelta(hours=hours_before, seconds=1), 5.0, 9.5)

    finding = book.reconcile(monkeypatch)[proposal]
    assert (finding['kind'], finding['severity']) == (kind, severity), finding


def test_reconcile_does_not_settle_a_proposal_whose_order_the_journal_only_knows_as_sent(book, monkeypatch):
    """IB no longer reports order 1946, and the journal holds its submission
    and nothing after it. 'working' is not an outcome: an order that left the
    broker's books with no fill, cancel or rejection on record is what the
    warning exists for."""
    proposal = book.executed(NOW)
    book.record(EventType.ORDER_SUBMITTED, NOW + dt.timedelta(seconds=1), 5.0)

    finding = book.reconcile(monkeypatch)[proposal]
    assert (finding['kind'], finding['severity']) == ('executed_no_broker_record', 'warning'), finding


def test_reconcile_judges_filled_against_the_shares_the_proposal_asked_for(book, monkeypatch):
    """A proposal for 7 shares whose order filled 5 with nothing left working
    is partially filled. Judged without the proposal's share count - by "its
    order finished" alone - the finding would say filled."""
    short = book.executed(NOW, quantity=7.0)
    book.filled(NOW + dt.timedelta(seconds=1), 5.0, 9.5)
    exact = book.executed(NOW, (3001,), symbol='BHP', quantity=5.0)
    book.filled(NOW + dt.timedelta(seconds=1), 5.0, 41.0, order_id=3001, symbol='BHP')

    findings = book.reconcile(monkeypatch)
    assert findings[short]['kind'] == findings[exact]['kind'] == 'executed_outcome_known'
    assert findings[short]['detail'].endswith('the outcome: partially_filled')
    assert findings[exact]['detail'].endswith('the outcome: filled')


# ---------------------------------------------------------------------------
# BUG-45: the bounds that are missing
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason='decision needed: N14 (what ends a proposal\'s order events when IB '
                                       're-issues its order number; the undecided part of BUG-45) - a '
                                       'proposal\'s order events have no upper bound, so a proposal whose '
                                       'order was cancelled unfilled reports the fill of a later order '
                                       'that re-uses the id')
@pytest.mark.parametrize('through', ['detail', 'listing'])
def test_a_proposal_does_not_report_the_fill_of_a_newer_order_that_got_its_id(book, through):
    old = book.executed(OLD)
    book.cancelled_unfilled(OLD + dt.timedelta(seconds=1), 5.0)
    book.executed(NOW)
    book.filled(NOW + dt.timedelta(seconds=1), 5.0, 10.0)

    if through == 'detail':
        fill = book.detail(old)
        assert (fill['outcome'], fill['filled_quantity'], fill['avg_fill_price']) == (
            'cancelled_unfilled', 0.0, None), fill
    else:
        assert book.listing()[old] == 'cancelled_unfilled'


def test_reconcile_does_not_settle_a_recent_proposal_from_an_older_proposal_s_order(book, monkeypatch):
    """BUG-45, the floor: reconcile read order events from the oldest EXECUTED
    proposal on with no per-proposal floor, so a recent proposal was settled
    (warning downgraded to info) from a 90-day-old order that had its id."""
    book.executed(OLD)
    book.filled(OLD + dt.timedelta(seconds=1), 5.0, 8.0)
    new = book.executed(NOW)             # its own order left no journal event; IB no longer reports it

    finding = book.reconcile(monkeypatch)[new]
    assert (finding['kind'], finding['severity']) == ('executed_no_broker_record', 'warning'), finding


def test_what_the_older_proposal_of_two_that_share_an_id_reports_today(book):
    """Pinned beside the xfails so the fix is a visible change: the older
    proposal keeps its own fill (the target quantity is met), but the state of
    its order is the newer order's cancellation."""
    old = book.executed(OLD)
    book.filled(OLD + dt.timedelta(seconds=1), 5.0, 8.0)
    book.executed(NOW)
    book.cancelled_unfilled(NOW + dt.timedelta(seconds=1), 5.0)

    fill = book.detail(old)
    assert (fill['outcome'], fill['filled_quantity'], fill['avg_fill_price']) == ('filled', 5.0, 8.0)
    assert fill['orders'][REUSED]['state'] == 'cancelled'


# ---------------------------------------------------------------------------
# BUG-45, the average: with the rows the real order tracker writes
# ---------------------------------------------------------------------------

def _tracked_rows(tmp_path):
    """A completedOrder replay proves 40 of 100 filled, with no price; then an
    execution receipt arrives for 20 more at 12.00. Written by the real
    OrderLifecycleTracker into a real EventStore (the sequence of
    test_order_lifecycle_contract::test_only_matching_receipt_can_price_delta_after_unknown_prior_cost)."""
    from trader.trading.order_lifecycle import OrderLifecycleTracker

    def trade(*, status='Submitted', filled=0, average=0, completed_quantity=None):
        return SimpleNamespace(
            order=SimpleNamespace(orderId=17, clientId=7, permId=1717, account='paper-A',
                                  orderRef='owner|mmr:intent-A', orderType='MKT', action='BUY',
                                  totalQuantity=100, filledQuantity=completed_quantity),
            orderStatus=SimpleNamespace(status=status, filled=filled, avgFillPrice=average),
            contract=SimpleNamespace(conId=123, symbol='OWN'))

    receipt = SimpleNamespace(execution=SimpleNamespace(
        execId='receipt-A', orderId=17, clientId=7, permId=1717, acctNumber='paper-A',
        orderRef='owner|mmr:intent-A', shares=20, cumQty=60, price=12, avgPrice=640 / 60,
        time=dt.datetime(2026, 9, 8, 14, 30, tzinfo=dt.timezone.utc)))

    store = EventStore(str(tmp_path / 'audit.duckdb'))
    tracker = OrderLifecycleTracker(store)
    try:
        async def replayed():
            tracker.on_trade(trade(status='Cancelled', completed_quantity=40), completed=True)

        async def received():
            tracker.on_execution(trade(filled=60, average=640 / 60), receipt)

        for observe in (replayed, received):
            asyncio.run(observe())
            assert tracker.flush(timeout=5), tracker.health
    finally:
        tracker.close(timeout=1)
    return store.query_by_order_ids([17])


def test_the_tracker_writes_a_fill_it_cannot_price_as_unproven(tmp_path):
    """The precondition of the test below, pinned so that it cannot pass
    because the rows changed."""
    fills = [(e.quantity, e.price, e.metadata.get('price_evaluable'), e.metadata.get('cumulative_filled'))
             for e in _tracked_rows(tmp_path) if e.event_type is EventType.ORDER_FILLED]
    assert fills == [(40.0, 0.0, False, 40.0), (20.0, 12.0, True, 60.0)]


def test_an_unpriced_fill_delta_does_not_drag_the_average_below_every_fill(tmp_path):
    """BUG-45, the average: fill_outcome divided the notional of the priced
    fill deltas by all the shares filled - 40 shares the tracker could not
    price and 20 @ 12.00 were reported "filled 60 @ 4". (What it reports now,
    for every sequence of fills: tests/test_fill_outcome_average_rule.py.)"""
    from trader.trading.proposal_outcome import fill_outcome

    result = fill_outcome(_tracked_rows(tmp_path), [17], 100, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == ('partially_filled', 60.0)
    assert result['avg_fill_price'] is None or result['avg_fill_price'] == pytest.approx(12.0), (
        f"reported {result['avg_fill_price']}; the only shares with a price traded at 12.00")


# ---------------------------------------------------------------------------
# EventStore.query_by_order_ids
# ---------------------------------------------------------------------------

LIFECYCLE = {EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED, EventType.ORDER_CANCELLED,
             EventType.ORDER_REJECTED}
# The other half, written out. The test below runs over every member of
# EventType and expects a member that is not in LIFECYCLE to be no part of an
# order's story - so a kind of event added later (ORDER_PARTIALLY_FILLED, say)
# would be put on that side by nobody, and a proposal whose order wrote such
# rows would go on reading "working". A new member is in neither set until
# somebody decides.
NOT_LIFECYCLE = {EventType.SIGNAL, EventType.RISK_GATE_REJECTED, EventType.RESERVATION_SETTLED,
                 EventType.RESTORE_MARKER_ACKNOWLEDGED}


def test_every_event_type_is_part_of_an_order_s_story_or_listed_as_not_one():
    undecided = sorted(kind.value for kind in set(EventType) - LIFECYCLE - NOT_LIFECYCLE)
    assert undecided == [], (
        f'{undecided}: can the story of an order contain an event of this type? Put it in LIFECYCLE '
        '(and teach query_by_order_ids and fill_outcome to read it) or in NOT_LIFECYCLE')
    assert LIFECYCLE | NOT_LIFECYCLE == set(EventType) and not LIFECYCLE & NOT_LIFECYCLE
    assert sorted(kind.value for kind in LIFECYCLE) == [
        'ORDER_CANCELLED', 'ORDER_FILLED', 'ORDER_REJECTED', 'ORDER_SUBMITTED']
    assert sorted(kind.value for kind in NOT_LIFECYCLE) == [
        'RESERVATION_SETTLED', 'RESTORE_MARKER_ACKNOWLEDGED', 'RISK_GATE_REJECTED', 'SIGNAL']


def test_the_time_bound_is_inclusive_and_is_a_lower_bound(book):
    tick = dt.timedelta(microseconds=1)
    book.record(EventType.ORDER_FILLED, NOW - tick, 1.0, 10.0)
    book.record(EventType.ORDER_FILLED, NOW, 2.0, 10.0)
    book.record(EventType.ORDER_FILLED, NOW + tick, 3.0, 10.0)

    assert [e.quantity for e in book.events.query_by_order_ids([REUSED], since=NOW)] == [2.0, 3.0]
    assert [e.quantity for e in book.events.query_by_order_ids([REUSED], since=NOW + tick)] == [3.0]
    assert [e.quantity for e in book.events.query_by_order_ids([REUSED])] == [1.0, 2.0, 3.0]
    assert [e.quantity for e in book.events.query_by_order_ids([REUSED], since=None)] == [1.0, 2.0, 3.0]
    assert book.events.query_by_order_ids([REUSED], since=NOW + dt.timedelta(days=1)) == []


@pytest.mark.parametrize('kind', list(EventType), ids=lambda kind: kind.value)
def test_only_order_lifecycle_events_are_an_order_s_events(book, kind):
    book.record(kind, NOW, 5.0, 10.0)
    found = book.events.query_by_order_ids([REUSED])
    assert [e.event_type for e in found] == ([kind] if kind in LIFECYCLE else [])


def test_the_events_come_oldest_first_and_only_for_the_ids_asked(book):
    book.record(EventType.ORDER_CANCELLED, NOW + dt.timedelta(seconds=9), 5.0)
    book.record(EventType.ORDER_FILLED, NOW + dt.timedelta(seconds=5), 5.0, 10.0, order_id=3001)
    book.record(EventType.ORDER_SUBMITTED, NOW, 5.0)
    book.record(EventType.ORDER_SUBMITTED, NOW, 9.0, order_id=77)               # another order
    book.record(EventType.ORDER_FILLED, NOW, 5.0, 10.0)                         # same instant: stored later

    found = book.events.query_by_order_ids([3001, REUSED])
    assert [(e.order_id, e.event_type) for e in found] == [
        (REUSED, EventType.ORDER_SUBMITTED), (REUSED, EventType.ORDER_FILLED),
        (3001, EventType.ORDER_FILLED), (REUSED, EventType.ORDER_CANCELLED)]
    assert [e.id for e in found[:2]] == sorted(e.id for e in found[:2])


def test_an_id_that_is_not_an_order_asks_for_nothing(book):
    book.record(EventType.ORDER_FILLED, NOW, 5.0, 10.0, order_id=0)             # "not recorded"
    book.record(EventType.ORDER_FILLED, NOW, 6.0, 10.0)

    assert book.events.query_by_order_ids([]) == []
    assert book.events.query_by_order_ids([0, None]) == []
    assert [e.quantity for e in book.events.query_by_order_ids([0, None, REUSED, REUSED, str(REUSED)])] == [6.0]
