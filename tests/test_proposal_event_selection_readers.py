"""The two readers of a proposal's outcome hand ``fill_outcome`` the same events (BUG-45, the floor).

    MMR._proposal_fill_outcomes     `mmr proposals`, `mmr proposals show`
    Trader.reconcile_with_broker    the finding for an order IB no longer lists

Both read the order journal for an EXECUTED proposal's order ids and derive
what its orders came to. The SDK bounded the events per proposal (its own
creation less a day); reconcile did not, so one old EXECUTED proposal in the
store let a recent proposal be settled - a warning downgraded to info - from
a 90-day-old order that had carried its number. Both now select through
``proposal_outcome.events_for_proposal`` (the function itself:
tests/test_proposal_event_selection.py).

THE DIFFERENTIAL. For generated proposals and journals - order numbers re-used
across proposals, events from four months before to a month after each
creation, written to a real ProposalStore and a real EventStore - three
things are the same events for every proposal:

    what reconcile hands to ``fill_outcome``     (its batch: every EXECUTED proposal)
    what the SDK hands to it                     (the listing's batch, the proposal alone, any batch between)
    the rule written out over the whole journal  (its orders, from a day before it was created)

So the query-level bound each reader computes for its own batch never decides
which events a proposal gets, and neither reader can drift from the other
without this failing. The recorder stands where ``fill_outcome`` is called:
both readers import it at call time.

Since decision 50 (N14) a proposal's events also END, at the next submission
under the same order number (tests/test_proposal_event_span.py is that rule).
The generated journals re-use four order numbers and submit under them again
and again, with and without a submission identity, so the rule written out
here has that end too, and both readers must pass the proposal's intent id to
agree with it.

Not in the mutation oracle (pyproject.toml): it opens a database per step and
would be run for every mutant of ``fill_outcome``.
"""
import asyncio
import datetime as dt
import shutil
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, Phase, given, settings, strategies as st

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading import proposal_outcome
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.proposal_outcome import events_for_proposal
from trader.trading.trading_runtime import Trader

NOW = dt.datetime(2026, 11, 13, 10, 0)
DAY = dt.timedelta(days=1)


class _Stores:
    """A proposal store and a journal in one database, and the two readers over them."""

    def __init__(self, directory):
        self.db = f'{directory}/mmr.duckdb'
        self.proposals = ProposalStore(self.db)
        self.events = EventStore(self.db)
        self.mmr = object.__new__(MMR)
        self.mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': self.db})
        self.mmr._prop_store = self.proposals
        self.mmr._proposal_ttl = lambda: None
        self.trader = object.__new__(Trader)
        self.trader.duckdb_path = self.db
        self.trader.client = SimpleNamespace(get_open_orders=AsyncMock(return_value=[]),
                                             get_executions=AsyncMock(return_value=[]))
        self.trader.get_positions = lambda: []

    def clear(self):
        self.proposals.db.execute('DELETE FROM trade_proposals')
        self.events.db.execute('DELETE FROM trading_events')

    def executed(self, created, order_ids, quantity, updated=None):
        """An EXECUTED proposal created at ``created`` and last changed at
        ``updated`` (its approval, a later metadata write): the bound is the
        creation's, whenever the row was last touched."""
        proposal_id = self.proposals.add(TradeProposal(
            symbol='F', action='BUY', quantity=quantity,
            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.0)))
        assert self.proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
        assert self.proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=list(order_ids))
        self.proposals.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                                  [created, updated or created, proposal_id])
        return proposal_id

    def record(self, kind, when, order_id, quantity=5.0, price=10.0, identity=None):
        metadata = {'cumulative_filled': quantity, 'remaining': 0.0}
        if identity is not None:
            metadata['submission_identity'] = identity
        self.events.append(TradingEvent(event_type=kind, timestamp=when, strategy_name='manual',
                                        order_id=order_id, symbol='F', action='BUY', quantity=quantity,
                                        price=price, metadata=metadata))

    def journal(self):
        """Every order's lifecycle events, with no bound at all."""
        return self.events.query_by_order_ids(sorted({row[0] for row in self.events.db.execute(
            'SELECT DISTINCT order_id FROM trading_events', fetch='all')}))

    def reconcile(self):
        return asyncio.run(self.trader.reconcile_with_broker())

    def listed(self):
        return self.proposals.query(status='EXECUTED', limit=100)


def _handed_over(monkeypatch, read):
    """{the proposal's share target: ids of the events ``fill_outcome`` was
    handed for it}, for one run of a reader. (Each proposal here has a share
    target of its own; it is the one argument that names the proposal.)"""
    derive, handed = proposal_outcome.fill_outcome, {}

    def fill_outcome(events, order_ids, target_quantity=None, action=None):
        assert target_quantity not in handed, 'one derivation per proposal'
        handed[target_quantity] = sorted(event.id for event in events)
        return derive(events, order_ids, target_quantity, action=action)

    with monkeypatch.context() as patch:
        patch.setattr(proposal_outcome, 'fill_outcome', fill_outcome)
        read()
    return handed


_KINDS = [EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED, EventType.ORDER_CANCELLED, EventType.ORDER_REJECTED]
_ORDER = st.sampled_from([1946, 1950, 1951, 3001])
# Seconds from a proposal's creation to an event: four months before to a
# month after, dense around the day of slack on both sides of it.
_OFFSET = st.one_of(
    st.sampled_from([-86_401, -86_400, -86_399, -90_000, -82_800, -1, 0, 1, 3_600]),
    st.integers(min_value=-120 * 86_400, max_value=30 * 86_400))
_PROPOSAL = st.tuples(st.integers(min_value=0, max_value=200),                       # created, days before NOW
                      st.sampled_from([0, 1, 30, 24 * 9]),                           # last changed, hours later
                      st.lists(_ORDER, min_size=1, max_size=2, unique=True))
# ... and, for a submission row, whose it says it is: nobody's (a row older
# than the identities), or the n-th proposal's - which may not hold that order.
_EVENT = st.tuples(st.sampled_from(_KINDS), _ORDER, st.integers(min_value=0, max_value=3), _OFFSET,
                   st.one_of(st.none(), st.integers(min_value=0, max_value=3)))


def _written_out(journal, order_ids, created, proposal_id):
    """The rule over the WHOLE journal, without the function: for each of its
    orders, the rows from a day before it was created, in the journal's
    sequence, from its own submission row (else from the first) up to the next
    submission row that is not its own."""
    kept = []
    for order_id in order_ids:
        rows = sorted((event for event in journal
                       if event.order_id == order_id and event.timestamp >= created - DAY),
                      key=lambda event: event.id)
        submitted = [event.event_type is EventType.ORDER_SUBMITTED for event in rows]
        own = [is_submission and event.metadata.get('submission_identity', '').endswith(
                   f':proposal:{proposal_id}:{order_id}')
               for event, is_submission in zip(rows, submitted)]
        first = own.index(True) if True in own else 0
        for index in range(first, len(rows)):
            if index > first and submitted[index] and not own[index]:
                break
            kept.append(rows[index].id)
    return sorted(kept)


@pytest.fixture(scope='module')
def stores():
    directory = tempfile.mkdtemp(prefix='mmr-event-selection-')
    yield _Stores(directory)
    shutil.rmtree(directory, ignore_errors=True)


def test_three_proposals_that_share_two_order_numbers_each_get_their_own_events_from_both_readers(
        stores, monkeypatch):
    """The differential on one journal written out, so that every run meets
    the boundary: orders 1946 and 1950 carried by proposals created ninety
    days ago, three days ago and now, and an event of each number at every
    distance that matters from each creation."""
    stores.clear()
    created = {1.0: NOW - dt.timedelta(days=90), 2.0: NOW - dt.timedelta(days=3), 3.0: NOW}
    order_ids = {1.0: [1946, 1950], 2.0: [1950], 3.0: [1946, 1950]}
    for target, when in created.items():
        # ... and each last changed nine days after it was created: the bound is not the change's
        stores.executed(when, order_ids[target], quantity=target, updated=when + dt.timedelta(days=9))
    offsets = [dt.timedelta(hours=-25), dt.timedelta(hours=-24, seconds=-1), dt.timedelta(hours=-24),
               dt.timedelta(hours=-23), dt.timedelta(0), dt.timedelta(hours=1), dt.timedelta(days=30)]
    for when in created.values():
        for offset in offsets:
            for order_id in (1946, 1950):
                stores.record(EventType.ORDER_FILLED, when + offset, order_id)

    journal = stores.journal()
    assert len(journal) == 3 * len(offsets) * 2
    expected = {target: sorted(event.id for event in journal
                               if event.order_id in order_ids[target] and event.timestamp >= when - DAY)
                for target, when in created.items()}
    # of the 42 events: all but the four more than a day before the oldest proposal; then 5 + 7 of one
    # number; then 5 around its own creation and the one a month after the proposal before it, of both
    assert [len(expected[target]) for target in (1.0, 2.0, 3.0)] == [38, 12, 12]

    assert _handed_over(monkeypatch, stores.reconcile) == expected
    assert _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes(stores.listed())) == expected
    for proposal in stores.listed():
        assert _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes([proposal])) == {
            proposal.quantity: expected[proposal.quantity]}


def test_one_old_proposal_in_the_store_does_not_lend_its_order_s_fill_to_a_recent_one(stores, monkeypatch):
    """The registered case. Order 1946 filled ninety days ago under its own
    proposal. Today's proposal got the same number; its own order left no
    journal event. Both readers hand ``fill_outcome`` NO event for it -
    reconcile used to hand over the old order's two, and reported "the order
    journal records the outcome: filled"."""
    stores.clear()
    old_at = NOW - dt.timedelta(days=90)
    stores.executed(old_at, [1946], quantity=1.0)
    stores.record(EventType.ORDER_SUBMITTED, old_at + dt.timedelta(seconds=1), 1946)
    stores.record(EventType.ORDER_FILLED, old_at + dt.timedelta(seconds=2), 1946)
    stores.executed(NOW, [1946], quantity=2.0)

    by_reconcile = _handed_over(monkeypatch, stores.reconcile)
    by_sdk = _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes(stores.listed()))
    assert by_reconcile == by_sdk
    assert len(by_reconcile[1.0]) == 2 and by_reconcile[2.0] == []


def test_the_recorder_sees_what_each_reader_derives_from(stores, monkeypatch):
    """The control for the two tests above: with the recorder in place each
    reader still answers, and answers from the events the recorder saw - a
    recorder nobody called would compare two empty records."""
    stores.clear()
    stores.executed(NOW, [3001], quantity=7.0)
    stores.record(EventType.ORDER_FILLED, NOW + dt.timedelta(seconds=1), 3001, quantity=7.0)

    outcomes = {}
    seen = _handed_over(monkeypatch, lambda: outcomes.update(stores.mmr._proposal_fill_outcomes(stores.listed())))
    assert [len(events) for events in seen.values()] == [1]
    assert [outcome['outcome'] for outcome in outcomes.values()] == ['filled']

    report = {}
    seen = _handed_over(monkeypatch, lambda: report.update(stores.reconcile()))
    assert [len(events) for events in seen.values()] == [1]


# No shrinking: every step of an example opens the database, and a failure is
# already small (at most four proposals and twelve events, printed as drawn).
@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture],
          phases=[Phase.explicit, Phase.reuse, Phase.generate])
@given(proposals=st.lists(_PROPOSAL, min_size=2, max_size=4), events=st.lists(_EVENT, min_size=3, max_size=12),
       asked=st.data())
def test_the_sdk_and_reconcile_hand_fill_outcome_the_same_events_for_every_proposal(
        stores, monkeypatch, proposals, events, asked):
    stores.clear()
    created = [NOW - dt.timedelta(days=days) for days, _hours, _order_ids in proposals]
    ids = [stores.executed(when, order_ids, quantity=float(index + 1), updated=when + dt.timedelta(hours=hours))
           for index, (when, (_days, hours, order_ids)) in enumerate(zip(created, proposals))]
    for kind, order_id, anchor, offset, whose in events:
        identity = None
        if kind is EventType.ORDER_SUBMITTED and whose is not None:
            identity = f'submission:DUM000001:7:proposal:{ids[whose % len(ids)]}:{order_id}'
        stores.record(kind, created[anchor % len(created)] + dt.timedelta(seconds=offset), order_id,
                      identity=identity)

    # The rule, written out over the WHOLE journal: its orders, from a day before it was created,
    # to the next submission under the same number.
    journal = stores.journal()
    assert len(journal) == len(events)
    expected = {float(index + 1): _written_out(journal, order_ids, when, ids[index])
                for index, (when, (_days, _hours, order_ids)) in enumerate(zip(created, proposals))}
    for index, (when, (_days, _hours, order_ids)) in enumerate(zip(created, proposals)):
        assert sorted(event.id for event in events_for_proposal(
            journal, order_ids, when, f'proposal:{ids[index]}')) == expected[index + 1.0]

    # reconcile: every EXECUTED proposal of the store, in one batch
    assert _handed_over(monkeypatch, stores.reconcile) == expected

    # the SDK: the listing's batch, a proposal alone (`proposals show`), and a batch between
    everything = stores.listed()
    assert sorted(proposal.id for proposal in everything) == sorted(ids)
    assert _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes(everything)) == expected
    proposal = asked.draw(st.sampled_from(everything))
    alone = _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes([proposal]))
    assert alone == {proposal.quantity: expected[proposal.quantity]}
    some = asked.draw(st.lists(st.sampled_from(everything), unique_by=lambda proposal: proposal.id, min_size=1))
    assert _handed_over(monkeypatch, lambda: stores.mmr._proposal_fill_outcomes(some)) == {
        proposal.quantity: expected[proposal.quantity] for proposal in some}
