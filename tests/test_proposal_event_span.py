"""A proposal's order events end at the next submission under the same order number (decision 50, N14; BUG-45).

A proposal stores bare order ids and IB has handed the same id out twice (1946
and 1950-1952 on 2026-11-14, after a gateway recreate). Below, a proposal's
events were already bounded by a time (its creation less a day:
tests/test_proposal_event_selection.py). Above, nothing ended them: a proposal
whose order was cancelled unfilled reported "filled 5 @ 10" from a later order
that got its number, and `reconcile` downgraded a warning on that evidence.

The owner's answer: the next submission ends a proposal's order events.
``proposal_outcome.events_for_proposal(events, order_ids, created_at, intent_id)``:

  1. with the proposal's own ORDER_SUBMITTED row in the journal - the one whose
     ``submission_identity`` ends with ``:<intent id>:<order id>`` - its events
     of that order run from that row up to, not including, the next
     ORDER_SUBMITTED row that is not its own;
  2. with no row of its own (rows older than the identities; an exit whose
     audit write failed), from the lower bound up to the first ORDER_SUBMITTED
     row that is not the first event read;
  3. "next" and "first" are the journal's sequence (row id), not the timestamps;
  4. there is no time window above;
  5. the SDK (`mmr proposals`, `proposals show`) and `reconcile` select with
     the one function, and pass it the intent id approve sent under.

Here: the span itself (``submission_span``, a table and its contract), each
rule as a table over ``events_for_proposal``, the rule for any journal of one
order number re-used several times, the sequence with the journal's real
writer in three time zones, and both readers over real stores. That the two
readers hand ``fill_outcome`` the same events for generated journals is
tests/test_proposal_event_selection_readers.py.

Not closed, and pinned below so that it is not read as closed (plan stage D,
7.A 18): rows with no identity where an older order of the same number lies
inside the day of slack; a re-used number with no ORDER_SUBMITTED row at all.
"""
import asyncio
import datetime as dt
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import deal
import pytest
from hypothesis import given, settings, strategies as st

from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading import reconciliation
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.proposal_outcome import events_for_proposal, fill_outcome, submission_span
from trader.trading.trading_runtime import Trader

NOW = dt.datetime(2026, 11, 14, 10, 0)
DAY = dt.timedelta(days=1)
REUSED = 1946


def identity(intent_id, order_id=REUSED, account='DUM000001', client=7):
    """As ``TradeExecutioner._log_event`` builds it."""
    return ':'.join(['submission', account, str(client), intent_id, str(order_id)])


_ROW_IDS = iter(range(1, 10 ** 9))


def row(kind, when, label, *, order_id=REUSED, row_id=None, intent_id=None, **metadata):
    """A journal row. ``row_id`` None takes the next one: written in the order
    the test lists them, as the store numbers what it is handed."""
    if intent_id is not None:
        metadata['submission_identity'] = identity(intent_id, order_id)
    return SimpleNamespace(id=next(_ROW_IDS) if row_id is None else row_id, event_type=kind,
                           timestamp=when, order_id=order_id, label=label, metadata=metadata)


def submitted(when, label, **kwargs):
    return row(EventType.ORDER_SUBMITTED, when, label, **kwargs)


def filled(when, label, **kwargs):
    return row(EventType.ORDER_FILLED, when, label, **kwargs)


def cancelled(when, label, **kwargs):
    return row(EventType.ORDER_CANCELLED, when, label, **kwargs)


def labels(events):
    return [event.label for event in events]


# --------------------------------------------------------------------------- the span

NOT_A_SUBMISSION = None
MINE = ':proposal:42:1946'


@pytest.mark.parametrize('marks, own_suffix, span', [
    ([], MINE, (0, 0)),
    ([NOT_A_SUBMISSION, NOT_A_SUBMISSION], MINE, (0, 2)),
    # rule 1: from the own row to the next submission that is not its own
    (['s:a:7:proposal:42:1946', None, None], MINE, (0, 3)),
    (['s:a:7:proposal:42:1946', None, 's:a:7:proposal:43:1946', None], MINE, (0, 2)),
    (['s:a:7:proposal:41:1946', None, 's:a:7:proposal:42:1946', None], MINE, (2, 4)),
    ([None, 's:a:7:proposal:41:1946', None, 's:a:7:proposal:42:1946', None, '', None], MINE, (3, 5)),
    (['s:a:7:proposal:42:1946', 's:a:7:proposal:42:1946', None], MINE, (0, 3)),     # its own row, twice
    (['s:b:9:proposal:42:1946', None], MINE, (0, 2)),                                # another account and client
    # rule 2: no own row - from the first row to the first submission that is not that row
    (['', None, '', None], MINE, (0, 2)),
    ([None, '', None], MINE, (0, 1)),
    (['s:a:7:proposal:142:1946', None, 's:a:7:proposal:4:21946'], MINE, (0, 2)),     # look-alikes are not its own
    (['s:a:7:proposal:42:1946', None, '', None], '', (0, 2)),                        # no intent: nothing is its own
])
def test_the_rows_of_one_order_number_that_are_one_submission_s(marks, own_suffix, span):
    assert submission_span(marks, own_suffix) == span


def test_the_span_s_contract_refuses_each_wrong_answer():
    """The postcondition is what a wrong body is held to: for one journal, the
    right span satisfies it and each neighbour of it does not."""
    from trader.trading.proposal_outcome import _span_is_the_rule
    marks = [None, 's:a:7:proposal:41:1946', None, 's:a:7:proposal:42:1946', None, '', None]
    assert _span_is_the_rule(marks, MINE, (3, 5))
    for wrong in [(0, 5), (1, 5), (3, 7), (3, 4), (3, 6), (4, 5), (3, 3), (5, 3), (0, 1), (3, 8), (-1, 5)]:
        assert not _span_is_the_rule(marks, MINE, wrong), wrong
    assert _span_is_the_rule(marks, '', (0, 1))
    for wrong in [(0, 0), (0, 3), (0, 7), (1, 3)]:
        assert not _span_is_the_rule(marks, '', wrong), wrong


# --------------------------------------------------------------------------- rule 1: its own submission

def test_a_proposal_s_events_run_from_its_own_submission_to_the_next_one_under_the_number():
    journal = [
        submitted(NOW - dt.timedelta(hours=3), 'an older order with the number, inside the day of slack',
                  intent_id='proposal:41'),
        filled(NOW - dt.timedelta(hours=2), 'the older order fills'),
        submitted(NOW, 'the proposal\'s own submission', intent_id='proposal:42'),
        cancelled(NOW + dt.timedelta(seconds=30), 'its order is cancelled unfilled'),
        submitted(NOW + dt.timedelta(days=1), 'IB hands the number out again', intent_id='proposal:43'),
        filled(NOW + dt.timedelta(days=1, seconds=1), 'the newer order fills'),
    ]
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == [
        'the proposal\'s own submission', 'its order is cancelled unfilled']
    assert labels(events_for_proposal(journal, [REUSED], NOW - dt.timedelta(hours=3), 'proposal:41')) == [
        'an older order with the number, inside the day of slack', 'the older order fills']
    assert labels(events_for_proposal(journal, [REUSED], NOW + DAY, 'proposal:43')) == [
        'IB hands the number out again', 'the newer order fills']


def test_the_identity_is_compared_as_one_suffix_and_never_split():
    """Intent ids contain colons (`proposal:42`, an executor's `auto:orb:756733:open`);
    the reader knows neither the account nor the client id; and a row whose
    identity merely contains the proposal's intent is another's."""
    intent = 'auto:orb:756733:open'
    journal = [
        submitted(NOW, 'the intent id as a prefix of another', intent_id=intent + ':2'),
        submitted(NOW, 'the intent id inside another order number', order_id=11946, intent_id=intent),
        row(EventType.ORDER_SUBMITTED, NOW, 'its own, under an account and a client the reader never saw',
            submission_identity=identity(intent, REUSED, account='U11111111', client=31)),
        filled(NOW, 'its fill'),
        row(EventType.ORDER_SUBMITTED, NOW, 'an identity that is not text', submission_identity=42),
        filled(NOW, 'a stranger\'s fill'),
    ]
    assert labels(events_for_proposal(journal, [REUSED], NOW, intent)) == [
        'its own, under an account and a client the reader never saw', 'its fill']


def test_each_order_of_a_proposal_ends_at_its_own_next_submission():
    journal = [
        submitted(NOW, 'entry', order_id=1950, intent_id='proposal:42'),
        submitted(NOW, 'stop', order_id=1951, intent_id='proposal:42'),
        filled(NOW, 'entry fills', order_id=1950),
        submitted(NOW + DAY, 'the entry\'s number again', order_id=1950, intent_id='proposal:50'),
        filled(NOW + DAY, 'the newer order fills', order_id=1950),
        filled(NOW + 2 * DAY, 'the stop fills, after the other number was re-used', order_id=1951),
    ]
    assert labels(events_for_proposal(journal, [1950, 1951], NOW, 'proposal:42')) == [
        'entry', 'stop', 'entry fills', 'the stop fills, after the other number was re-used']


# --------------------------------------------------------------------------- rule 2: no row of its own

def test_without_a_submission_of_its_own_the_events_end_at_the_first_later_submission():
    """Rows written before 2026-09-13 carry no identity."""
    journal = [
        submitted(NOW, 'submitted, no identity'),
        cancelled(NOW + dt.timedelta(seconds=30), 'cancelled unfilled'),
        submitted(NOW + 90 * DAY, 'the number again, ninety days on'),
        filled(NOW + 90 * DAY, 'the newer order fills'),
    ]
    for intent_id in (None, '', 'proposal:42'):
        assert labels(events_for_proposal(journal, [REUSED], NOW, intent_id)) == [
            'submitted, no identity', 'cancelled unfilled'], intent_id
    # the newer proposal: the older rows are below its lower bound
    assert labels(events_for_proposal(journal, [REUSED], NOW + 90 * DAY, 'proposal:77')) == [
        'the number again, ninety days on', 'the newer order fills']


def test_an_exit_whose_submission_was_never_journaled_ends_at_the_next_submission():
    """An exit goes out when its audit write fails: the journal then holds its
    fill and no submission row. The next submission under the number still ends it."""
    journal = [
        filled(NOW + dt.timedelta(seconds=5), 'the exit fills; it has no submission row'),
        submitted(NOW + DAY, 'the number again', intent_id='proposal:50'),
        filled(NOW + DAY, 'the newer order fills'),
    ]
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == [
        'the exit fills; it has no submission row']


def test_what_is_not_closed_for_rows_with_no_identity():
    """Plan stage D, 7.A 18, pinned so that the residual is a visible fact:
    (a) an older order of the same number submitted inside the day of slack is
    taken for the proposal's own submission, and the proposal reports that
    order's events only; (b) a re-used number where neither order left a
    submission row keeps the lower bound only."""
    journal = [
        submitted(NOW - dt.timedelta(hours=3), 'an older order, no identity, inside the slack'),
        filled(NOW - dt.timedelta(hours=2), 'the older order fills'),
        submitted(NOW, 'the proposal\'s own submission, no identity'),
        cancelled(NOW + dt.timedelta(seconds=30), 'its cancellation'),
    ]
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == [
        'an older order, no identity, inside the slack', 'the older order fills']
    no_submissions = [cancelled(NOW, 'the older order\'s cancellation'),
                      filled(NOW + 30 * DAY, 'the newer order\'s fill')]
    assert labels(events_for_proposal(no_submissions, [REUSED], NOW, 'proposal:42')) == [
        'the older order\'s cancellation', 'the newer order\'s fill']


# --------------------------------------------------------------------------- rule 3: the journal's sequence

def test_next_and_first_are_read_in_the_journal_s_sequence_not_by_timestamp():
    """The submission row is stamped by the executioner's local clock and the
    tracker's rows by another: nine hours east of it, an order's fill carries
    an earlier time than its own submission. Handed over oldest first, as
    ``EventStore.query_by_order_ids`` hands them."""
    east = dt.timedelta(hours=9)
    journal = [
        submitted(NOW + east, 'A submitted (local clock)', row_id=1, intent_id='proposal:42'),
        filled(NOW + dt.timedelta(seconds=1), 'A fills (the other clock)', row_id=2),
        submitted(NOW + dt.timedelta(hours=1) + east, 'B submitted (local clock)', row_id=3, intent_id='proposal:43'),
        cancelled(NOW + dt.timedelta(hours=1, seconds=30), 'B cancelled (the other clock)', row_id=4),
    ]
    by_time = sorted(journal, key=lambda event: (event.timestamp, event.id))
    assert labels(by_time) == ['A fills (the other clock)', 'B cancelled (the other clock)',
                               'A submitted (local clock)', 'B submitted (local clock)']
    assert labels(events_for_proposal(by_time, [REUSED], NOW, 'proposal:42')) == [
        'A fills (the other clock)', 'A submitted (local clock)']
    assert labels(events_for_proposal(by_time, [REUSED], NOW, 'proposal:43')) == [
        'B cancelled (the other clock)', 'B submitted (local clock)']
    # ... and with no identities (rule 2), for the older proposal
    for event in journal:
        event.metadata.pop('submission_identity', None)
    assert labels(events_for_proposal(by_time, [REUSED], NOW, 'proposal:42')) == [
        'A fills (the other clock)', 'A submitted (local clock)']


def test_events_that_never_were_in_a_store_are_read_in_the_order_given():
    journal = [submitted(NOW + dt.timedelta(hours=9), 'submitted', intent_id='proposal:42'),
               filled(NOW, 'fills'),
               submitted(NOW + dt.timedelta(hours=10), 'the number again', intent_id='proposal:43'),
               filled(NOW + dt.timedelta(hours=1), 'the newer order fills')]
    for event in journal:
        event.id = None
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == ['submitted', 'fills']
    del journal[1].id                                    # ... or carry no id at all
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == ['submitted', 'fills']


@pytest.fixture
def zone(monkeypatch):
    def enter(name):
        monkeypatch.setenv('TZ', name)
        time.tzset()
    yield enter
    monkeypatch.undo()
    time.tzset()


@pytest.mark.parametrize('name', ['Asia/Tokyo', 'America/New_York', 'UTC'])
def test_the_journal_s_real_writer_numbers_a_submission_below_its_order_s_events(tmp_path, zone, name):
    """What rule 3 stands on. The submission row is journaled BEFORE the broker
    send (``OrderLifecycleTracker.record_submission``, the row
    ``TradeExecutioner._log_event`` builds: local clock, the identity) and the
    order's fill and cancellation only after the broker reports them, through
    the same outbox into the same EventStore - so in the journal's sequence
    the submission comes first, whatever the two clocks say. Also after the
    outbox delivers again (a crash between the journal's commit and the
    acknowledgement): nothing is written twice."""
    from trader.trading.order_lifecycle import OrderLifecycleTracker
    zone(name)

    def trade(order_id, perm_id, intent, status, done):
        return SimpleNamespace(
            order=SimpleNamespace(orderId=order_id, clientId=7, permId=perm_id, account='DUM000001',
                                  orderRef=f'proposal|mmr:{intent}', orderType='LMT', action='BUY',
                                  totalQuantity=5, filledQuantity=None),
            orderStatus=SimpleNamespace(status=status, filled=done, avgFillPrice=10.0 if done else 0.0),
            contract=SimpleNamespace(conId=123, symbol='F'))

    def submission(intent):
        return TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime.now(),
                            strategy_name='proposal', order_id=REUSED, symbol='F', action='BUY', quantity=5.0,
                            metadata={'submission_identity': identity(intent),
                                      'submission_phase': 'BEFORE_BROKER_SEND'})

    store = EventStore(str(tmp_path / 'audit.duckdb'))
    tracker = OrderLifecycleTracker(store)
    created = dt.datetime.now()
    try:
        async def reported(*trades):
            for each in trades:
                tracker.on_trade(each)

        # proposal 42: order 1946, cancelled unfilled; then IB hands 1946 out again: proposal 43 fills
        tracker.record_submission(submission('proposal:42'))
        asyncio.run(reported(trade(REUSED, 501, 'proposal:42', 'Submitted', 0),
                             trade(REUSED, 501, 'proposal:42', 'Cancelled', 0)))
        assert tracker.flush(timeout=5), tracker.health
        tracker.record_submission(submission('proposal:43'))
        asyncio.run(reported(trade(REUSED, 502, 'proposal:43', 'Submitted', 0),
                             trade(REUSED, 502, 'proposal:43', 'Filled', 5)))
        assert tracker.flush(timeout=5), tracker.health

        journal = store.query_by_order_ids([REUSED])
        in_sequence = [(event.event_type, event.metadata.get('submission_identity'))
                       for event in sorted(journal, key=lambda event: event.id)]
        assert in_sequence == [(EventType.ORDER_SUBMITTED, identity('proposal:42')), (EventType.ORDER_CANCELLED, None),
                               (EventType.ORDER_SUBMITTED, identity('proposal:43')), (EventType.ORDER_FILLED, None)]

        # the outbox delivers everything once more
        with tracker._journal.transaction() as conn:
            conn.execute('UPDATE broker_event_outbox SET delivered=0')
        tracker._deliver()
        again = store.query_by_order_ids([REUSED])
        assert [(event.id, event.event_type) for event in again] == [
            (event.id, event.event_type) for event in journal]
    finally:
        tracker.close(timeout=1)

    older = fill_outcome(events_for_proposal(journal, [REUSED], created, 'proposal:42'), [REUSED], 5.0, 'BUY')
    newer = fill_outcome(events_for_proposal(journal, [REUSED], created, 'proposal:43'), [REUSED], 5.0, 'BUY')
    assert (older['outcome'], older['filled_quantity']) == ('cancelled_unfilled', 0.0)
    assert (newer['outcome'], newer['filled_quantity'], newer['avg_fill_price']) == ('filled', 5.0, 10.0)


# --------------------------------------------------------------------------- rule 4: no window above

@pytest.mark.parametrize('intent_id', ['proposal:42', None])
def test_a_gtc_order_that_fills_months_later_is_still_the_proposal_s(intent_id):
    journal = [submitted(NOW, 'a GTC limit order', intent_id=intent_id),
               filled(NOW + 200 * DAY, 'it fills two hundred days later')]
    assert labels(events_for_proposal(journal, [REUSED], NOW, 'proposal:42')) == [
        'a GTC limit order', 'it fills two hundred days later']


# --------------------------------------------------------------------------- the rule, for any journal

_INTENTS = ['proposal:{n}', 'auto:orb:756733:{n}', 'manual-{n}']
_SEGMENT = st.tuples(st.booleans(),                                          # does its submission row carry an identity?
                     st.sampled_from(_INTENTS),
                     st.lists(st.sampled_from([EventType.ORDER_FILLED, EventType.ORDER_CANCELLED,
                                               EventType.ORDER_REJECTED]), max_size=4),
                     st.lists(st.integers(min_value=-12 * 3600, max_value=14 * 3600), min_size=5, max_size=5))


@settings(max_examples=300, deadline=None)
@given(segments=st.lists(_SEGMENT, min_size=1, max_size=5), other=st.booleans())
def test_each_submission_under_one_order_number_gets_exactly_the_rows_between_it_and_the_next(segments, other):
    """One order number submitted k times, three days apart. Each submission's
    rows are written in sequence - the submission, then what the broker
    reported - and stamped up to half a day either side of it, so the
    timestamps disagree with the sequence. Handed over as the store hands
    them (oldest timestamp first), every proposal's selection is exactly the
    rows of its own submission: never a row of a later one; with an identity,
    never a row of an earlier one, whatever the lower bound."""
    row_ids = iter(range(1, 1000))
    journal, expected, proposals = [], [], []
    for index, (named, template, kinds, seconds) in enumerate(segments):
        base = NOW + 3 * index * DAY
        intent = template.format(n=index + 1)
        own = [SimpleNamespace(
            id=next(row_ids), event_type=kind, order_id=REUSED, label=(index, position),
            timestamp=base + dt.timedelta(seconds=offset),
            metadata=({'submission_identity': identity(intent)}
                      if named and kind is EventType.ORDER_SUBMITTED else {}))
            for position, (kind, offset) in enumerate(zip([EventType.ORDER_SUBMITTED] + kinds, seconds))]
        journal += own
        if other:                                         # another order of some proposal, between them
            journal.append(SimpleNamespace(id=next(row_ids), event_type=EventType.ORDER_SUBMITTED, order_id=3001,
                                           label='other', timestamp=base, metadata={}))
        expected.append([event.label for event in own])
        proposals.append((base, intent, named))
    as_stored = sorted(journal, key=lambda event: (event.timestamp, event.id))

    for index, (created, intent, named) in enumerate(proposals):
        mine = events_for_proposal(as_stored, [REUSED], created, intent)
        assert sorted(event.label for event in mine) == expected[index], (index, named)
        assert [event for event in as_stored if any(event is kept for kept in mine)] == mine, 'in the order given'
        if named:       # its own row names it: no lower bound is needed to keep an earlier order out
            assert sorted(event.label for event in events_for_proposal(
                as_stored, [REUSED], None, intent)) == expected[index]
        else:           # with no floor and no identity: the first submission's rows, never a later one's
            assert sorted(event.label for event in events_for_proposal(
                as_stored, [REUSED], None, intent)) == expected[0]


@settings(max_examples=200, deadline=None)
@given(marks=st.lists(st.one_of(st.none(), st.sampled_from(['', 's:a:7:proposal:42:1946', 's:a:7:proposal:43:1946',
                                                             's:b:9:proposal:42:1946'])), max_size=9),
       own_suffix=st.sampled_from(['', MINE, ':proposal:43:1946', ':proposal:44:1946']))
def test_the_span_is_one_submission_for_any_rows(marks, own_suffix):
    """The contract runs on every call (a wrong span raises); stated once more
    in the words of the rule."""
    start, end = submission_span(marks, own_suffix)
    is_own = [mark is not None and own_suffix != '' and mark.endswith(own_suffix) for mark in marks]
    assert start == (is_own.index(True) if True in is_own else 0)
    later_strangers = [index for index in range(start + 1, len(marks))
                       if marks[index] is not None and not is_own[index]]
    assert end == (later_strangers[0] if later_strangers else len(marks))


def test_a_wrong_selection_is_refused_by_the_contract(monkeypatch):
    """The contract of the selection is evaluated on every call: with the span
    widened to everything (no upper bound - the function as it was), a journal
    with a re-used number raises instead of answering."""
    from trader.trading import proposal_outcome
    journal = [submitted(NOW, 'own', intent_id='proposal:42'), cancelled(NOW, 'cancelled'),
               submitted(NOW + DAY, 'again', intent_id='proposal:43'), filled(NOW + DAY, 'the newer fill')]
    monkeypatch.setattr(proposal_outcome, 'submission_span', lambda marks, own_suffix: (0, len(marks)))
    with pytest.raises(deal.PostContractError):
        events_for_proposal(journal, [REUSED], NOW, 'proposal:42')
    # ... and dropping a proposal's own rows where the number was never re-used is refused too
    monkeypatch.setattr(proposal_outcome, 'submission_span', lambda marks, own_suffix: (0, 1))
    with pytest.raises(deal.PostContractError):
        events_for_proposal(journal[:2], [REUSED], NOW, 'proposal:42')


# --------------------------------------------------------------------------- rule 5: both readers

class _Book:
    """A proposal store and an event journal in one temporary database, and the two readers."""

    def __init__(self, tmp_path):
        self.db = str(tmp_path / 'mmr.duckdb')
        self.proposals = ProposalStore(self.db)
        self.events = EventStore(self.db)
        self.mmr = object.__new__(MMR)
        self.mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': self.db})
        self.mmr._prop_store = self.proposals
        self.mmr._proposal_ttl = lambda: None

    def executed(self, created, order_ids=(REUSED,), **metadata):
        proposal_id = self.proposals.add(TradeProposal(
            symbol='F', action='BUY', quantity=5.0, metadata=dict(metadata),
            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.0)))
        self.proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
        self.proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=list(order_ids))
        self.proposals.db.execute(
            'UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
            [created, created, proposal_id])
        return proposal_id

    def record(self, kind, when, quantity=5.0, price=0.0, *, order_id=REUSED, intent_id=None, **metadata):
        if intent_id is not None:
            metadata['submission_identity'] = identity(intent_id, order_id)
        self.events.append(TradingEvent(
            event_type=kind, timestamp=when, strategy_name='manual', order_id=order_id,
            symbol='F', action='BUY', quantity=quantity, price=price, metadata=metadata))

    def filled(self, when, price, intent_id, **kwargs):
        self.record(EventType.ORDER_SUBMITTED, when, intent_id=intent_id, **kwargs)
        self.record(EventType.ORDER_FILLED, when + dt.timedelta(seconds=1), 5.0, price,
                    cumulative_filled=5.0, remaining=0.0, **kwargs)

    def cancelled_unfilled(self, when, intent_id, **kwargs):
        self.record(EventType.ORDER_SUBMITTED, when, intent_id=intent_id, **kwargs)
        self.record(EventType.ORDER_CANCELLED, when + dt.timedelta(seconds=30),
                    cumulative_filled=0.0, remaining=5.0, **kwargs)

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


def test_both_readers_report_a_proposal_s_own_order_when_its_number_was_used_just_before(book, monkeypatch):
    """Order 1946 was a direct order that filled 5 @ 8 two hours before the
    proposal was created - inside the day of slack, so the lower bound keeps
    it. The proposal's own order got the number after a gateway recreate and
    was cancelled unfilled. The journal names both submissions; a reader that
    passes the proposal's intent id reports the proposal's own order, and one
    that does not reports the direct order's fill."""
    book.filled(NOW - dt.timedelta(hours=2), 8.0, intent_id='0f3a9c1e5b7d4e2f8a6b1c3d5e7f9a0b')
    proposal = book.executed(NOW)
    book.cancelled_unfilled(NOW + dt.timedelta(seconds=1), intent_id=f'proposal:{proposal}')

    fill = book.detail(proposal)
    assert (fill['outcome'], fill['filled_quantity'], fill['avg_fill_price']) == ('cancelled_unfilled', 0.0, None)
    assert fill['orders'][REUSED] == {'filled_quantity': 0.0, 'state': 'cancelled', 'role': 'entry'}
    assert book.listing()[proposal] == 'cancelled_unfilled'
    finding = book.reconcile(monkeypatch)[proposal]
    assert (finding['kind'], finding['severity']) == ('executed_outcome_known', 'info')
    assert finding['detail'].endswith('the outcome: cancelled_unfilled')


def test_both_readers_use_the_intent_id_the_proposal_was_approved_under(book, monkeypatch):
    """A proposal that carries ``client_intent_id`` (the loop's helpers set one)
    was sent under it, not under ``proposal:<id>``."""
    book.filled(NOW - dt.timedelta(hours=2), 8.0, intent_id='proposal:9000')
    proposal = book.executed(NOW, client_intent_id='loop:2026-11-14:F:1')
    book.cancelled_unfilled(NOW + dt.timedelta(seconds=1), intent_id='loop:2026-11-14:F:1')

    assert book.detail(proposal)['outcome'] == 'cancelled_unfilled'
    assert book.listing()[proposal] == 'cancelled_unfilled'
    assert book.reconcile(monkeypatch)[proposal]['detail'].endswith('the outcome: cancelled_unfilled')


def test_reconcile_does_not_settle_a_proposal_from_a_newer_order_that_got_its_number(book, monkeypatch):
    """The proposal's order was submitted and IB no longer reports it; the
    journal knows nothing more of it. Later the number was handed out again
    and that order filled. 'filled' is the newer order's outcome: the
    proposal's finding stays a warning to verify by hand (it was downgraded
    to info on the newer order's evidence)."""
    old = book.executed(NOW - dt.timedelta(hours=30))
    book.record(EventType.ORDER_SUBMITTED, NOW - dt.timedelta(hours=30), intent_id=f'proposal:{old}')
    book.filled(NOW, 10.0, intent_id='0f3a9c1e5b7d4e2f8a6b1c3d5e7f9a0b')       # `mmr buy`, no proposal

    finding = book.reconcile(monkeypatch)[old]
    assert (finding['kind'], finding['severity']) == ('executed_no_broker_record', 'warning'), finding
    assert book.detail(old)['outcome'] == 'working'
