"""Which journal events are a proposal's own: ``events_for_proposal`` (BUG-45, the floor).

A proposal stores bare order ids and IB has handed the same id out twice, so
what an EXECUTED proposal's orders came to is read from the journal through a
bound: an event older than a day before the proposal was created is another
order's. Two readers derive that outcome from the same journal -

    MMR._proposal_fill_outcomes     `mmr proposals`, `mmr proposals show`
    Trader.reconcile_with_broker    the finding for an order IB no longer lists

- and until 2026-12-14 only the first applied the bound per proposal.
Reconcile filtered by order id alone, so ONE old EXECUTED proposal in the
store (it sets how far back the journal is read) let a recent proposal be
settled from a 90-day-old order that had carried its number: "IB no longer
reports order(s) [1946]; the order journal records the outcome: filled", info,
where the truth is a warning to verify by hand.

Both now select through ``proposal_outcome.events_for_proposal``. This file is
the function: a table (ids as they are stored, the day of slack from both
sides, events without an instant, a proposal without one) and the rule written
out, for any journal. That the two READERS hand ``fill_outcome`` the same
events, over real stores, is tests/test_proposal_event_selection_readers.py.

The upper bound - a NEWER order with the proposal's id - is not here: that is
decision N14, pinned in tests/test_proposal_outcome_bounds.py.
"""
import datetime as dt
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st

from trader.trading.proposal_outcome import events_for_proposal

NOW = dt.datetime(2026, 11, 13, 10, 0)
DAY = dt.timedelta(days=1)


def ev(order_id, when, label=''):
    return SimpleNamespace(order_id=order_id, timestamp=when, label=label)


# --------------------------------------------------------------------------- the table

def test_the_events_of_the_proposal_s_orders_from_a_day_before_it_was_created():
    journal = [ev(1946, NOW - dt.timedelta(days=90), 'ninety days before: a stranger'),
               ev(1946, NOW - DAY - dt.timedelta(microseconds=1), 'a microsecond beyond the day'),
               ev(1946, NOW - DAY, 'the day of slack, to the instant'),
               ev(1946, NOW - dt.timedelta(hours=23), 'inside the day'),
               ev(1946, NOW, 'at creation'),
               ev(1947, NOW, 'another order of the proposal'),
               ev(3001, NOW, 'an order of another proposal'),
               ev(1946, NOW + dt.timedelta(days=200), 'months later: a GTC order fills when it fills')]
    mine = events_for_proposal(journal, [1946, 1947], NOW)
    assert [event.label for event in mine] == [
        'the day of slack, to the instant', 'inside the day', 'at creation',
        'another order of the proposal', 'months later: a GTC order fills when it fills']
    assert all(any(event is given for given in journal) for event in mine), 'the events themselves, not copies'


def test_the_events_keep_the_order_they_were_given_in():
    journal = [ev(2, NOW + dt.timedelta(seconds=9), 'c'), ev(1, NOW, 'a'), ev(2, NOW + dt.timedelta(seconds=5), 'b')]
    assert [event.label for event in events_for_proposal(journal, [1, 2], NOW)] == ['c', 'a', 'b']
    assert [event.label for event in events_for_proposal(iter(journal), (2, 1), NOW)] == ['c', 'a', 'b']


def test_an_event_without_an_instant_is_the_proposal_s():
    journal = [ev(7, None, 'undated'), ev(7, NOW - dt.timedelta(days=30), 'old')]
    assert [event.label for event in events_for_proposal(journal, [7], NOW)] == ['undated']


def test_a_proposal_without_a_creation_instant_has_no_floor():
    journal = [ev(7, NOW - dt.timedelta(days=4000), 'ancient'), ev(7, None, 'undated'), ev(8, NOW, 'not its order')]
    assert [event.label for event in events_for_proposal(journal, [7], None)] == ['ancient', 'undated']


def test_ids_are_compared_as_they_are_stored():
    """No coercion: the journal holds integers and so does the proposal. A
    string that spells the number is not the order (``fill_outcome`` reads
    ids its own way; which events it is HANDED is decided here)."""
    journal = [ev(7, NOW, 'integer'), ev('7', NOW, 'text'), ev(7.0, NOW, 'float: equal to the integer'),
               ev(None, NOW, 'no order'), ev(0, NOW, 'zero')]
    assert [event.label for event in events_for_proposal(journal, [7], NOW)] == [
        'integer', 'float: equal to the integer']
    assert [event.label for event in events_for_proposal(journal, ['7'], NOW)] == ['text']
    assert events_for_proposal(journal, [], NOW) == []


def test_the_answer_is_a_list_of_its_own():
    journal = [ev(7, NOW, 'kept')]
    mine = events_for_proposal(journal, [7], NOW)
    assert mine == journal and mine is not journal
    assert events_for_proposal((), [7], NOW) == []


def test_nothing_ends_a_proposal_s_events_today():
    """Decision N14, not taken here: a later order that got the same number is
    read as the proposal's. Stated so that the floor is not read as a window."""
    journal = [ev(1946, NOW + dt.timedelta(days=90), 'the fill of a newer order with the id')]
    assert len(events_for_proposal(journal, [1946], NOW)) == 1


# --------------------------------------------------------------------------- the rule, for any journal

_ORDER = st.sampled_from([1946, 1950, 1951, 3001, 0, None])
# Seconds from the proposal's creation: four months before to a month after,
# dense around the day of slack on both sides of it; or no instant at all.
_WHEN = st.one_of(
    st.none(),
    st.sampled_from([-86_401, -86_400, -86_399, -1, 0, 1]).map(lambda s: NOW + dt.timedelta(seconds=s)),
    st.integers(min_value=-120 * 86_400, max_value=30 * 86_400).map(lambda s: NOW + dt.timedelta(seconds=s)),
    st.just(NOW - DAY - dt.timedelta(microseconds=1)))
_JOURNAL = st.lists(st.tuples(_ORDER, _WHEN), max_size=14)


@settings(max_examples=400, deadline=None)
@given(journal=_JOURNAL, order_ids=st.lists(_ORDER, max_size=3), has_instant=st.booleans())
def test_an_event_is_the_proposal_s_exactly_when_it_is_of_its_orders_and_not_older_than_the_floor(
        journal, order_ids, has_instant):
    events = [ev(order_id, when, index) for index, (order_id, when) in enumerate(journal)]
    created_at = NOW if has_instant else None
    mine = events_for_proposal(events, order_ids, created_at)

    kept = [event.label for event in mine]
    assert kept == sorted(kept), 'in the order given'
    for event in events:
        of_its_orders = event.order_id in order_ids
        recent = created_at is None or event.timestamp is None or event.timestamp >= created_at - DAY
        assert (event.label in kept) is (of_its_orders and recent), (event.order_id, event.timestamp)
    # asking again, of what was kept, keeps all of it
    assert events_for_proposal(mine, order_ids, created_at) == mine
