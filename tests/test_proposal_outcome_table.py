"""`fill_outcome`: what an EXECUTED proposal's orders came to, as tables.

EXECUTED means "the orders were sent". Whether they filled is derived at read
time from the journal, by a pure function over a finite vocabulary: per order,
what the journal holds (nothing, a submission, fill deltas, a cancel, a
rejection) and whether the proposal named a share target. This file writes
that domain out and gives the answer for every row (register gap G64,
S15-D45/D46/D47).

What was free before: `filled = max(sum of deltas, cumulative)` could lose
either half (S15-D48 mutants (a) and (b)) with every test green - no test
read a journal whose cumulative figure ran ahead of its deltas, or that had
none.

The average fill price has its own spec: tests/invariants/test_fill_outcome_average.py.
"""
import datetime as dt
import itertools
from types import SimpleNamespace

import pytest

from trader.data.event_store import EventType, TradingEvent
from trader.trading.proposal_outcome import (CANCELLED_UNFILLED, FILLED, PARTIAL, REJECTED, UNKNOWN,
                                             WORKING, fill_outcome)

T0 = dt.datetime(2026, 11, 5, 10, 0)
SIZE = 5.0                      # every order in the tables is for five shares


def ev(kind, order_id, quantity=0.0, price=0.0, seconds=0, action='', **metadata):
    return SimpleNamespace(event_type=kind, order_id=order_id, quantity=quantity, price=price,
                           action=action, timestamp=T0 + dt.timedelta(seconds=seconds),
                           id=seconds, metadata=metadata)


def _history(name, order_id, action='BUY'):
    """What the journal holds for one five-share order."""
    submitted = ev('ORDER_SUBMITTED', order_id, SIZE, action=action)
    part = ev('ORDER_FILLED', order_id, 2.0, 10.0, 1, action, cumulative_filled=2.0, remaining=3.0)
    rest = ev('ORDER_FILLED', order_id, 3.0, 11.0, 2, action, cumulative_filled=5.0, remaining=0.0)
    whole = ev('ORDER_FILLED', order_id, 5.0, 10.0, 1, action, cumulative_filled=5.0, remaining=0.0)
    return {
        'nothing': [],
        'submitted': [submitted],
        'part filled': [submitted, part],
        'part filled then cancelled': [submitted, part,
                                       ev('ORDER_CANCELLED', order_id, SIZE, 0.0, 3, action,
                                          cumulative_filled=2.0, remaining=3.0)],
        'filled in two': [submitted, part, rest],
        'filled': [submitted, whole],
        'cancelled': [submitted, ev('ORDER_CANCELLED', order_id, SIZE, 0.0, 3, action,
                                    cumulative_filled=0.0, remaining=SIZE)],
        'rejected': [ev('ORDER_REJECTED', order_id, SIZE, 0.0, 1, action)],
        # Observed live: the Cancelled status, then the fill that beat the cancel.
        'cancelled then filled': [submitted,
                                  ev('ORDER_CANCELLED', order_id, SIZE, 0.0, 1, action,
                                     cumulative_filled=0.0, remaining=SIZE),
                                  ev('ORDER_FILLED', order_id, 5.0, 10.0, 2, action,
                                     cumulative_filled=5.0, remaining=0.0)],
    }[name]


# ---------------------------------------------------------------------------
# One order: every history x every kind of target
# ---------------------------------------------------------------------------

# history -> (state of the order, shares filled)
ONE_ORDER = {
    'nothing': ('no_events', 0.0),
    'submitted': ('working', 0.0),
    'part filled': ('working', 2.0),
    'part filled then cancelled': ('cancelled', 2.0),
    'filled in two': ('filled', 5.0),
    'filled': ('filled', 5.0),
    'cancelled': ('cancelled', 0.0),
    'rejected': ('rejected', 0.0),
    'cancelled then filled': ('filled', 5.0),
}

# history -> the outcome when the proposal named five shares, twelve shares,
# or no share count (amount-sized: completeness is "its order finished").
OUTCOME = {
    #                               5 shares            12 shares           no share target
    'nothing':                     (UNKNOWN,            UNKNOWN,            UNKNOWN),
    'submitted':                   (WORKING,            WORKING,            WORKING),
    'part filled':                 (PARTIAL,            PARTIAL,            PARTIAL),
    'part filled then cancelled':  (PARTIAL,            PARTIAL,            PARTIAL),
    'filled in two':               (FILLED,             PARTIAL,            FILLED),
    'filled':                      (FILLED,             PARTIAL,            FILLED),
    'cancelled':                   (CANCELLED_UNFILLED, CANCELLED_UNFILLED, CANCELLED_UNFILLED),
    'rejected':                    (REJECTED,           REJECTED,           REJECTED),
    'cancelled then filled':       (FILLED,             PARTIAL,            FILLED),
}
TARGETS = [5.0, 12.0, None]


def test_the_tables_cover_every_history():
    assert set(ONE_ORDER) == set(OUTCOME)
    assert all(_history(name, 1) is not None for name in ONE_ORDER)


@pytest.mark.parametrize('history', sorted(ONE_ORDER))
@pytest.mark.parametrize('target', TARGETS, ids=['5 shares', '12 shares', 'no share target'])
def test_one_order(history, target):
    result = fill_outcome(_history(history, 7), [7], target, action='BUY')
    state, filled = ONE_ORDER[history]
    assert result['outcome'] == OUTCOME[history][TARGETS.index(target)]
    assert result['filled_quantity'] == filled
    assert result['orders'] == {7: {'filled_quantity': filled, 'state': state, 'role': 'entry'}}
    assert result['exit_filled_quantity'] == 0.0 and result['exit_avg_fill_price'] is None
    assert (result['avg_fill_price'] is None) == (filled == 0.0)


@pytest.mark.parametrize('target', [float('nan'), 0.0, -5.0], ids=repr)
@pytest.mark.parametrize('history', sorted(ONE_ORDER))
def test_a_target_that_is_not_a_share_count_is_no_target(history, target):
    """NaN is what an amount-sized proposal carries in `quantity`; zero and a
    negative number are not sizes either."""
    result = fill_outcome(_history(history, 7), [7], target, action='BUY')
    assert result['outcome'] == OUTCOME[history][TARGETS.index(None)]


@pytest.mark.parametrize('filled, target, outcome', [
    (5.0, 5.0, FILLED),
    (5.0, 5.0 + 5e-10, FILLED),          # within a billionth of a share of the target
    (5.0, 5.0 + 1e-9, FILLED),           # ... up to and including a billionth
    (5.0, 5.0 + 2e-9, PARTIAL),
    (4.999999, 5.0, PARTIAL),
    (6.0, 5.0, FILLED),                  # more than asked is not "partial"
])
def test_a_proposal_is_filled_when_its_shares_reach_the_target(filled, target, outcome):
    events = [ev('ORDER_FILLED', 1, filled, 10.0, 1, 'BUY', cumulative_filled=filled, remaining=1.0)]
    assert fill_outcome(events, [1], target, action='BUY')['outcome'] == outcome


@pytest.mark.parametrize('filled, target, outcome', [
    (1.0, 1.0, FILLED),                  # one share
    (0.5, 0.5, FILLED),                  # half a share: forex, crypto, a fractional stock order
    (0.25, 0.5, PARTIAL),
    (1.0, 2.0, PARTIAL),
])
def test_a_target_of_one_share_or_less_is_a_target_like_any_other(filled, target, outcome):
    """The order's own row says a share remains, so only the target can call
    the proposal filled. With targets up to one share read as "no target",
    only a randomly drawn quarter share noticed - in most runs, not in all."""
    events = [ev('ORDER_FILLED', 1, filled, 10.0, 1, 'BUY', cumulative_filled=filled, remaining=1.0)]
    assert fill_outcome(events, [1], target, action='BUY')['outcome'] == outcome


@pytest.mark.parametrize('price', [1.0, 0.5, 0.0625, 0.01])
def test_a_price_of_a_dollar_or_less_is_a_price_like_any_other(price):
    """Penny stocks, and every currency pair quoted below one."""
    events = [ev('ORDER_FILLED', 1, 5.0, price, 1, 'BUY', cumulative_filled=5.0, remaining=0.0)]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (FILLED, 5.0)
    assert result['avg_fill_price'] == pytest.approx(price, rel=1e-12)


def test_nothing_filled_is_not_partial_however_small_the_target():
    events = [ev('ORDER_SUBMITTED', 1, 5.0, action='BUY'),
              ev('ORDER_FILLED', 1, 5e-10, 10.0, 1, 'BUY', cumulative_filled=5e-10, remaining=5.0)]
    assert fill_outcome(events, [1], 5.0, action='BUY')['outcome'] == WORKING


def test_a_billionth_of_a_share_is_nothing_filled_and_more_than_that_is_a_fill():
    """One threshold, 1e-9 of a share, at each place it is used: an order is
    not 'filled' by a billionth, a proposal is not 'partially filled' by one,
    and a billionth of a share has no average price."""
    def outcome(quantity, target=None):
        events = [ev('ORDER_FILLED', 1, quantity, 10.0, 1, 'BUY', cumulative_filled=quantity,
                     remaining=0.0)]
        result = fill_outcome(events, [1], target, action='BUY')
        return result['outcome'], result['orders'][1]['state'], result['avg_fill_price']

    assert outcome(1e-9) == (WORKING, 'working', None)
    assert outcome(1e-9, 5.0) == (WORKING, 'working', None)
    assert outcome(2e-9) == (FILLED, 'filled', pytest.approx(10.0))
    assert outcome(2e-9, 5.0) == (PARTIAL, 'filled', pytest.approx(10.0))


# ---------------------------------------------------------------------------
# Two orders on the proposal's side (a position-crossing order is placed as a
# reduction and an opening remainder): every pair of histories
# ---------------------------------------------------------------------------

def _expected_pair(first, second, target):
    """The documented rule, applied to two literal rows of the tables above."""
    (state_a, filled_a), (state_b, filled_b) = ONE_ORDER[first], ONE_ORDER[second]
    total = filled_a + filled_b
    if state_a == 'no_events' and state_b == 'no_events':
        return UNKNOWN
    if total > 0:
        complete = (total >= target) if target is not None else (state_a == state_b == 'filled')
        return FILLED if complete else PARTIAL
    if {state_a, state_b} <= {'cancelled', 'rejected'}:
        return REJECTED if {state_a, state_b} == {'rejected'} else CANCELLED_UNFILLED
    return WORKING


# Written out for the pairs whose answer is easiest to get wrong; the rest are
# checked against the rule above, which is itself held to these rows.
PAIRS = {
    ('filled', 'filled', 10.0): FILLED,
    ('filled', 'filled', None): FILLED,
    ('filled', 'cancelled', 10.0): PARTIAL,
    ('filled', 'cancelled', 5.0): FILLED,              # the target was met by one order
    ('filled', 'cancelled', None): PARTIAL,            # no target: every entry order must finish
    ('filled', 'submitted', None): PARTIAL,
    ('filled', 'nothing', None): PARTIAL,
    ('filled', 'nothing', 5.0): FILLED,
    ('part filled', 'part filled', 4.0): FILLED,
    ('cancelled', 'cancelled', 10.0): CANCELLED_UNFILLED,
    ('rejected', 'rejected', 10.0): REJECTED,
    ('cancelled', 'rejected', 10.0): CANCELLED_UNFILLED,
    ('rejected', 'cancelled', None): CANCELLED_UNFILLED,
    ('cancelled', 'submitted', 10.0): WORKING,         # one order is still out there
    ('rejected', 'nothing', 10.0): WORKING,            # the other order left no trace: not settled
    ('nothing', 'nothing', 10.0): UNKNOWN,
    ('nothing', 'submitted', None): WORKING,
    ('cancelled then filled', 'rejected', 5.0): FILLED,
}


def test_the_rule_for_two_orders_agrees_with_the_rows_written_out():
    for (first, second, target), outcome in PAIRS.items():
        assert _expected_pair(first, second, target) == outcome, (first, second, target)


@pytest.mark.parametrize('first, second', list(itertools.product(sorted(ONE_ORDER), repeat=2)))
@pytest.mark.parametrize('target', [10.0, 5.0, 4.0, None], ids=['10', '5', '4', 'none'])
def test_two_orders_on_the_proposal_s_side(first, second, target):
    events = _history(first, 1, 'SELL') + _history(second, 2, 'SELL')
    result = fill_outcome(events, [1, 2], target, action='SELL')
    assert result['outcome'] == _expected_pair(first, second, target)
    assert result['filled_quantity'] == ONE_ORDER[first][1] + ONE_ORDER[second][1]
    assert [result['orders'][order]['state'] for order in (1, 2)] == [
        ONE_ORDER[first][0], ONE_ORDER[second][0]]
    assert [result['orders'][order]['role'] for order in (1, 2)] == ['entry', 'entry']
    assert result['exit_filled_quantity'] == 0.0


# ---------------------------------------------------------------------------
# An entry and its exit leg: the leg's history never changes the entry's outcome
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('entry, leg', list(itertools.product(sorted(ONE_ORDER), repeat=2)))
@pytest.mark.parametrize('target', TARGETS, ids=['5 shares', '12 shares', 'no share target'])
def test_an_exit_leg_never_changes_what_happened_to_the_entry(entry, leg, target):
    """A stop or a take-profit trades the other side. Its fills are not fills
    of the proposal, its cancellation is not the proposal's, and a proposal is
    not "working" because a leg is."""
    alone = fill_outcome(_history(entry, 1, 'BUY'), [1], target, action='BUY')
    with_leg = fill_outcome(_history(entry, 1, 'BUY') + _history(leg, 2, 'SELL'), [1, 2], target,
                            action='BUY')
    leg_state, leg_filled = ONE_ORDER[leg]
    if leg == 'nothing':
        # An order that left no event names no side, so it is not known to be a
        # leg: it counts with the entry (the documented rule), as an entry
        # order that is unaccounted for. See the test below.
        assert with_leg['orders'][2] == {'filled_quantity': 0.0, 'state': 'no_events', 'role': 'entry'}
        assert with_leg['outcome'] == _expected_pair(entry, 'nothing', target)
    else:
        assert with_leg['orders'][2] == {'filled_quantity': leg_filled, 'state': leg_state, 'role': 'exit'}
        assert with_leg['outcome'] == alone['outcome']
    assert with_leg['filled_quantity'] == alone['filled_quantity']
    assert with_leg['avg_fill_price'] == alone['avg_fill_price']
    assert with_leg['orders'][1] == alone['orders'][1]
    assert with_leg['exit_filled_quantity'] == leg_filled


def test_a_recorded_order_that_left_no_event_keeps_the_outcome_open():
    """Today's behaviour, written out: an order id on the proposal with nothing
    in the journal is counted with the entry, so a cancelled entry reads
    'working' and an amount-sized filled entry 'partially_filled' until that
    order is accounted for. A share target that is met settles it."""
    silent_leg = [1, 2]
    assert fill_outcome(_history('cancelled', 1), silent_leg, 5.0, action='BUY')['outcome'] == WORKING
    assert fill_outcome(_history('rejected', 1), silent_leg, 5.0, action='BUY')['outcome'] == WORKING
    assert fill_outcome(_history('filled', 1), silent_leg, None, action='BUY')['outcome'] == PARTIAL
    assert fill_outcome(_history('filled', 1), silent_leg, 5.0, action='BUY')['outcome'] == FILLED


def test_the_entry_side_is_the_first_order_s_when_the_proposal_names_none():
    events = _history('filled', 1, 'SELL') + _history('filled', 2, 'BUY')
    for action in (None, '', 'HOLD', 5):
        result = fill_outcome(events, [1, 2], 5.0, action=action)
        assert [result['orders'][order]['role'] for order in (1, 2)] == ['entry', 'exit'], action
    assert [fill_outcome(events, [2, 1], 5.0)['orders'][order]['role'] for order in (1, 2)] == ['exit', 'entry']
    for action in ('buy', ' Buy ', 'BUY'):
        result = fill_outcome(events, [1, 2], 5.0, action=action)
        assert [result['orders'][order]['role'] for order in (1, 2)] == ['exit', 'entry'], action


def test_an_order_s_side_is_the_first_side_its_events_name():
    events = [ev('ORDER_SUBMITTED', 1, 5.0, action=''),                 # names nothing
              ev('ORDER_FILLED', 1, 5.0, 10.0, 1, ' sell ', cumulative_filled=5.0, remaining=0.0),
              ev('ORDER_CANCELLED', 1, 5.0, 0.0, 2, 'BUY')]             # a later event cannot flip it
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert result['orders'][1]['role'] == 'exit'
    assert result['outcome'] == UNKNOWN and result['exit_filled_quantity'] == 5.0


def test_events_of_orders_the_proposal_did_not_place_are_ignored():
    events = (_history('filled', 99, 'BUY') + _history('rejected', 0, 'BUY')
              + [ev('ORDER_FILLED', None, 5.0, 10.0, 1, 'BUY')])
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert result['outcome'] == UNKNOWN and result['filled_quantity'] == 0.0
    assert set(result['orders']) == {1}
    assert fill_outcome(events, [], 5.0)['outcome'] == UNKNOWN
    assert fill_outcome(events, None, 5.0) == {
        'outcome': UNKNOWN, 'filled_quantity': 0.0, 'avg_fill_price': None,
        'exit_filled_quantity': 0.0, 'exit_avg_fill_price': None, 'orders': {}}
    assert fill_outcome(events, ['99'], 5.0)['outcome'] == FILLED       # ids are compared as integers


def test_another_order_s_events_before_the_proposal_s_own_do_not_stop_the_reading():
    """The journal is read through a time window and by order id, but a caller
    may hand over more. A stranger's event sorted first must be skipped, not
    taken as the end of the journal."""
    events = _history('filled', 99, 'BUY') + _history('filled', 1, 'BUY') + _history('cancelled', 98)
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (FILLED, 5.0)
    assert set(result['orders']) == {1}


def test_a_stand_in_event_that_carries_only_what_it_knows():
    """The function is documented for TradingEvent-LIKE objects. A stand-in
    with attributes missing says nothing about them: no kind, no side, no
    shares, no price, no instant - never an error, and never an invented
    share, price or order."""
    bare = SimpleNamespace(order_id=1)
    assert fill_outcome([bare], [1], 5.0, action='BUY') == {
        'outcome': WORKING, 'filled_quantity': 0.0, 'avg_fill_price': None,
        'exit_filled_quantity': 0.0, 'exit_avg_fill_price': None,
        'orders': {1: {'filled_quantity': 0.0, 'state': 'working', 'role': 'entry'}}}

    no_shares = SimpleNamespace(event_type='ORDER_FILLED', order_id=1)
    result = fill_outcome([no_shares], [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (WORKING, 0.0, None)

    no_price = SimpleNamespace(event_type='ORDER_FILLED', order_id=1, quantity=5.0)
    result = fill_outcome([no_price], [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 5.0, None)

    no_order = SimpleNamespace(event_type='ORDER_FILLED', quantity=5.0, price=10.0)
    result = fill_outcome([no_order], [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (UNKNOWN, 0.0)

    no_metadata = SimpleNamespace(event_type='ORDER_CANCELLED', order_id=1, metadata=None)
    assert fill_outcome([no_metadata], [1], 5.0)['outcome'] == CANCELLED_UNFILLED


@pytest.mark.parametrize('stored', ['without an id', 'with id None'])
def test_an_event_not_yet_given_an_id_is_read_before_the_stored_ones_of_its_instant(stored):
    cancel = ev('ORDER_CANCELLED', 1, 5.0, 0.0, 0, 'BUY', cumulative_filled=0.0, remaining=5.0)
    fill = ev('ORDER_FILLED', 1, 5.0, 10.0, 0, 'BUY', cumulative_filled=5.0, remaining=0.0)
    fill.id = 1
    if stored == 'without an id':
        del cancel.id
    else:
        cancel.id = None
    for events in ([fill, cancel], [cancel, fill]):
        assert fill_outcome(events, [1], 5.0)['orders'][1]['state'] == 'filled'


def test_only_fills_cancels_and_rejections_change_an_order_s_story():
    for kind in ('SIGNAL', 'RISK_GATE_REJECTED', 'RESERVATION_SETTLED', 'ORDER_SUBMITTED'):
        events = _history('part filled', 1) + [ev(kind, 1, 5.0, 10.0, 9, 'BUY')]
        result = fill_outcome(events, [1], 5.0, action='BUY')
        assert (result['outcome'], result['filled_quantity']) == (PARTIAL, 2.0), kind
        assert result['orders'][1]['state'] == 'working', kind


def test_real_journal_events_read_like_the_stand_ins():
    """The tables use light stand-ins; the journal hands back TradingEvents
    whose event_type is an enum."""
    def real(kind, quantity, price, seconds, **metadata):
        return TradingEvent(kind, T0 + dt.timedelta(seconds=seconds), 'manual', order_id=7,
                            action='BUY', quantity=quantity, price=price, metadata=metadata, id=seconds)

    events = [real(EventType.ORDER_SUBMITTED, 5.0, 0.0, 0),
              real(EventType.ORDER_FILLED, 2.0, 10.0, 1, cumulative_filled=2.0, remaining=3.0),
              real(EventType.ORDER_CANCELLED, 5.0, 0.0, 3, cumulative_filled=2.0, remaining=3.0)]
    result = fill_outcome(events, [7], 5.0, action='BUY')
    assert result == {'outcome': PARTIAL, 'filled_quantity': 2.0, 'avg_fill_price': 10.0,
                      'exit_filled_quantity': 0.0, 'exit_avg_fill_price': None,
                      'orders': {7: {'filled_quantity': 2.0, 'state': 'cancelled', 'role': 'entry'}}}
    events[2] = real(EventType.ORDER_REJECTED, 5.0, 0.0, 3)
    assert fill_outcome(events, [7], 5.0, action='BUY')['orders'][7]['state'] == 'rejected'


# ---------------------------------------------------------------------------
# The order the journal is read in
# ---------------------------------------------------------------------------

def test_events_are_read_in_the_order_they_happened_however_they_are_handed_over():
    history = _history('cancelled then filled', 1)
    for events in itertools.permutations(history):
        result = fill_outcome(list(events), [1], 5.0, action='BUY')
        assert (result['outcome'], result['orders'][1]['state']) == (FILLED, 'filled')


def test_events_at_one_instant_are_read_in_the_order_they_were_stored():
    cancel = ev('ORDER_CANCELLED', 1, 5.0, 0.0, 0, 'BUY', cumulative_filled=0.0, remaining=5.0)
    fill = ev('ORDER_FILLED', 1, 5.0, 10.0, 0, 'BUY', cumulative_filled=5.0, remaining=0.0)
    cancel.id, fill.id = 41, 42                     # the fill was stored last: it is the order's end
    assert fill_outcome([fill, cancel], [1], 5.0)['orders'][1]['state'] == 'filled'
    cancel.id, fill.id = 42, 41                     # the cancel was stored last: "remaining 5" stands
    assert fill_outcome([fill, cancel], [1], 5.0)['orders'][1]['state'] == 'cancelled'


def test_an_event_without_an_instant_is_read_last():
    undated = ev('ORDER_CANCELLED', 1, 5.0, 0.0, 0, 'BUY', remaining=5.0)
    undated.timestamp, undated.id = None, None
    fill = ev('ORDER_FILLED', 1, 5.0, 10.0, 60, 'BUY', cumulative_filled=5.0, remaining=0.0)
    result = fill_outcome([undated, fill], [1], 5.0)
    assert result['orders'][1]['state'] == 'cancelled' and result['filled_quantity'] == 5.0


def test_the_last_terminal_event_is_the_order_s_end():
    events = [ev('ORDER_REJECTED', 1, 5.0, 0.0, 1, 'BUY'), ev('ORDER_CANCELLED', 1, 5.0, 0.0, 2, 'BUY')]
    assert fill_outcome(events, [1], 5.0)['outcome'] == CANCELLED_UNFILLED
    assert fill_outcome(events[::-1], [1], 5.0)['outcome'] == CANCELLED_UNFILLED
    events[0].timestamp = T0 + dt.timedelta(seconds=3)
    assert fill_outcome(events, [1], 5.0)['outcome'] == REJECTED


# ---------------------------------------------------------------------------
# D45: how many shares an order filled
# ---------------------------------------------------------------------------

def test_the_cumulative_figure_stands_when_a_delta_row_is_missing_from_the_read():
    """The journal read is bounded in time. If the first delta of an order falls
    outside it, the rows that are read still carry how much had filled."""
    events = [ev('ORDER_FILLED', 1, 3.0, 11.0, 2, 'BUY', cumulative_filled=5.0, remaining=0.0)]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (FILLED, 5.0)
    assert result['orders'][1] == {'filled_quantity': 5.0, 'state': 'filled', 'role': 'entry'}


def test_the_price_of_a_read_with_a_delta_row_missing_is_the_price_of_the_rows_read():
    """Today's behaviour, written out. Five shares filled and the first delta
    (2 @ 10.00) fell outside the read. The shares are the cumulative five; the
    price is that of the three shares the read does have, 11.00 - not what
    those three cost spread over all five (6.60, below every fill). The same
    for an exit leg. The spec (tests/invariants/test_fill_outcome_average.py)
    would also accept the price withheld; a price nobody traded at, never."""
    events = [ev('ORDER_FILLED', 1, 3.0, 11.0, 2, 'BUY', cumulative_filled=5.0, remaining=0.0)]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 5.0, 11.0)

    leg = [ev('ORDER_FILLED', 2, 3.0, 12.0, 3, 'SELL', cumulative_filled=5.0, remaining=0.0)]
    result = fill_outcome(events + leg, [1, 2], 5.0, action='BUY')
    assert (result['avg_fill_price'], result['exit_filled_quantity'], result['exit_avg_fill_price']) == (
        11.0, 5.0, 12.0)


def test_the_price_of_a_proposal_with_an_order_that_has_no_price_is_withheld():
    """A proposal placed as two orders on its side (a position-crossing
    order: the reduction and the opening remainder). One is proven to have
    filled 10 shares with no price - the row the order tracker writes for it
    holds a price of zero, marked unproven - and the other filled 10 @ 12.00.
    The proposal filled 20 and its price is WITHHELD: since fix unit U21
    (BUG-45, the average) a proposal's average is the price of every share it
    counts, or it is unknown. Before that unit this read 12.00, the price of
    the ten shares that have one; both are what the spec
    (tests/invariants/test_fill_outcome_average.py) accepts. What it never is:
    their cost spread over all twenty (6.00, below every fill) - a price
    nobody traded at."""
    no_price = ev('ORDER_FILLED', 1, 10.0, 0.0, 1, 'SELL', cumulative_filled=10.0, remaining=0.0,
                  price_evaluable=False)
    priced = ev('ORDER_FILLED', 2, 10.0, 12.0, 2, 'SELL', cumulative_filled=10.0, remaining=0.0)
    for events in ([no_price, priced], [priced, no_price]):
        result = fill_outcome(events, [1, 2], 20.0, action='SELL')
        assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 20.0, None)
        assert result['orders'] == {1: {'filled_quantity': 10.0, 'state': 'filled', 'role': 'entry'},
                                    2: {'filled_quantity': 10.0, 'state': 'filled', 'role': 'entry'}}


def test_the_price_of_the_exit_legs_with_a_leg_that_has_no_price_is_withheld_and_the_entrys_stands():
    """The other side. The entry bought 12 @ 9.50; one exit leg is proven to
    have sold 5 with no price, the other sold 5 @ 14.00. The legs sold 10 and
    their price is WITHHELD (fix unit U21, BUG-45: a side's average is the
    price of every share it counts, or it is unknown; before that unit it
    read 14.00) - never 7.00 - and the entry's price is its own 9.50: the leg
    with no price weighs on neither side's sum, it only withholds its own
    side's average."""
    entry = ev('ORDER_FILLED', 1, 12.0, 9.5, 1, 'BUY', cumulative_filled=12.0, remaining=0.0)
    no_price = ev('ORDER_FILLED', 2, 5.0, 0.0, 2, 'SELL', cumulative_filled=5.0, remaining=0.0,
                  price_evaluable=False)
    priced = ev('ORDER_FILLED', 3, 5.0, 14.0, 3, 'SELL', cumulative_filled=5.0, remaining=0.0)
    result = fill_outcome([entry, no_price, priced], [1, 2, 3], 12.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 12.0, 9.5)
    assert (result['exit_filled_quantity'], result['exit_avg_fill_price']) == (10.0, None)
    # The mirror: an entry order with no price beside a priced one, and a priced leg.
    unpriced_entry = ev('ORDER_FILLED', 4, 30.0, None, 0, 'BUY', cumulative_filled=30.0, remaining=0.0)
    result = fill_outcome([entry, unpriced_entry, priced], [1, 4, 3], 42.0, action='BUY')
    assert (result['filled_quantity'], result['avg_fill_price']) == (42.0, None)
    assert (result['exit_filled_quantity'], result['exit_avg_fill_price']) == (5.0, 14.0)


def test_an_order_with_no_price_between_two_priced_orders_takes_no_price_from_either():
    """8 @ 12.00, then an order of 30 with no price, then 4 @ 18.00. The
    proposal filled 42 and its price is WITHHELD (fix unit U21, BUG-45; before
    that unit it read 14.00, the cost of the twelve shares that have a price).
    Never 4.00 (their cost over all 42), and never 12.57 or 16.86 (the 30
    valued at the order before or after them): each of those is between the
    fills or below them, and none is known to have traded."""
    events = [ev('ORDER_FILLED', 1, 8.0, 12.0, 1, 'BUY', cumulative_filled=8.0, remaining=0.0),
              ev('ORDER_FILLED', 2, 30.0, -1.0, 2, 'BUY', cumulative_filled=30.0, remaining=0.0),
              ev('ORDER_FILLED', 3, 4.0, 18.0, 3, 'BUY', cumulative_filled=4.0, remaining=0.0)]
    result = fill_outcome(events, [1, 2, 3], 42.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 42.0, None)


def test_the_largest_cumulative_figure_is_the_one_that_stands():
    events = [ev('ORDER_FILLED', 1, 1.0, 10.0, 1, 'BUY', cumulative_filled=4.0, remaining=1.0),
              ev('ORDER_FILLED', 1, 1.0, 10.0, 2, 'BUY', cumulative_filled=2.0, remaining=1.0)]
    assert fill_outcome(events, [1], 5.0)['filled_quantity'] == 4.0


def test_the_deltas_stand_when_they_add_up_to_more_than_the_last_cumulative_figure():
    """The other side of "the larger of the two". The first row says 2 filled
    in all; the row after it carries no cumulative figure (an older writer).
    Five shares filled: the two figures are the same fills counted two ways,
    and the one that has seen more of them is right. Taking the cumulative
    figure whenever there is one reads 2, and the proposal as partly filled."""
    events = [ev('ORDER_FILLED', 1, 2.0, 10.0, 1, 'BUY', cumulative_filled=2.0, remaining=3.0),
              ev('ORDER_FILLED', 1, 3.0, 11.0, 2, 'BUY')]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (FILLED, 5.0)
    assert result['orders'][1]['filled_quantity'] == 5.0
    assert result['avg_fill_price'] == pytest.approx(10.6)


def test_what_a_delta_row_written_twice_reads_today():
    """Pinned, not endorsed: the same delta twice (5 @ 10.00, "5 filled in
    all" both times) reads as ten shares filled at 10.00 for a five-share
    order - the deltas add up to more than the cumulative figure they carry,
    and the larger stands. The order tracker is tested not to write a fill
    twice (tests/test_order_lifecycle.py: test_duplicate_filled_records_once);
    whether this reader should distrust deltas that exceed their own
    cumulative figure is the owner's decision."""
    def row(seconds):
        return ev('ORDER_FILLED', 1, 5.0, 10.0, seconds, 'BUY', cumulative_filled=5.0, remaining=0.0)

    result = fill_outcome([row(1), row(2)], [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (FILLED, 10.0, 10.0)
    assert result['orders'][1] == {'filled_quantity': 10.0, 'state': 'filled', 'role': 'entry'}


def test_the_deltas_are_summed_when_the_rows_carry_no_cumulative_figure():
    events = [ev('ORDER_FILLED', 1, 2.0, 10.0, 1, 'BUY'), ev('ORDER_FILLED', 1, 3.0, 11.0, 2, 'BUY')]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity']) == (FILLED, 5.0)
    assert result['avg_fill_price'] == pytest.approx(10.6)
    # No row says how much remains, so without a target the order is not known to be done.
    assert fill_outcome(events, [1], None, action='BUY')['outcome'] == PARTIAL


@pytest.mark.parametrize('cumulative', ['5', None, [5.0], {'filled': 5.0}], ids=repr)
def test_a_cumulative_figure_that_is_not_a_number_is_not_one(cumulative):
    events = [ev('ORDER_FILLED', 1, 2.0, 10.0, 1, 'BUY', cumulative_filled=cumulative, remaining=3.0)]
    assert fill_outcome(events, [1], 5.0)['filled_quantity'] == 2.0


@pytest.mark.parametrize('quantity', [0.0, -2.0, None])
def test_a_fill_row_without_shares_fills_nothing(quantity):
    events = [ev('ORDER_SUBMITTED', 1, 5.0, action='BUY'),
              ev('ORDER_FILLED', 1, quantity, 10.0, 1, 'BUY', remaining=5.0)]
    result = fill_outcome(events, [1], 5.0, action='BUY')
    assert (result['outcome'], result['filled_quantity'], result['avg_fill_price']) == (WORKING, 0.0, None)


@pytest.mark.parametrize('price', [float('inf'), float('nan'), 12.0, 0.0, -1.0], ids=repr)
@pytest.mark.parametrize('quantity', [0.0, -0.0, -2.0, None], ids=repr)
def test_a_row_that_fills_nothing_changes_no_figure_whatever_its_price_column_holds(quantity, price):
    """A zero-share row beside a real fill. With an infinite price column its
    notional is zero times infinity - not a number - and an order whose
    notional is not a number would lose its average altogether."""
    fill = ev('ORDER_FILLED', 1, 5.0, 10.0, 1, 'BUY', cumulative_filled=5.0, remaining=0.0)
    empty = ev('ORDER_FILLED', 1, quantity, price, 2, 'BUY', cumulative_filled=5.0, remaining=0.0)
    alone = fill_outcome([fill], [1], 5.0, action='BUY')
    assert (alone['filled_quantity'], alone['avg_fill_price']) == (5.0, 10.0)
    assert fill_outcome([fill, empty], [1], 5.0, action='BUY') == alone
    assert fill_outcome([empty, fill], [1], 5.0, action='BUY') == alone


@pytest.mark.parametrize('remaining, state', [(0.0, 'filled'), (5e-10, 'filled'), (1e-9, 'filled'),
                                               (2e-9, 'working'), (3.0, 'working'), (None, 'working'),
                                               ('0', 'working')])
def test_an_order_is_done_when_the_journal_says_nothing_remains(remaining, state):
    events = [ev('ORDER_FILLED', 1, 5.0, 10.0, 1, 'BUY', cumulative_filled=5.0, remaining=remaining)]
    assert fill_outcome(events, [1], None)['orders'][1]['state'] == state


def test_what_remains_is_read_from_the_latest_event_that_says():
    events = [ev('ORDER_FILLED', 1, 5.0, 10.0, 1, 'BUY', cumulative_filled=5.0, remaining=0.0),
              ev('ORDER_SUBMITTED', 1, 5.0, 0.0, 2, 'BUY')]             # says nothing about what remains
    assert fill_outcome(events, [1], None)['orders'][1]['state'] == 'filled'
    events.append(ev('ORDER_CANCELLED', 1, 5.0, 0.0, 3, 'BUY', remaining=2.0))
    assert fill_outcome(events, [1], None)['orders'][1]['state'] == 'cancelled'


def test_nothing_remaining_on_an_order_that_filled_nothing_is_not_filled():
    events = [ev('ORDER_CANCELLED', 1, 5.0, 0.0, 1, 'BUY', cumulative_filled=0.0, remaining=0.0)]
    result = fill_outcome(events, [1], None)
    assert result['orders'][1]['state'] == 'cancelled' and result['outcome'] == CANCELLED_UNFILLED
