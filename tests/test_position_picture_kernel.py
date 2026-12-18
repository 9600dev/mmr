"""Is the broker's position report behind this service's own fills? The arithmetic alone.

``trader/trading/position_picture.py`` (the owner's answer 2 of 2026-12-18, "Compare with
expected size"): per instrument, the size the broker last told and a signed gap - what the own
fills seen say the size should be, less what was told. An own fill adds its signed quantity to
the gap; a position message takes the change of the told size from it; the report is BEHIND
exactly while the gap is not nothing and the latest own fill was counted less than the bound
ago.

Pure: no Trader, no broker, no clock but the numbers handed in. What the Trader does with it
is ``tests/test_order_waits_for_the_position_picture.py`` (section 9) and, across a restart,
``tests/test_position_picture_after_a_restart.py``.

  1. the six fills measured on the paper gateway, as a table: message by message, is the
     report behind? And the thirteen first fills of 2026-12-19, on which the owner raised the
     Trader's bound from 2 s to 3 s: each ends the wait at its report;
  2. the properties, over generated interleavings of own fills and position messages;
  3. own fills that went opposite ways (an entry and its stop leg), what the own fills cannot
     explain, the look-back in both directions, sizes that cannot be read, fractional sizes;
  4. the contracted forms: they answer as the plain forms do, every clause fails for a body
     that breaks it, and the four wrong rules a review planted each fail a clause.
"""
from __future__ import annotations

import math

import deal
import pytest
from hypothesis import assume, given, settings, strategies as st

from trader.trading import position_picture as pp
from trader.trading.position_picture import FLAT, LOOK_BACK_S, UNKNOWN, Picture

# A bound: THIS FILE'S parameter for the kernel, which is handed its bound and holds none. The
# instants of sections 1 to 4 are written against it (1.9 s is inside it, 2.1 s is not), and
# the arithmetic they pin is the same for any bound. It is not the tree's figure:
BOUND = 2.0
# ... which is this one - what the Trader hands the kernel (``Trader.POSITION_PICTURE_WAIT_S``)
# since the owner's decision of 2026-12-19; and the figure it had until then (his answer A of
# 2026-12-16). Held to the Trader's constant by
# ``tests/test_order_waits_for_the_position_picture.py`` (its section 10), which keeps this
# file free of the Trader.
THE_TREES_BOUND = 3.0
THE_BOUND_UNTIL_THEN = 2.0
T = 1000.0                               # the instant the fill's own status was seen


def fill(picture, signed, at, bound=BOUND):
    return pp.after_own_fill(picture, signed, at, bound, LOOK_BACK_S)


def message(picture, size, at, bound=BOUND):
    return pp.after_position_message(picture, size, at, bound, LOOK_BACK_S)


def behind(picture, at, bound=BOUND):
    return pp.behind_until(picture, at, bound) is not None


def play(told, events, bound=BOUND):
    """``events``: ('fill', signed, seconds after T) / ('size', size, seconds after T), in the
    order they arrive. Returns, after each event, whether the report is behind at that instant."""
    picture, said = pp.after_positions_read(told), []
    for kind, value, after in events:
        picture = (fill(picture, value, T + after, bound) if kind == 'fill'
                   else message(picture, value, T + after, bound))
        said.append(behind(picture, T + after, bound))
    return picture, said


# ---------------------------------------------------------------------------
# 1. The six measured fills (paper gateway, one share each, 2026-12-14 to 2026-12-16)
# ---------------------------------------------------------------------------

MEASURED = {
    # a fill that OPENS a position from flat: the old size 16 ms after the fill, the new one late
    'BUY 1 from flat (1.42 s)': (0, [('fill', +1, 0.0), ('size', 0, 0.016), ('size', 1, 1.42)],
                                 [True, True, False]),
    'BUY 1 from flat (1.50 s)': (0, [('fill', +1, 0.0), ('size', 0, 0.016), ('size', 1, 1.50)],
                                 [True, True, False]),
    # a fill that CLOSES a position to flat: the new size 5 and 8 ms BEFORE the fill's status
    'SELL 1 to flat (5 ms)': (1, [('size', 0, -0.005), ('fill', -1, 0.0)], [False, False]),
    'SELL 1 to flat (8 ms)': (1, [('size', 0, -0.008), ('fill', -1, 0.0)], [False, False]),
    # an ADD beside 34 held: the new size 22 ms before the status, said again twice
    'BUY 1 beside 34': (34, [('size', 35, -0.022), ('fill', +1, 0.0), ('size', 35, 0.012), ('size', 35, 1.082)],
                        [False, False, False, False]),
    # a PARTIAL SALE from 35: the new size 5 ms before the status, said again three times
    'SELL 1 from 35': (35, [('size', 34, -0.005), ('fill', -1, 0.0), ('size', 34, 0.010), ('size', 34, 0.011),
                            ('size', 34, 1.84)], [False, False, False, False, False]),
}


@pytest.mark.parametrize('bound', [BOUND, THE_TREES_BOUND])
@pytest.mark.parametrize('name', list(MEASURED))
def test_the_measured_sequences_message_by_message(name, bound):
    told, events, expected = MEASURED[name]

    picture, said = play(told, events, bound)

    assert said == expected
    assert picture.gap == 0.0 and picture.told == told + sum(v for kind, v, _ in events if kind == 'fill')


@pytest.mark.parametrize('name', ['BUY 1 from flat (1.42 s)', 'BUY 1 from flat (1.50 s)'])
def test_after_a_fill_from_flat_an_order_waits_until_the_size_that_reflects_it(name):
    """Between the message that repeats the old size and the one that carries the fill, the
    report is behind until the bound after the fill - an order asked then waits; from the
    message that carries the fill on, it does not."""
    told, events, _ = MEASURED[name]
    picture, _said = play(told, events[:2])

    assert pp.behind_until(picture, T + 0.1, BOUND) == T + BOUND
    assert pp.behind_until(picture, T + BOUND, BOUND) is None            # ... and never past the bound


@pytest.mark.parametrize('name', ['SELL 1 to flat (5 ms)', 'SELL 1 to flat (8 ms)', 'BUY 1 beside 34',
                                  'SELL 1 from 35'])
def test_where_the_new_size_came_first_there_is_never_anything_to_wait_for(name):
    """At every instant of the sequence, and between its messages: not behind."""
    told, events, _ = MEASURED[name]
    picture = pp.after_positions_read(told)
    for kind, value, after in events:
        picture = fill(picture, value, T + after) if kind == 'fill' else message(picture, value, T + after)
        for later in (0.0, 0.001, 0.2, 1.0, 1.999, 5.0):
            assert pp.behind_until(picture, T + after + later, BOUND) is None


# ---------------------------------------------------------------------------
# 1b. The thirteen first fills of 2026-12-19 (paper gateway, the US regular session)
# ---------------------------------------------------------------------------

# About forty fills were read that day. The report was late for ONE kind of fill - the first
# fill in a name the account's position list has no row for - thirteen of thirteen: the list
# told the OLD size (0) about 5 ms before the fill's status and again about 12 ms after it,
# and the size that reflects the fill this many seconds after it. Twelve purchases (one share
# each; one of them two, and the account of the session does not say which) and one short
# opened from flat (SELL 1: 1.934 s). Every other fill was reported 4 to 9 ms BEFORE its own
# status - the message order of the rows above.
FIRST_FILL_REPORT_LAGS = (0.907, 1.146, 1.178, 1.188, 1.229, 1.239, 1.250, 1.752, 1.806, 1.901, 1.933, 1.934,
                          1.947)
THE_SHORT = 1.934


def first_fill(lag):
    signed = -1 if lag == THE_SHORT else +1
    return (0, [('size', 0, -0.005), ('fill', signed, 0.0), ('size', 0, 0.012), ('size', signed, lag)],
            [False, True, True, False])


@pytest.mark.parametrize('bound', [THE_TREES_BOUND, THE_BOUND_UNTIL_THEN])
@pytest.mark.parametrize('lag', FIRST_FILL_REPORT_LAGS)
def test_the_first_fills_of_2026_12_19_message_by_message(lag, bound):
    """The old size before the fill says nothing; the fill puts the report behind; the old size
    said again does not end that; the size that reflects the fill does. Under either bound:
    every one of the thirteen reports came inside 2 s."""
    told, events, expected = first_fill(lag)

    picture, said = play(told, events, bound)

    assert said == expected
    assert picture.gap == 0.0 and picture.told == events[1][1]


@pytest.mark.parametrize('lag', FIRST_FILL_REPORT_LAGS)
def test_at_the_trees_bound_each_first_fill_ends_the_wait_at_its_report_with_a_second_to_spare(lag):
    """An order asked 0.1 s after the fill is behind - until the bound after the fill at the
    latest - at every instant before the report, and not from the report on: the wait ends AT
    the report. The bound leaves a second and more after the latest of them."""
    told, events, _ = first_fill(lag)
    waiting, _said = play(told, events[:3], THE_TREES_BOUND)

    for at in (0.1, lag / 2, lag - 0.001):
        assert pp.behind_until(waiting, T + at, THE_TREES_BOUND) == T + THE_TREES_BOUND
    reported = message(waiting, events[3][1], T + lag, THE_TREES_BOUND)
    assert pp.behind_until(reported, T + lag, THE_TREES_BOUND) is None
    assert THE_TREES_BOUND - lag >= 1.0


def test_with_a_bound_of_two_seconds_the_latest_first_fill_left_53_ms():
    """Why the bound was raised. Under 2 s the wait after the latest of the thirteen would have
    run out 53 ms after its report came, and four of them left less than 100 ms. A report
    54 ms later still finds that wait over - the order was judged on the old size - where
    under 3 s the order is still waiting for it."""
    latest = max(FIRST_FILL_REPORT_LAGS)
    told, events, _ = first_fill(latest)
    waiting, _said = play(told, events[:3], THE_BOUND_UNTIL_THEN)

    until = pp.behind_until(waiting, T + latest - 0.001, THE_BOUND_UNTIL_THEN)
    assert latest == 1.947 and until == T + THE_BOUND_UNTIL_THEN
    assert until - (T + latest) == pytest.approx(0.053)
    assert sum(THE_BOUND_UNTIL_THEN - lag < 0.1 for lag in FIRST_FILL_REPORT_LAGS) == 4

    a_little_later = latest + 0.054
    assert pp.behind_until(waiting, T + a_little_later, THE_BOUND_UNTIL_THEN) is None
    still_waiting, _said = play(told, events[:3], THE_TREES_BOUND)
    assert pp.behind_until(still_waiting, T + a_little_later, THE_TREES_BOUND) == T + THE_TREES_BOUND


# ---------------------------------------------------------------------------
# 2. The properties
# ---------------------------------------------------------------------------

sizes = st.integers(min_value=-5000, max_value=5000).map(float)
fills = st.lists(st.integers(min_value=-300, max_value=300).filter(bool).map(float), min_size=1, max_size=6)
gaps_in_time = st.floats(min_value=0.0, max_value=0.04)


@st.composite
def interleavings(draw):
    """Own fills, and the position messages that carry them (the k-th message carries the first
    k fills), in any order in which each message follows the one before it; everything inside a
    window shorter than the look-back."""
    told, signed = draw(sizes), draw(fills)
    carried, total = [], told
    for quantity in signed:
        total += quantity
        carried.append(total)
    order = draw(st.permutations(['fill'] * len(signed) + ['size'] * len(carried)))
    events, at = [], 0.0
    remaining_fills, remaining_sizes = list(signed), list(carried)
    for kind in order:
        at += draw(gaps_in_time)
        events.append((kind, (remaining_fills if kind == 'fill' else remaining_sizes).pop(0), at))
    assume(at < LOOK_BACK_S)
    return told, events, total


@given(interleavings())
@settings(max_examples=300, deadline=None)
def test_when_every_fill_has_been_followed_by_the_size_the_fills_explain_it_is_not_behind(case):
    """... in whatever order the fills' own events and the messages that carry them arrive:
    where it ends does not depend on it - in step, at the size the fills explain."""
    told, events, total = case

    picture, _said = play(told, events)

    assert picture.gap == 0.0 and picture.told == total
    assert pp.behind_until(picture, T + events[-1][2], BOUND) is None


@given(sizes, st.integers(min_value=-300, max_value=300).filter(bool).map(float),
       st.floats(min_value=0.0, max_value=LOOK_BACK_S - 0.001))
def test_the_order_of_a_fills_event_and_the_message_that_carries_it_does_not_matter(told, signed, apart):
    start = pp.after_positions_read(told)

    fill_first = message(fill(start, signed, T), told + signed, T + apart)
    message_first = fill(message(start, told + signed, T), signed, T + apart)

    assert fill_first.gap == message_first.gap == 0.0
    assert fill_first.told == message_first.told == told + signed
    assert not behind(fill_first, T + apart) and not behind(message_first, T + apart)


quantities = st.integers(min_value=-200, max_value=200).filter(bool).map(float)


@st.composite
def stories(draw):
    """Own fills on EITHER side, and reports that carry them in the order they happened: each
    report one or more fills further than the last, never a fill that has not been seen, and
    nothing but own fills moves the size. The steps are short enough that no report is later
    than the bound after the latest fill."""
    start = float(draw(st.integers(min_value=-300, max_value=300)))
    signed = draw(st.lists(quantities, min_size=1, max_size=4))
    events, at, seen, reported = [], 0.0, 0, 0
    while reported < len(signed):
        at += draw(st.floats(min_value=0.001, max_value=0.45))
        if seen < len(signed) and (reported == seen or draw(st.booleans())):
            events.append(('fill', signed[seen], at))
            seen += 1
        else:
            reported = draw(st.integers(min_value=reported + 1, max_value=seen))
            events.append(('size', start + sum(signed[:reported]), at))
    return start, events


@given(stories(), st.floats(min_value=0.0, max_value=0.0009))
@settings(max_examples=500, deadline=None)
def test_at_every_point_the_report_is_behind_exactly_while_the_size_told_is_not_what_the_fills_explain(story, a_moment):
    """Requirement (I) at EVERY point of an interleaving, not only at its end: while the size
    last told is not (the size at the start + every own fill seen) the report is behind, until
    the bound after the latest fill; while it is, the report is not behind. A report that
    carries an earlier fill and not a later one - on the same side or the other - ends nothing."""
    start, events = story
    picture, expected, last_fill = pp.after_positions_read(start), start, None
    for kind, value, at in events:
        if kind == 'fill':
            picture, expected, last_fill = fill(picture, value, T + at), expected + value, T + at
        else:
            picture = message(picture, value, T + at)
        for now in (T + at, T + at + a_moment):
            until = pp.behind_until(picture, now, BOUND)
            if picture.told == expected:
                assert until is None, (start, events, kind, value, at, picture)
            else:
                assert until == last_fill + BOUND, (start, events, kind, value, at, picture)


events_of_any_kind = st.lists(st.tuples(st.sampled_from(['fill', 'size']),
                                        st.integers(min_value=-400, max_value=400).map(float),
                                        st.floats(min_value=0.0, max_value=3.0)), max_size=12)


@given(sizes, events_of_any_kind, st.floats(min_value=0.0, max_value=10.0))
@settings(max_examples=300, deadline=None)
def test_it_is_never_behind_later_than_the_bound_after_the_last_own_fill(told, events, later):
    """Whatever the broker says and whatever trades: the report is behind at most until the
    bound after the latest own fill - and with no own fill, never."""
    picture, at, last_fill = pp.after_positions_read(told), 0.0, None
    for kind, value, gap in events:
        at += gap
        if kind == 'fill' and value:
            picture, last_fill = fill(picture, value, T + at), T + at
        elif kind == 'size':
            picture = message(picture, value, T + at)
        until = pp.behind_until(picture, T + at, BOUND)
        assert until is None or (last_fill is not None and until == last_fill + BOUND and T + at < until)
    now = T + at + later
    until = pp.behind_until(picture, now, BOUND)
    assert until is None or (last_fill is not None and now < last_fill + BOUND)
    assert pp.well_formed(picture)


@given(sizes, events_of_any_kind)
@settings(max_examples=300, deadline=None)
def test_a_message_that_repeats_the_size_told_changes_nothing(told, events):
    picture, at = pp.after_positions_read(told), 0.0
    for kind, value, gap in events:
        at += gap
        picture = fill(picture, value, T + at) if kind == 'fill' else message(picture, value, T + at)
        assert message(picture, picture.told, T + at + 0.01) == picture
        assert message(picture, picture.told, T + at + 50.0) == picture


@given(sizes, events_of_any_kind, sizes)
@settings(max_examples=300, deadline=None)
def test_a_position_message_is_no_fill_it_never_moves_the_end_of_a_wait(told, events, size):
    """After a position message the report is behind at most until the bound after the latest
    own fill - the instant every wait for that fill ends at - and, with no own fill inside the
    bound, not at all: a message alone starts nothing."""
    picture, at, last_fill = pp.after_positions_read(told), 0.0, None
    for kind, value, gap in events:
        at += gap
        if kind == 'fill' and value:
            picture, last_fill = fill(picture, value, T + at), T + at
        elif kind == 'size':
            picture = message(picture, value, T + at)

    after = message(picture, size, T + at)

    assert after.fill_at == picture.fill_at
    until = pp.behind_until(after, T + at, BOUND)
    assert until is None or (last_fill is not None and T + at < last_fill + BOUND and until == last_fill + BOUND)


# ---------------------------------------------------------------------------
# 3. What the fills cannot explain; the look-back; sizes that cannot be read
# ---------------------------------------------------------------------------

def test_a_report_one_fill_behind_keeps_the_wait_and_its_end():
    """Two fills, the report of the first: still behind, until the bound after the SECOND."""
    picture, said = play(100, [('fill', -60, 0.0), ('fill', -40, 0.1), ('size', 40, 0.3)])

    assert said == [True, True, True] and picture.gap == -40.0
    assert pp.behind_until(picture, T + 0.35, BOUND) == T + 0.1 + BOUND
    assert not behind(message(picture, 0, T + 0.9), T + 0.9)


ENTRY_AND_ITS_LEG = [('fill', +100, 0.0), ('size', 0, 0.016), ('fill', -40, 0.5), ('size', 100, 1.45),
                     ('size', 60, 1.95)]


def test_fills_that_went_opposite_ways_the_report_of_the_first_alone_is_still_behind():
    """An entry BUY 100 from flat and, half a second later, its own stop leg SELL 40; the
    reports come one by one, as the gateway sent them after an opening fill: the old size, then
    "100" at 1.45 s - while 60 are held - then "60". The report "100" takes the size PAST what
    the two fills explain together and is one fill behind all the same: the wait goes on until
    "60", or until the bound after the leg's fill. (As first built the message "100" ended it.)"""
    picture, said = play(0, ENTRY_AND_ITS_LEG[:4])

    assert said == [True, True, True, True] and picture.told == 100.0 and picture.gap == -40.0
    assert pp.behind_until(picture, T + 1.5, BOUND) == T + 0.5 + BOUND
    assert pp.behind_until(picture, T + 0.5 + BOUND, BOUND) is None

    picture, said = play(0, ENTRY_AND_ITS_LEG)
    assert said[-1] is False and picture.told == 60.0 and picture.gap == 0.0


def test_fills_that_net_to_nothing_leave_the_report_in_step_until_one_of_them_is_told_alone():
    """BUY 100 from flat, then the leg sells all 100: nothing is held and nothing is told - in
    step, no wait. The late report of the entry alone ("100") is then one fill behind, until
    "0" or the bound after the leg's fill."""
    events = [('fill', +100, 0.0), ('size', 0, 0.016), ('fill', -100, 0.5), ('size', 100, 1.45), ('size', 0, 1.95)]

    picture, said = play(0, events)

    assert said == [True, True, False, True, False]
    behind_now, _ = play(0, events[:4])
    assert pp.behind_until(behind_now, T + 1.5, BOUND) == T + 0.5 + BOUND


def test_beside_a_holding_a_report_that_carries_the_buy_and_not_the_sale_is_behind():
    """100 held; own BUY 100, own SELL 40; the broker tells 200, then 160."""
    picture, said = play(100, [('fill', +100, 0.0), ('fill', -40, 0.5), ('size', 200, 0.9), ('size', 160, 1.9)])

    assert said == [True, True, True, False] and picture.told == 160.0


def test_three_fills_and_the_report_of_the_first_remembering_one_side_would_not_do():
    """SELL 1, BUY 1, SELL 0.1, and a report that carries the first only: the size told is
    0.9 short of what the fills explain - on the side of neither the latest fill nor the sum."""
    picture, said = play(10, [('fill', -1, 0.0), ('fill', +1, 0.1), ('fill', -0.1, 0.2), ('size', 9, 0.4)])

    assert said == [True, False, True, True] and math.isclose(picture.gap, 0.9)
    assert pp.behind_until(picture, T + 0.5, BOUND) == T + 0.2 + BOUND
    assert not behind(message(picture, 9.9, T + 0.9), T + 0.9)


def test_a_trade_made_elsewhere_costs_one_wait_until_the_bound_after_the_own_fill():
    """An own SELL 60 and, in the same moment, 10 bought elsewhere: the broker says 50, the
    fill explains 40. The gap never closes; the report is behind until the bound after the own
    fill, and then it is forgotten: nothing is carried into the next fill."""
    picture, said = play(100, [('fill', -60, 0.0), ('size', 50, 0.4)])
    assert said == [True, True] and pp.behind_until(picture, T + 1.9, BOUND) == T + BOUND
    assert pp.behind_until(picture, T + BOUND, BOUND) is None

    later = fill(picture, -5, T + 30.0)                 # the next own fill, half a minute on
    assert later.gap == -5.0 and behind(later, T + 30.0)
    assert not behind(message(later, 45, T + 30.4), T + 30.4)


def test_a_move_past_what_the_fills_explain_is_behind_while_the_fill_is_young():
    """An own BUY 1 unreported, then a message that carries it and 2 more (bought elsewhere,
    or a fill of ours whose own event is still to come). The size told is not what the fills
    seen explain and an own fill is young: behind - until that other fill's own event puts it
    in step, or until the bound after the latest own fill. (As first built this read "ahead",
    which is how the report of an entry alone ended the wait for the entry and its leg.)"""
    picture, said = play(10, [('fill', +1, 0.0), ('size', 13, 0.2)])

    assert said == [True, True] and picture.gap == -2.0
    assert pp.behind_until(picture, T + 0.3, BOUND) == T + BOUND
    assert not behind(fill(picture, +2, T + 0.21), T + 0.21)             # the other fill's own event
    assert pp.behind_until(picture, T + BOUND, BOUND) is None            # ... or the bound


def test_a_trade_made_elsewhere_after_a_fill_that_was_reported_costs_the_rest_of_that_fills_bound():
    """An own SELL 50 and its report; 0.3 s later 10 are bought elsewhere and told by a message
    of their own. Inside the bound of the own fill that reads as "not what the fills explain":
    an order asked then waits until the bound after the fill (the owner's answer 2). The same
    message later than the bound after the fill starts nothing."""
    reported, _ = play(100, [('fill', -50, 0.0), ('size', 50, 0.4)])
    assert not behind(reported, T + 0.5)

    inside = message(reported, 60, T + 0.7)
    assert pp.behind_until(inside, T + 0.8, BOUND) == T + BOUND

    outside = message(reported, 60, T + BOUND)
    assert pp.behind_until(outside, T + BOUND, BOUND) is None and outside.gap == -10.0


def test_a_change_older_than_the_look_back_is_not_taken_for_the_report_of_a_later_fill():
    """99 are told where 100 were (a sale made elsewhere). A second later an own SELL 1 fills.
    The old change is not this fill's report: the report is behind until 98 is told."""
    picture, said = play(100, [('size', 99, -1.0), ('fill', -1, 0.0), ('size', 99, 0.016), ('size', 98, 1.4)])

    assert said == [False, True, True, False]


def test_a_change_inside_the_look_back_is_taken_for_the_report_of_the_fill():
    """The same a hundredth of a second apart: the change is taken for the report of the fill
    that follows it - which it was in every measured sequence - and nothing is waited for.
    (Were it a sale made elsewhere of exactly the fill's size, the order is judged on the
    picture there is, as before the rule: the cost of the look-back being too long.)"""
    picture, said = play(100, [('size', 99, -0.01), ('fill', -1, 0.0)])

    assert said == [False, False] and picture.gap == 0.0


def test_a_fill_explains_part_of_what_a_message_carried():
    """A message carries two fills of ours before either's own event. Between the two events
    the size told is not what the ONE fill seen explains: behind, for the hundredth of a second
    until the second fill's own event - an order asked exactly then waits that long. In step
    after it."""
    picture, said = play(10, [('size', 13, 0.0), ('fill', +1, 0.01), ('fill', +2, 0.02)])

    assert said == [False, True, False] and picture.gap == 0.0


def test_a_fill_that_overshoots_what_a_message_carried_is_behind_from_that_fill():
    """A message carried 1 before any fill's event; then the fill's event says 3 traded (the
    report was one partial fill behind when it ran ahead). The 2 it did not carry are
    unreported: behind, counted from the fill - until the message that carries them."""
    picture, said = play(10, [('size', 11, 0.0), ('fill', +3, 0.01), ('size', 13, 0.4)])

    assert said == [False, True, False]
    behind_now, _ = play(10, [('size', 11, 0.0), ('fill', +3, 0.01)])
    assert behind_now == Picture(11.0, 2.0, T + 0.01, T + 0.01)


def test_a_fill_beside_a_change_made_elsewhere_in_the_same_moment_is_behind():
    """99 are told where 100 were - sold elsewhere, a hundredth of a second ago. An own BUY 2
    fills. The change before it is not this fill's report (it went the other way): the fill
    is unreported, the report is behind from the fill, and the message that carries the fill
    (101) leaves what was sold elsewhere unexplained - one wait, until the bound after the
    fill. The same with an own SELL 2: behind as well."""
    bought, said = play(100, [('size', 99, -0.01), ('fill', +2, 0.0), ('size', 101, 0.4)])
    assert said == [False, True, True] and bought.gap == 1.0 and bought.fill_at == T
    assert pp.behind_until(bought, T + 1.9, BOUND) == T + BOUND

    sold, said = play(100, [('size', 99, -0.01), ('fill', -2, 0.0)])
    assert said == [False, True] and sold == Picture(99.0, -1.0, T, T)


@pytest.mark.parametrize('size', [None, float('nan'), float('inf'), -float('inf'), 1.7976931348623157e308, 1e300])
def test_a_size_that_cannot_be_read_is_no_size_and_leaves_no_state(size):
    behind_now = fill(pp.after_positions_read(100), -20, T)
    assert behind(behind_now, T + 0.1)

    unread = message(behind_now, size, T + 0.2)

    assert unread.told is None and unread.gap == 0.0 and unread.fill_at is None and not behind(unread, T + 0.2)
    assert fill(unread, -5, T + 0.3) == unread                           # nothing to expect from
    told_again = message(unread, 80, T + 0.4)
    assert told_again.told == 80 and told_again.gap == 0.0
    # ... and the fill counted before the unreadable size is not remembered: a size told after
    # it is judged against nothing (no state that lasts, no wait from a fill that was dropped)
    assert not behind(message(told_again, 75, T + 0.5), T + 0.5)
    assert pp.after_positions_read(size) == UNKNOWN


@pytest.mark.parametrize('signed', [0.0, float('nan'), float('inf'), None, 1e300, True])
def test_a_fill_that_cannot_be_read_counts_nothing(signed):
    start = pp.after_positions_read(100)

    assert fill(start, signed, T) == start


def test_with_no_size_told_a_fill_starts_nothing():
    assert fill(UNKNOWN, 100, T) == UNKNOWN and not behind(fill(UNKNOWN, 100, T), T)
    assert behind(fill(FLAT, 100, T), T)                                 # flat by a completed read: 0 is a size


def test_sizes_are_compared_as_sizes_not_as_floats():
    assert 0.1 + 0.2 != 0.3
    picture, said = play(0.1, [('fill', 0.2, 0.0), ('size', 0.3, 0.5)])
    assert said == [True, False] and picture.gap == 0.0

    crypto, said = play(1.0, [('fill', 1e-8, 0.0), ('size', 1.0, 0.016), ('size', 1.00000001, 1.4)])
    assert said == [True, True, False]                                   # a small fill is not lost

    pair, said = play(20_000_000.0, [('fill', -12_500_000.5, 0.0), ('size', 7_499_999.5, 0.3)])
    assert said == [True, False] and pair.gap == 0.0


def test_the_tolerance_is_met_at_its_edge():
    """Two sizes that differ by exactly the tolerance are the same size; a hair more is not."""
    assert pp.in_step(pp.ABSOLUTE_TOLERANCE, 0.0) and pp.in_step(-pp.ABSOLUTE_TOLERANCE, 0.0)
    assert not pp.in_step(pp.ABSOLUTE_TOLERANCE * 1.001, 0.0)
    assert pp.in_step(1e-3, 1e9) and not pp.in_step(1.001e-3, 1e9)        # one part in 10^12 of the scale


def test_the_scale_of_the_tolerance_is_the_largest_size_involved_whichever_it_is():
    """What is left after a fill or a message is "nothing" by the largest magnitude that went
    into it - the size told, the size told now, the fills seen - and each of them can be the
    largest. Found by the mutation pass of 2026-12-19: with any one of them dropped from the
    scale the tests of this file still passed, although a large holding then read as "behind"
    over a remainder far below what its size can resolve.

    Not held here, because they change nothing a position can show: after a FILL the gap that
    stood and the fill are within one part in 10^12 of each other whenever what is left is
    nothing, so either alone gives the scale the other gives."""
    # after an own fill: the size TOLD is the large one (a holding of a thousand million, fills
    # of a half); what is left of the half, a millionth, is nothing at that size.
    half_unreported = Picture(1e9, 0.5, T, T)
    after = fill(half_unreported, -(0.5 - 1e-6), T + 0.1)
    assert after.gap == 0.0 and not behind(after, T + 0.2)
    # ... and at a size that can resolve a millionth it is something
    small = fill(Picture(100.0, 0.5, T, T), -(0.5 - 1e-6), T + 0.1)
    assert small.gap != 0.0 and behind(small, T + 0.2)

    # after a position message, three cases, each with ONE magnitude above the other two and a
    # remainder (8 millionths) that only the largest makes nothing:
    remainder = 8e-6
    # the FILLS are the large one: a short of five million bought through to five million long
    through_zero = Picture(-5e6, 1e7 + remainder, T, T)
    assert message(through_zero, 5e6, T + 0.4).gap == 0.0
    # the size told NOW is the large one: four million held, six million bought, ten million told
    grown = Picture(4e6, 6e6 + remainder, T, T)
    assert message(grown, 1e7, T + 0.4).gap == 0.0
    # the size told BEFORE is the large one: ten million held, six million sold, four million told
    shrunk = Picture(1e7, -6e6 + remainder, T, T)
    assert message(shrunk, 4e6, T + 0.4).gap == 0.0
    # the same remainder beside sizes that can resolve it is a report that is still behind
    assert message(Picture(40.0, 60.0 + remainder, T, T), 100.0, T + 0.4).gap != 0.0


def test_a_buy_and_a_sale_of_one_size_leave_the_report_in_step():
    """... because the size told IS the size held. A report of the buy alone, told afterwards,
    is behind - until the size told is the size held again, or the bound after the sale."""
    picture, said = play(100, [('fill', +20, 0.0), ('fill', -20, 0.1)])

    assert said == [True, False] and picture.gap == 0.0
    of_the_buy_alone = message(picture, 120, T + 0.6)
    assert pp.behind_until(of_the_buy_alone, T + 0.6, BOUND) == T + 0.1 + BOUND
    assert not behind(message(of_the_buy_alone, 100, T + 0.9), T + 0.9)


def test_a_clock_that_cannot_be_read_never_makes_an_order_wait():
    picture = fill(pp.after_positions_read(100), -20, T)

    assert pp.behind_until(picture, float('nan'), BOUND) is None
    assert pp.behind_until(picture, T - 5.0, BOUND) is None             # a clock that went backwards
    assert fill(pp.after_positions_read(100), -20, float('nan')).gap == 0.0
    assert message(picture, 50, float('nan')).gap == 0.0


def test_what_is_too_old_is_forgotten():
    behind_now = fill(pp.after_positions_read(100), -20, T)
    ahead = message(pp.after_positions_read(100), 80, T)

    assert pp.settled(behind_now, T + 1.999, BOUND, LOOK_BACK_S) == behind_now
    assert pp.settled(behind_now, T + BOUND, BOUND, LOOK_BACK_S) == Picture(100, 0.0, T, T)
    assert pp.settled(ahead, T + LOOK_BACK_S - 0.001, BOUND, LOOK_BACK_S) == ahead
    assert pp.settled(ahead, T + LOOK_BACK_S, BOUND, LOOK_BACK_S) == Picture(80, 0.0, None, T)
    # a gap a message moved late in a fill's bound is kept for the look-back after that move,
    # and is not behind once the bound after the fill is up
    moved_late = message(behind_now, 95, T + 1.9)
    assert pp.settled(moved_late, T + 2.1, BOUND, LOOK_BACK_S) == moved_late and not behind(moved_late, T + 2.1)
    assert pp.settled(moved_late, T + 1.9 + LOOK_BACK_S, BOUND, LOOK_BACK_S).gap == 0.0
    assert pp.out_of_step(behind_now) and pp.out_of_step(ahead) and not pp.out_of_step(FLAT)
    assert not pp.out_of_step(UNKNOWN) and not behind(ahead, T)          # a gap alone is not "behind"


def test_the_look_back_is_a_quarter_of_a_second_and_inside_the_bound():
    assert LOOK_BACK_S == 0.25 and 10 * 0.022 <= LOOK_BACK_S < BOUND


# ---------------------------------------------------------------------------
# 4. The contracted forms
# ---------------------------------------------------------------------------

@given(sizes, events_of_any_kind)
@settings(max_examples=200, deadline=None)
def test_the_contracted_forms_answer_as_the_plain_forms_do(told, events):
    plain = checked = pp.after_positions_read(told)
    at = 0.0
    for kind, value, gap in events:
        at += gap
        if kind == 'fill' and value:
            plain = pp.after_own_fill(plain, value, T + at, BOUND, LOOK_BACK_S)
            checked = pp.checked_after_own_fill(checked, value, T + at, BOUND, LOOK_BACK_S)
        elif kind == 'size':
            plain = pp.after_position_message(plain, value, T + at, BOUND, LOOK_BACK_S)
            checked = pp.checked_after_position_message(checked, value, T + at, BOUND, LOOK_BACK_S)
        assert plain == checked
        assert pp.checked_behind_until(checked, T + at, BOUND) == pp.behind_until(plain, T + at, BOUND)


@pytest.mark.parametrize('picture', [
    Picture(None, 5.0, None, T),                 # a gap with no size told
    Picture(None, 0.0, T, T),                    # a fill remembered with no size told
    Picture(float('nan'), 0.0, None, T),         # a size that is none
    Picture(100.0, float('inf'), T, T),          # a gap that is no number
    Picture(100.0, 5.0, T, float('nan')),        # no clock
    Picture(100.0, 5.0, float('nan'), T),        # a fill at no instant
])
def test_a_picture_the_transitions_cannot_build_is_refused_by_every_contract(picture):
    assert not pp.well_formed(picture)
    with pytest.raises(deal.PreContractError):
        pp.checked_behind_until(picture, T + 1.0, BOUND)
    with pytest.raises(deal.PreContractError):
        pp.checked_after_own_fill(picture, 1.0, T + 1.0, BOUND, LOOK_BACK_S)
    with pytest.raises(deal.PreContractError):
        pp.checked_after_position_message(picture, 1.0, T + 1.0, BOUND, LOOK_BACK_S)


@pytest.mark.parametrize('arguments', [
    dict(signed=0.0), dict(signed=float('nan')), dict(now=T - 1.0), dict(bound=0.0), dict(look_back=BOUND + 1.0),
    dict(picture=Picture(100.0, 0.0, T + 1.0, T)),      # a fill counted after "now"
])
def test_a_fill_that_is_none_or_a_clock_that_went_backwards_is_refused_by_the_contract(arguments):
    given_ = dict(picture=Picture(100.0, 0.0, None, T), signed=5.0, now=T, bound=BOUND, look_back=LOOK_BACK_S)
    with pytest.raises(deal.PreContractError):
        pp.checked_after_own_fill(**{**given_, **arguments})


BEHIND = Picture(100.0, -20.0, T, T)             # an own SELL 20 at T, no report yet
TWO_BEHIND = Picture(100.0, -100.0, T, T)        # own SELL 60 and SELL 40, no report yet
IN_STEP = Picture(100.0, 0.0, None, T)           # nothing counted
REPORTED = Picture(100.0, 0.0, T, T)             # an own fill at T, and its report


@pytest.mark.parametrize('broken, clause', [
    (lambda p, s, now, b, lb: Picture(p.told, float('nan'), now, now), 'a transition builds a picture'),
    (lambda p, s, now, b, lb: Picture(p.told + 1.0, p.gap + s, now, now), 'never changes the size told'),
    (lambda p, s, now, b, lb: Picture(p.told, 0.0, now, now), 'the gap grows by the signed quantity'),
    (lambda p, s, now, b, lb: Picture(p.told, p.gap + s, now - 1.0, now), 'it is the latest'),
])
def test_every_clause_of_the_fills_contract_fails_for_a_body_that_breaks_it(monkeypatch, broken, clause):
    assert pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S) == Picture(100.0, -20.0, T + 5.0, T + 5.0)
    monkeypatch.setattr(pp, 'after_own_fill', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S)


@pytest.mark.parametrize('picture, size, broken, clause', [
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(s, float('nan'), None, now), 'a transition builds a picture'),
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(p.told, 30.0, p.fill_at, now), 'holds the size the message told'),
    (BEHIND, None, lambda p, s, now, b, lb: p, 'none where it cannot be read'),
    (TWO_BEHIND, 40.0, lambda p, s, now, b, lb: Picture(s, 0.0, p.fill_at, p.moved_at),
     'the gap shrinks by the change'),
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(s, 30.0, now, now), 'a position message is no fill'),
    (BEHIND, 90.0, lambda p, s, now, b, lb: Picture(s, -10.0, now, now), 'at most until the bound after'),
    (Picture(100.0, -20.0, T, T), 100.0, lambda p, s, now, b, lb: Picture(p.told, 0.0, p.fill_at, p.moved_at),
     'repeats the size told'),
])
def test_every_clause_of_the_messages_contract_fails_for_a_body_that_breaks_it(monkeypatch, picture, size,
                                                                               broken, clause):
    pp.checked_after_position_message(picture, size, T + 0.5, BOUND, LOOK_BACK_S)        # the real one holds
    monkeypatch.setattr(pp, 'after_position_message', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_after_position_message(picture, size, T + 0.5, BOUND, LOOK_BACK_S)


@pytest.mark.parametrize('picture, now, broken, clause', [
    (BEHIND, T + 5.0, lambda p, now, b: p.fill_at + b, 'never behind later than the bound'),
    (REPORTED, T + 0.5, lambda p, now, b: p.fill_at + b, 'exactly while the size told is not'),
    (Picture(100.0, -20.0, None, T), T + 0.1, lambda p, now, b: T + b, 'never behind later than the bound'),
    (BEHIND, T + 0.5, lambda p, now, b: now + b, 'until the bound after that fill'),
    (BEHIND, T + 0.5, lambda p, now, b: None, 'exactly while the size told is not'),
])
def test_every_clause_of_the_questions_contract_fails_for_a_body_that_breaks_it(monkeypatch, picture, now,
                                                                                broken, clause):
    pp.checked_behind_until(picture, now, BOUND)
    monkeypatch.setattr(pp, 'behind_until', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_behind_until(picture, now, BOUND)


def _any_new_size_ends_the_state(picture, size, now, bound, look_back):
    """The unit as first held: the first message that moves the size ends the wait."""
    if not pp.readable(size) or size is None:
        return Picture(None, 0.0, None, picture.moved_at)
    if picture.told is not None and pp.in_step(size - picture.told, max(abs(size), abs(picture.told))):
        return picture
    return Picture(size, 0.0, picture.fill_at, picture.moved_at)


def _a_fill_never_waits(picture, signed, now, bound, look_back):
    current = pp.settled(picture, now, bound, look_back)
    return Picture(current.told, 0.0, now if current.told is not None else None, now)


_REAL_FILL = pp.after_own_fill

WRONG_RULES = {
    # name: (the plain function replaced, its wrong body, the contracted call that must fail, the clause)
    'never behind, asked by an order': (
        'behind_until', lambda picture, now, bound: None,
        lambda: pp.checked_behind_until(BEHIND, T + 0.5, BOUND), 'exactly while the size told is not'),
    'never behind, after a fill': (
        'behind_until', lambda picture, now, bound: None,
        lambda: pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S), 'behind until the bound after it'),
    'never behind, after a message': (
        'behind_until', lambda picture, now, bound: None,
        lambda: pp.checked_after_position_message(TWO_BEHIND, 40.0, T + 0.5, BOUND, LOOK_BACK_S),
        'exactly where its gap is not nothing'),
    'any new size ends the state': (
        'after_position_message', _any_new_size_ends_the_state,
        lambda: pp.checked_after_position_message(TWO_BEHIND, 40.0, T + 0.5, BOUND, LOOK_BACK_S),
        'the gap shrinks by the change'),
    'a fill never waits': (
        'after_own_fill', _a_fill_never_waits,
        lambda: pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S),
        'the gap grows by the signed quantity'),
    'the sign of a fill flipped': (
        'after_own_fill', lambda picture, signed, now, bound, look_back: _REAL_FILL(picture, -signed, now, bound, look_back),
        lambda: pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S),
        'the gap grows by the signed quantity'),
}


@pytest.mark.parametrize('name', list(WRONG_RULES))
def test_a_wrong_rule_fails_a_clause_of_the_contract(monkeypatch, name):
    """The contracts state the ARITHMETIC, not only "never behind too long": the four wrong
    bodies a review put in place of the plain twins - a question that always answers "not
    behind", a message that ends the state at any new size, a fill that is never waited for,
    a fill counted with the wrong sign - passed every clause of the first contracts. Each fails
    one now, so a clean CrossHair run says the order waits when it should."""
    replaced, wrong, asked, clause = WRONG_RULES[name]
    asked()                                              # the real rule holds
    monkeypatch.setattr(pp, replaced, wrong)

    with pytest.raises(deal.PostContractError, match=clause):
        asked()


def test_the_question_is_exact_at_the_bound():
    assert pp.checked_behind_until(BEHIND, T + 1.999999, BOUND) == T + BOUND
    assert pp.checked_behind_until(BEHIND, T + BOUND, BOUND) is None
    assert math.isclose(T + BOUND - (T + 1.25), 0.75)
