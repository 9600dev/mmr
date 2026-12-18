"""Is the broker's position report behind this service's own fills? The arithmetic alone.

``trader/trading/position_picture.py`` (the owner's answer 2 of 2026-12-18, "Compare with
expected size"): per instrument, the size the broker last told and a signed gap - what the own
fills seen say the size should be, less what was told. An own fill adds its signed quantity to
the gap; a position message takes the change of the told size from it; the report is BEHIND
while an own fill made the gap, for at most the bound after the latest fill.

Pure: no Trader, no broker, no clock but the numbers handed in. What the Trader does with it
is ``tests/test_order_waits_for_the_position_picture.py`` (section 9) and, across a restart,
``tests/test_position_picture_after_a_restart.py``.

  1. the six fills measured on the paper gateway, as a table: message by message, is the
     report behind?
  2. the properties, over generated interleavings of own fills and position messages;
  3. what the own fills cannot explain, the look-back in both directions, sizes that cannot be
     read, fractional sizes;
  4. the contracted forms: they answer as the plain forms do, and every clause fails for a
     body that breaks it.
"""
from __future__ import annotations

import math

import deal
import pytest
from hypothesis import assume, given, settings, strategies as st

from trader.trading import position_picture as pp
from trader.trading.position_picture import FLAT, LOOK_BACK_S, UNKNOWN, Picture

BOUND = 2.0
T = 1000.0                               # the instant the fill's own status was seen


def fill(picture, signed, at):
    return pp.after_own_fill(picture, signed, at, BOUND, LOOK_BACK_S)


def message(picture, size, at):
    return pp.after_position_message(picture, size, at, BOUND, LOOK_BACK_S)


def behind(picture, at):
    return pp.behind_until(picture, at, BOUND) is not None


def play(told, events):
    """``events``: ('fill', signed, seconds after T) / ('size', size, seconds after T), in the
    order they arrive. Returns, after each event, whether the report is behind at that instant."""
    picture, said = pp.after_positions_read(told), []
    for kind, value, after in events:
        picture = fill(picture, value, T + after) if kind == 'fill' else message(picture, value, T + after)
        said.append(behind(picture, T + after))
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


@pytest.mark.parametrize('name', list(MEASURED))
def test_the_measured_sequences_message_by_message(name):
    told, events, expected = MEASURED[name]

    picture, said = play(told, events)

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
def test_a_position_message_never_starts_a_wait_and_never_moves_its_end(told, events, size):
    picture, at = pp.after_positions_read(told), 0.0
    for kind, value, gap in events:
        at += gap
        picture = fill(picture, value, T + at) if kind == 'fill' else message(picture, value, T + at)
    before = pp.behind_until(picture, T + at, BOUND)

    after = pp.behind_until(message(picture, size, T + at), T + at, BOUND)

    assert after is None or after == before


# ---------------------------------------------------------------------------
# 3. What the fills cannot explain; the look-back; sizes that cannot be read
# ---------------------------------------------------------------------------

def test_a_report_one_fill_behind_keeps_the_wait_and_its_end():
    """Two fills, the report of the first: still behind, until the bound after the SECOND."""
    picture, said = play(100, [('fill', -60, 0.0), ('fill', -40, 0.1), ('size', 40, 0.3)])

    assert said == [True, True, True] and picture.gap == -40.0
    assert pp.behind_until(picture, T + 0.35, BOUND) == T + 0.1 + BOUND
    assert not behind(message(picture, 0, T + 0.9), T + 0.9)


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


def test_a_move_the_fills_overshoot_is_ahead_not_behind():
    """An own BUY 1 unreported, then a message that carries it and 2 more (bought elsewhere,
    or a fill of ours whose event is still to come): the report is ahead, and no order waits."""
    picture, said = play(10, [('fill', +1, 0.0), ('size', 13, 0.2)])

    assert said == [True, False] and picture.gap == -2.0 and picture.by_fill is False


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
    """A message carries two fills of ours before either's own event: after the first event
    the report is still ahead; after the second, in step."""
    picture, said = play(10, [('size', 13, 0.0), ('fill', +1, 0.01), ('fill', +2, 0.02)])

    assert said == [False, False, False] and picture.gap == 0.0


def test_a_fill_that_overshoots_what_a_message_carried_is_behind_from_that_fill():
    """A message carried 1 before any fill's event; then the fill's event says 3 traded (the
    report was one partial fill behind when it ran ahead). The 2 it did not carry are
    unreported: behind, counted from the fill - until the message that carries them."""
    picture, said = play(10, [('size', 11, 0.0), ('fill', +3, 0.01), ('size', 13, 0.4)])

    assert said == [False, True, False]
    behind_now, _ = play(10, [('size', 11, 0.0), ('fill', +3, 0.01)])
    assert behind_now == Picture(11.0, 2.0, True, T + 0.01)


def test_a_fill_beside_a_change_made_elsewhere_in_the_same_moment_is_behind():
    """99 are told where 100 were - sold elsewhere, a hundredth of a second ago. An own BUY 2
    fills. The change before it is not this fill's report (it went the other way): the fill
    is unreported, the report is behind from the fill, and the message that carries the fill
    (101) leaves what was sold elsewhere unexplained - one wait, until the bound after the
    fill. The same with an own SELL 2: behind as well."""
    bought, said = play(100, [('size', 99, -0.01), ('fill', +2, 0.0), ('size', 101, 0.4)])
    assert said == [False, True, True] and bought.by_fill and bought.at == T
    assert pp.behind_until(bought, T + 1.9, BOUND) == T + BOUND

    sold, said = play(100, [('size', 99, -0.01), ('fill', -2, 0.0)])
    assert said == [False, True] and sold == Picture(99.0, -1.0, True, T)


@pytest.mark.parametrize('size', [None, float('nan'), float('inf'), -float('inf'), 1.7976931348623157e308, 1e300])
def test_a_size_that_cannot_be_read_is_no_size_and_leaves_no_state(size):
    behind_now = fill(pp.after_positions_read(100), -20, T)
    assert behind(behind_now, T + 0.1)

    unread = message(behind_now, size, T + 0.2)

    assert unread.told is None and unread.gap == 0.0 and not behind(unread, T + 0.2)
    assert fill(unread, -5, T + 0.3) == unread                           # nothing to expect from
    told_again = message(unread, 80, T + 0.4)
    assert told_again.told == 80 and told_again.gap == 0.0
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


def test_a_buy_and_a_sale_of_one_size_leave_the_report_in_step():
    picture, said = play(100, [('fill', +20, 0.0), ('fill', -20, 0.1)])

    assert said == [True, False] and picture.gap == 0.0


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
    assert pp.settled(behind_now, T + BOUND, BOUND, LOOK_BACK_S) == Picture(100, 0.0, False, T)
    assert pp.settled(ahead, T + LOOK_BACK_S - 0.001, BOUND, LOOK_BACK_S) == ahead
    assert pp.settled(ahead, T + LOOK_BACK_S, BOUND, LOOK_BACK_S) == Picture(80, 0.0, False, T)
    assert pp.unreported(behind_now) and not pp.unreported(ahead) and not pp.unreported(FLAT)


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
    Picture(None, 5.0, True, T),                 # a gap with no size told
    Picture(100.0, 0.0, True, T),                # "by a fill" with no gap
    Picture(float('nan'), 0.0, False, T),        # a size that is none
    Picture(100.0, float('inf'), True, T),       # a gap that is no number
    Picture(100.0, 5.0, True, float('nan')),     # no clock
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
])
def test_a_fill_that_is_none_or_a_clock_that_went_backwards_is_refused_by_the_contract(arguments):
    given_ = dict(picture=Picture(100.0, 0.0, False, T), signed=5.0, now=T, bound=BOUND, look_back=LOOK_BACK_S)
    with pytest.raises(deal.PreContractError):
        pp.checked_after_own_fill(**{**given_, **arguments})


BEHIND = Picture(100.0, -20.0, True, T)
IN_STEP = Picture(100.0, 0.0, False, T)


@pytest.mark.parametrize('broken, clause', [
    (lambda p, s, now, b, lb: Picture(p.told + 1.0, 0.0, False, now), 'never changes the size told'),
    (lambda p, s, now, b, lb: Picture(p.told, p.gap + s, True, now - 1.0), 'until the bound after this fill'),
    (lambda p, s, now, b, lb: Picture(p.told, 0.0, True, now), 'a transition builds a picture'),
])
def test_every_clause_of_the_fills_contract_fails_for_a_body_that_breaks_it(monkeypatch, broken, clause):
    assert pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S) == Picture(100.0, -20.0, True, T + 5.0)
    monkeypatch.setattr(pp, 'after_own_fill', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_after_own_fill(IN_STEP, -20.0, T + 5.0, BOUND, LOOK_BACK_S)


@pytest.mark.parametrize('picture, size, broken, clause', [
    (Picture(100.0, -20.0, False, T), 100.0, lambda p, s, now, b, lb: Picture(p.told, 0.0, False, p.at),
     'repeats the size told'),
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(s, 30.0, True, now), 'never starts a wait'),
    (BEHIND, 90.0, lambda p, s, now, b, lb: Picture(s, -10.0, True, now), 'never moves the end of one'),
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(p.told, 30.0, False, now), 'holds the size the message told'),
    (BEHIND, None, lambda p, s, now, b, lb: p, 'none where it cannot be read'),
    (IN_STEP, 70.0, lambda p, s, now, b, lb: Picture(s, float('nan'), False, now), 'a transition builds a picture'),
])
def test_every_clause_of_the_messages_contract_fails_for_a_body_that_breaks_it(monkeypatch, picture, size,
                                                                               broken, clause):
    pp.checked_after_position_message(picture, size, T + 0.5, BOUND, LOOK_BACK_S)        # the real one holds
    monkeypatch.setattr(pp, 'after_position_message', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_after_position_message(picture, size, T + 0.5, BOUND, LOOK_BACK_S)


@pytest.mark.parametrize('picture, now, broken, clause', [
    (BEHIND, T + 5.0, lambda p, now, b: p.at + b, 'never behind later than the bound'),
    (IN_STEP, T + 0.5, lambda p, now, b: p.at + b, 'only for a gap an own fill made'),
    (Picture(100.0, -20.0, False, T), T + 0.1, lambda p, now, b: p.at + b, 'only for a gap an own fill made'),
    (BEHIND, T + 0.5, lambda p, now, b: now + b, 'until the bound after that fill'),
])
def test_every_clause_of_the_questions_contract_fails_for_a_body_that_breaks_it(monkeypatch, picture, now,
                                                                                broken, clause):
    pp.checked_behind_until(picture, now, BOUND)
    monkeypatch.setattr(pp, 'behind_until', broken)

    with pytest.raises(deal.PostContractError, match=clause):
        pp.checked_behind_until(picture, now, BOUND)


def test_the_question_is_exact_at_the_bound():
    assert pp.checked_behind_until(BEHIND, T + 1.999999, BOUND) == T + BOUND
    assert pp.checked_behind_until(BEHIND, T + BOUND, BOUND) is None
    assert math.isclose(T + BOUND - (T + 1.25), 0.75)
