"""A quote an opening may be sized or valued on: fresh, live, not halted.

Invariant of record (owner decision 7, 2026-12-13; BUG-64): "Fresh live quote: live-type, not
halted, a tick within a configurable bound (default 60 s), not older than a recorded data
loss; unknown age refuses; openings only."

``trader.trading.quote_usability.opening_quote_gap`` is that rule and nothing else. It answers
None - usable - or one sentence. The clauses, restated here from the answer's words and NOT
imported from the module:

1. *Unknown age refuses.* A quote that states no receive time, or one that is no instant
   (NaN, an infinity), is refused.
2. *An age that cannot be believed is not known.* A receive time more than 2 s ahead of the
   judging clock is refused.
3. *A tick within the bound.* A quote received more than ``max_age_s`` before the judging
   instant is refused; one received exactly ``max_age_s`` before it is within the bound.
4. *Not older than a recorded data loss.* With a loss on record, a quote received at or
   before it is refused.
5. *Live-type.* IBKR's market-data type must be 1. FROZEN (2), DELAYED (3), DELAYED_FROZEN
   (4), any other number and NO type reported are refused.
6. *Not halted.* A halt status that is a number above 0 is refused. None, NaN, 0 and -1
   ("status unavailable") are no halt.

The sentence names the FIRST clause that fails, in that order.

WHAT IS NOT SAID
    Who asks. In the unit that adds the rule nothing on an order path calls it; that an
    opening is refused on it, and that an exit never is, is stated where the order paths are
    changed.

    What the age measures for an instrument with no stream (the receive time of a one-time
    snapshot is about the time it was asked for: clause 3 cannot fail there), whether a bound
    of 0 could mean "off", and the data farms. Each is the owner's.

    That time only makes a quote worse. It does - for a quote that is not stamped ahead of
    the clock (the last property); one that IS ahead becomes usable when the clock catches up,
    which is clause 2 doing what it says and is pinned by name.
"""
import math

import deal
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from trader.trading.quote_usability import QuoteFacts, max_age_seconds, opening_quote_gap

NAN = float('nan')
INF = float('inf')

# ── the clauses, from the answer's words ─────────────────────────────────────


def first_failing_clause(received_at, kind, halted, now, bound, lost_at):
    """1..6, or None when the quote is usable."""
    if received_at is None or math.isnan(received_at) or math.isinf(received_at):
        return 1
    if received_at - now > 2:
        return 2
    if now - received_at > bound:
        return 3
    if lost_at is not None and received_at <= lost_at:
        return 4
    if kind != 1:
        return 5
    if halted is not None and not math.isnan(halted) and halted > 0:
        return 6
    return None


# The words by which each clause's sentence is known. Each occurs in no other clause's.
NAMED_BY = {
    1: 'does not say when it was received',
    2: 'ahead of the clock',
    3: 'the last tick arrived',
    4: 'since market data was lost',
    5: 'live',
    6: 'halted',
}


def clause_named(sentence):
    named = [clause for clause, words in NAMED_BY.items() if words in sentence]
    assert len(named) == 1, f'{sentence!r} names {named}'
    return named[0]


# ── generated quotes, instants, bounds and losses ────────────────────────────
# Whole and half seconds around a clock, so that "exactly the bound" and "exactly the loss"
# are met exactly (every value is an exact double) - and any float at all beside them.

clocks = st.one_of(st.integers(0, 4_000_000_000).map(float),
                   st.floats(allow_nan=False, allow_infinity=False, min_value=-1e12, max_value=1e12))
bounds = st.one_of(st.sampled_from([1.0, 2.0, 30.0, 60.0, 61.0, 3600.0, 86400.0]),
                   st.floats(min_value=1e-3, max_value=1e6, allow_nan=False))
steps = st.one_of(st.integers(-200, 200).map(lambda half: half / 2.0),
                  st.sampled_from([-86401.0, -3600.0, -61.0, -60.5, -60.0, -59.5, -2.5, -2.0, -1.5, 0.0, 1.5,
                                   2.0, 2.5, 60.0, 3600.0]),
                  st.floats(min_value=-1e6, max_value=1e6, allow_nan=False))
kinds = st.one_of(st.none(), st.sampled_from([1, 2, 3, 4]), st.integers(-3, 9))
halts = st.one_of(st.none(), st.sampled_from([NAN, -1.0, 0.0, 1.0, 2.0, 0.5, INF, -INF]),
                  st.floats(allow_nan=True, allow_infinity=True))
no_instant = st.sampled_from([None, NAN, INF, -INF])


@st.composite
def situations(draw):
    """(received_at, type, halt, now, bound, lost_at)"""
    now = draw(clocks)
    received_at = draw(st.one_of(steps.map(lambda step: now + step), no_instant, clocks))
    lost_at = draw(st.one_of(st.none(), steps.map(lambda step: now + step),
                             st.just(received_at) if isinstance(received_at, float) and math.isfinite(received_at)
                             else st.none()))
    return received_at, draw(kinds), draw(halts), now, draw(bounds), lost_at


def gap(received_at, kind, halted, now, bound, lost_at):
    return opening_quote_gap(QuoteFacts(received_at, kind, halted), now, bound, lost_at)


# ── 1. usable exactly when the six clauses hold; the sentence names the first that fails ──

@settings(max_examples=2000, deadline=None)
@given(situations())
def test_a_quote_is_usable_exactly_when_the_six_clauses_hold(situation):
    assert (gap(*situation) is None) == (first_failing_clause(*situation) is None)


@settings(max_examples=2000, deadline=None)
@given(situations())
def test_the_sentence_names_the_first_clause_that_fails(situation):
    expected, sentence = first_failing_clause(*situation), gap(*situation)
    if expected is None:
        assert sentence is None
    else:
        assert isinstance(sentence, str) and sentence
        assert clause_named(sentence) == expected, sentence


USABLE = (1000.0, 1, None, 1030.0, 60.0, None)      # received 30 s ago, live, no halt, no loss


def changed(**parts):
    names = ('received_at', 'kind', 'halted', 'now', 'bound', 'lost_at')
    return tuple(parts.get(name, value) for name, value in zip(names, USABLE))


def test_the_usable_quote_of_this_file_is_usable():
    assert gap(*USABLE) is None


@pytest.mark.parametrize('situation, clause', [
    (changed(received_at=None), 1),
    (changed(received_at=NAN), 1),
    (changed(received_at=INF), 1),
    (changed(received_at=-INF), 1),
    (changed(received_at=1032.5), 2),                   # 2.5 s ahead of the clock
    (changed(received_at=969.5), 3),                    # 60.5 s old against a bound of 60
    (changed(now=4725.0), 3),                           # the stream has been silent for an hour
    (changed(lost_at=1000.0), 4),                       # received AT the loss
    (changed(lost_at=1010.0), 4),                       # received before it
    (changed(kind=None), 5),
    (changed(kind=2), 5), (changed(kind=3), 5), (changed(kind=4), 5), (changed(kind=0), 5),
    (changed(halted=1.0), 6), (changed(halted=2.0), 6), (changed(halted=INF), 6),
    # the first failing clause is the one named, whatever fails after it
    (changed(received_at=None, kind=3, halted=1.0, lost_at=2000.0), 1),
    (changed(received_at=900.0, kind=3, halted=1.0, lost_at=2000.0), 3),
    (changed(kind=3, halted=1.0, lost_at=1000.0), 4),
    (changed(kind=3, halted=1.0), 5),
])
def test_each_clause_refuses_by_name(situation, clause):
    assert clause_named(gap(*situation)) == clause


@pytest.mark.parametrize('situation', [
    changed(received_at=970.0),                         # exactly the bound: "within" it
    changed(received_at=1032.0),                        # exactly 2 s ahead: a clock's slack
    changed(received_at=1030.0),                        # this instant
    changed(lost_at=999.5),                             # a tick AFTER the loss
    changed(halted=NAN), changed(halted=0.0), changed(halted=-1.0),   # no halt reported
])
def test_the_edges_that_are_usable(situation):
    assert gap(*situation) is None


# ── 2. type 1 is the only type that passes ───────────────────────────────────

@given(st.one_of(st.none(), st.integers().filter(lambda kind: kind != 1)))
def test_live_is_the_only_type_that_passes(kind):
    assert clause_named(gap(*changed(kind=kind))) == 5


# ── 3. unknown age refuses ───────────────────────────────────────────────────

@given(no_instant, kinds, halts, clocks, bounds, st.one_of(st.none(), clocks))
def test_an_age_that_is_no_number_is_a_refusal_whatever_else_the_quote_says(
        received_at, kind, halted, now, bound, lost_at):
    assert clause_named(gap(received_at, kind, halted, now, bound, lost_at)) == 1


# ── 4. time only makes it worse (for a quote that is not ahead of the clock) ──

@settings(max_examples=1000, deadline=None)
@given(situations(), st.floats(min_value=0, max_value=1e6), st.floats(min_value=0, max_value=1e6),
       st.one_of(st.none(), st.floats(min_value=0, max_value=1e6)))
def test_a_later_clock_an_earlier_tick_and_a_later_loss_never_make_a_refused_quote_usable(
        situation, later, earlier, later_loss):
    received_at, kind, halted, now, bound, lost_at = situation
    if gap(*situation) is None or first_failing_clause(*situation) in (1, 2):
        return                                          # usable, or its age is not known at all
    assert gap(received_at, kind, halted, now + later, bound, lost_at) is not None
    assert gap(received_at - earlier, kind, halted, now, bound, lost_at) is not None
    if later_loss is not None:
        moved = (received_at if lost_at is None else lost_at) + later_loss
        assert gap(received_at, kind, halted, now, bound, moved) is not None


def test_a_quote_stamped_ahead_of_the_clock_is_usable_once_the_clock_has_caught_up():
    """Clause 2 is about a clock, not about the quote: stated so that the property above is
    not read as "a refusal is for ever"."""
    assert clause_named(gap(*changed(received_at=1035.0))) == 2
    assert gap(*changed(received_at=1035.0, now=1034.0)) is None


def test_a_loss_at_an_instant_that_is_no_number_is_not_no_loss():
    assert clause_named(gap(*changed(lost_at=NAN))) == 4


# ── 5. what the rule may be asked ────────────────────────────────────────────

@pytest.mark.parametrize('now, bound', [(NAN, 60.0), (INF, 60.0), (1030.0, 0.0), (1030.0, -1.0), (1030.0, NAN)])
def test_a_clock_that_is_no_instant_and_a_bound_that_is_none_are_not_judged_at_all(now, bound):
    with pytest.raises(deal.PreContractError):
        opening_quote_gap(QuoteFacts(1000.0, 1, None), now, bound)


# ── 6. the setting: a number of seconds from 1 to 86400, or nothing ──────────

def is_a_bound(raw):
    """NaN is in no range: both comparisons are False for it."""
    return not isinstance(raw, bool) and isinstance(raw, (int, float)) and 1 <= raw <= 86400


anything_written = st.one_of(
    st.none(), st.booleans(), st.integers(), st.floats(allow_nan=True, allow_infinity=True), st.text(max_size=8),
    st.sampled_from([0, 1, 60, 86400, 86401, -1, 0.999, 1.0, 86400.0, 86400.5, '60', 'soon', NAN, INF, 10 ** 400]))


@settings(max_examples=1000, deadline=None)
@given(anything_written)
def test_the_bound_is_the_number_written_or_an_error_that_names_the_setting_and_the_value(raw):
    if is_a_bound(raw):
        bound = max_age_seconds(raw)
        assert isinstance(bound, float) and bound == raw
    else:
        with pytest.raises(ValueError) as refused:
            max_age_seconds(raw)
        assert 'opening_quote_max_age_s' in str(refused.value) and repr(raw) in str(refused.value)
