"""Invariant of record: the emergency reduction never oversells.

When the executor's journal cannot carry an exit, the exit goes out through
the trader's journal-independent reduce-only endpoint, sized from memory: the
last published holding, corrected by the fills the broker shows beyond the
published checkpoints, then clamped to the live broker position.

THE HARMS
    More than the broker holds opens a short. More than the strategy owns sells
    shares held by hand in the same instrument. Sized from an order whose
    ownership or fills are not established, it sells a quantity nobody can
    account for. And an emergency exit that refuses when it could have sized
    leaves a position with no way out while storage is down.

WHY THIS FILE EXISTS
    The sizing was sixty lines inside ``_retry_emergency_exits``. Every test of
    the clamp had the broker flat or absent, so "clamp only when the broker
    holds nothing" - 140 requested against 60 held - passed all 91 tests that
    reached it (register G32). It is now ``trader/trading/emergency_quantity.py``:

      emergency_inventory          what the holding owns now, or why that
                                   cannot be said
      emergency_reduction_quantity that, clamped to the broker position

THE PROPERTIES, over generated books of intents:
    * the reduction never exceeds the broker position, never exceeds what was
      published plus the opening fills seen since, and is never negative;
    * nothing is sized while a reducing order's ownership is unproven, an order
      has no broker evidence yet, a broker identity is ambiguous or a fill is
      unreadable;
    * what does not belong to the holding changes nothing: a close request that
      was never submitted, an older holding's receipt, a finished intent with
      no fills, a close the trader deferred;
    * and when everything is readable the answer is exactly the arithmetic, so
      that "size nothing, ever" does not satisfy the properties above.
"""

import math

import pytest
from hypothesis import assume, given, settings, strategies as st

from trader.trading.emergency_quantity import (
    AMBIGUOUS_IDENTITY, CROSSED_FLAT, OUTSIDE_AUTHORITY, UNPROVEN_REDUCTION, UNREADABLE_FILLS, UNRESOLVED_EXECUTION,
    EmergencySizing, IntentObservation, emergency_inventory, emergency_reduction_quantity,
)

_SETTINGS = settings(max_examples=600, deadline=None)

_SHARES = st.integers(min_value=0, max_value=5000).map(float)       # whole shares: the arithmetic is exact
_ANY_NUMBER = st.floats(allow_nan=True, allow_infinity=True)
_ENTRY = st.sampled_from(['2026-07-06T10:39:00+00:00', '2026-07-06T10:40:00+00:00', '2026-07-06T10:41:00+00:00'])


def _opening(fills=(), checkpoint=0.0, *, terminal=True, ambiguous=False, covered=False, entry=None):
    return IntentObservation(opening=True, unsubmitted_close=False, ownership_proven=True, current_holding=True,
                             terminal=terminal, unsent_waiting_close=False, fills=tuple(fills),
                             ambiguous=ambiguous, checkpoint=checkpoint, covered=covered, entry=entry)


def _reducing(fills=(), checkpoint=0.0, *, terminal=False, ambiguous=False, proven=True, current=True,
              unsubmitted=False, deferred=False):
    return IntentObservation(opening=False, unsubmitted_close=unsubmitted, ownership_proven=proven,
                             current_holding=current, terminal=terminal, unsent_waiting_close=deferred,
                             fills=tuple(fills), ambiguous=ambiguous, checkpoint=checkpoint, covered=False,
                             entry=None)


# A readable receipt: the broker's cumulative fill and the part already published.
@st.composite
def _receipt(draw):
    legs = draw(st.lists(_SHARES, min_size=1, max_size=3))
    return tuple(legs), draw(st.integers(min_value=0, max_value=int(sum(legs)))).__float__()


@st.composite
def _readable_opening(draw):
    fills, checkpoint = draw(_receipt())
    return _opening(fills, checkpoint, terminal=draw(st.booleans()), covered=True, entry=draw(_ENTRY))


@st.composite
def _readable_reduction(draw):
    fills, checkpoint = draw(_receipt())
    return _reducing(fills, checkpoint, terminal=draw(st.booleans()))


# Intents that do not belong to the holding's inventory, whatever they carry.
_IRRELEVANT = st.one_of(
    st.builds(lambda fills, proven, current: _reducing(fills, 0.0, unsubmitted=True, proven=proven, current=current),
              st.lists(_ANY_NUMBER, max_size=2), st.booleans(), st.booleans()),      # never-submitted close request
    st.builds(lambda fills, ambiguous: _reducing(fills, 0.0, current=False, ambiguous=ambiguous, terminal=True),
              st.lists(_ANY_NUMBER, max_size=2), st.booleans()),                       # an older holding's receipt
    st.builds(lambda opening: (_opening((), 0.0, terminal=True) if opening else _reducing((), 0.0, terminal=True)),
              st.booleans()),                                                          # finished, nothing matched
    st.just(_reducing((), 0.0, deferred=True)),                                        # a close the trader deferred
)

# Anything at all, well-formed or not.
_ANY_OBSERVATION = st.builds(
    IntentObservation, opening=st.booleans(), unsubmitted_close=st.booleans(), ownership_proven=st.booleans(),
    current_holding=st.booleans(), terminal=st.booleans(), unsent_waiting_close=st.booleans(),
    fills=st.lists(_ANY_NUMBER, max_size=3).map(tuple), ambiguous=st.booleans(),
    checkpoint=st.floats(min_value=0.0, max_value=1e6), covered=st.booleans(), entry=st.one_of(st.none(), _ENTRY))
_ANY_BOOK = st.lists(_ANY_OBSERVATION, max_size=6).map(tuple)
_READABLE_BOOK = st.lists(st.one_of(_readable_opening(), _readable_reduction(), _IRRELEVANT), max_size=7).map(tuple)

# A reducing order that WAS submitted and whose ownership is not established -
# anything else about it may be anything at all - and the books it stands in.
# Up to five observations on either side: every book of _ANY_BOOK that holds
# such an order is one of these.
_AN_UNPROVEN_REDUCTION = st.builds(
    IntentObservation, opening=st.just(False), unsubmitted_close=st.just(False), ownership_proven=st.just(False),
    current_holding=st.booleans(), terminal=st.booleans(), unsent_waiting_close=st.booleans(),
    fills=st.lists(_ANY_NUMBER, max_size=3).map(tuple), ambiguous=st.booleans(),
    checkpoint=st.floats(min_value=0.0, max_value=1e6), covered=st.booleans(), entry=st.one_of(st.none(), _ENTRY))
_ANY_SHORT_BOOK = st.lists(_ANY_OBSERVATION, max_size=5).map(tuple)


def _unseen(observation):
    return max(0.0, sum(observation.fills) - observation.checkpoint)


def _counts(observation):
    """Does this intent's receipt belong to the holding's inventory?"""
    if not observation.fills:
        return False
    return observation.opening or (not observation.unsubmitted_close and observation.current_holding)


# ---------------------------------------------------------------------------
# The clamp
# ---------------------------------------------------------------------------

class TestTheReductionNeverOversells:
    @_SETTINGS
    @given(owned=_ANY_NUMBER, broker=_ANY_NUMBER)
    def test_never_more_than_the_broker_holds_nor_than_is_owned_and_never_negative(self, owned, broker):
        quantity = emergency_reduction_quantity(owned, broker)
        assert quantity >= 0.0
        if quantity > 0:
            assert math.isfinite(broker) and quantity <= broker, 'more than the broker holds opens a short'
            assert math.isfinite(owned) and quantity <= owned, 'more than is owned sells shares held by hand'

    @_SETTINGS
    @given(owned=st.floats(min_value=1e-9, max_value=1e9), broker=st.floats(min_value=1e-9, max_value=1e9))
    def test_a_readable_holding_is_reduced_by_the_smaller_of_the_two(self, owned, broker):
        """Both directions: a clamp that always answers 0 strands the exit."""
        assert emergency_reduction_quantity(owned, broker) == min(owned, broker)

    @_SETTINGS
    @given(owned=_ANY_NUMBER, broker=_ANY_NUMBER)
    def test_nothing_is_sold_against_a_position_or_a_holding_that_is_not_a_positive_number(self, owned, broker):
        readable = math.isfinite(owned) and owned > 0 and math.isfinite(broker) and broker > 0
        assume(not readable)
        assert emergency_reduction_quantity(owned, broker) == 0.0

    @pytest.mark.parametrize('owned,broker,sold', [
        (140.0, 60.0, 60.0),       # the pinned case: 80 of 140 were sold outside the executor
        (140.0, 139.0, 139.0),
        (140.0, 140.0, 140.0),
        (140.0, 200.0, 140.0),     # 60 manual shares beside the strategy's 140
        (0.5, 0.25, 0.25),
        (140.0, 0.0, 0.0),
        (140.0, -50.0, 0.0),       # the broker is SHORT: never add to it
        (140.0, float('nan'), 0.0),
        (140.0, float('inf'), 0.0),
        (0.0, 60.0, 0.0),
        (-5.0, 60.0, 0.0),
        (float('nan'), 60.0, 0.0),
        (float('inf'), 60.0, 0.0),
    ])
    def test_pinned(self, owned, broker, sold):
        assert emergency_reduction_quantity(owned, broker) == sold


# ---------------------------------------------------------------------------
# What the holding owns now
# ---------------------------------------------------------------------------

class TestWhatIsOwnedIsNeverOverstated:
    @_SETTINGS
    @given(owned=st.floats(min_value=0.0, max_value=1e6), book=_ANY_BOOK, scoped=st.booleans(),
           expected=st.one_of(st.none(), _ENTRY), broker=_ANY_NUMBER)
    def test_the_reduction_is_bounded_by_the_broker_and_by_published_plus_unseen_opening_fills(
            self, owned, book, scoped, expected, broker):
        """The whole pipeline, for ANY book of intents - readable or not."""
        try:
            sizing = emergency_inventory(owned, book, scoped, expected)
        except (TypeError, ValueError, OverflowError):
            return                                   # a cell that is not a number: nothing was sized
        quantity = emergency_reduction_quantity(sizing.quantity, broker)
        assert quantity >= 0.0
        if quantity > 0:
            assert quantity <= broker
            ceiling = owned
            for observation in book:
                if observation.opening and observation.fills:
                    ceiling += _unseen(observation)          # in book order, as the sizing adds them
            assert quantity <= ceiling
        if sizing.refusal is not None or sizing.superseded:
            assert sizing.quantity == 0.0 and quantity == 0.0

    @_SETTINGS
    @given(owned=_SHARES, before=_READABLE_BOOK, odd=_ANY_OBSERVATION, after=_READABLE_BOOK, scoped=st.booleans(),
           expected=st.one_of(st.none(), _ENTRY), broker=st.one_of(_SHARES, _SHARES, _ANY_NUMBER))
    def test_the_same_bound_among_readable_receipts_around_one_intent_that_may_be_anything(
            self, owned, before, odd, after, scoped, expected, broker):
        """The bound of the property above, where it bites. A book of anything
        at all is refused seven times in ten, and a reduction is sold beside an
        unseen opening fill in fewer than one such book in a hundred: there the
        bound is mostly about nothing. Here the book is readable except for ONE
        intent and the broker usually holds whole shares. A reduction is sold
        beside an unseen opening fill in about one book in ten (448 of 4,000
        in one run, against 25 for books of anything: 2026-12-11), with unseen
        fills of both kinds on either side of the odd intent - and what is sold
        is still never more than the broker holds, nor than was published plus
        the opening fills seen since."""
        book = before + (odd,) + after
        try:
            sizing = emergency_inventory(owned, book, scoped, expected)
        except (TypeError, ValueError, OverflowError):
            return                                   # an entry that cannot be compared: nothing was sized
        quantity = emergency_reduction_quantity(sizing.quantity, broker)
        assert quantity >= 0.0
        if quantity > 0:
            assert quantity <= broker
            ceiling = owned
            for observation in book:
                if observation.opening and observation.fills:
                    ceiling += _unseen(observation)          # in book order, as the sizing adds them
            assert quantity <= ceiling
        if sizing.refusal is not None or sizing.superseded:
            assert sizing.quantity == 0.0 and quantity == 0.0

    @_SETTINGS
    @given(owned=_SHARES, before=_ANY_SHORT_BOOK, unproven=_AN_UNPROVEN_REDUCTION, after=_ANY_SHORT_BOOK,
           scoped=st.booleans(), expected=st.one_of(st.none(), _ENTRY))
    def test_nothing_is_sized_while_a_reducing_orders_ownership_is_unproven(
            self, owned, before, unproven, after, scoped, expected):
        """...wherever the order sits in the book and whatever stands around it.

        The unproven order is BUILT into the book. Drawing any book and keeping
        the ones that happen to hold one (``assume``) threw away seven draws in
        ten and nearly every short one, so Hypothesis' own health check failed
        the property about one run in thirty with no fault in the code."""
        book = before + (unproven,) + after
        assert any(not o.opening and not o.unsubmitted_close and not o.ownership_proven for o in book)
        try:
            sizing = emergency_inventory(owned, book, scoped, expected)
        except (TypeError, ValueError, OverflowError):
            return
        assert sizing.quantity == 0.0 and (sizing.refusal is not None or sizing.superseded)

    @_SETTINGS
    @given(owned=_SHARES, before=_READABLE_BOOK, after=_READABLE_BOOK, opening=st.booleans(),
           problem=st.sampled_from(['no-evidence', 'ambiguous', 'negative', 'nan', 'inf']))
    def test_one_receipt_that_cannot_be_trusted_sizes_nothing(self, owned, before, after, opening, problem):
        """...wherever it sits among readable ones, for an opening or a
        reduction of the current holding."""
        make = _opening if opening else _reducing
        bad, reason = {
            'no-evidence': (make((), 0.0, terminal=False), UNRESOLVED_EXECUTION),
            'ambiguous': (make((10.0,), 0.0, ambiguous=True), AMBIGUOUS_IDENTITY),
            'negative': (make((10.0, -1.0), 0.0), UNREADABLE_FILLS),
            'nan': (make((float('nan'),), 0.0), UNREADABLE_FILLS),
            'inf': (make((float('inf'),), 0.0), UNREADABLE_FILLS),
        }[problem]
        sizing = emergency_inventory(owned, before + (bad,) + after, False, None)
        assert sizing.quantity == 0.0 and sizing.refusal is not None and sizing.superseded is False
        assert emergency_inventory(owned, (bad,) + after, False, None) == EmergencySizing(0.0, reason, False)

    def test_a_reducing_order_of_unproven_ownership_is_refused_by_name(self):
        book = (_opening((140.0,), 140.0), _reducing((10.0,), 0.0, proven=False))
        assert emergency_inventory(140.0, book, False, None) == EmergencySizing(0.0, UNPROVEN_REDUCTION, False)


class TestWhatDoesNotBelongToTheHoldingChangesNothing:
    @_SETTINGS
    @given(owned=_SHARES, book=_READABLE_BOOK, extra=_IRRELEVANT, where=st.integers(min_value=0, max_value=7),
           scoped=st.booleans())
    def test_an_irrelevant_intent_anywhere_in_the_book_leaves_the_answer_unchanged(
            self, owned, book, extra, where, scoped):
        """A close request never submitted, an older holding's receipt (even an
        unreadable one), a finished intent nothing matched, a deferred close."""
        where = min(where, len(book))
        widened = book[:where] + (extra,) + book[where:]
        assert emergency_inventory(owned, widened, scoped, None) == emergency_inventory(owned, book, scoped, None)

    def test_a_close_the_trader_deferred_does_not_block_the_exit(self):
        """It is WAITING with no proposal and no order: nothing of it is at the
        broker, so it is not an unresolved execution."""
        deferred = _reducing((), 0.0, deferred=True)
        assert emergency_inventory(140.0, (_opening((140.0,), 140.0), deferred), False, None) == \
            EmergencySizing(140.0, None, False)
        # ...while a close that IS in flight with no broker row yet does.
        in_flight = _reducing((), 0.0)
        assert emergency_inventory(140.0, (_opening((140.0,), 140.0), in_flight), False, None).refusal == \
            UNRESOLVED_EXECUTION


class TestWhenEverythingIsReadableTheAnswerIsTheArithmetic:
    @_SETTINGS
    @given(owned=_SHARES, book=_READABLE_BOOK)
    def test_published_plus_unseen_opening_fills_minus_unseen_reducing_fills(self, owned, book):
        """Whole shares, so the sum is exact. Refusing here is only allowed
        when the fills may have taken the holding through flat."""
        added = sum(_unseen(o) for o in book if _counts(o) and o.opening)
        removed = sum(_unseen(o) for o in book if _counts(o) and not o.opening)
        sizing = emergency_inventory(owned, book, True, None)
        if added > 0 and removed >= owned:
            assert sizing == EmergencySizing(0.0, CROSSED_FLAT, False)
        else:
            assert sizing == EmergencySizing(owned + added - removed, None, False)

    @pytest.mark.parametrize('owned,book,expected', [
        # nothing unseen: the published quantity
        (140.0, (_opening((140.0,), 140.0),), 140.0),
        # the pinned field shape: published 40 of a BUY the broker now shows filled 60
        (40.0, (_opening((60.0,), 40.0, covered=True),), 60.0),
        # two legs of one opening, summed
        (40.0, (_opening((30.0, 30.0), 40.0, covered=True),), 60.0),
        # a stop of the current holding has sold 15 unseen
        (40.0, (_opening((40.0,), 40.0), _reducing((15.0,), 0.0)), 25.0),
        # both, and an older holding's receipt in between
        (40.0, (_opening((60.0,), 40.0, covered=True), _reducing((99.0,), 0.0, current=False),
                _reducing((15.0,), 5.0)), 50.0),
        # a broker cumulative BELOW the checkpoint is not a negative fill
        (40.0, (_opening((30.0,), 40.0),), 40.0),
        # the reduction can exceed what is owned (the clamp answers 0 for it)
        (10.0, (_reducing((25.0,), 0.0),), -15.0),
    ])
    def test_pinned(self, owned, book, expected):
        assert emergency_inventory(owned, book, True, None) == EmergencySizing(expected, None, False)

    def test_fills_that_may_have_crossed_flat_are_refused(self):
        """Published 40; the stop has sold all 40 AND an add filled 20. Whether
        the 20 belong to this holding or the next is not knowable from memory."""
        book = (_opening((40.0,), 40.0), _reducing((40.0,), 0.0), _opening((20.0,), 0.0, covered=True))
        assert emergency_inventory(40.0, book, True, None) == EmergencySizing(0.0, CROSSED_FLAT, False)
        still_long = (_opening((40.0,), 40.0), _reducing((39.0,), 0.0), _opening((20.0,), 0.0, covered=True))
        assert emergency_inventory(40.0, still_long, True, None) == EmergencySizing(21.0, None, False)

    @pytest.mark.parametrize('added', [1.0, 0.5, 0.01])
    def test_one_unseen_share_of_an_opening_is_enough_to_have_crossed_flat(self, added):
        """The boundary of the refusal above, on both sides. Published 40 and
        the stop has sold all 40: ANY opening fill nobody has published - one
        share, or part of one - may belong to the next holding, and selling it
        on this exit is the harm. A rule that waited for MORE than one such
        share sized here (it survived the mutation run of this file alone)."""
        crossed = (_opening((40.0,), 40.0), _reducing((40.0,), 0.0), _opening((added,), 0.0, covered=True))
        assert emergency_inventory(40.0, crossed, True, None) == EmergencySizing(0.0, CROSSED_FLAT, False)
        # ...sold out with NO opening fill unseen is simply a holding of nothing,
        flat = (_opening((40.0,), 40.0), _reducing((40.0,), 0.0), _opening((added,), added, covered=True))
        assert emergency_inventory(40.0, flat, True, None) == EmergencySizing(0.0, None, False)
        # ...and one share short of sold out the holding never reached flat: the fill is owned.
        held = (_opening((40.0,), 40.0), _reducing((39.0,), 0.0), _opening((added,), 0.0, covered=True))
        assert emergency_inventory(40.0, held, True, None) == EmergencySizing(1.0 + added, None, False)


class TestTheExitOnlyCoversWhatItWasAskedToCover:
    """An explicit SELL captured the openings it may flatten; a timer is bound
    to the entry it was armed for."""

    LATER, ARMED_FOR = '2026-07-06T10:41:00+00:00', '2026-07-06T10:39:00+00:00'

    def test_an_explicit_exit_does_not_sell_an_opening_fill_it_never_covered(self):
        uncovered = _opening((20.0,), 0.0, covered=False, entry=self.LATER)
        assert emergency_inventory(40.0, (uncovered,), True, None) == EmergencySizing(0.0, OUTSIDE_AUTHORITY, False)
        covered = _opening((20.0,), 0.0, covered=True, entry=self.LATER)
        assert emergency_inventory(40.0, (covered,), True, None) == EmergencySizing(60.0, None, False)
        # an uncovered opening with nothing unseen is no reason to refuse
        seen = _opening((20.0,), 20.0, covered=False, entry=self.LATER)
        assert emergency_inventory(40.0, (seen,), True, None) == EmergencySizing(40.0, None, False)

    def test_a_timer_is_obsolete_once_a_later_entry_has_filled(self):
        later = _opening((20.0,), 0.0, entry=self.LATER)
        assert emergency_inventory(40.0, (later,), False, self.ARMED_FOR) == EmergencySizing(0.0, None, True)
        # the same entry, or an earlier one, is this timer's own holding
        same = _opening((20.0,), 0.0, entry=self.ARMED_FOR)
        assert emergency_inventory(40.0, (same,), False, self.ARMED_FOR) == EmergencySizing(60.0, None, False)
        # with no entry to compare, the fill is simply owned
        assert emergency_inventory(40.0, (later,), False, None) == EmergencySizing(60.0, None, False)

    def test_a_refusal_earlier_in_the_book_outranks_a_later_supersession(self):
        book = (_reducing((10.0,), 0.0, proven=False), _opening((20.0,), 0.0, entry=self.LATER))
        assert emergency_inventory(40.0, book, False, self.ARMED_FOR).refusal == UNPROVEN_REDUCTION

    @_SETTINGS
    @given(owned=_SHARES, before=_READABLE_BOOK, after=_READABLE_BOOK,
           unseen=st.integers(min_value=1, max_value=5000).map(float), terminal=st.booleans())
    def test_unseen_fills_of_an_opening_whose_entry_is_not_known_are_never_sold_on_a_timer(
            self, owned, before, after, unseen, terminal):
        """The timer was armed for one entry. An opening the request does not
        cover has filled shares nobody has published, and its entry bar cannot
        be read (None). Those shares may be a LATER entry's: selling them on
        this timer is the harm. How the sizing declines - an error, a refusal,
        "superseded" - is not prescribed; that it sizes nothing is.

        (A guard that read "no entry" as "no later entry" sized here: 2026-12-10.)"""
        unknown = _opening((unseen,), 0.0, terminal=terminal, covered=False, entry=None)
        try:
            sizing = emergency_inventory(owned, before + (unknown,) + after, False, self.ARMED_FOR)
        except (TypeError, ValueError, OverflowError):
            return
        assert sizing.quantity == 0.0 and (sizing.refusal is not None or sizing.superseded)

    def test_the_same_fills_with_a_known_entry_or_no_timer_are_owned(self):
        """The other half: declining above must not become declining always."""
        known = _opening((20.0,), 0.0, covered=False, entry=self.ARMED_FOR)
        assert emergency_inventory(40.0, (known,), False, self.ARMED_FOR) == EmergencySizing(60.0, None, False)
        unknown = _opening((20.0,), 0.0, covered=False, entry=None)
        assert emergency_inventory(40.0, (unknown,), False, None) == EmergencySizing(60.0, None, False)
        published = _opening((20.0,), 20.0, covered=False, entry=None)
        assert emergency_inventory(40.0, (published,), False, self.ARMED_FOR) == EmergencySizing(40.0, None, False)
