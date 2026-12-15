"""Invariant of record: how a submission that did not succeed is filed, and
when an opening with no broker order may be declared "never sent".

Both verdicts decide whether an instrument is FREE for another order:

* a failed submission filed ``REJECTED`` frees the (strategy, instrument) key -
  the next signal may open, a refused close is retried and its stop re-placed;
  filed ``UNKNOWN`` the key stays reserved until the trader proves nothing was
  sent; ``DEFERRED`` keeps one close request waiting behind another owner's
  working order;
* an OPEN intent left without a broker order - by a crash, or by a submission
  call of the running process that returned without one - is retired as "never
  submitted" - key freed, no cooldown - or kept as a reservation.

THE HARMS
    Freed wrongly, an order that DID reach the broker is joined by a second one
    for the same shares (and its fill may never be attributed to a holding).
    Reserved wrongly, a holding sits with no exit and no stop until an operator
    resolves the intent by hand (2026-11-14: every refusal worded without
    'reject' / 'refus' / 'risk gate').

WHY THIS FILE EXISTS
    Both rules were inline in ``auto_executor.py``. Deleting the trader's
    ``not_submitted`` statement, the transport-word exclusion, the opening
    deferral, the "retry-safe AND no order" conjunction, the default of an
    absent affirmation or the filter that recognises an approved proposal
    passed every test that reached them (register G56). They are now pure
    functions in ``trader/trading/submission_outcome.py``.

``submission_outcome`` and ``never_submitted_verdict`` take a FINITE set of
facts, so they are not sampled here: every combination is enumerated, and the
properties below determine the answer for each one. The reading of a reply's
text (``classify_submission``, ``deferral_text``) is quantified over generated
text and pinned on the documented vocabulary.

Two things found on the way are deliberately NOT stated here - this directory
says what must stay true, and these are the owner's to decide:
  * a stop is read against a NARROWER vocabulary than an open or a close
    ('risk gate' is no refusal for it, 'timed out' no ambiguity). The words
    below are the ones every kind shares plus the two an open and a close add;
    nothing here says a stop must NOT know them;
  * ``predates_process`` reads a NaN creation time as "an earlier process".
Both are pinned as found in ``tests/test_executor_submission_filing.py`` and
``tests/test_executor_pending_proposal.py``, where revising them is cheap.
"""

import itertools

import pytest
from hypothesis import assume, given, settings, strategies as st

from trader.trading.submission_outcome import (
    ASK_TRADER, CLOSE, DEFERRED, KINDS, NEVER_APPROVED, NEVER_PROPOSED, NEVER_SUBMITTED, OPEN, ORDER_IDS_RECORDED,
    PROPOSAL_MISSING, PROTECTIVE, REJECTED, RETRYABLE, UNKNOWN, UNPROVEN, approval_reached, classify_submission,
    deferral_text, never_submitted_verdict, predates_process, submission_outcome,
)
from trader.trading.submission_outcome import CLAIM_STATUSES, NEVER_SENT, PROOFS, RESUME, trader_proof

_SETTINGS = settings(max_examples=500, deadline=None)

# ---------------------------------------------------------------------------
# submission_outcome: every combination of the eight facts
# ---------------------------------------------------------------------------

_FACTS = ('kind', 'approve_started', 'raised', 'not_submitted', 'order_ids_recovered', 'deferred',
          'ambiguous', 'refused')
_EVERY_CASE = [dict(zip(_FACTS, values)) for values in itertools.product(
    (OPEN, CLOSE, PROTECTIVE, 'SOMETHING_ELSE'), *([(False, True)] * 7))]


def _cases(condition=lambda case: True):
    chosen = [(case, submission_outcome(**case)) for case in _EVERY_CASE if condition(case)]
    assert chosen, 'the condition selects no case: the property would be vacuous'
    return chosen


def _a_reply(case):
    """A failed reply from the trader about a known kind of order."""
    return case['kind'] in KINDS and case['approve_started'] and not case['raised']


def _a_deferred_close(case):
    return case['kind'] == CLOSE and case['approve_started'] and case['deferred']


class TestAnOrderThatMayHaveGoneOutIsNeverFiledAsRefused:
    def test_the_whole_domain_is_512_cases_with_one_of_three_answers(self):
        assert len(_EVERY_CASE) == 512
        assert {outcome for _case, outcome in _cases()} == {REJECTED, UNKNOWN, DEFERRED}

    def test_an_order_seen_at_the_broker_is_never_a_refusal(self):
        """Whatever the reply said, and even if the trader said nothing was sent."""
        for case, outcome in _cases(lambda c: c['order_ids_recovered']):
            assert outcome != REJECTED, case

    def test_no_reply_once_approval_began_is_never_a_refusal(self):
        """An exception after the order was handed over: the broker may have it."""
        for case, outcome in _cases(lambda c: c['raised'] and c['approve_started']):
            assert outcome != REJECTED, case

    def test_a_reply_naming_a_transport_failure_is_a_refusal_only_on_the_traders_word(self):
        """...its ``not_submitted`` statement, or a DEFERRED verdict on an opening
        (deferred means: refused before anything was sent)."""
        for case, outcome in _cases(lambda c: _a_reply(c) and c['ambiguous'] and not c['not_submitted']
                                    and not (c['kind'] == OPEN and c['deferred'])):
            assert outcome != REJECTED, case

    def test_a_reply_is_a_refusal_only_by_the_traders_word_or_by_its_wording(self):
        for case, outcome in _cases(lambda c: _a_reply(c) and not c['not_submitted'] and not c['refused']
                                    and not (c['kind'] == OPEN and c['deferred'])):
            assert outcome != REJECTED, case

    def test_a_reply_that_exists_before_approval_began_is_never_a_refusal(self):
        """Not reachable - a reply answers a request - and still not a refusal."""
        for case, outcome in _cases(lambda c: not c['raised'] and not c['approve_started']):
            assert outcome == UNKNOWN, case

    def test_an_unrecognised_kind_of_submission_is_never_declared_unsent(self):
        for case, outcome in _cases(lambda c: c['kind'] not in KINDS):
            assert outcome == UNKNOWN, case


class TestWhatProvablyWasNotSentIsNeverLeftReservingTheKey:
    def test_what_the_trader_states_was_never_sent_is_never_unknown(self):
        """The 2026-11-14 rule: "post-trade leverage exceeds limit", "No valid
        quantity" carry no refusal word and were filed UNKNOWN - no exit, no
        stop. The trader's statement decides, whatever the wording."""
        for case, outcome in _cases(lambda c: _a_reply(c) and c['not_submitted'] and not c['order_ids_recovered']):
            assert outcome == (DEFERRED if _a_deferred_close(case) else REJECTED), case

    def test_an_opening_the_trader_deferred_is_a_refusal(self):
        for case, outcome in _cases(lambda c: _a_reply(c) and c['kind'] == OPEN and c['deferred']
                                    and not c['order_ids_recovered']):
            assert outcome == REJECTED, case

    def test_a_refusal_in_plain_words_is_a_refusal(self):
        for case, outcome in _cases(lambda c: _a_reply(c) and c['refused'] and not c['ambiguous']
                                    and not c['order_ids_recovered']):
            assert outcome == (DEFERRED if _a_deferred_close(case) else REJECTED), case

    def test_a_failure_before_approval_began_sent_nothing(self):
        """``propose`` raised: the order was never handed to the trader."""
        for case, outcome in _cases(lambda c: c['kind'] in KINDS and c['raised'] and not c['approve_started']
                                    and not c['order_ids_recovered']):
            assert outcome == REJECTED, case


class TestADeferredCloseWaits:
    def test_deferred_is_exactly_a_close_the_trader_deferred_once_approval_began(self):
        """Never an opening, never a stop, never before the trader was asked -
        and always for such a close, whatever else is true: the request stays
        pending instead of being dropped (REJECTED) or frozen (UNKNOWN)."""
        for case, outcome in _cases():
            assert (outcome == DEFERRED) == _a_deferred_close(case), case


def test_those_properties_leave_no_case_undecided():
    """Read together they fix the answer for all 512 combinations, so no wrong
    decision table can satisfy them. Written out once more, as the table."""
    def expected(c):
        if c['kind'] not in KINDS:
            return UNKNOWN
        if _a_deferred_close(c):
            return DEFERRED
        if c['order_ids_recovered']:
            return UNKNOWN
        if c['raised']:
            return UNKNOWN if c['approve_started'] else REJECTED
        if not c['approve_started']:
            return UNKNOWN
        if c['not_submitted'] or (c['kind'] == OPEN and c['deferred']):
            return REJECTED
        return REJECTED if c['refused'] and not c['ambiguous'] else UNKNOWN

    for case, outcome in _cases():
        assert outcome == expected(case), case


# ---------------------------------------------------------------------------
# classify_submission: the reply as text
# ---------------------------------------------------------------------------

# The documented words. A stop's lists are the shorter ones (see the header).
REFUSAL_WORDS = {OPEN: ('reject', 'refus', 'risk gate'), CLOSE: ('reject', 'refus', 'risk gate'),
                 PROTECTIVE: ('reject', 'refus')}
TRANSPORT_WORDS = {OPEN: ('unknown', 'timeout', 'timed out', 'connection'),
                   CLOSE: ('unknown', 'timeout', 'timed out', 'connection'),
                   PROTECTIVE: ('unknown', 'timeout', 'connection')}

_TEXT = st.text(max_size=60)
_KIND = st.sampled_from(KINDS)
# Filler that contains no word of either vocabulary and no marker.
_FILLER = st.text(alphabet='abdghlpqsvxyz 0123456789.,;()[]#', max_size=12)


def _spelled(draw, word):
    """The word in a random mix of upper and lower case."""
    return ''.join(ch.upper() if draw(st.booleans()) else ch for ch in word)


class TestTheWordingOfAReply:
    @pytest.mark.parametrize('kind', KINDS)
    def test_every_refusal_word_alone_is_a_refusal_and_any_transport_word_beside_it_is_not(self, kind):
        """The whole vocabulary: each refusal word, alone and next to each
        transport word, in both orders."""
        for refusal in REFUSAL_WORDS[kind]:
            assert classify_submission(kind, True, False, f'order {refusal}ed by broker', False, False) == REJECTED
            for transport in TRANSPORT_WORDS[kind]:
                for text in (f'{refusal}: {transport}', f'{transport} - {refusal}'):
                    assert classify_submission(kind, True, False, text, False, False) == UNKNOWN, (kind, text)
        for transport in TRANSPORT_WORDS[kind]:
            assert classify_submission(kind, True, False, f'request {transport}', False, False) == UNKNOWN
        assert classify_submission(kind, True, False, 'post-trade leverage exceeds limit', False, False) == UNKNOWN
        assert classify_submission(kind, True, False, '', False, False) == UNKNOWN

    @_SETTINGS
    @given(data=st.data(), kind=_KIND, before=_FILLER, between=_FILLER, after=_FILLER, refusal_first=st.booleans())
    def test_a_transport_word_anywhere_in_any_case_keeps_the_key_reserved(
            self, data, kind, before, between, after, refusal_first):
        """A reply that might hide a broker order never frees the instrument -
        unless the trader itself states that nothing was sent."""
        transport = _spelled(data.draw, data.draw(st.sampled_from(TRANSPORT_WORDS[kind])))
        refusal = _spelled(data.draw, data.draw(st.sampled_from(REFUSAL_WORDS[kind])))
        first, second = (refusal, transport) if refusal_first else (transport, refusal)
        text = f'{before}{first}{between}{second}{after}'
        assert classify_submission(kind, True, False, text, False, False) == UNKNOWN, text
        assert classify_submission(kind, True, False, text, True, False) == REJECTED, text

    @_SETTINGS
    @given(data=st.data(), kind=_KIND, before=_FILLER, after=_FILLER)
    def test_a_refusal_word_anywhere_in_any_case_frees_the_key(self, data, kind, before, after):
        refusal = _spelled(data.draw, data.draw(st.sampled_from(REFUSAL_WORDS[kind])))
        text = f'{before}{refusal}{after}'
        assert classify_submission(kind, True, False, text, False, False) == REJECTED, text

    @_SETTINGS
    @given(kind=_KIND, filler=_FILLER)
    def test_a_reply_with_none_of_the_words_is_not_a_refusal(self, kind, filler):
        assert classify_submission(kind, True, False, filler, False, False) == UNKNOWN, filler

    @_SETTINGS
    @given(kind=_KIND, text=st.text(alphabet=st.characters(min_codepoint=32, max_codepoint=126), max_size=60))
    def test_case_does_not_matter_for_the_wording(self, kind, text):
        """Only the DEFERRED: / UNKNOWN: markers are spelled exactly. (ASCII:
        the trader's replies are, and Unicode case folding is not the point.)"""
        assume('deferred:' not in text.lower())
        answers = {classify_submission(kind, True, False, variant, False, False)
                   for variant in (text, text.upper(), text.lower(), text.swapcase())}
        assert len(answers) == 1, text


class TestWhateverTheReplySays:
    @_SETTINGS
    @given(kind=_KIND, text=_TEXT, not_submitted=st.booleans(), started=st.booleans(), raised=st.booleans())
    def test_an_order_seen_at_the_broker_is_never_a_refusal(self, kind, text, not_submitted, started, raised):
        assert classify_submission(kind, started, raised, text, not_submitted, True) != REJECTED

    @_SETTINGS
    @given(kind=_KIND, text=_TEXT, not_submitted=st.booleans(), recovered=st.booleans())
    def test_an_exception_once_approval_began_is_never_a_refusal(self, kind, text, not_submitted, recovered):
        assert classify_submission(kind, True, True, text, not_submitted, recovered) != REJECTED

    @_SETTINGS
    @given(kind=_KIND, text=_TEXT)
    def test_an_exception_before_approval_began_is_always_a_refusal(self, kind, text):
        assert classify_submission(kind, False, True, text, False, False) == REJECTED

    @_SETTINGS
    @given(kind=_KIND, text=_TEXT)
    def test_the_traders_statement_decides_whatever_the_text(self, kind, text):
        outcome = classify_submission(kind, True, False, text, True, False)
        deferred_close = kind == CLOSE and deferral_text(text) is not None
        assert outcome == (DEFERRED if deferred_close else REJECTED), text


class TestTheDeferredVerdictInAReply:
    VERDICT = 'DEFERRED: SELL 140 not placed: all 140 held are reserved by working reductions owned elsewhere'

    @pytest.mark.parametrize('text,deferral', [
        (VERDICT, VERDICT),
        (f'REJECTED: intent auto-1: {VERDICT}', VERDICT),            # behind the server's wrapper
        (f'UNKNOWN: reply lost; {VERDICT}', None),                    # a lost reply is not a deferral
        (f'{VERDICT} (UNKNOWN: later)', f'{VERDICT} (UNKNOWN: later)'),   # UNKNOWN after it changes nothing
        ('deferred: lower case is not the marker', None),
        ('DEFERRED without a colon', None),
        ('', None),
        # two markers: quoted from the FIRST, and only an UNKNOWN before the first one matters
        ('DEFERRED: a; DEFERRED: b', 'DEFERRED: a; DEFERRED: b'),
        ('DEFERRED: a UNKNOWN: lost DEFERRED: b', 'DEFERRED: a UNKNOWN: lost DEFERRED: b'),
        ('UNKNOWN: lost DEFERRED: a UNKNOWN: b', None),
        ('x UNKNOWN: lost; DEFERRED: a; DEFERRED: b', None),
    ])
    def test_the_marker(self, text, deferral):
        assert deferral_text(text) == deferral

    @_SETTINGS
    @given(pieces=st.lists(st.sampled_from(['DEFERRED:', 'UNKNOWN:', ' x ', 'REJECTED: intent a: ', 'deferred:',
                                            'unknown:', 'DEFERRED', 'UNKNOWN', ':']), max_size=8))
    def test_the_first_deferred_marker_is_quoted_unless_an_unknown_marker_comes_before_it(self, pieces):
        """Over messages built from the markers themselves (random text almost
        never contains one, let alone two)."""
        text = ''.join(pieces)
        first = text.find('DEFERRED:')
        if first < 0 or 'UNKNOWN:' in text[:first]:
            assert deferral_text(text) is None, text
        else:
            assert deferral_text(text) == text[first:], text

    def test_no_message_at_all_is_no_deferral(self):
        assert deferral_text(None) is None

    @_SETTINGS
    @given(prefix=_TEXT, suffix=_TEXT)
    def test_it_is_quoted_from_the_marker_unless_unknown_was_declared_first(self, prefix, suffix):
        assume('DEFERRED:' not in prefix)
        text = f'{prefix}DEFERRED:{suffix}'
        assume(text.find('DEFERRED:') == len(prefix))       # the prefix's tail did not complete an earlier marker
        if 'UNKNOWN:' in prefix:
            assert deferral_text(text) is None
        else:
            assert deferral_text(text) == f'DEFERRED:{suffix}'

    @_SETTINGS
    @given(text=_TEXT)
    def test_a_text_without_the_marker_is_no_deferral(self, text):
        assume('DEFERRED:' not in text)
        assert deferral_text(text) is None

    @pytest.mark.parametrize('kind,started,raised,outcome', [
        (CLOSE, True, False, DEFERRED),        # a failed reply
        (CLOSE, True, True, DEFERRED),         # the verdict arrived as the exception
        (CLOSE, False, True, REJECTED),        # before the trader was asked: not a verdict of its
        (OPEN, True, False, REJECTED),         # an opening is not kept waiting
        (OPEN, True, True, UNKNOWN),           # ...and an exception after approval is unknown
        (PROTECTIVE, True, False, UNKNOWN),    # a stop has no deferral handling: only its wording counts
    ])
    def test_what_a_deferred_verdict_means_for_each_kind(self, kind, started, raised, outcome):
        assert classify_submission(kind, started, raised, self.VERDICT, False, False) == outcome

    def test_unknown_before_deferred_is_unknown_for_a_close(self):
        text = f'UNKNOWN: reply lost; {self.VERDICT}'
        assert classify_submission(CLOSE, True, False, text, False, False) == UNKNOWN
        assert classify_submission(CLOSE, True, True, text, False, False) == UNKNOWN


# ---------------------------------------------------------------------------
# never_submitted_verdict: was this opening ever sent?
# ---------------------------------------------------------------------------

_NEVER_APPROVED = ('PENDING', 'REJECTED', 'EXPIRED')
_REACHED = ('APPROVED', 'EXECUTED', 'FAILED', 'A_STATUS_NOBODY_HAS_HEARD_OF')
_STATUSES = _NEVER_APPROVED + _REACHED
_STATUS_LISTS = [combination for length in range(4) for combination in itertools.product(_STATUSES, repeat=length)]
_LADDER = [
    dict(proposal_recorded=recorded, proposal_statuses=statuses, order_ids_recorded=ids,
         trader_asked=asked, never_sent=never_sent, order_observed=observed)
    for recorded in (False, True) for statuses in _STATUS_LISTS for ids in (False, True)
    for asked in (False, True) for never_sent in (None, False, True) for observed in (False, True)
]


def _verdicts(condition=lambda facts: True):
    chosen = [(facts, never_submitted_verdict(**facts)) for facts in _LADDER if condition(facts)]
    assert chosen, 'the condition selects no case: the property would be vacuous'
    return chosen


def _reached(facts):
    return any(status in _REACHED for status in facts['proposal_statuses'])


def _gone(facts):
    """The intent recorded a proposal and the store no longer has it (or the
    row that carries its number was not created for the intent)."""
    return facts['proposal_recorded'] and not facts['proposal_statuses']


def _only_the_trader_can_say(facts):
    return _reached(facts) or _gone(facts)


class TestAnOpeningIsDeclaredNeverSentOnlyOnProof:
    def test_every_combination_is_enumerated(self):
        assert len(_STATUS_LISTS) == 1 + 7 + 49 + 343 and len(_LADDER) == 400 * 2 * 2 * 2 * 3 * 2

    def test_it_is_retired_only_if_no_proposal_reached_approval_or_the_trader_proves_it(self):
        """Retired wrongly, the order that DID go out fills with no holding to
        own it, and the next BUY buys the same shares again."""
        for facts, verdict in _verdicts():
            if verdict in NEVER_SUBMITTED:
                assert (not _only_the_trader_can_say(facts)
                        or (facts['trader_asked'] and facts['never_sent'] is True
                            and not facts['order_observed'])), facts

    def test_the_absence_of_the_traders_affirmation_is_never_the_affirmation(self):
        for facts, verdict in _verdicts(lambda f: _only_the_trader_can_say(f) and f['never_sent'] is not True):
            assert verdict not in NEVER_SUBMITTED, facts

    def test_an_affirmation_nobody_read_is_not_one(self):
        for facts, verdict in _verdicts(lambda f: _only_the_trader_can_say(f) and not f['trader_asked']):
            assert verdict not in NEVER_SUBMITTED, facts

    def test_an_order_for_the_intent_contradicts_the_affirmation(self):
        for facts, verdict in _verdicts(lambda f: _only_the_trader_can_say(f) and f['order_observed']):
            assert verdict not in NEVER_SUBMITTED, facts

    def test_order_ids_the_proposal_kept_outrank_the_trader(self):
        """They go to the intent and ordinary replay judges them."""
        for facts, verdict in _verdicts(lambda f: _reached(f) and f['order_ids_recorded']):
            assert verdict == ORDER_IDS_RECORDED, facts

    def test_a_recorded_proposal_the_store_no_longer_has_proves_nothing(self):
        """The store's silence is never proof. Only the trader can say (owner
        decision 18): it is asked, and the opening is retired on its statement
        with no order shown - never on less; without it the proposal is
        "missing" and the reservation stays."""
        for facts, verdict in _verdicts(_gone):
            if facts['order_ids_recorded']:
                assert verdict == PROPOSAL_MISSING, facts
            elif not facts['trader_asked']:
                assert verdict == ASK_TRADER, facts
            elif facts['never_sent'] is True and not facts['order_observed']:
                assert verdict == RETRYABLE, facts
            else:
                assert verdict == PROPOSAL_MISSING, facts
        for facts, verdict in _verdicts(lambda f: not _gone(f)):
            assert verdict != PROPOSAL_MISSING, facts

    def test_an_unheard_of_status_counts_as_having_reached_approval(self):
        assert approval_reached('A_STATUS_NOBODY_HAS_HEARD_OF') is True
        assert [approval_reached(status) for status in ('PENDING', 'REJECTED', 'EXPIRED')] == [False] * 3
        assert [approval_reached(status) for status in ('APPROVED', 'EXECUTED', 'FAILED')] == [True] * 3
        assert approval_reached('pending') is True and approval_reached('') is True


class TestAnOpeningThatProvablyWasNotSentIsRetired:
    """The other direction: a ladder that never resolves leaves every crashed
    opening reserving its instrument until an operator intervenes."""

    def test_no_proposal_at_all(self):
        for facts, verdict in _verdicts(lambda f: not f['proposal_recorded'] and not f['proposal_statuses']):
            assert verdict == NEVER_PROPOSED, facts

    def test_proposals_that_never_reached_approval(self):
        for facts, verdict in _verdicts(lambda f: f['proposal_statuses'] and not _reached(f)):
            assert verdict == NEVER_APPROVED, facts

    def test_the_traders_proof(self):
        for facts, verdict in _verdicts(lambda f: _only_the_trader_can_say(f) and not f['order_ids_recorded']
                                        and f['trader_asked']
                                        and f['never_sent'] is True and not f['order_observed']):
            assert verdict == RETRYABLE, facts

    def test_the_trader_is_asked_exactly_when_only_it_can_answer(self):
        for facts, verdict in _verdicts():
            needed = (_only_the_trader_can_say(facts) and not facts['order_ids_recorded']
                      and not facts['trader_asked'])
            assert (verdict == ASK_TRADER) == needed, facts

    def test_everything_else_stays_reserved(self):
        for facts, verdict in _verdicts(lambda f: _reached(f) and not f['order_ids_recorded'] and f['trader_asked']
                                        and not (f['never_sent'] is True and not f['order_observed'])):
            assert verdict == UNPROVEN, facts

    def test_unread_facts_default_to_what_resolves_nothing(self):
        assert never_submitted_verdict(True, ('APPROVED',)) == ASK_TRADER
        assert never_submitted_verdict(True, ('APPROVED',), False, True) == UNPROVEN
        # the affirmation was read but the order rows were not: still nothing is resolved
        assert never_submitted_verdict(True, ('APPROVED',), False, True, True) == UNPROVEN
        assert never_submitted_verdict(False, ()) == NEVER_PROPOSED
        assert never_submitted_verdict(True, ()) == ASK_TRADER
        assert never_submitted_verdict(True, (), False, True) == PROPOSAL_MISSING
        assert never_submitted_verdict(True, (), False, True, True) == PROPOSAL_MISSING


class TestOnlyAnIntentOfAnEarlierProcessIsPutToTheLadder:
    """A submission of THIS process may still be in flight on another thread,
    and the proposals of this process may still be moving: its intents are
    never put to the proposal-store ladder. One whose own submission call has
    returned without a broker order is judged by the trader's journal alone
    (``TestWhatTheTradersJournalProves``)."""

    @pytest.mark.parametrize('started_at,created_at,earlier', [
        (1000.0, 999.9, True),
        (1000.0, 1.0, True),
        (1000, 999, True),                       # whole seconds are numbers too
        (1000.0, 1000.0, False),                 # the same instant is not earlier
        (1000.0, 1000.1, False),
        (1000.0, float('inf'), False),
        (None, 999.0, False),                    # this process does not know when it started
        ('1000', 999.0, False),
        (1000.0, None, False),                   # the intent carries no creation time
        (1000.0, '999', False),
        (1000.0, True, False),                   # a bool is not a time (True would read as 1 second)
        (1000.0, False, False),
    ])
    def test_the_table(self, started_at, created_at, earlier):
        assert predates_process(started_at, created_at) is earlier

    @_SETTINGS
    @given(started=st.floats(allow_nan=False), created=st.floats(allow_nan=False))
    def test_for_readable_times_it_is_strictly_earlier(self, started, created):
        assert predates_process(started, created) is (created < started)


# ---------------------------------------------------------------------------
# trader_proof: what the trader's journal proves about an intent with no order
# ---------------------------------------------------------------------------

_PROOF_CASES = [
    dict(kind=kind, same_process=same, claim_status=status, reserved_orders=reserved, order_observed=observed)
    for kind in (OPEN, CLOSE, PROTECTIVE, 'SOMETHING_ELSE') for same in (False, True)
    for status in (None,) + CLAIM_STATUSES + ('A_STATUS_NOBODY_HAS_HEARD_OF',)
    for reserved in (None, 0, 1, 2) for observed in (False, True)
]


def _proofs(condition=lambda case: True):
    chosen = [(case, trader_proof(**case)) for case in _PROOF_CASES if condition(case)]
    assert chosen, 'the condition selects no case: the property would be vacuous'
    return chosen


def _ended_with_nothing_reserved(case):
    return (case['claim_status'] in ('REJECTED', 'RETRYABLE') and case['reserved_orders'] == 0
            and not case['order_observed'])


class TestWhatTheTradersJournalProves:
    """Owner decision 18: an executor intent with no broker evidence is
    resolved "once the trader's journal shows the claim ended with no reserved
    order" - and on nothing less. Declared unsent wrongly, the order that DID
    go out fills with no holding to own it and the next signal sends another.

    One cell is deliberately NOT stated here: an OPEN of the RUNNING process
    whose claim ended RETRYABLE. Decision 18's recommendation ("in the same
    process for REJECTED only") and decision 19 ("resolved by decision 18's
    journal rule on the executor's next pass") answer it differently; it is
    the owner's to decide, and is pinned as built in
    ``tests/test_open_resolved_by_the_traders_journal.py``."""

    def test_every_combination_is_enumerated(self):
        assert len(_PROOF_CASES) == 4 * 2 * 9 * 4 * 2

    def test_the_answer_is_one_of_three(self):
        for case, proof in _proofs():
            assert proof in PROOFS and PROOFS == (NEVER_SENT, RESUME, UNPROVEN), case

    def test_no_claim_and_a_claim_that_has_not_ended_prove_nothing(self):
        """"The trader shows nothing for it" is not proof: the request may
        still be queued. Nor is a claim still CLAIMED or SUBMITTING, one that
        ended with an order, or a status nobody has heard of."""
        for case, proof in _proofs(lambda c: c['claim_status'] not in ('REJECTED', 'RETRYABLE')):
            assert proof == UNPROVEN, case

    def test_a_claim_that_reserved_an_order_or_whose_orders_were_not_counted_proves_nothing(self):
        for case, proof in _proofs(lambda c: c['reserved_orders'] != 0):
            assert proof == UNPROVEN, case

    def test_an_order_shown_for_the_intent_outweighs_its_claim(self):
        for case, proof in _proofs(lambda c: c['order_observed']):
            assert proof == UNPROVEN, case

    def test_only_an_open_and_a_close_are_resolved_by_it(self):
        for case, proof in _proofs(lambda c: c['kind'] not in (OPEN, CLOSE)):
            assert proof == UNPROVEN, case

    def test_a_claim_that_ended_rejected_with_nothing_reserved_ends_the_attempt(self):
        """BUG-85: the clean refusal whose reply was lost. In the process
        that sent it and in a later one, for an opening and for a close."""
        for case, proof in _proofs(lambda c: c['kind'] in (OPEN, CLOSE) and c['claim_status'] == 'REJECTED'
                                   and _ended_with_nothing_reserved(c)):
            assert proof == NEVER_SENT, case

    def test_a_close_whose_claim_ended_retryable_may_be_sent_again(self):
        for case, proof in _proofs(lambda c: c['kind'] == CLOSE and c['claim_status'] == 'RETRYABLE'
                                   and _ended_with_nothing_reserved(c)):
            assert proof == RESUME, case
        for case, proof in _proofs(lambda c: not (c['kind'] == CLOSE and c['claim_status'] == 'RETRYABLE')):
            assert proof != RESUME, case

    def test_an_open_an_earlier_process_left_is_retired_on_a_retryable_claim_too(self):
        """As before the trader stated the proof in a field of its own: the
        executor never re-enters an opening's claim."""
        for case, proof in _proofs(lambda c: c['kind'] == OPEN and not c['same_process']
                                   and c['claim_status'] == 'RETRYABLE' and _ended_with_nothing_reserved(c)):
            assert proof == NEVER_SENT, case

    def test_unread_facts_resolve_nothing(self):
        """Order rows nobody read count as an order; a count nobody read is
        not zero."""
        assert trader_proof(OPEN, False, 'REJECTED', 0, None) == UNPROVEN
        assert trader_proof(OPEN, False, 'REJECTED', None, False) == UNPROVEN
        assert trader_proof(OPEN, False, None, 0, False) == UNPROVEN
        assert trader_proof(OPEN, False, 'REJECTED', 0, False) == NEVER_SENT
