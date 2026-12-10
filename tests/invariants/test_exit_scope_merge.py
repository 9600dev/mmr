"""Invariant of record: an exit request never loses authority it was given,
and never gains any by being retried.

An explicit SELL captures what it may flatten at the instant it is processed:
the holding that exists (its entry bar and proposal) and every entry still
pending for the instrument. That capture is the request's AUTHORITY. It decides
two harms, one on each side:

* LOST AUTHORITY strands an exit. A SELL that arrived while an entry was still
  filling must be able to sell those shares when they arrive; if the capture of
  that entry is dropped when a second SELL (or the emergency path) merges its
  own scope in, the request is consumed as "nothing left to do" and the shares
  stay, with nobody asking for them to be sold.
* INVENTED or REWRITTEN authority sells what nobody asked to sell. A retry must
  not enlarge the request: the capture of an entry made by the first SELL is
  what that request is about, and a later look at the same entry (now carrying
  a different proposal, i.e. possibly a different holding period) must not
  overwrite it.

``merge_exit_scopes(previous, current)`` is the one function that combines two
captures - used when a second SELL joins a pending close, when the emergency
path retains a request across a journal outage, and when a recovered emergency
order is given back its parent's authority. It is pure, and until 2026-12 it
had no direct test: dropping the union of pending entries, or turning "keep the
first capture" into "overwrite", passed all 149 tests that called it.

The shape of a scope is written out here, not imported:
    {'positions': [{'entry_bar_ts': str, 'proposal_id': int | None}, ...],
     'openings':  {intent_id: {'entry_bar_ts': str, 'proposal_id': int | None}, ...}}
"""
import copy

from hypothesis import given, settings, strategies as st

from trader.strategy.execution_intents import merge_exit_scopes

BARS = ['2026-07-06T10:39:00+00:00', '2026-07-06T10:40:00+00:00', '2026-07-06T14:05:00+00:00']
captures = st.fixed_dictionaries({'entry_bar_ts': st.sampled_from(BARS),
                                  'proposal_id': st.one_of(st.none(), st.integers(100, 104))})
scopes = st.fixed_dictionaries({
    'positions': st.lists(captures, max_size=3),
    'openings': st.dictionaries(st.sampled_from(['auto-a', 'auto-b', 'auto-c', 'auto-d']), captures, max_size=4),
})
maybe_scopes = st.one_of(st.none(), scopes)


class TestAnExitRequestNeverLosesAuthorityItWasGiven:
    @given(previous=scopes, current=scopes)
    @settings(max_examples=300)
    def test_every_holding_either_request_captured_is_still_captured(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        for position in previous['positions'] + current['positions']:
            assert position in merged['positions']

    @given(previous=scopes, current=scopes)
    @settings(max_examples=300)
    def test_every_pending_entry_either_request_captured_is_still_captured(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        assert set(merged['openings']) == set(previous['openings']) | set(current['openings'])

    def test_pinned_a_second_sell_adds_the_entry_that_was_pending_when_it_arrived(self):
        """The counterexample the review's wrong implementation survived: the first SELL saw
        only the holding; the second arrived while a pyramid add was filling."""
        first = {'positions': [{'entry_bar_ts': BARS[0], 'proposal_id': 100}], 'openings': {}}
        second = {'positions': [{'entry_bar_ts': BARS[0], 'proposal_id': 100}],
                  'openings': {'auto-add': {'entry_bar_ts': BARS[1], 'proposal_id': None}}}
        assert merge_exit_scopes(first, second) == {
            'positions': [{'entry_bar_ts': BARS[0], 'proposal_id': 100}],
            'openings': {'auto-add': {'entry_bar_ts': BARS[1], 'proposal_id': None}}}


class TestARetryNeverEnlargesOrRewritesARequest:
    @given(previous=scopes, current=scopes)
    @settings(max_examples=300)
    def test_what_the_first_request_captured_of_an_entry_is_what_stays(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        for intent_id, captured in previous['openings'].items():
            assert merged['openings'][intent_id] == captured

    @given(previous=scopes, current=scopes)
    @settings(max_examples=300)
    def test_nothing_is_captured_that_neither_request_captured(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        for position in merged['positions']:
            assert position in previous['positions'] or position in current['positions']
        for intent_id, captured in merged['openings'].items():
            assert captured == previous['openings'].get(intent_id, current['openings'].get(intent_id))

    @given(previous=scopes, current=scopes)
    @settings(max_examples=300)
    def test_merging_the_same_request_again_changes_nothing(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        assert merge_exit_scopes(merged, current) == merged
        assert merge_exit_scopes(merged, previous) == merged
        assert merge_exit_scopes(merged, merged) == merged

    @given(scope=scopes)
    def test_a_request_merged_with_itself_is_itself(self, scope):
        assert merge_exit_scopes(scope, scope) == scope

    def test_pinned_a_later_look_at_the_same_entry_does_not_replace_the_first(self):
        """The same entry intent, seen again after it had been bound to another proposal:
        the request keeps what it captured when it was made."""
        first = {'positions': [], 'openings': {'auto-a': {'entry_bar_ts': BARS[0], 'proposal_id': None}}}
        later = {'positions': [], 'openings': {'auto-a': {'entry_bar_ts': BARS[2], 'proposal_id': 104}}}
        assert merge_exit_scopes(first, later) == first


class TestNoRequestIsNotAnEmptyRequest:
    """``None`` means no explicit request was made (a time exit carries none); it must not
    turn into a scope, and it must not erase one."""

    @given(scope=maybe_scopes)
    def test_merging_with_no_request_leaves_the_other_as_it_is(self, scope):
        assert merge_exit_scopes(None, scope) == scope
        assert merge_exit_scopes(scope, None) == scope

    def test_two_absent_requests_are_still_absent(self):
        assert merge_exit_scopes(None, None) is None


class TestTheMergedRequestIsIndependentOfItsSources:
    """Retained authority is written to the journal and read back later; a caller that goes
    on to edit the scope it passed in (or the one it got back) must not edit the other."""

    @given(previous=maybe_scopes, current=maybe_scopes)
    @settings(max_examples=200)
    def test_the_inputs_are_not_modified(self, previous, current):
        before = copy.deepcopy(previous), copy.deepcopy(current)
        merge_exit_scopes(previous, current)
        assert (previous, current) == before

    @given(previous=maybe_scopes, current=maybe_scopes)
    @settings(max_examples=200)
    def test_editing_a_source_afterwards_does_not_edit_the_result(self, previous, current):
        merged = merge_exit_scopes(previous, current)
        expected = copy.deepcopy(merged)
        for source in (previous, current):
            if source is not None:
                source['positions'].append({'entry_bar_ts': 'edited', 'proposal_id': -1})
                for captured in list(source['openings'].values()) + source['positions']:
                    captured['proposal_id'] = -1
                source['openings']['edited'] = {'entry_bar_ts': 'edited', 'proposal_id': -1}
        assert merged == expected
