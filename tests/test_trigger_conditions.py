"""The condition language of triggers (trader/triggers/conditions.py): what it accepts, what it says of the rest,
and that it finds a match exactly when a search of every combination does."""

import itertools
import math

import pytest
from hypothesis import given, settings, strategies as st

from trader.triggers.conditions import (BadCondition, Join, Leaf, Occurrence, find, is_asked_for, leaves, level_reached, longest_window,
                                        next_due, parse, seconds)

A, B, C = {'signal': 'a'}, {'signal': 'b'}, {'order': 'filled'}


# ── the document ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize('stated, value', [(90, 90), ('90', 90), ('90s', 90), ('10m', 600), ('1.5h', 5400), ('1d', 86400)])
def test_a_duration(stated, value):
    assert seconds(stated) == value


@pytest.mark.parametrize('stated', [0, '0m', -5, 'soon', '', None, True, '10 minutes', math.inf])
def test_what_is_no_duration(stated):
    with pytest.raises(BadCondition, match='90s'):
        seconds(stated)


@pytest.mark.parametrize('document, kind, subject, test, level', [
    ({'price': 'AAPL', 'above': 200}, 'price', 'AAPL', 'above', 200), ({'price': 'EURUSD', 'moves_pct': 0.5, 'sec_type': 'CASH'}, 'price', 'EURUSD', 'moves_pct', 0.5),
    ({'signal': 'any'}, 'signal', '*', '', 0), ({'signal': 'orb_*', 'action': 'buy'}, 'signal', 'orb_*', '', 0),
    ({'order': 'Filled', 'symbol': 'F'}, 'order', 'filled', '', 0), ({'position': 'ANY', 'loses_pct': 5}, 'position', 'any', 'loses_pct', 5)])
def test_a_leaf(document, kind, subject, test, level):
    leaf = parse(document)
    assert (leaf.kind, leaf.subject, leaf.test, leaf.level) == (kind, subject, test, level)


def test_joins_nest_and_number_their_leaves():
    tree = parse({'then': [{'any': [A, B]}, {'count': C, 'times': 3, 'within': '5m'}], 'within': '1h', 'same_symbol': False})
    assert [leaf.index for leaf in leaves(tree)] == [0, 1, 2] and longest_window(tree) == 3900 and tree.same_symbol is False


@pytest.mark.parametrize('document, says', [
    ('AAPL > 200', 'is an object like'), ({}, 'state one of "any"'), ({'price': 'AAPL'}, 'state one of "above", "below", "moves_pct"'),
    ({'price': 'AAPL', 'above': 200, 'below': 100}, 'not above and below'), ({'price': 'AAPL', 'above': '200'}, 'a number above 0'),
    ({'price': 'AAPL', 'above': math.nan}, 'a number above 0'), ({'price': 'AAPL', 'above': True}, 'a number above 0'), ({'price': '', 'above': 1}, 'names nothing'),
    ({'price': 'AAPL', 'above': 200, 'for': '5m'}, "'for' is not understood beside \"price\""), ({'signal': 'a', 'action': 'HOLD'}, 'BUY or SELL'),
    ({'order': 'gone'}, 'filled, cancelled, rejected or any'), ({'all': [A, B]}, 'needs a "within"'), ({'all': [A], 'within': 5}, 'two conditions or more'),
    ({'any': [A, B], 'within': 5}, "'within' is not understood beside \"any\""), ({'count': A, 'within': 5}, 'whole number from 2'),
    ({'count': A, 'times': 1, 'within': 5}, 'whole number from 2'), ({'after': A, 'within': 5}, 'needs an "unless"'),
    ({'after': {'all': [A, B], 'within': 5}, 'unless': C, 'within': 5}, 'one thing that happens'), ({'all': [A, B], 'within': '8d'}, 'at most 7d'),
    ({'count': {'then': [A, B], 'within': 5}, 'times': 2, 'within': 9}, 'of one thing that happens'),
    ({'all': [{'price': 'AAPL', 'above': 1}, {'price': 'MSFT', 'above': 1}], 'within': 5}, 'AAPL and MSFT are different instruments'),
    ({'any': [A] * 21}, 'at most 20'), ({'all': [A, B], 'within': 5, 'same_symbol': 'no'}, 'true or false')])
def test_a_document_that_is_no_condition_is_told_why(document, says):
    with pytest.raises(BadCondition) as refused:
        parse(document)
    assert says in str(refused.value)


# ── a match ──────────────────────────────────────────────────────────────────

def _happened(*events):
    """``(leaf, at[, conid])`` each, numbered in order."""
    return [Occurrence(number, event[0], event[1], *event[2:]) for number, event in enumerate(events, 1)]


def _used(document, *events, now=10_000.0):
    match = find(parse(document), _happened(*events), now)
    return None if match is None else match.used


@pytest.mark.parametrize('document, events, used', [
    (A, [(0, 1), (0, 2)], (2,)), ({'any': [A, B]}, [(1, 1)], (1,)),
    ({'all': [A, B], 'within': 10}, [(1, 1), (0, 11)], (1, 2)), ({'all': [A, B], 'within': 10}, [(1, 1), (0, 12)], None),
    ({'then': [A, B], 'within': 10}, [(0, 1), (1, 5)], (1, 2)), ({'then': [A, B], 'within': 10}, [(1, 1), (0, 5)], None),
    ({'then': [A, B], 'within': 10}, [(0, 1), (0, 20), (1, 25)], (2, 3)),
    ({'count': A, 'times': 3, 'within': 10}, [(0, 1), (0, 5), (0, 12), (0, 14)], (2, 3, 4)),
    ({'all': [A, B], 'within': 10}, [(0, 1, 7), (1, 2, 8)], None), ({'all': [A, B], 'within': 10, 'same_symbol': False}, [(0, 1, 7), (1, 2, 8)], (1, 2)),
    # The newest b belongs to a pair that is too far apart, an older one does not.
    ({'then': [{'all': [A, B], 'within': 100}, C], 'within': 20}, [(0, 0), (0, 50), (1, 51), (2, 60)], (2, 3, 4))])
def test_what_a_join_takes(document, events, used):
    assert _used(document, *events) == used


def test_what_does_not_happen_is_noticed_when_its_time_is_over():
    document = {'after': A, 'unless': B, 'within': 60}
    tree, happened = parse(document), _happened((0, 100))
    assert find(tree, happened, 159.9) is None and next_due(tree, happened, 120) == 160
    assert find(tree, happened, 160).used == (1,) and next_due(tree, happened, 160) is None
    assert _used(document, (0, 100), (1, 160)) is None and _used(document, (0, 100), (1, 161)) == (1,)
    assert _used(document, (1, 99), (0, 100)) == (1 + 1,)


def test_one_event_is_not_its_own_successor():
    """A fill of `any` order and a `filled` one are asked for by two leaves: one event, one number."""
    tree = parse({'then': [{'order': 'any'}, {'order': 'filled'}], 'within': 60})
    one = [Occurrence(1, 0, 5.0), Occurrence(1, 1, 5.0)]
    assert find(tree, one, 9) is None and find(tree, one + [Occurrence(2, 0, 5.0), Occurrence(2, 1, 5.0)], 9).used == (1, 2)


# ── ... held to a search of every combination ────────────────────────────────

def _every(node, happened, now):
    """Each match there is, straight from what the words mean: ``(numbers, first moment, last moment)``."""
    if isinstance(node, Leaf):
        return [((each.number,), (each.at, each.number), (each.at, each.number)) for each in happened if each.leaf == node.index]
    if node.how == 'any':
        return [match for part in node.parts for match in _every(part, happened, now)]
    if node.same_symbol and len({each.conid for each in happened}) > 1:
        return [match for conid in {each.conid for each in happened}
                for match in _every(node, [each for each in happened if each.conid == conid], now)]
    if node.how == 'after':
        return [(used, first, (first[0] + node.within, math.inf)) for used, first, _ in _every(node.parts[0], happened, now)
                if first[0] + node.within <= now and not any(
                    first < veto <= (first[0] + node.within, math.inf) for _, veto, _ in _every(node.parts[1], happened, now))]
    parts = [_every(node.parts[0], happened, now)] * node.times if node.how == 'count' else [_every(part, happened, now) for part in node.parts]
    found = []
    for chosen in itertools.product(*parts):
        in_order = all(one[2] < other[1] for one, other in zip(chosen, chosen[1:]))
        first, last = min(each[1] for each in chosen), max(each[2] for each in chosen)
        if (in_order or node.how == 'all') and last[0] - first[0] <= node.within:
            found.append((tuple(sorted({number for each in chosen for number in each[0]})), first, last))
    return found


_LEAF = st.sampled_from([A, B, C])
_EVENT = st.one_of(_LEAF, st.builds(lambda one, two: {'any': [one, two]}, _LEAF, _LEAF))
_WITHIN, _SAME = st.integers(1, 12), st.booleans()
_DOCUMENT = st.recursive(_EVENT, lambda inner: st.one_of(
    st.builds(lambda how, parts, within, same: {how: parts, 'within': within, 'same_symbol': same},
              st.sampled_from(['all', 'then']), st.lists(inner, min_size=2, max_size=3), _WITHIN, _SAME),
    st.builds(lambda part, times, within, same: {'count': part, 'times': times, 'within': within, 'same_symbol': same},
              _EVENT, st.integers(2, 3), _WITHIN, _SAME),
    st.builds(lambda one, veto, within, same: {'after': one, 'unless': veto, 'within': within, 'same_symbol': same}, _EVENT, _EVENT, _WITHIN, _SAME)),
    max_leaves=4)


@settings(max_examples=400, deadline=None)
@given(_DOCUMENT, st.lists(st.tuples(st.integers(0, 5), st.integers(0, 4), st.integers(1, 2)), max_size=7), st.integers(0, 40))
def test_a_match_is_found_exactly_when_there_is_one_and_it_is_the_newest(document, events, later):
    tree = parse(document)
    at, happened = 0, []
    for number, (leaf, after, conid) in enumerate(events, 1):
        at += after
        if leaf < len(leaves(tree)):
            happened.append(Occurrence(number, leaf, float(at), conid))
    now = float(at + later)
    found, every = find(tree, happened, now), _every(tree, happened, now)
    assert (found is None) == (not every)
    if found is not None:
        assert (found.last, found.first) == max((last, first) for _, first, last in every)
        assert (found.used, found.first, found.last) in [(used, first, last) for used, first, last in every]


# ── an event and a level ─────────────────────────────────────────────────────

@pytest.mark.parametrize('document, event, asked', [
    ({'signal': 'orb_*'}, {'kind': 'signal', 'strategy': 'orb_gld', 'symbol': 'GLD', 'action': 'BUY'}, True), ({'signal': 'orb_*'}, {'kind': 'signal', 'strategy': 'ORB_gld'}, False),
    ({'signal': 'any', 'action': 'SELL'}, {'kind': 'signal', 'strategy': 'x', 'action': 'BUY'}, False), ({'signal': 'any'}, {'kind': 'filled', 'strategy': 'x'}, False),
    ({'order': 'any'}, {'kind': 'rejected'}, True), ({'order': 'filled'}, {'kind': 'cancelled'}, False), ({'order': 'any'}, {'kind': 'signal'}, False),
    ({'order': 'filled', 'symbol': 'f'}, {'kind': 'filled', 'symbol': 'F'}, True), ({'order': 'filled', 'strategy': 'orb_*'}, {'kind': 'filled', 'strategy': 'global'}, False),
    ({'price': 'F', 'above': 1}, {'kind': 'signal', 'symbol': 'F'}, False)])
def test_which_event_a_leaf_asks_for(document, event, asked):
    assert is_asked_for(parse(document), event) is asked


def _reached(document, *values):
    leaf, before, times = parse(document), None, []
    for value in values:
        before, happened = level_reached(leaf, before, value)
        times.append(happened)
    return times


@pytest.mark.parametrize('document, values, reached', [
    ({'price': 'F', 'above': 10}, [9, 10, 11, 9.9, 10.1], [False, True, False, False, True]), ({'price': 'F', 'above': 10}, [12, 13], [False, False]),
    ({'price': 'F', 'below': 10}, [11, 10, 9, 11, 8], [False, True, False, False, True]), ({'price': 'F', 'moves_pct': 10}, [100, 109, 91, 111, 121, 100], [False, False, False, True, False, False]),
    ({'position': 'any', 'loses_pct': 5}, [0, -4, -5.1, -6, -4, -5], [False, False, True, False, False, True]), ({'position': 'any', 'gains_pct': 5}, [0, -9, 5], [False, False, True]),
    ({'price': 'F', 'above': 10}, [9, None, math.nan, -1, 0, 10], [False, False, False, False, False, True])])
def test_a_level_is_reached_by_going_there(document, values, reached):
    assert _reached(document, *values) == reached
