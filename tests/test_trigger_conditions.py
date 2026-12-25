"""The condition language of triggers (trader/triggers/conditions.py): what it accepts, what it says of the rest,
and that it finds a match exactly when a search of every combination does."""

import itertools
import math
from dataclasses import replace

import pytest
from hypothesis import assume, given, settings, strategies as st

from trader.triggers.conditions import (Join, Leaf, Occurrence, extreme_of, find, is_asked_for, leaves, level_reached, longest_window, parse,
                                        seconds)

A, B, C = {'signal': 'a'}, {'signal': 'b'}, {'order': 'filled'}


# ── the document ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize('stated, value', [(90, 90), ('90', 90), ('90s', 90), ('10m', 600), ('1.5h', 5400), ('1d', 86400)])
def test_a_duration(stated, value):
    assert seconds(stated) == value


@pytest.mark.parametrize('stated', [0, '0m', -5, 'soon', '', None, True, '10 minutes', math.inf])
def test_what_is_no_duration(stated):
    with pytest.raises(ValueError, match='90s'):
        seconds(stated)


@pytest.mark.parametrize('document, kind, subject, test, level', [
    ({'price': 'AAPL', 'above': 200}, 'price', 'AAPL', 'above', 200), ({'price': 'EURUSD', 'moves_pct': 0.5, 'sectype': 'CASH'}, 'price', 'EURUSD', 'moves_pct', 0.5),
    ({'signal': 'any'}, 'signal', '*', '', 0), ({'signal': 'orb_*', 'action': 'buy'}, 'signal', 'orb_*', '', 0),
    ({'order': 'Filled', 'symbol': 'F'}, 'order', 'filled', '', 0), ({'position': 'ANY', 'loses_pct': 5}, 'position', 'any', 'loses_pct', 5)])
def test_a_leaf(document, kind, subject, test, level):
    leaf = parse(document)
    assert (leaf.kind, leaf.subject, leaf.test, leaf.level) == (kind, subject, test, level)



def test_the_price_of_a_cryptocurrency_can_be_watched():
    """The only market that is open over Christmas."""
    (leaf,) = leaves(parse({'price': 'BTC', 'sectype': 'CRYPTO', 'exchange': 'PAXOS', 'above': 48_000}))
    assert dict(leaf.listing) == {'sectype': 'CRYPTO', 'exchange': 'PAXOS'} and leaf.level == 48_000.0

def test_joins_nest_and_number_their_leaves():
    tree = parse({'then': [{'any': [A, B]}, {'count': C, 'times': 3, 'within': '5m'}], 'within': '1h', 'same_symbol': False})
    assert [leaf.index for leaf in leaves(tree)] == [0, 1, 2] and longest_window(tree) == 3900 and tree.same_symbol is False


@pytest.mark.parametrize('document, says', [
    ('AAPL > 200', 'is an object like'), ({}, 'state one of "any"'), ({'price': 'AAPL'}, 'state one of "above", "below", "moves_pct"'),
    ({'price': 'AAPL', 'above': 200, 'below': 100}, 'not above and below'), ({'price': 'AAPL', 'above': '200'}, 'a number above 0'),
    ({'price': 'AAPL', 'above': math.nan}, 'a number above 0'), ({'price': 'AAPL', 'above': True}, 'a number above 0'), ({'price': '', 'above': 1}, 'names nothing'),
    ({'price': 'AAPL', 'above': 200, 'volume': 5}, "'volume' is not understood beside \"price\""), ({'signal': 'a', 'action': 'HOLD'}, 'BUY or SELL'),
    ({'order': 'gone'}, 'filled, cancelled, rejected, partly_filled, or any'), ({'all': [A, B]}, 'needs a "within"'), ({'all': [A], 'within': 5}, 'two conditions or more'),
    ({'any': [A, B], 'within': 5}, "'within' is not understood beside \"any\""), ({'count': A, 'within': 5}, 'whole number from 2'),
    ({'count': A, 'times': 1, 'within': 5}, 'whole number from 2'), ({'after': A, 'within': 5}, 'needs an "unless"'),
    ({'after': {'all': [A, B], 'within': 5}, 'unless': C, 'within': 5}, 'one thing that happens'), ({'all': [A, B], 'within': '8d'}, 'at most 7d'),
    ({'count': {'then': [A, B], 'within': 5}, 'times': 2, 'within': 9}, 'of one thing that happens'),
    ({'all': [{'price': 'AAPL', 'above': 1}, {'price': 'MSFT', 'above': 1}], 'within': 5}, 'AAPL and MSFT are different instruments'),
    ({'then': [{'signal': 'a', 'symbol': 'F'}, A, {'order': 'filled', 'symbol': 'GM'}], 'within': 5}, 'F and GM are different instruments'),
    ({'all': [{'all': [A, B], 'within': 5, 'same_symbol': False}, C], 'within': 5}, 'say it here too'), ({'price': 'F', 'above': 1, 'sectype': 'OPT'}, 'the price of OPT cannot be watched'),
    ({'price': 'F', 'above': 1, 'sectype': 'CASH', 'expiration': '2027-03'}, "an \"expiration\" is a future's"), ({'price': 'ES', 'above': 1, 'sectype': 'FUT'}, 'named by its month'),
    ({'time': 'tea time'}, 'a time is "close-10m NYSE"'), ({'time': '15:50'}, 'says not where'), ({'no': A}, 'needs a "for"'), ({'no': {'time': 'every 1h'}, 'for': '2h'}, 'a time always comes'),
    ({'no': {'all': [A, B], 'within': 5}, 'for': 9}, '"no" is of one thing'), ({'no': A, 'for': '8d'}, '"for" is at most 7d'), ({'all': [{'no': A, 'for': 5}, B], 'within': 9}, '"no" stands alone'), ({'order': 'filled', 'order_id': 0}, 'the number that `orders` shows'),
    ({'on': A}, 'needs a "while"'), ({'on': A, 'while': B}, 'something that is so or not'), ({'on': A, 'while': {'price': 'F', 'moves_pct': 1}}, 'something that is so or not'),
    ({'on': {'all': [A, B], 'within': 5}, 'while': {'price': 'F', 'above': 1}}, '"on" is one thing'), ({'on': A, 'while': {'all': [{'price': 'F', 'above': 1}], 'within': 5}}, "'within' is not understood"),
    ({'price': 'F', 'moves_pct': 1, 'above': 2, 'within': 5}, 'state one of'), ({'price': 'F', 'moves_pct': 100, 'within': 5}, 'no move of a price'), ({'price': 'F', 'above': 1, 'within': 5}, 'has no "within"'), ({'price': 'F', 'falls_pct': 100}, 'no move of a price'),
    ({'then': [C, A], 'within': 5, 'same_order': True}, 'true only where all that is joined are orders'), ({'then': [C, C], 'within': 5, 'same_order': True, 'same_symbol': False}, 'orders (of one symbol'),
    ({'count': A, 'times': 2, 'within': 5, 'distinct': 'symbol'}, '"distinct" is "strategy"'), ({'count': {'price': 'F', 'above': 1}, 'times': 2, 'within': 5, 'distinct': 'strategy'}, 'of signals and orders'),
    ({'on': A, 'while': {'price': 'F', 'falls_pct': 1}}, 'something that is so or not'), ({'order': 'filled', 'order_id': '7'}, 'the number that `orders` shows'), ({'price': 'F', 'above': 1, 'multiplier': '100'}, 'name the month too'), ({'any': [A] * 21}, 'at most 12'), ({'all': [A, B], 'within': 5, 'same_symbol': 'no'}, 'true or false')])
def test_a_document_that_is_no_condition_is_told_why(document, says):
    with pytest.raises(ValueError) as refused:
        parse(document)
    assert says in str(refused.value)


def test_a_move_within_a_time_is_a_fall_or_a_rise():
    """`USDJPY moves 0.12% within 10m` was refused in the words of the JSON (an LLM on paper, 2026-12-24)."""
    of = {'price': 'USDJPY', 'sectype': 'CASH', 'within': '10m'}
    either = {'any': [{**of, 'falls_pct': 0.12}, {**of, 'rises_pct': 0.12}]}
    assert parse({**of, 'moves_pct': 0.12}) == parse(either)
    assert parse({'count': {**of, 'moves_pct': 0.12}, 'times': 2, 'within': '1h'}) == parse({'count': either, 'times': 2, 'within': '1h'})
    assert parse({'any': [{'time': '15:50 NYSE'}, {**of, 'moves_pct': 0.12}]}) == parse({'any': [{'time': '15:50 NYSE'}, either]})
    with pytest.raises(ValueError, match='something that is so or not'):
        parse({'on': {'price': 'F', 'above': 1}, 'while': {**of, 'moves_pct': 0.12}})


def test_alternatives_that_can_be_about_one_instrument_are_accepted():
    either = {'any': [{'signal': 'a', 'symbol': 'F'}, {'signal': 'a', 'symbol': 'GM'}]}
    parse({'then': [either, {'order': 'filled', 'symbol': 'F'}], 'within': '5m'})
    with pytest.raises(ValueError, match='different instruments'):
        parse({'then': [either, {'order': 'filled', 'symbol': 'T'}], 'within': '5m'})


# ── a match ──────────────────────────────────────────────────────────────────

def _happened(*events):
    """``(leaf, at[, conid])`` each, numbered as they are written, in order of their time as the book keeps them."""
    return sorted((Occurrence(number, event[1], (event[0],) if isinstance(event[0], int) else event[0], *(event[2:] or (1,)))
                   for number, event in enumerate(events, 1)), key=lambda each: each.moment)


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
    # They arrive late: what counts is when they happened.
    ({'then': [A, B], 'within': 10}, [(0, 30), (0, 5), (1, 10)], (2, 3)), ({'count': A, 'times': 2, 'within': 5}, [(0, 9), (0, 30), (0, 10)], (1, 3)),
    # ... and what completed last is found, although something older is closer together.
    ({'all': [{'any': [{'then': [A, B], 'within': 9}, C]}, {'order': 'rejected'}], 'within': 9}, [(0, 1), (2, 2), (3, 3), (1, 4)], (1, 3, 4)),
    # The newest b belongs to a pair that is too far apart, an older one does not.
    ({'then': [{'all': [A, B], 'within': 100}, C], 'within': 20}, [(0, 0), (0, 50), (1, 51), (2, 60)], (2, 3, 4))])
def test_what_a_join_takes(document, events, used):
    assert _used(document, *events) == used


def test_what_does_not_happen_is_noticed_when_its_time_is_over():
    document = {'after': A, 'unless': B, 'within': 60}
    tree, happened = parse(document), _happened((0, 100))
    assert find(tree, happened, 159.9) is None and find(tree, happened, 160).used == (1,)
    assert _used(document, (0, 100), (1, 160)) is None and _used(document, (0, 100), (1, 161)) == (1,)
    assert _used(document, (1, 99), (0, 100)) == (1 + 1,)


@pytest.mark.parametrize('document, events, now, used', [
    ({'no': A, 'for': 60}, [(0, 100)], 159, None), ({'no': A, 'for': 60}, [(0, 100)], 160, (1,)),                                      # 0 is its start
    ({'no': A, 'for': 60}, [(0, 100), (1, 150)], 900, None), ({'no': A, 'for': 60}, [(0, 100), (1, 150), (0, 150)], 210, (3,)),        # the book sets a start anew when it came
    ({'no': {'any': [A, B]}, 'for': 60}, [(0, 100), (2, 150)], 900, None),
    ({'on': A, 'while': {'price': 'F', 'above': 9}}, [((0, 1), 5)], 9, (1,)), ({'on': A, 'while': {'price': 'F', 'above': 9}}, [((0,), 5)], 9, None),
    ({'on': A, 'while': {'all': [{'price': 'F', 'above': 9}, {'price': 'GM', 'below': 3}]}}, [((0, 1), 5), ((0, 1, 2), 6), ((0, 2), 7)], 9, (2,)),
    ({'any': [{'no': A, 'for': 5}, B]}, [(0, 1), (2, 8)], 9, (2,))])
def test_a_silence_and_what_has_to_be_so(document, events, now, used):
    assert _used(document, *events, now=float(now)) == used


def test_what_nobody_knew_is_said_and_does_not_stand_in_the_way():
    tree = parse({'on': A, 'while': {'any': [{'price': 'F', 'above': 9}, {'price': 'GM', 'below': 3}]}})
    assert find(tree, _happened(((0, ~1), 5)), 9).absent == ((5, 5, (1,)),) and find(tree, _happened(((0, ~1, 2), 5)), 9).absent == ()
    assert find(parse({'on': A, 'while': {'all': [{'price': 'F', 'above': 9}, {'price': 'GM', 'below': 3}]}}), _happened(((0, ~1), 5)), 9) is None


def test_a_time_is_about_every_instrument():
    """`any price and the close, within an hour`: a time that was of no instrument was never with one."""
    tree = parse({'all': [A, {'time': 'close-10m NYSE'}], 'within': 60})
    a, close = Occurrence(1, 5.0, (0,), 7), Occurrence(2, 9.0, (1,), 0, data={'kind': 'time'})
    assert find(tree, [a, close], 99).used == (1, 2) and find(tree, [close], 99) is None


def test_what_was_used_is_not_used_again_and_still_happened():
    tree = parse({'any': [{'after': A, 'unless': B, 'within': 5}, B]})
    a, b = _happened((0, 1), ((1, 2), 3))
    spent = Occurrence(b.number, b.at, b.leaves, b.conid, spent=True)
    assert find(tree, [a, b], 3).used == (2,) and find(tree, [a, spent], 99) is None


def test_one_event_is_not_its_own_successor():
    """A fill is an order's end and a fill: one event for two leaves."""
    tree = parse({'then': [{'order': 'any'}, {'order': 'filled'}], 'within': 60})
    one = _happened(((0, 1), 5.0))
    assert find(tree, one, 9) is None and find(tree, _happened(((0, 1), 5.0), ((0, 1), 5.0)), 9).used == (1, 2)


def test_two_instruments_of_which_nothing_is_known_are_not_the_same():
    tree = parse({'all': [A, B], 'within': 60})
    def found(*instruments):
        return find(tree, [Occurrence(n, float(n), (n - 1,), *instrument) for n, instrument in enumerate(instruments, 1)], 99)
    assert found((0, ''), (0, '')) is None and found((0, 'F'), (0, 'GM')) is None and found((0, 'F'), (0, 'f')).used == (1, 2)


# ── ... held to a search of every combination ────────────────────────────────

def _so(node, leaves):
    """Is it so, or is there a way in which it could be? Every way is tried in which what nobody knew can have been."""
    unknown = [index for index in range(12) if ~index in leaves and index not in leaves]

    def holds(part, so):
        return part.index in so if isinstance(part, Leaf) else (any if part.how == 'any' else all)([holds(each, so) for each in part.parts])
    return any(holds(node, {*leaves, *chosen}) for size in range(len(unknown) + 1) for chosen in itertools.combinations(unknown, size))


def _every(node, happened, now):
    """Each match there is, straight from what the words mean: ``(numbers, first moment, last moment)``."""
    if isinstance(node, Leaf):
        return [((each.number,), each.moment, each.moment) for each in happened
                if node.index in each.leaves and not each.spent]
    if node.how == 'any':
        return [match for part in node.parts for match in _every(part, happened, now)]
    if node.how == 'on':
        return [match for match in _every(node.parts[0], happened, now) if _so(node.parts[1], next(each.leaves for each in happened if each.number == match[0][0]))]
    if node.how in ('after', 'no'):                             # what begins with a time (of no instrument) is ended by any, and a time ends all
        where = {each.number: each for each in happened}

        def ends(one, other):
            same = one.conid == other.conid and (not node.same_order or one.data.get('order_id') == other.data.get('order_id'))
            return node.how == 'no' or not node.same_symbol or not one.conid or not other.conid or same
        return [(used, first, (first[0] + node.within, math.inf)) for used, first, _ in _every(node.parts[0], happened, now)
                if first[0] + node.within <= now and not any(
                    first < veto <= (first[0] + node.within, math.inf) and ends(where[used[0]], where[by[0]])
                    for by, veto, _ in _every(node.parts[1], [replace(each, spent=False) for each in happened], now))]
    if node.same_order:
        orders = {(each.conid, each.data.get('order_id')) for each in happened if each.conid} or {(0, None)}
        return [match for order in orders for match in _every(replace(node, same_order=False), [each for each in happened if not each.conid or (each.conid, each.data.get('order_id')) == order], now)]
    if node.same_symbol and len(named := {each.conid for each in happened if each.conid}) > 1:
        return [match for conid in named for match in _every(node, [each for each in happened if each.conid in (conid, 0)], now)]            # 0: a time
    parts = [_every(node.parts[0], happened, now)] * node.times if node.how == 'count' else [_every(part, happened, now) for part in node.parts]
    found = []
    for chosen in itertools.product(*parts):
        in_order = all(one[2] < other[1] for one, other in zip(chosen, chosen[1:]))
        first, last = min(each[1] for each in chosen), max(each[2] for each in chosen)
        strategies = [next(each.data.get('strategy') for each in happened if each.number == one[0][0]) for one in chosen] if node.distinct else []
        if (in_order or node.how == 'all') and last[0] - first[0] <= node.within and len(set(strategies)) == len(strategies):
            found.append((tuple(sorted({number for each in chosen for number in each[0]})), first, last))
    return found


def _size(document):
    """Of leaves, the start of a "no" included."""
    parts = [each for name in ('any', 'all', 'then') for each in document.get(name, [])] + [document[name] for name in ('count', 'after', 'unless', 'no', 'on', 'while') if name in document]
    return sum(map(_size, parts)) + ('no' in document) if parts else 1


def _cannot_happen(document, alone=True, top=True):
    """Said again and apart from the parser: what it may refuse of the documents below."""
    if top and _size(document) > 12:
        return True
    how = next((name for name in ('any', 'all', 'then', 'count', 'after') if name in document), None)
    if how is None:                                  # one thing, a "no" or an "on"
        return 'no' in document and not alone
    parts = document[how] if isinstance(document[how], list) else [document[how], *([document['unless']] if how == 'after' else [])]

    def silent(part):
        inner = {name: list(map(silent, part[name])) for name in ('any', 'all', 'then') if name in part}
        return 'after' in part or ('any' in inner and all(inner['any'])) or ('all' in inner and any(inner['all'])) or ('then' in inner and inner['then'][-1])

    def least(part):
        """What follows a silence is a moment later than its end: a thousandth of a second here, where all else is whole ones."""
        if 'then' in part:
            return sum(map(least, part['then'])) + 0.001 * sum(map(silent, part['then'][:-1]))
        inner = {name: list(map(least, part[name])) for name in ('any', 'all') if name in part}
        return part['within'] if 'after' in part else min(inner['any']) if 'any' in inner else max(inner['all']) if 'all' in inner else 0

    def crosses(part):
        return part.get('same_symbol') is False or any(map(crosses, next((part[name] for name in ('any', 'all', 'then') if name in part), [])))
    return any(_cannot_happen(part, alone and how == 'any', top=False) for part in parts) or (document.get('same_symbol') is True and any(map(crosses, parts))) or (
        (how == 'all' and max(map(least, parts)) > document['within']) or (how == 'then' and least(document) > document['within']))


_LEAF = st.sampled_from([A, B, C])
_EVENT = st.one_of(_LEAF, st.builds(lambda one, two: {'any': [one, two]}, _LEAF, _LEAF))
_WITHIN, _SAME = st.integers(1, 12), st.booleans()
_ORDERS = st.sampled_from([C, {'order': 'cancelled'}, {'order': 'partly_filled'}])
_IS_SO = st.sampled_from([{'price': 'F', 'above': 1}, {'price': 'F', 'below': 9}, {'position': 'any', 'loses_pct': 2}])
_STATE = st.one_of(_IS_SO, st.builds(lambda how, one, two, three: {how: [one, {'any': [two, three]}]}, st.sampled_from(['any', 'all']), _IS_SO, _IS_SO, _IS_SO))
_THING = st.one_of(_EVENT, st.builds(lambda what, window: {'no': what, 'for': window}, _EVENT, _WITHIN), st.builds(lambda what, state: {'on': what, 'while': state}, _EVENT, _STATE))
_DOCUMENT = st.recursive(_THING, lambda inner: st.one_of(
    st.builds(lambda how, parts, within, same: {how: parts, 'within': within, 'same_symbol': same},
              st.sampled_from(['all', 'then']), st.lists(inner, min_size=2, max_size=3), _WITHIN, _SAME),
    st.builds(lambda part, times, within, same, distinct: {'count': part, 'times': times, 'within': within, 'same_symbol': same, **distinct},
              _EVENT, st.integers(2, 3), _WITHIN, _SAME, st.sampled_from([{}, {'distinct': 'strategy'}])),
    st.builds(lambda how, parts, within: {how: parts, 'within': within, 'same_order': True}, st.sampled_from(['all', 'then']), st.lists(_ORDERS, min_size=2, max_size=3), _WITHIN),
    st.builds(lambda one, veto, within: {'after': one, 'unless': veto, 'within': within, 'same_order': True}, _ORDERS, _ORDERS, _WITHIN),
    st.builds(lambda one, veto, within, same: {'after': one, 'unless': veto, 'within': within, 'same_symbol': same}, _EVENT, _EVENT, _WITHIN, _SAME)),
    max_leaves=5)


@settings(max_examples=400, deadline=None)
@given(_DOCUMENT, st.lists(st.tuples(st.sets(st.integers(-5, 7), min_size=1, max_size=4), st.integers(0, 15), st.integers(0, 2), st.sampled_from([False, False, False, True])),
                           max_size=7), st.integers(0, 40))
def test_a_match_is_found_exactly_when_there_is_one_and_it_is_the_newest(document, events, now):
    """Any order of arrival, events that several leaves ask for, events that are spent, times (of no instrument), and what was so, was not, or nobody knew (`~leaf`)."""
    try:
        tree = parse(document)
    except ValueError as refused:
        assert _cannot_happen(document), f'{refused}: {document}'
        assume(False)
    assert not _cannot_happen(document)
    happened = sorted((Occurrence(number, float(at), tuple(sorted(asked)), conid, spent=spent, data={'kind': 'time'} if conid == 0 else {'order_id': at % 2, 'strategy': 'xyz'[number % 3]})
                       for number, (asked, at, conid, spent) in enumerate(events, 1)), key=lambda each: each.moment)
    now = float(now)
    found, every = find(tree, happened, now), _every(tree, happened, now)
    assert (found is None) == (not every)
    if found is not None:
        assert (found.last, found.first) == max((last, first) for _, first, last in every)
        assert (found.used, found.first, found.last) in [(used, first, last) for used, first, last in every]


# ── an event and a level ─────────────────────────────────────────────────────

@pytest.mark.parametrize('document, event, asked', [
    ({'signal': 'orb_*'}, {'kind': 'signal', 'strategy': 'orb_gld', 'symbol': 'GLD', 'action': 'BUY'}, True), ({'signal': 'orb_*'}, {'kind': 'signal', 'strategy': 'ORB_gld'}, False),
    ({'signal': 'any', 'action': 'SELL'}, {'kind': 'signal', 'strategy': 'x', 'action': 'BUY'}, False), ({'signal': 'any'}, {'kind': 'filled', 'strategy': 'x'}, False),
    ({'order': 'any'}, {'kind': 'rejected'}, True), ({'order': 'any'}, {'kind': 'partly_filled'}, False), ({'order': 'filled'}, {'kind': 'partly_filled'}, False), ({'order': 'partly_filled'}, {'kind': 'partly_filled'}, True), ({'order': 'filled'}, {'kind': 'cancelled'}, False), ({'order': 'any'}, {'kind': 'signal'}, False),
    ({'order': 'filled', 'order_id': 7}, {'kind': 'filled', 'order_id': 7}, True), ({'order': 'filled', 'order_id': 7}, {'kind': 'filled', 'order_id': 8}, False),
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
    ({'price': 'F', 'moves_pct': 10}, [100, 90], [False, True]), ({'price': 'F', 'below': 10}, [11, 10, 9, 11, 8], [False, True, False, False, True]), ({'price': 'F', 'moves_pct': 10}, [100, 109, 91, 111, 121, 100], [False, False, False, True, False, False]),
    ({'position': 'any', 'loses_pct': 5}, [0, -4, -5.1, -6, -4, -5], [False, False, True, False, False, True]), ({'position': 'any', 'gains_pct': 5}, [0, -9, 5], [False, False, True]),
    ({'price': 'F', 'above': 10}, [9, None, math.nan, -1, 0, 10], [False, False, False, False, False, True])])
def test_a_level_is_reached_by_going_there(document, values, reached):
    assert _reached(document, *values) == reached


@pytest.mark.parametrize('document, says', [
    ({'all': [{'after': A, 'unless': B, 'within': '10m'}, C], 'within': '1s'}, 'takes 600 s at least'),
    ({'then': [{'after': A, 'unless': B, 'within': 60, 'same_symbol': False}, C], 'within': '1h'}, 'say it here too'),
    ({'then': [{'after': A, 'unless': B, 'within': 5}, {'after': C, 'unless': B, 'within': 5}], 'within': 7}, 'takes 10 s at least')])
def test_a_join_that_nothing_can_complete_is_refused(document, says):
    with pytest.raises(ValueError, match=says):
        parse(document)


def test_two_months_of_one_future_are_two_instruments():
    """ES in March and ES in June have one name, and only the contracts tell them apart."""
    from trader.triggers.conditions import check_instruments
    march, june = ({'price': 'ES', 'above': 1, 'sectype': 'FUT', 'expiration': month} for month in ('2027-03', '2027-06'))
    tree = parse({'then': [march, june], 'within': 60})
    with pytest.raises(ValueError, match='these prices are of two'):
        check_instruments(tree, {0: 11, 1: 12})
    check_instruments(tree, {0: 11, 1: 11})
    check_instruments(parse({'then': [march, june], 'within': 60, 'same_symbol': False}), {0: 11, 1: 12})
    check_instruments(parse({'then': [{'any': [march, june]}, june], 'within': 60}), {0: 11, 1: 12, 2: 12})
    neither = parse({'then': [{'any': [march, {'signal': 'a', 'symbol': 'GM'}]}, {'any': [june, {'signal': 'a', 'symbol': 'F'}]}], 'within': 60})
    with pytest.raises(ValueError, match='these prices are of two'):                  # ES and GM, ES and F, GM and ES, GM and F: none is one instrument
        check_instruments(neither, {0: 11, 2: 12})


@pytest.mark.parametrize('text', ['9' * 350 + 's', '0', '-1s', '1w', 'nan'])
def test_a_duration_that_is_none(text):
    from trader.triggers.conditions import seconds
    with pytest.raises(ValueError):
        seconds(text)


@pytest.mark.parametrize('document, values, reached', [
    ({'price': 'F', 'falls_pct': 2}, [100, 105, 103, 102.9, 102, 100.8], [False, False, False, True, False, True]),                 # from its highest, and then from where it was told
    ({'price': 'F', 'rises_pct': 1}, [100, 98, 97, 97.5, 97.97, 98.9, 98.95], [False, False, False, False, True, False, True]), ({'price': 'F', 'falls_pct': 1}, [100, 101, 102], [False] * 3)])
def test_a_fall_counts_from_the_highest_and_a_rise_from_the_lowest(document, values, reached):
    assert _reached(document, *values) == reached


@settings(max_examples=300, deadline=None)
@given(st.sampled_from(['falls_pct', 'rises_pct']), st.integers(1, 20), st.lists(st.tuples(st.integers(0, 6), st.integers(1, 12)), min_size=1, max_size=25))
def test_the_extreme_of_a_time_is_that_of_all_its_prices(test, within, steps):
    leaf, window, seen, now = parse({'price': 'F', test: 1, 'within': within}), [], [], 0.0
    for pause, price in steps:
        now += pause
        seen.append((now, float(price)))
        assert extreme_of(leaf, window, now, float(price)) == (max if test == 'falls_pct' else min)(value for at, value in seen if at >= now - within)


def test_what_has_to_be_so_may_be_of_several_instruments():
    """`while SPY is above 700 and VIX below 25` was refused as a join of two, and what the refusal asked for was refused as well."""
    from trader.triggers.conditions import check_instruments
    tree = parse({'on': A, 'while': {'all': [{'price': 'SPY', 'above': 700}, {'price': 'VIX', 'below': 25, 'sectype': 'IND'}]}})
    check_instruments(tree, {1: 10, 2: 11})


def test_a_pair_with_a_slash_is_the_pair():
    price, order = parse({'price': 'EUR/GBP', 'above': 1, 'sectype': 'CASH'}), parse({'order': 'filled', 'symbol': 'eur/gbp'})
    assert price.subject == 'EURGBP' and order.symbol == 'eurgbp' and is_asked_for(order, {'kind': 'filled', 'symbol': 'EURGBP'})


def test_the_most_that_a_condition_can_have():
    three = {'on': {'any': [A, B]}, 'while': {'any': [{'price': 'F', 'above': 1}, {'price': 'F', 'below': 9}]}}
    assert len(leaves(parse({'any': [three] * 3}))) == 12
    with pytest.raises(ValueError, match='at most 12'):
        parse({'any': [three, three, three, A]})


def test_what_begins_with_a_time_is_ended_by_any_instrument_inside_a_join_about_one_as_well():
    """`signal a and (every minute, and no fill within 10 s)`: the fill of GM did not count, for the signal was of F."""
    document = {'all': [{'signal': 'a'}, {'after': {'time': 'every 1m'}, 'unless': {'order': 'filled'}, 'within': 10}], 'within': 20}
    tree = parse(document)
    signal, minute = Occurrence(1, 55.0, (0,), 1, 'F'), Occurrence(2, 60.0, (1,), data={'kind': 'time'})
    assert find(tree, [signal, minute], 75.0).used == (1, 2)
    for conid, symbol in ((2, 'GM'), (1, 'F')):
        assert find(tree, [signal, minute, Occurrence(3, 65.0, (2,), conid, symbol)], 75.0) is None
