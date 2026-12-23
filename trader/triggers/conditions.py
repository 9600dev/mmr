"""When does a trigger fire? The condition language, pure: no I/O and no clock.

A condition is a JSON document. Its LEAVES are things that happen:

    {"price": "AAPL", "above": 200}            the price goes to 200 or higher ("below" as well)
    {"price": "AAPL", "moves_pct": 3}          3% either way from where it was
    {"signal": "orb_*", "action": "BUY"}       a strategy emits a signal ("any": every strategy)
    {"order": "filled", "symbol": "AAPL"}      filled | cancelled | rejected | any
    {"position": "any", "loses_pct": 5}        a holding loses (or "gains_pct") 5% on the day

and its JOINS say how they belong together:

    {"any": [A, B]}                            either
    {"all": [A, B], "within": "10m"}           both, in any order, no further apart than 10 minutes
    {"then": [A, B], "within": "30m"}          A, and B after it
    {"count": A, "times": 3, "within": "10m"}  three of them
    {"after": A, "unless": B, "within": "5m"}  A, and 5 minutes without B

``all``, ``then``, ``count`` and ``unless`` join things about ONE instrument, unless the join
says ``"same_symbol": false``. What a match used is spent: it takes no part in a second one.

``parse`` turns the document into a tree or says what is wrong with it; ``find`` looks for a
match among what has happened. Both are deterministic, so what a trigger would have done can be
replayed (``tests/test_trigger_conditions.py`` holds ``find`` to a search of every combination).
"""

from __future__ import annotations

import bisect
import fnmatch
import itertools
import math
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

MAX_LEAVES = 20
MAX_WINDOW_S = 7 * 86400.0
_UNITS = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}

PRICE, SIGNAL, ORDER, POSITION = 'price', 'signal', 'order', 'position'
JOINS = ('any', 'all', 'then', 'count', 'after')
ORDER_EVENTS = ('filled', 'cancelled', 'rejected')


class BadCondition(ValueError):
    """The document is not a condition; the text says where and what would be."""


@dataclass(frozen=True)
class Leaf:
    index: int
    kind: str
    subject: str                 # a symbol, a strategy pattern, an order event, a holding
    test: str = ''               # above | below | moves_pct | loses_pct | gains_pct
    level: float = 0.0
    symbol: str = ''             # '' = every instrument (a signal, an order)
    action: str = ''
    strategy: str = ''
    listing: Tuple[Tuple[str, str], ...] = ()        # exchange / currency / sec_type / expiration of a price

    @property
    def names_an_instrument(self) -> str:
        return self.subject if self.kind in (PRICE, POSITION) and self.subject != 'any' else self.symbol


@dataclass(frozen=True)
class Join:
    how: str
    parts: Tuple[Any, ...]
    within: float = 0.0
    times: int = 0
    same_symbol: bool = True


@dataclass(frozen=True)
class Occurrence:
    """Something that happened, for one leaf that asked for it. ``number`` is the event's: two leaves
    that ask for the same event have two occurrences of one number."""
    number: int
    leaf: int
    at: float                    # epoch seconds
    conid: int = 0
    data: Dict[str, Any] = field(default_factory=dict, compare=False, hash=False)

    @property
    def moment(self) -> Tuple[float, float]:
        return self.at, self.number


@dataclass(frozen=True)
class Match:
    used: Tuple[int, ...]        # the numbers of the events, in order
    first: Tuple[float, float]   # the moment it began and the moment it was complete: (time, number)
    last: Tuple[float, float]


# ── reading the document ─────────────────────────────────────────────────────

def seconds(value: Any, what: str = 'a duration') -> float:
    """``90``, ``"90s"``, ``"10m"``, ``"2h"``, ``"1d"``."""
    found = None if isinstance(value, bool) else re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*', str(value))
    result = float(found[1]) * _UNITS.get(found[2] or 's', 1) if found else 0.0
    if not result > 0:
        raise BadCondition(f'{what} is a number of seconds or like "90s", "10m", "2h", "1d"; not {value!r}')
    return result


def _number(document: dict, name: str) -> float:
    value = document[name]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise BadCondition(f'"{name}" is a number above 0, not {value!r}')
    return float(value)


def _text(document: dict, name: str) -> str:
    value = document.get(name, '')
    if not isinstance(value, str):
        raise BadCondition(f'"{name}" is a text, not {value!r}')
    return value.strip()


def _only(document: dict, *allowed: str) -> None:
    unknown = sorted(set(document) - set(allowed))
    if unknown:
        raise BadCondition(f'{", ".join(map(repr, unknown))} is not understood beside "{allowed[0]}"; allowed: '
                           + ', '.join(f'"{name}"' for name in allowed))


def _one_of(document: dict, *names: str) -> str:
    stated = [name for name in names if name in document]
    if len(stated) != 1:
        raise BadCondition('state one of ' + ', '.join(f'"{name}"' for name in names)
                           + (f', not {" and ".join(stated)}' if stated else f' in {document!r}'))
    return stated[0]


def _action(document: dict) -> str:
    action = _text(document, 'action').upper()
    if action not in ('', 'BUY', 'SELL'):
        raise BadCondition(f'"action" is BUY or SELL, not {document["action"]!r}')
    return action


def _leaf(document: dict, kind: str, index: int) -> Leaf:
    subject = _text(document, kind)
    if not subject:
        raise BadCondition(f'"{kind}" names nothing')
    if kind == PRICE:
        _only(document, PRICE, 'above', 'below', 'moves_pct', 'exchange', 'currency', 'sec_type', 'expiration')
        test = _one_of(document, 'above', 'below', 'moves_pct')
        listing = tuple((name, _text(document, name)) for name in ('exchange', 'currency', 'sec_type', 'expiration')
                        if _text(document, name))
        return Leaf(index, kind, subject, test, _number(document, test), listing=listing)
    if kind == POSITION:
        _only(document, POSITION, 'loses_pct', 'gains_pct')
        test = _one_of(document, 'loses_pct', 'gains_pct')
        return Leaf(index, kind, 'any' if subject.lower() == 'any' else subject, test, _number(document, test))
    if kind == SIGNAL:
        _only(document, SIGNAL, 'symbol', 'action')
        return Leaf(index, kind, '*' if subject.lower() == 'any' else subject, symbol=_text(document, 'symbol'), action=_action(document))
    _only(document, ORDER, 'symbol', 'action', 'strategy')
    if subject.lower() not in (*ORDER_EVENTS, 'any'):
        raise BadCondition(f'"order" is {", ".join(ORDER_EVENTS)} or any, not {subject!r}')
    return Leaf(index, kind, subject.lower(), symbol=_text(document, 'symbol'), action=_action(document),
                strategy=_text(document, 'strategy'))


def parse(document: Any) -> Any:
    """The tree of a condition: a ``Leaf`` or a ``Join``. ``BadCondition`` otherwise."""
    count = [0]

    def read(node: Any) -> Any:
        if not isinstance(node, dict):
            raise BadCondition(f'a condition is an object like {{"price": "AAPL", "above": 200}}, not {node!r}')
        how = _one_of(node, *JOINS, PRICE, SIGNAL, ORDER, POSITION)
        if how not in JOINS:
            count[0] += 1
            if count[0] > MAX_LEAVES:
                raise BadCondition(f'a condition has at most {MAX_LEAVES} things to look for')
            return _leaf(node, how, count[0] - 1)
        if how == 'any':
            _only(node, 'any')
        elif how in ('all', 'then'):
            _only(node, how, 'within', 'same_symbol')
        elif how == 'count':
            _only(node, 'count', 'times', 'within', 'same_symbol')
        else:
            _only(node, 'after', 'unless', 'within', 'same_symbol')
        parts = node[how]
        if how in ('any', 'all', 'then'):
            if not isinstance(parts, list) or len(parts) < 2:
                raise BadCondition(f'"{how}" is a list of two conditions or more')
            parts = tuple(map(read, parts))
        elif how == 'count':
            parts = (read(parts),)
            if not _is_an_event(parts[0]):
                raise BadCondition('"count" is of one thing that happens, or of an "any" of them')
        else:
            if 'unless' not in node:
                raise BadCondition('"after" needs an "unless": what must not happen in the time "within"')
            parts = (read(parts), read(node['unless']))
            if any(not _is_an_event(part) for part in parts):
                raise BadCondition('"after" and "unless" are each one thing that happens, or an "any" of them')
        if how == 'any':
            return Join('any', parts)
        if 'within' not in node:
            raise BadCondition(f'"{how}" needs a "within": how far apart it may be, like "10m"')
        within = seconds(node['within'], '"within"')
        if within > MAX_WINDOW_S:
            raise BadCondition('"within" is at most 7d')
        same = node.get('same_symbol', True)
        if not isinstance(same, bool):
            raise BadCondition(f'"same_symbol" is true or false, not {same!r}')
        times = 0
        if how == 'count':
            times = node.get('times')
            if isinstance(times, bool) or not isinstance(times, int) or not 2 <= times <= 1000:
                raise BadCondition(f'"times" is a whole number from 2 to 1000, not {times!r}')
        join = Join(how, parts, within, times, same)
        named = sorted({leaf.names_an_instrument.upper() for leaf in leaves(join)} - {''})
        if same and len(named) > 1 and how != 'count' and all(leaf.names_an_instrument for leaf in leaves(join)):
            raise BadCondition(f'{" and ".join(named)} are different instruments, and "{how}" joins things about one: '
                               'state "same_symbol": false')
        return join

    return read(document)


def _is_an_event(node: Any) -> bool:
    return isinstance(node, Leaf) or (node.how == 'any' and all(map(_is_an_event, node.parts)))


def leaves(node: Any) -> List[Leaf]:
    return [node] if isinstance(node, Leaf) else [leaf for part in node.parts for leaf in leaves(part)]


def longest_window(node: Any) -> float:
    """How long an occurrence can still matter."""
    if isinstance(node, Leaf):
        return 0.0
    inner = max(map(longest_window, node.parts))
    return inner if node.how == 'any' else node.within + inner


# ── looking for a match ──────────────────────────────────────────────────────

def find(node: Any, happened: Sequence[Occurrence], now: float) -> Optional[Match]:
    """The match of the condition that ended last (of those, the one that started last) among what
    ``happened``, which is in order of ``number``; None when there is none."""
    return max(_matches(node, happened, now), key=lambda match: (match.last, match.first), default=None)


def _tightest(matches: Iterable[Match]) -> List[Match]:
    """In order of their end, and for each end the one that started last: whatever a longer one could
    take part in, this one can."""
    best: Dict[Tuple[float, float], Match] = {}
    for match in matches:
        kept = best.get(match.last)
        if kept is None or match.first > kept.first:
            best[match.last] = match
    return [best[last] for last in sorted(best)]


def _matches(node: Any, happened: Sequence[Occurrence], now: float) -> List[Match]:
    if isinstance(node, Leaf):
        return [Match((each.number,), each.moment, each.moment) for each in happened if each.leaf == node.index]
    if node.how == 'any':
        return _tightest(match for part in node.parts for match in _matches(part, happened, now))
    by_instrument: Dict[int, List[Occurrence]] = {}
    for each in happened:
        by_instrument.setdefault(each.conid if node.same_symbol else 0, []).append(each)
    join = {'all': _all_of, 'then': _one_after_the_other, 'count': _so_many, 'after': _nothing_followed}[node.how]
    return _tightest(match for group in by_instrument.values() for match in join(node, group, now)
                     if node.how == 'after' or match.last[0] - match.first[0] <= node.within)


def _newest_start(matches: Sequence[Match]) -> List[Match]:
    """At each place of ``matches`` (in order of their end): the one that started last up to there."""
    return list(itertools.accumulate(matches, lambda best, match: match if match.first >= best.first else best))


def _all_of(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    parts = [_matches(part, happened, now) for part in node.parts]
    ends = [[match.last for match in part] for part in parts]
    newest = [_newest_start(part) for part in parts]
    for last in sorted({end for each in ends for end in each}):
        places = [bisect.bisect_right(each, last) for each in ends]
        if all(places):
            yield _together([part[place - 1] for part, place in zip(newest, places)])


def _one_after_the_other(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    chains = _matches(node.parts[0], happened, now)
    for part in node.parts[1:]:
        ends, newest, longer = [chain.last for chain in chains], _newest_start(chains), []
        for match in _matches(part, happened, now):
            place = bisect.bisect_left(ends, match.first)
            if place:
                longer.append(_together([newest[place - 1], match]))
        chains = _tightest(longer)
    return chains


def _so_many(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    events = _matches(node.parts[0], happened, now)
    return (_together(events[end - node.times:end]) for end in range(node.times, len(events) + 1))


def _nothing_followed(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    first, veto = ({leaf.index for leaf in leaves(part)} for part in node.parts)
    vetoes = [each.moment for each in happened if each.leaf in veto]
    for each in happened:
        due = (each.at + node.within, math.inf)
        if each.leaf in first and due[0] <= now and not any(each.moment < moment <= due for moment in vetoes):
            yield Match((each.number,), each.moment, due)


def _together(matches: Sequence[Match]) -> Match:
    return Match(tuple(sorted({number for match in matches for number in match.used})),
                 min(match.first for match in matches), max(match.last for match in matches))


def next_due(node: Any, happened: Sequence[Occurrence], now: float) -> Optional[float]:
    """The next moment at which the passing of time alone can complete a match."""
    if isinstance(node, Leaf):
        return None
    dues = [next_due(part, happened, now) for part in node.parts]
    if node.how == 'after':
        first = {leaf.index for leaf in leaves(node.parts[0])}
        dues += [each.at + node.within for each in happened if each.leaf in first and each.at + node.within > now]
    return min((due for due in dues if due is not None), default=None)


def waits_for_nothing(node: Any) -> bool:
    """Can the passing of time alone complete it (an ``after`` ... ``unless``)?"""
    return isinstance(node, Join) and (node.how == 'after' or any(map(waits_for_nothing, node.parts)))


# ── what an event is to a leaf ───────────────────────────────────────────────

def is_asked_for(leaf: Leaf, event: Dict[str, Any]) -> bool:
    """Is this recorded event (``kind``, ``strategy``, ``symbol``, ``action``) what the leaf looks for?"""
    if leaf.symbol and leaf.symbol.upper() != str(event.get('symbol') or '').upper():
        return False
    if leaf.action and leaf.action != str(event.get('action') or '').upper():
        return False
    strategy = str(event.get('strategy') or '')
    if leaf.kind == SIGNAL:
        return event.get('kind') == SIGNAL and fnmatch.fnmatchcase(strategy, leaf.subject)
    return (leaf.kind == ORDER and event.get('kind') in ORDER_EVENTS and leaf.subject in ('any', event['kind'])
            and (not leaf.strategy or fnmatch.fnmatchcase(strategy, leaf.strategy)))


def level_reached(leaf: Leaf, before: Optional[float], value: Optional[float]) -> Tuple[Optional[float], bool]:
    """``(what to remember, did it happen)`` for a leaf that watches a number. The first value is where it
    starts from and is no event: a price that is above the level already has not gone there."""
    if value is None or not math.isfinite(value):
        return before, False
    if leaf.kind == PRICE and value <= 0:
        return before, False
    if before is None:
        return value, False
    if leaf.test == 'moves_pct':
        moved = abs(value / before - 1) * 100 >= leaf.level
        return (value, True) if moved else (before, False)
    return value, is_there(leaf, value) and not is_there(leaf, before)


def is_there(leaf: Leaf, value: Optional[float]) -> Optional[bool]:
    """Is the number at the level the leaf watches, or past it? None: there is no number. (A move has no level.)"""
    if value is None:
        return None
    if leaf.test in ('above', 'below'):
        return value >= leaf.level if leaf.test == 'above' else value <= leaf.level
    # The day's result of a holding in percent: a loss of 5 is -5.
    return leaf.test in ('loses_pct', 'gains_pct') and (-value if leaf.test == 'loses_pct' else value) >= leaf.level
