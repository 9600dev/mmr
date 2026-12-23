"""When does a trigger fire? The condition language, pure: no I/O and no clock.

A condition is a JSON document. Its LEAVES are things that happen:

    {"price": "AAPL", "above": 200}            the price goes to 200 or higher ("below" as well)
    {"price": "AAPL", "moves_pct": 3}          3% either way from where it was
    {"signal": "orb_*", "action": "BUY"}       a strategy emits a signal ("any": every strategy)
    {"order": "filled", "symbol": "AAPL"}      filled | cancelled | rejected | any (an end), or partly_filled
    {"position": "any", "loses_pct": 5}        a holding loses (or "gains_pct") 5% on the day

and its JOINS say how they belong together:

    {"any": [A, B]}                            either
    {"all": [A, B], "within": "10m"}           both, in any order, no further apart than 10 minutes
    {"then": [A, B], "within": "30m"}          A, and B after it
    {"count": A, "times": 3, "within": "10m"}  three of them
    {"after": A, "unless": B, "within": "5m"}  A, and 5 minutes without B

``all``, ``then``, ``count`` and ``unless`` join things about ONE instrument, unless the join
says ``"same_symbol": false``. What a match used is spent: it takes no part in a second one, but
it did happen, and still stands against an ``unless``.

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
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

MAX_LEAVES = 12
MAX_TIMES = 50
MAX_WINDOW_S = 7 * 86400.0
_UNITS = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}

PRICE, SIGNAL, ORDER, POSITION = 'price', 'signal', 'order', 'position'
JOINS = ('any', 'all', 'then', 'count', 'after')
ORDER_ENDS = ('filled', 'cancelled', 'rejected')
ORDER_EVENTS = (*ORDER_ENDS, 'partly_filled')
# What a price can be watched of: a contract that a symbol names, with a month for a future.
PRICED = ('STK', 'FUT', 'CASH', 'IND', 'CMDTY')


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
    listing: Tuple[Tuple[str, str], ...] = ()        # exchange / currency / sectype / expiration of a price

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
    """Something that happened, and the leaves that asked for it."""
    number: int
    at: float                    # epoch seconds
    leaves: Tuple[int, ...]
    conid: int = 0
    symbol: str = ''
    spent: bool = False          # a match used it
    data: Dict[str, Any] = field(default_factory=dict, compare=False, hash=False)

    @property
    def moment(self) -> Tuple[float, float]:
        return self.at, self.number

    @property
    def instrument(self) -> Any:
        """What "the same instrument" compares: the conId, else the symbol; nothing known is like nothing else."""
        return self.conid or self.symbol.upper() or ('unknown', self.number)


@dataclass(frozen=True)
class Match:
    used: Tuple[int, ...]        # the numbers of the events, in order
    first: Tuple[float, float]   # the moment it began and the moment it was complete: (time, number)
    last: Tuple[float, float]
    absent: Tuple[Tuple[float, float, Tuple[int, ...]], ...] = ()       # from when to when nothing came that these leaves ask for


# ── reading the document ─────────────────────────────────────────────────────

def seconds(value: Any, what: str = 'a duration') -> float:
    """``90``, ``"90s"``, ``"10m"``, ``"2h"``, ``"1d"``."""
    found = None if isinstance(value, bool) else re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*', str(value))
    result = float(found[1]) * _UNITS.get(found[2] or 's', 1) if found else 0.0
    if not 0 < result < math.inf:
        raise ValueError(f'{what} is a number of seconds or like "90s", "10m", "2h", "1d"; not {value!r}')
    return result


def _number(document: dict, name: str) -> float:
    value = document[name]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f'"{name}" is a number above 0, not {value!r}')
    return float(value)


def _text(document: dict, name: str) -> str:
    value = document.get(name, '')
    if not isinstance(value, str):
        raise ValueError(f'"{name}" is a text, not {value!r}')
    return value.strip()


def _only(document: dict, *allowed: str) -> None:
    unknown = sorted(set(document) - set(allowed))
    if unknown:
        raise ValueError(f'{", ".join(map(repr, unknown))} is not understood beside "{allowed[0]}"; allowed: '
                           + ', '.join(f'"{name}"' for name in allowed))


def _one_of(document: dict, *names: str) -> str:
    stated = [name for name in names if name in document]
    if len(stated) != 1:
        raise ValueError('state one of ' + ', '.join(f'"{name}"' for name in names)
                           + (f', not {" and ".join(stated)}' if stated else f' in {document!r}'))
    return stated[0]


def _action(document: dict) -> str:
    action = _text(document, 'action').upper()
    if action not in ('', 'BUY', 'SELL'):
        raise ValueError(f'"action" is BUY or SELL, not {document["action"]!r}')
    return action


def _leaf(document: dict, kind: str, index: int) -> Leaf:
    subject = _text(document, kind)
    if not subject:
        raise ValueError(f'"{kind}" names nothing')
    if kind == PRICE:
        _only(document, PRICE, 'above', 'below', 'moves_pct', 'exchange', 'currency', 'sectype', 'expiration')
        test = _one_of(document, 'above', 'below', 'moves_pct')
        listing = tuple((name, _text(document, name)) for name in ('exchange', 'currency', 'sectype', 'expiration')
                        if _text(document, name))
        kind_of, month = dict(listing).get('sectype', '').upper(), dict(listing).get('expiration')
        if kind_of not in ('', *PRICED):
            raise ValueError(f'the price of {kind_of} cannot be watched; the type ("sectype") is one of {", ".join(PRICED)}')
        if month and kind_of not in ('', 'FUT'):
            raise ValueError(f'an "expiration" is a future\'s, and this says {kind_of}')
        if kind_of == 'FUT' and not month:
            raise ValueError('a future is named by its month too: --expiration 2027-03, or "expiration": "2027-03"')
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
        raise ValueError(f'"order" is {", ".join(ORDER_EVENTS)}, or any (it ended, however); not {subject!r}')
    return Leaf(index, kind, subject.lower(), symbol=_text(document, 'symbol'), action=_action(document),
                strategy=_text(document, 'strategy'))


def parse(document: Any) -> Any:
    """The tree of a condition: a ``Leaf`` or a ``Join``. ``ValueError`` otherwise."""
    count = [0]

    def read(node: Any) -> Any:
        if not isinstance(node, dict):
            raise ValueError(f'a condition is an object like {{"price": "AAPL", "above": 200}}, not {node!r}')
        how = _one_of(node, *JOINS, PRICE, SIGNAL, ORDER, POSITION)
        if how not in JOINS:
            count[0] += 1
            if count[0] > MAX_LEAVES:
                raise ValueError(f'a condition has at most {MAX_LEAVES} things to look for')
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
                raise ValueError(f'"{how}" is a list of two conditions or more')
            parts = tuple(map(read, parts))
        elif how == 'count':
            parts = (read(parts),)
            if not _is_an_event(parts[0]):
                raise ValueError('"count" is of one thing that happens, or of an "any" of them')
        else:
            if 'unless' not in node:
                raise ValueError('"after" needs an "unless": what must not happen in the time "within"')
            parts = (read(parts), read(node['unless']))
            if any(not _is_an_event(part) for part in parts):
                raise ValueError('"after" and "unless" are each one thing that happens, or an "any" of them')
        if how == 'any':
            return Join('any', parts)
        if 'within' not in node:
            raise ValueError(f'"{how}" needs a "within": how far apart it may be, like "10m"')
        within = seconds(node['within'], '"within"')
        if within > MAX_WINDOW_S:
            raise ValueError('"within" is at most 7d')
        same = node.get('same_symbol', True)
        if not isinstance(same, bool):
            raise ValueError(f'"same_symbol" is true or false, not {same!r}')
        times = 0
        if how == 'count':
            times = node.get('times')
            if isinstance(times, bool) or not isinstance(times, int) or not 2 <= times <= MAX_TIMES:
                raise ValueError(f'"times" is a whole number from 2 to {MAX_TIMES}, not {times!r}')
        join = Join(how, parts, within, times, same)
        if same and any(isinstance(part, Join) and not _of_one_instrument(part) for part in parts):
            raise ValueError(f'"{how}" joins things about one instrument, and a join inside it says "same_symbol": false: '
                               'say it here too')
        if not _alternatives(join, {}):
            named = sorted({leaf.names_an_instrument for leaf in leaves(join)} - {''})
            raise ValueError(f'{" and ".join(named)} are different instruments, and "{how}" joins things about one: '
                               'state "same_symbol": false')
        least, longer = _shortest(join)
        if how != 'after' and (least, longer) > (within, 0):
            raise ValueError(f'"{how}" is within {within:g} s, and what it joins takes {least:g} s at least'
                             + (', and what follows a silence comes after its end' if longer else ''))
        return join

    return read(document)


def check_instruments(node: Any, conids: Dict[int, int]) -> None:
    """``ValueError`` where a join about one instrument watches the prices of two: ES in March and ES in June have one
    name. ``conids``: the contract that each price leaf was resolved to."""
    if isinstance(node, Join):
        for part in node.parts:
            check_instruments(part, conids)
        if not _alternatives(node, conids):
            raise ValueError(f'"{node.how}" joins things about one instrument, and these prices are of two: state "same_symbol": false')


def _alternatives(node: Any, conids: Dict[int, int]) -> Set[Tuple[str, int]]:
    """The instruments a match of it can be about, as (symbol, conId); '' and 0: any. Empty: none."""
    if isinstance(node, Leaf):
        return {(node.names_an_instrument.upper(), conids.get(node.index, 0))}
    parts = [_alternatives(part, conids) for part in node.parts]
    if node.how == 'any':
        return set().union(*parts)
    if not node.same_symbol:
        return {('', 0)} if all(parts) else set()
    together = parts[0]
    for part in parts[1:]:
        together = {(one or other, first or second) for one, first in together for other, second in part
                    if (not one or not other or one == other) and (not first or not second or first == second)}
    return together


def _shortest(node: Any) -> Tuple[float, int]:
    """The least time a match of it takes, and whether it takes longer than that: what follows a silence comes after its end."""
    if isinstance(node, Leaf):
        return 0.0, 0
    parts = list(map(_shortest, node.parts))
    if node.how == 'then':
        return sum(part[0] for part in parts), sum(part[1] for part in parts) + sum(map(_ends_with_a_silence, node.parts[:-1]))
    return (node.within, 0) if node.how == 'after' else min(parts) if node.how == 'any' else max(parts)


def _ends_with_a_silence(node: Any) -> bool:
    """Is it always the passing of time that completes it?"""
    if isinstance(node, Leaf) or node.how == 'count':
        return False
    parts = list(map(_ends_with_a_silence, node.parts))
    return node.how == 'after' or (all(parts) if node.how == 'any' else parts[-1] if node.how == 'then' else any(parts))


def _of_one_instrument(node: Any) -> bool:
    return isinstance(node, Leaf) or ((node.how == 'any' or node.same_symbol) and all(map(_of_one_instrument, node.parts)))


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
    ``happened``, which is in order of ``moment``; None when there is none. ``now``: up to when it is known
    what happened, which is what the absence of something is judged on."""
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
        return [Match((each.number,), each.moment, each.moment) for each in happened if node.index in each.leaves and not each.spent]
    if node.how == 'any':
        return _tightest(match for part in node.parts for match in _matches(part, happened, now))
    by_instrument: Dict[Any, List[Occurrence]] = {}
    for each in happened:
        by_instrument.setdefault(each.instrument if node.same_symbol else None, []).append(each)
    join = {'all': _all_of, 'then': _one_after_the_other, 'count': _so_many, 'after': _nothing_followed}[node.how]
    return _tightest(match for group in by_instrument.values() for match in join(node, group, now)
                     if node.how == 'after' or match.last[0] - match.first[0] <= node.within)


def _newest_start(matches: Sequence[Match]) -> List[Match]:
    """At each place of ``matches`` (in order of their end): the one that started last up to there."""
    return list(itertools.accumulate(matches, lambda best, match: match if match.first >= best.first else best))


def _all_of(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    """For every moment at which one part is complete: that part, and of each other the newest up to there."""
    parts = []
    for part in sorted(node.parts, key=lambda each: isinstance(each, Join)):         # the cheap ones first: while one is missing there is nothing to put together
        parts.append(_matches(part, happened, now))
        if not parts[-1]:
            return
    ends = [[match.last for match in part] for part in parts]
    newest = [_newest_start(part) for part in parts]
    for index, part in enumerate(parts):
        for match in part:
            places = [bisect.bisect_right(each, match.last) for each in ends]
            if all(places):
                yield _together([match if other == index else newest[other][place - 1] for other, place in enumerate(places)])


def _one_after_the_other(node: Join, happened: Sequence[Occurrence], now: float) -> Iterable[Match]:
    if any(isinstance(part, Leaf) and not _matches(part, happened, now) for part in reversed(node.parts)):
        return []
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
    vetoes = [each.moment for each in happened if veto.intersection(each.leaves)]        # spent or not: it happened
    for each in happened:
        due = (each.at + node.within, math.inf)
        if first.intersection(each.leaves) and not each.spent and due[0] <= now:
            place = bisect.bisect_right(vetoes, each.moment)
            if place == len(vetoes) or vetoes[place] > due:
                yield Match((each.number,), each.moment, due, ((each.at, due[0], tuple(sorted(veto))),))


def _together(matches: Sequence[Match]) -> Match:
    return Match(tuple(sorted({number for match in matches for number in match.used})),
                 min(match.first for match in matches), max(match.last for match in matches), tuple(each for match in matches for each in match.absent))


def waits_for_nothing(node: Any) -> bool:
    """Can the passing of time alone complete it (an ``after`` ... ``unless``)?"""
    return bool(waits(node))


def waits(node: Any) -> List[Tuple[Tuple[int, ...], float]]:
    """Of every ``after``: the leaves that begin it, and how long after one of them it is complete."""
    if isinstance(node, Leaf):
        return []
    here = [(tuple(leaf.index for leaf in leaves(node.parts[0])), node.within)] if node.how == 'after' else []
    return here + [each for part in node.parts for each in waits(part)]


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
    return (leaf.kind == ORDER and event.get('kind') in ORDER_EVENTS
            and (event['kind'] in ORDER_ENDS if leaf.subject == 'any' else leaf.subject == event['kind'])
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
        moved = abs(value - before) / before * 100 >= leaf.level * (1 - 1e-9)      # 100 to 90 is 10%, whatever a float says
        return (value, True) if moved else (before, False)
    return value, is_there(leaf, value) and not is_there(leaf, before)


def way_to(leaf: Leaf, before: float, last: float, value: float) -> float:
    """How far along the way from ``last`` to ``value`` the number got to what this leaf watches (it counted from ``before``)."""
    level = leaf.level if leaf.test in ('above', 'below') else before * (1 + math.copysign(leaf.level, value - before) / 100) if leaf.test == 'moves_pct' else last
    return abs(level - last)


def is_there(leaf: Leaf, value: Optional[float]) -> Optional[bool]:
    """Is the number at the level the leaf watches, or past it? None: there is no number. (A move has no level.)"""
    if value is None:
        return None
    if leaf.test in ('above', 'below'):
        return value >= leaf.level if leaf.test == 'above' else value <= leaf.level
    # The day's result of a holding in percent: a loss of 5 is -5.
    return leaf.test in ('loses_pct', 'gains_pct') and (-value if leaf.test == 'loses_pct' else value) >= leaf.level
