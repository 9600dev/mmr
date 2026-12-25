"""When does a trigger fire? The condition language, pure: no I/O and no clock.

A condition is a JSON document. Its LEAVES are things that happen:

    {"price": "AAPL", "above": 200}            the price goes to 200 or higher ("below" as well)
    {"price": "AAPL", "above": 200, "for": "5m"}           ... and is not under it again for five minutes (an "after" ... "unless" of the two)
    {"price": "AAPL", "moves_pct": 3}          3% either way from where it was; with a "within" it is read as an "any" of the two below
    {"price": "AAPL", "falls_pct": 1, "within": "10m"}     1% below the highest price of the last ten minutes, or, without a
                                               "within", since it was set or last fired; "rises_pct": above the lowest
    {"signal": "orb_*", "action": "BUY"}       a strategy emits a signal ("any": every strategy)
    {"order": "filled", "symbol": "AAPL"}      filled | cancelled | rejected | any (an end), or partly_filled;
                                               {"order": "filled", "order_id": 1934} is about that one
    {"position": "any", "loses_pct": 5}        a holding loses (or "gains_pct") 5% on the day
    {"time": "close-10m NYSE"}                 it is so late (``trader/triggers/clock.py`` has the forms)

and its JOINS say how they belong together:

    {"any": [A, B]}                            either
    {"all": [A, B], "within": "10m"}           both, in any order, no further apart than 10 minutes
    {"then": [A, B], "within": "30m"}          A, and B after it
    {"count": A, "times": 3, "within": "10m"}  three of them; with "distinct": "strategy" each of another strategy
    {"after": A, "unless": B, "within": "5m"}  A, and 5 minutes without B
    {"no": A, "for": "2h"}                     two hours without A, from when it was set or from the last A (stands alone or in an "any")
    {"on": A, "while": S}                      A happens, and S is so at that moment: a price "above" or "below" a level,
                                               a holding that "loses_pct" or "gains_pct", or an "all" / "any" of them

``all``, ``then``, ``count`` and ``unless`` join things about ONE instrument, unless the join
says ``"same_symbol": false``, or about one order, with ``"same_order": true``. A time is about every
instrument: with one it is of that, and what does not follow a time follows it for none. What a match used is spent: it
takes no part in a second one, but it did happen, and still stands against an ``unless``.

``parse`` turns the document into a tree or says what is wrong with it; ``find`` looks for a
match among what has happened. Both are deterministic, so what a trigger would have done can be
replayed (``tests/test_trigger_conditions.py`` holds ``find`` to a search of every combination).
"""

from __future__ import annotations

import bisect
import fnmatch
import itertools
import json
import math
import re
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from trader.triggers import clock

MAX_LEAVES = 12
MAX_TIMES = 50
MAX_WINDOW_S = 7 * 86400.0
_UNITS = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}

PRICE, SIGNAL, ORDER, POSITION, TIME = 'price', 'signal', 'order', 'position', 'time'
MOVES = ('moves_pct', 'falls_pct', 'rises_pct')
JOINS = ('any', 'all', 'then', 'count', 'after', 'no', 'on')
START = 'start'                 # the leaf of a "no": the moment from which it counts, which nobody asks for by name
ORDER_ENDS = ('filled', 'cancelled', 'rejected')
ORDER_EVENTS = (*ORDER_ENDS, 'partly_filled')
# What a price can be watched of: a contract that a symbol names, with a month for a future.
PRICED = ('STK', 'FUT', 'CASH', 'IND', 'CMDTY', 'CRYPTO')


@dataclass(frozen=True)
class Leaf:
    index: int
    kind: str
    subject: str                 # a symbol, a strategy pattern, an order event, a holding
    test: str = ''               # above | below | moves_pct | falls_pct | rises_pct | loses_pct | gains_pct
    level: float = 0.0
    symbol: str = ''             # '' = every instrument (a signal, an order)
    action: str = ''
    strategy: str = ''
    order_id: Optional[int] = None       # None: every order
    within: float = 0.0          # of a fall or a rise: from the extreme of so many seconds; 0 = since it began to count
    strictly: bool = False       # past the level, not at it: what ends a price that stays above it
    listing: Tuple[Tuple[str, str], ...] = ()        # exchange / currency / sectype / expiration / multiplier of a price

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
    same_order: bool = False
    distinct: bool = False       # each of a count is of another strategy
    until: float = math.inf      # of an "after" or a "no": up to when it is known what came of what must not come


_AT_ONE_INSTANT = {TIME: -1, SIGNAL: 0, START: 2}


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
        """Of two things at one instant (a broker's times are whole seconds): a time, then a signal, then the others in the order in which
        they were heard of, and what begins with one of them after it. Which log was read first makes no difference."""
        return self.at, self.number + 1e12 * _AT_ONE_INSTANT.get(self.data.get('kind'), 1)

    @property
    def instrument(self) -> Any:
        """What "the same instrument" compares: the conId, else the symbol; nothing known is like nothing else."""
        return self.conid or self.symbol.upper() or ('unknown', self.number)

    @property
    def order(self) -> Any:
        """Which order: its number is given again to another one in another session with IB, so the journal's own name of it goes first."""
        return self.data.get('_order') or self.data.get('order_id')

    @property
    def is_of_every_instrument(self) -> bool:
        return self.data.get('kind') == TIME


@dataclass(frozen=True)
class Match:
    used: Tuple[int, ...]        # the numbers of the events, in order
    first: Tuple[float, float]   # the moment it began and the moment it was complete: (time, number)
    last: Tuple[float, float]
    absent: Tuple[Tuple[float, float, Tuple[int, ...]], ...] = ()       # from when to when nothing came that these leaves ask for


# ── reading the document ─────────────────────────────────────────────────────

def seconds(value: Any, what: str = 'a duration') -> float:
    """``90``, ``"90s"``, ``"10m"``, ``"2h30m"``, ``"1d"``."""
    text = '' if isinstance(value, bool) else str(value).strip()
    plain = re.fullmatch(r'\d+(?:\.\d+)?', text)
    parts = [(text, 's')] if plain else re.findall(r'(\d+(?:\.\d+)?)\s*([smhd])', text) if re.fullmatch(r'(?:\d+(?:\.\d+)?\s*[smhd]\s*)+', text) else []
    result = sum(float(number) * _UNITS[unit] for number, unit in parts)
    if not 0 < result < math.inf:
        raise ValueError(f'{what} is a number of seconds or like "90s", "10m", "2h30m", "1d"; not {value!r}')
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
    subject = _whole_pair(_text(document, kind)) if kind in (PRICE, POSITION) else _text(document, kind)
    if not subject:
        raise ValueError(f'"{kind}" names nothing')
    if kind == PRICE:
        hints = ('exchange', 'currency', 'sectype', 'expiration', 'multiplier')
        _only(document, PRICE, 'above', 'below', *MOVES, 'within', *hints)
        test = _one_of(document, 'above', 'below', *MOVES)
        if 'within' in document and test not in MOVES[1:]:
            raise ValueError(f'a price that is "{test}" has no "within": "moves_pct", "falls_pct" and "rises_pct" have one')
        listing = tuple((name, _text(document, name)) for name in hints if _text(document, name))
        kind_of, month = dict(listing).get('sectype', '').upper(), dict(listing).get('expiration')
        if kind_of not in ('', *PRICED):
            raise ValueError(f'the price of {kind_of} cannot be watched; the type ("sectype") is one of {", ".join(PRICED)}')
        if month and kind_of not in ('', 'FUT'):
            raise ValueError(f'an "expiration" is a future\'s, and this says {kind_of}')
        if dict(listing).get('multiplier') and not month:
            raise ValueError('a "multiplier" tells two futures of one month apart: name the month too')
        if kind_of == 'FUT' and not month:
            raise ValueError('a future is named by its month too: --expiration 2027-03, or "expiration": "2027-03"')
        level = _number(document, test)
        if test in MOVES and level >= (100 if test == 'falls_pct' else 10_000):
            raise ValueError(f'"{test}" is in percent, and {level:g}% is no move of a price')
        return Leaf(index, kind, subject, test, level, listing=listing, within=_window(document, 'within') if 'within' in document else 0.0)
    if kind == POSITION:
        _only(document, POSITION, 'loses_pct', 'gains_pct')
        test = _one_of(document, 'loses_pct', 'gains_pct')
        return Leaf(index, kind, 'any' if subject.lower() == 'any' else subject, test, _number(document, test))
    if kind == SIGNAL:
        _only(document, SIGNAL, 'symbol', 'action')
        return Leaf(index, kind, '*' if subject.lower() == 'any' else subject, symbol=_whole_pair(_text(document, 'symbol')), action=_action(document))
    if kind == TIME:
        _only(document, TIME)
        clock.read(subject)
        return Leaf(index, kind, subject)
    _only(document, ORDER, 'symbol', 'action', 'strategy', 'order_id')
    number = document.get('order_id')
    if 'order_id' in document and (isinstance(number, bool) or not isinstance(number, int) or number < 1):
        raise ValueError(f'"order_id" is the number that `orders` shows, not {number!r}')
    if subject.lower() not in (*ORDER_EVENTS, 'any'):
        raise ValueError(f'"order" is {", ".join(ORDER_EVENTS)}, or any (it ended, however); not {subject!r}')
    return Leaf(index, kind, subject.lower(), symbol=_whole_pair(_text(document, 'symbol')), action=_action(document),
                strategy=_text(document, 'strategy'), order_id=number)


def _whole_pair(symbol: str) -> str:
    """``EUR/GBP`` is written ``EURGBP`` here."""
    return symbol.replace('/', '') if re.fullmatch(r'[A-Za-z]{3}/[A-Za-z]{3}', symbol) else symbol


def _window(node: dict, name: str) -> float:
    window = seconds(node[name], f'"{name}"')
    if window > MAX_WINDOW_S:
        raise ValueError(f'"{name}" is at most 7d')
    return window


def parse(document: Any) -> Any:
    """The tree of a condition: a ``Leaf`` or a ``Join``. ``ValueError`` otherwise."""
    count = [0]

    def another() -> int:
        count[0] += 1
        if count[0] > MAX_LEAVES:
            raise ValueError(f'a condition has at most {MAX_LEAVES} things to look for')
        return count[0] - 1

    def state(node: Any) -> Any:
        """Of a "while": what is so or not at any moment."""
        how = next((name for name in ('all', 'any') if isinstance(node, dict) and name in node), None)
        if how is not None:
            _only(node, how)
            if not isinstance(node[how], list) or len(node[how]) < 2:
                raise ValueError(f'"{how}" is a list of two conditions or more')
            return Join(how, tuple(map(state, node[how])))
        kind = next((name for name in (PRICE, POSITION) if isinstance(node, dict) and name in node), None)
        if kind is None or not node.keys().isdisjoint(MOVES):
            raise ValueError(f'"while" is something that is so or not: a price "above" or "below" a level, a holding that "loses_pct" or "gains_pct", '
                               f'or an "all" or "any" of them; not {node!r}')
        return _leaf(node, kind, another())

    def read(node: Any, alone: bool = False) -> Any:
        """``alone``: it is the condition, or one of the "any" that is the condition."""
        if not isinstance(node, dict):
            raise ValueError(f'a condition is an object like {{"price": "AAPL", "above": 200}}, not {node!r}' + (': one of several is {"any": [...]}' if isinstance(node, list) else ''))
        if 'at' in node and 'time' not in node:
            raise ValueError(f'a time is {{"time": {json.dumps(node["at"])}}} here')
        how = _one_of(node, *JOINS, PRICE, SIGNAL, ORDER, POSITION, TIME)
        if how == PRICE and 'moves_pct' in node and 'within' in node:
            way = {name: value for name, value in node.items() if name != 'moves_pct'}
            return read({'any': [{**way, test: node['moves_pct']} for test in MOVES[1:]]}, alone)
        if how == PRICE and 'for' in node:
            there = _leaf({name: value for name, value in node.items() if name != 'for'}, PRICE, another())
            if there.test not in ('above', 'below'):
                raise ValueError(f'"for" is how long a price stays "above" or "below" a level; one that "{there.test}" has a "within"')
            return Join('after', (there, replace(there, index=another(), test='below' if there.test == 'above' else 'above', strictly=True)), _window(node, 'for'))
        if how not in JOINS:
            return _leaf(node, how, another())
        if how == 'on':
            _only(node, 'on', 'while')
            if 'while' not in node:
                raise ValueError('"on" needs a "while": what has to be so when it happens')
            event = read(node['on'])
            if not _is_an_event(event):
                raise ValueError('"on" is one thing that happens, or an "any" of them')
            return Join('on', (event, state(node['while'])))
        if how == 'no':
            _only(node, 'no', 'for')
            if not alone:
                raise ValueError('"no" stands alone, or in an "any". For A and then a time without B there is "after" ... "unless"')
            begins, what = Leaf(another(), START, START), read(node['no'])
            if not _is_an_event(what):
                raise ValueError('"no" is of one thing that happens, or of an "any" of them')
            if any(leaf.kind == TIME for leaf in leaves(what)):
                raise ValueError('a time always comes: "no" is of a price, a signal, an order or a holding')
            if 'for' not in node:
                raise ValueError('"no" needs a "for": how long nothing came, like "2h"')
            return Join('no', (begins, what), _window(node, 'for'), same_symbol=False)
        if how == 'any':
            _only(node, 'any')
        elif how in ('all', 'then'):
            _only(node, how, 'within', 'same_symbol', 'same_order')
        elif how == 'count':
            _only(node, 'count', 'times', 'within', 'same_symbol', 'same_order', 'distinct')
        else:
            _only(node, 'after', 'unless', 'within', 'same_symbol', 'same_order')
        parts = node[how]
        if how in ('any', 'all', 'then'):
            if not isinstance(parts, list) or len(parts) < 2:
                raise ValueError(f'"{how}" is a list of two conditions or more')
            parts = tuple(read(part, alone and how == 'any') for part in parts)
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
        within = _window(node, 'within')
        same = node.get('same_symbol', True)
        if not isinstance(same, bool):
            raise ValueError(f'"same_symbol" is true or false, not {same!r}')
        times = 0
        if how == 'count':
            times = node.get('times')
            if isinstance(times, bool) or not isinstance(times, int) or not 2 <= times <= MAX_TIMES:
                raise ValueError(f'"times" is a whole number from 2 to {MAX_TIMES}, not {times!r}')
        one_order = node.get('same_order', False)
        if not isinstance(one_order, bool) or one_order and (not same or any(leaf.kind != ORDER for part in parts for leaf in leaves(part))):
            raise ValueError('"same_order" is true or false, and true only where all that is joined are orders (of one symbol, then)')
        if node.get('distinct', 'strategy') != 'strategy':
            raise ValueError(f'"distinct" is "strategy": each of another one; not {node["distinct"]!r}')
        if 'distinct' in node and any(leaf.kind not in (SIGNAL, ORDER) for part in parts for leaf in leaves(part)):
            raise ValueError('"distinct": "strategy" is of signals and orders')
        join = Join(how, parts, within, times, same, one_order, 'distinct' in node)
        if same and any(isinstance(part, Join) and not _of_one_instrument(part) for part in parts):
            raise ValueError(f'"{how}" joins things about one instrument, and a join inside it does not ("same_symbol": false, or a "no"): '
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

    return read(document, alone=True)


def check_instruments(node: Any, conids: Dict[int, int]) -> None:
    """``ValueError`` where a join about one instrument watches the prices of two: ES in March and ES in June have one
    name. ``conids``: the contract that each price leaf was resolved to."""
    if isinstance(node, Join):
        for part in node.parts[:1] if node.how == 'on' else node.parts:              # what has to be so may be of any instrument
            check_instruments(part, conids)
        if not _alternatives(node, conids):
            raise ValueError(f'"{node.how}" joins things about one instrument, and these prices are of two: state "same_symbol": false')


def _alternatives(node: Any, conids: Dict[int, int]) -> Set[Tuple[str, int]]:
    """The instruments a match of it can be about, as (symbol, conId); '' and 0: any. Empty: none."""
    if isinstance(node, Leaf):
        return {(node.names_an_instrument.upper(), conids.get(node.index, 0))}
    if node.how in ('on', 'no'):                             # about what happens, whatever has to be so; about nothing
        return _alternatives(node.parts[0], conids)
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
    if isinstance(node, Leaf) or node.how == 'on':
        return 0.0, 0
    parts = list(map(_shortest, node.parts))
    if node.how == 'then':
        return sum(part[0] for part in parts), sum(part[1] for part in parts) + sum(map(_ends_with_a_silence, node.parts[:-1]))
    return (node.within, 0) if node.how == 'after' else min(parts) if node.how == 'any' else max(parts)


def _ends_with_a_silence(node: Any) -> bool:
    """Is it always the passing of time that completes it?"""
    if isinstance(node, Leaf) or node.how in ('count', 'on'):
        return False
    parts = list(map(_ends_with_a_silence, node.parts))
    return node.how == 'after' or (all(parts) if node.how == 'any' else parts[-1] if node.how == 'then' else any(parts))


def _of_one_instrument(node: Any) -> bool:
    return isinstance(node, Leaf) or node.how == 'on' or ((node.how == 'any' or node.same_symbol) and all(map(_of_one_instrument, node.parts)))


def _is_an_event(node: Any) -> bool:
    return isinstance(node, Leaf) or (node.how == 'any' and all(map(_is_an_event, node.parts)))


def stands_alone(node: Any) -> bool:
    """Is each thing that happens a match by itself, whatever came before it?"""
    return isinstance(node, Leaf) or node.how == 'on' or node.how == 'any' and all(map(stands_alone, node.parts))


def states(node: Any) -> Set[int]:
    """The leaves that are so or not, and do not happen."""
    if isinstance(node, Leaf):
        return set()
    here = {leaf.index for leaf in leaves(node.parts[1])} if node.how == 'on' else set()
    return here.union(*map(states, node.parts))


def stand_against(node: Any) -> Set[int]:
    """The leaves of every ``unless`` and ``no``: what comes there fires nothing."""
    if isinstance(node, Leaf):
        return set()
    return set().union({leaf.index for leaf in leaves(node.parts[1])} if node.how in ('after', 'no') else (), *map(stand_against, node.parts))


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
    return max(_matches(node, happened, now, happened), key=lambda match: (match.last, match.first), default=None)


def _tightest(matches: Iterable[Match]) -> List[Match]:
    """In order of their end, and for each end the one that started last: whatever a longer one could
    take part in, this one can."""
    best: Dict[Tuple[float, float], Match] = {}
    for match in matches:
        kept = best.get(match.last)
        if kept is None or match.first > kept.first:
            best[match.last] = match
    return [best[last] for last in sorted(best)]


def _matches(node: Any, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> List[Match]:
    """``happened``: what it may be made of, which is of one instrument inside a join that says so. ``everything``: what can stand in its way."""
    if isinstance(node, Leaf):
        return [Match((each.number,), each.moment, each.moment) for each in happened if node.index in each.leaves and not each.spent]
    if node.how == 'any':
        return _tightest(match for part in node.parts for match in _matches(part, happened, now, everything))
    if node.how == 'on':
        return _while_it_is_so(node, happened, now, everything)
    if node.how == 'after':
        return _tightest(_nothing_followed(node, happened, now, everything))
    if node.how == 'no':                                     # after its start, unless it comes: the book sets a start anew whenever it came or was told
        return _tightest(_nothing_followed(Join('after', node.parts, node.within, same_symbol=False, until=node.until), happened, now, everything))
    by_instrument: Dict[Any, List[Occurrence]] = {}
    for each in happened:
        if not (node.same_symbol and each.is_of_every_instrument):
            by_instrument.setdefault((each.instrument, each.order if node.same_order else None) if node.same_symbol else None, []).append(each)
    everywhere = [each for each in happened if node.same_symbol and each.is_of_every_instrument]
    if everywhere:
        by_instrument = {name: sorted([*group, *everywhere], key=lambda each: each.moment) for name, group in by_instrument.items()} or {None: everywhere}
    join = {'all': _all_of, 'then': _one_after_the_other, 'count': _so_many}[node.how]
    return _tightest(match for group in by_instrument.values() for match in join(node, group, now, everything) if match.last[0] - match.first[0] <= node.within)


def _newest_start(matches: Sequence[Match]) -> List[Match]:
    """At each place of ``matches`` (in order of their end): the one that started last up to there."""
    return list(itertools.accumulate(matches, lambda best, match: match if match.first >= best.first else best))


def _all_of(node: Join, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> Iterable[Match]:
    """For every moment at which one part is complete: that part, and of each other the newest up to there."""
    parts = []
    for part in sorted(node.parts, key=lambda each: isinstance(each, Join)):         # the cheap ones first: while one is missing there is nothing to put together
        parts.append(_matches(part, happened, now, everything))
        if not parts[-1]:
            return
    ends = [[match.last for match in part] for part in parts]
    newest = [_newest_start(part) for part in parts]
    for index, part in enumerate(parts):
        for match in part:
            places = [bisect.bisect_right(each, match.last) for each in ends]
            if all(places):
                yield _together([match if other == index else newest[other][place - 1] for other, place in enumerate(places)])


def _one_after_the_other(node: Join, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> Iterable[Match]:
    if any(isinstance(part, Leaf) and not _matches(part, happened, now, everything) for part in reversed(node.parts)):
        return []
    chains = _matches(node.parts[0], happened, now, everything)
    for part in node.parts[1:]:
        ends, newest, longer = [chain.last for chain in chains], _newest_start(chains), []
        for match in _matches(part, happened, now, everything):
            place = bisect.bisect_left(ends, match.first)
            if place:
                longer.append(_together([newest[place - 1], match]))
        chains = _tightest(longer)
    return chains


def _so_many(node: Join, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> Iterable[Match]:
    events = _matches(node.parts[0], happened, now, everything)
    if node.distinct:
        return _of_different_strategies(node, events, {each.number: str(each.data.get('strategy') or '') for each in happened})
    return (_together(events[end - node.times:end]) for end in range(node.times, len(events) + 1))


def _of_different_strategies(node: Join, events: Sequence[Match], strategy: Dict[int, str]) -> Iterable[Match]:
    """For every event: with it the newest of each other strategy up to there, as many as are asked for."""
    newest: Dict[str, Match] = {}                            # of each strategy, the one that was heard last at the end
    for last in events:
        newest.pop(strategy[last.used[0]], None)
        newest[strategy[last.used[0]]] = last
        if len(newest) >= node.times:
            yield _together(list(itertools.islice(reversed(newest.values()), node.times)))


def _while_it_is_so(node: Join, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> List[Match]:
    """An occurrence has among its leaves those that were so at that moment, and ``~index`` of those that nobody knew."""
    at = {each.number: each.leaves for each in happened}
    kept = []
    for match in _matches(node.parts[0], happened, now, everything):
        so = at[match.used[0]]
        if is_so(node.parts[1], so) is not False:
            unknown = tuple(leaf.index for leaf in leaves(node.parts[1]) if ~leaf.index in so)
            kept.append(replace(match, absent=((match.last[0], match.last[0], unknown),)) if is_so(node.parts[1], so) is None else match)
    return kept


def is_so(node: Any, so: Sequence[int]) -> Optional[bool]:
    """None: it depends on what nobody knew."""
    if isinstance(node, Leaf):
        return True if node.index in so else None if ~node.index in so else False
    parts = [is_so(part, so) for part in node.parts]
    decides = node.how == 'any'                              # one True makes an "any", one False breaks an "all"
    return decides if decides in parts else None if None in parts else not decides


def _nothing_followed(node: Join, happened: Sequence[Occurrence], now: float, everything: Sequence[Occurrence]) -> Iterable[Match]:
    """What begins with something of one instrument is ended by that instrument alone, or by a time; what begins with a time by any,
    also inside a join that is about one instrument."""
    first, veto = ({leaf.index for leaf in leaves(part)} for part in node.parts)
    vetoes: Dict[Any, List[Tuple[float, float]]] = {'any': [], 'time': []}

    def whose(each: Occurrence) -> Any:
        return each.instrument, each.order if node.same_order else None
    for each in everything:
        if veto.intersection(each.leaves):                   # spent or not: it happened
            for scope in ('any', 'time' if each.is_of_every_instrument else whose(each)):
                vetoes.setdefault(scope, []).append(each.moment)
    for each in happened:
        due = (each.at + node.within, math.inf)
        if first.intersection(each.leaves) and not each.spent and due[0] <= min(now, node.until):
            for scope in ('any',) if not node.same_symbol or each.is_of_every_instrument else ('time', whose(each)):
                came = vetoes.get(scope, [])
                place = bisect.bisect_right(came, each.moment)
                if place < len(came) and came[place] <= due:
                    break
            else:
                yield Match((each.number,), each.moment, due, ((each.at, due[0], tuple(sorted(veto))),))


def _together(matches: Sequence[Match]) -> Match:
    return Match(tuple(sorted({number for match in matches for number in match.used})),
                 min(match.first for match in matches), max(match.last for match in matches), tuple(each for match in matches for each in match.absent))


def waits_for_nothing(node: Any) -> bool:
    """Can the passing of time alone complete it (an ``after`` ... ``unless``)?"""
    return bool(waits(node))


def waits(node: Any) -> List[Tuple[Tuple[int, ...], float]]:
    """Of every ``after`` and ``no``: the leaves that begin it, and how long after one of them it is complete."""
    if isinstance(node, Leaf):
        return []
    here = [(tuple(leaf.index for leaf in leaves(node.parts[0])), node.within)] if node.how in ('after', 'no') else []
    return here + [each for part in node.parts for each in waits(part)]


@dataclass(frozen=True)
class Wait:
    """Of an ``after`` or a ``no``: what begins it, what must not come, for how long, and up to when it is known what came."""
    begins: frozenset
    vetoes: frozenset
    within: float
    until: float


def waits_for(node: Any, seen_to: Mapping[int, float]) -> List[Wait]:
    """Every ``after`` and ``no``. ``seen_to``: the leaves of prices that nobody can see just now, to up to when they could be seen."""
    if isinstance(node, Leaf):
        return []
    begins, vetoes = (frozenset(leaf.index for leaf in leaves(part)) for part in node.parts[:2]) if node.how in ('after', 'no') else (frozenset(), frozenset())
    here = [Wait(begins, vetoes, node.within, min((seen_to[each] for each in vetoes if each in seen_to), default=math.inf))] if vetoes else []
    return here + [each for part in node.parts for each in waits_for(part, seen_to)]


def as_far_as_known(node: Any, seen_to: Mapping[int, float]) -> Any:
    """The same condition, in which no ``after`` and no ``no`` says anything of a time in which nobody could see what it is about: the other
    branches of an "any" go on, and what was complete before that stays complete."""
    if isinstance(node, Leaf):
        return node
    until = min((seen_to[leaf.index] for leaf in leaves(node.parts[1]) if leaf.index in seen_to), default=math.inf) if node.how in ('after', 'no') else math.inf
    return replace(node, until=until, parts=tuple(as_far_as_known(part, seen_to) for part in node.parts))


def ends_of(node: Any, same: Callable[[Leaf, Leaf], bool]) -> Dict[int, Tuple[int, float]]:
    """Of an ``after`` that waits for one price of an instrument after another of it: the leaf that ends the wait, to the one that begins it and how
    long it waits. Prices of one instrument are told in their order, so neither is needed any more once it has ended."""
    if isinstance(node, Leaf):
        return {}
    here = {node.parts[1].index: (node.parts[0].index, node.within)} if node.how == 'after' and all(
        isinstance(part, Leaf) and part.kind == PRICE for part in node.parts) and same(*node.parts) else {}
    return {**here, **{key: each for part in node.parts for key, each in ends_of(part, same).items()}}


@dataclass(frozen=True)
class Silence:
    start: int                   # its leaf
    ends: frozenset              # the leaves of what must not come
    within: float
    for_good: bool               # what ends it comes once: an order that is filled is not filled again


def silences(node: Any) -> List[Silence]:
    """Every ``no``."""
    if isinstance(node, Leaf):
        return []
    if node.how == 'no':
        what = leaves(node.parts[1])
        return [Silence(node.parts[0].index, frozenset(leaf.index for leaf in what), node.within, all(leaf.order_id is not None and leaf.subject in (*ORDER_ENDS, 'any') for leaf in what))]
    return [each for part in node.parts for each in silences(part)]


def is_only_silences(node: Any) -> bool:
    """A ``no``, or an ``any`` of nothing else: when none of them is waited for any more, nothing can fire it."""
    return isinstance(node, Join) and (node.how == 'no' or node.how == 'any' and all(is_only_silences(part) for part in node.parts))


def extreme_of(leaf: Leaf, window: List[Tuple[float, float]], at: float, value: float) -> float:
    """The highest price (for a fall; the lowest for a rise) of the last ``leaf.within`` seconds, this one included. ``window``
    is kept: the prices that can still be the extreme, in the order of their times and each less extreme than the one before."""
    while window and window[0][0] < at - leaf.within:
        window.pop(0)
    while window and (window[-1][1] <= value if leaf.test == 'falls_pct' else window[-1][1] >= value):
        window.pop()
    window.append((at, value))
    return window[0][1]


def figure(value: float) -> str:
    """With all its digits: `:g` has six, and 28242.75 was told as 28242.8. Ten, for the middle of a bid and an ask has seventeen."""
    return f'{value:.10g}'


def leaf_in_words(leaf: Leaf) -> str:
    if leaf.kind not in (PRICE, POSITION):
        return ' '.join(part for part in ('' if leaf.kind == TIME else leaf.kind, leaf.subject, leaf.action, '' if leaf.order_id is None else f'#{leaf.order_id}',
                                          leaf.symbol and f'of {leaf.symbol}', leaf.strategy and f'by {leaf.strategy}') if part)
    which = ' '.join((leaf.subject, *(value for _name, value in leaf.listing)))              # ES of March is not ES of June
    return f'{"the holding " if leaf.kind == POSITION else ""}{which} {leaf.test.replace("_pct", "")} {figure(leaf.level)}{"%" if leaf.test.endswith("_pct") else ""}{f" within {leaf.within:g} s" if leaf.within else ""}'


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
            and (not leaf.strategy or fnmatch.fnmatchcase(strategy, leaf.strategy)) and leaf.order_id in (None, event.get('order_id')))


def level_reached(leaf: Leaf, before: Optional[float], value: Optional[float]) -> Tuple[Optional[float], bool]:
    """``(what to remember, did it happen)`` for a leaf that watches a number: ``before`` is the last one, or the one that a
    move counts from. The first value is where it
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
    if leaf.test in ('falls_pct', 'rises_pct'):
        extreme = max(before, value) if leaf.test == 'falls_pct' else min(before, value)
        moved = abs(value - extreme) / extreme * 100 >= leaf.level * (1 - 1e-9)
        return (value, True) if moved else (extreme, False)
    return value, is_there(leaf, value) and not is_there(leaf, before)


def way_to(leaf: Leaf, before: float, last: float, value: float) -> float:
    """How far along the way from ``last`` to ``value`` the number got to what this leaf watches (it counted from ``before``)."""
    level = leaf.level if leaf.test in ('above', 'below') else before * (1 + math.copysign(leaf.level, value - before) / 100) if leaf.test in MOVES else last
    return abs(level - last)


def is_there(leaf: Leaf, value: Optional[float]) -> Optional[bool]:
    """Is the number at the level the leaf watches, or past it? None: there is no number. (A move has no level.)"""
    if value is None:
        return None
    if leaf.strictly and value == leaf.level:
        return False
    if leaf.test in ('above', 'below'):
        return value >= leaf.level if leaf.test == 'above' else value <= leaf.level
    # The day's result of a holding in percent: a loss of 5 is -5.
    return leaf.test in ('loses_pct', 'gains_pct') and (-value if leaf.test == 'loses_pct' else value) >= leaf.level
