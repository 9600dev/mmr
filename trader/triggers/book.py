"""The triggers an LLM has registered and the inbox of what they found: one SQLite file.

An AGENT (a name; ``default`` unless one is stated) registers triggers and takes CALLS. A call
is one answer to "is there something for me": every signal that is ready, together. It is given
again until the agent says that it is done with it. A call is BEGUN once somebody may have acted
on it; one that was handed over and never begun can be made as if for the first time.

WHILE THE AGENT IS BUSY signals keep coming, and each trigger says what becomes of its own:

    latest              only the newest is kept (a price: the old one is worth nothing)
    batch[:S[:N]]       held for S seconds from the first, or until there are N, and given as one
    queue[:N]           each is a call of its own, in order; beyond N the oldest is dropped
    drop                nothing is kept while the agent is busy with a call

Nothing disappears in silence: a signal says how many it stands for (``merged``), since when, and
how many of them it does not show; the next call names what was dropped. A trigger on orders or
holdings may not drop.

TWO TIMES. ``at`` is when a thing happened; ``now`` is when it is dealt with. Conditions are about
the first, waiting and limits about the second. What did NOT happen is judged only up to the moment
to which every source of the trigger is ``known`` to have been read to its end. A row that turns up
after that counts as from that moment: what was decided stands. Where nobody could look (``blind``: IB
was away, a price had not come yet, a log lost rows) an absence is not claimed: the trigger fires and
says what is not known, for whoever is asked can look.

One process owns the file (trader.trigger_service) and calls every method on one thread. Each
input is one transaction: all of what it did is written, with its place in the log, or none.
"""

from __future__ import annotations

import bisect
import contextlib
import json
import logging
import math
import re
import sqlite3
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple, Union

from trader.triggers import clock, conditions
from trader.triggers.conditions import ORDER, POSITION, PRICE, SIGNAL, START, TIME, Leaf, Occurrence

LATEST, BATCH, QUEUE, DROP = 'latest', 'batch', 'queue', 'drop'
MAX_TRIGGERS = 100                    # active ones, of all agents
MAX_LIFE_S = 90 * 86400.0
PRICE_COOLDOWN_S = 60.0               # of a price or a holding that repeats, when none is stated
MAX_RESTS = 2000                      # times that a trigger with a cooldown fired: what a log says late is held against them
MAX_KEPT = 300                        # events of one trigger that wait for the rest of its condition
MAX_PENDING = 20_000                  # and that were not looked at yet: a log of many hours
PATIENCE_S = 10.0                     # a source that says nothing for longer is not waited for with what the others say
MAX_BATCHES = 20                      # of one trigger that wait: after that the newest takes in what comes
MAX_WAITING = 500                     # signals of an agent that nobody collects: until it does, it registers nothing more
SETTLES_S = 2.0                       # a row can be written this long after its moment
LATE_S = 600.0                        # after its end a trigger waits this long for a price or a holding that cannot be read
MAX_CHOSEN = 50                       # signals in one call; the rest is the next one's
MAX_EVENTS = 60                       # single events in one call, likewise
MAX_WORDS, MAX_COMMAND = 4000, 300    # of what is to be asked, of a note; of a command that is attached
BLIND_S = {PRICE: 30.0, POSITION: 60.0}     # a source that said nothing for longer was not looked at meanwhile
KEPT_S = 90 * 86400.0                 # how long what is over can be looked up, and what nobody collects is kept
LAST_ONES = 100                       # numbers of what has to be so: a signal is read half a second after its moment, and a price has moved four times since
SHOWN = MAX_EVENTS                    # single events named in one signal, the newest
_ACTIVE, _DONE, _REMOVED, _EXPIRED, _UNREAD, _OVER = 'active', 'fired', 'removed', 'expired', 'not understood', 'over: it came'
_ENDED = 'over: it cannot come any more'
_UNTOLD = '"untold": true'            # in what is kept of a trigger that ran out: no call has named it yet
AT_ONCE = 500                         # moments of a clock, or silences, that one step deals with
_VERSION = 3
TURN_S = 2.0                           # and no longer than this for one call: whoever waits for an answer waits for it

_SCHEMA = '''
CREATE TABLE IF NOT EXISTS triggers (
    id INTEGER PRIMARY KEY AUTOINCREMENT, agent TEXT NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL, state TEXT NOT NULL,
    created_at REAL NOT NULL, expires_at REAL NOT NULL, since TEXT NOT NULL, fired INTEGER NOT NULL DEFAULT 0, last_fired_at REAL,
    dropped INTEGER NOT NULL DEFAULT 0, dropped_said INTEGER NOT NULL DEFAULT 0, watched TEXT NOT NULL DEFAULT '{}', rests TEXT NOT NULL DEFAULT '[]');
CREATE UNIQUE INDEX IF NOT EXISTS one_active_name ON triggers (agent, name) WHERE state = 'active';
CREATE INDEX IF NOT EXISTS by_state ON triggers (state);
CREATE INDEX IF NOT EXISTS with_losses ON triggers (agent) WHERE dropped > dropped_said;
CREATE TABLE IF NOT EXISTS happened (
    trigger_id INTEGER NOT NULL, number INTEGER NOT NULL, at REAL NOT NULL, leaves TEXT NOT NULL, conid INTEGER NOT NULL,
    symbol TEXT NOT NULL, spent INTEGER NOT NULL, data TEXT NOT NULL, pending INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (trigger_id, number)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, trigger_id INTEGER NOT NULL, agent TEXT NOT NULL, priority INTEGER NOT NULL, how TEXT NOT NULL,
    first_at REAL NOT NULL, last_at REAL NOT NULL, ready_at REAL NOT NULL, merged INTEGER NOT NULL DEFAULT 1, events TEXT NOT NULL,
    call_id INTEGER);
CREATE INDEX IF NOT EXISTS waiting ON inbox (agent, priority DESC, id) WHERE call_id IS NULL;
CREATE INDEX IF NOT EXISTS of_a_trigger ON inbox (trigger_id, call_id);
CREATE INDEX IF NOT EXISTS of_a_call ON inbox (call_id) WHERE call_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT, agent TEXT NOT NULL, given_at REAL NOT NULL, times INTEGER NOT NULL DEFAULT 1,
    counted_at REAL NOT NULL, begun INTEGER NOT NULL DEFAULT 0, begun_by TEXT, begun_at REAL, done_at REAL, outcome TEXT NOT NULL DEFAULT '', content TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS of_an_agent ON calls (agent, counted_at);
CREATE INDEX IF NOT EXISTS not_done ON calls (agent, id) WHERE done_at IS NULL;
CREATE TABLE IF NOT EXISTS agents (agent TEXT PRIMARY KEY, max_per_day INTEGER NOT NULL, min_gap_s REAL NOT NULL);
CREATE TABLE IF NOT EXISTS readers (agent TEXT PRIMARY KEY, reader TEXT NOT NULL, until REAL NOT NULL);
CREATE TABLE IF NOT EXISTS place (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS known (kind TEXT PRIMARY KEY, up_to REAL NOT NULL);
CREATE TABLE IF NOT EXISTS blind (kind TEXT NOT NULL, from_at REAL NOT NULL, to_at REAL NOT NULL);
'''


@dataclass
class Trigger:
    id: int
    agent: str
    name: str
    spec: Dict[str, Any]
    state: str
    created_at: float
    expires_at: float
    since: Dict[str, int]                        # kind -> the newest row of its log when this was registered: older ones are not its
    fired: int
    last_fired_at: Optional[float]
    dropped: int
    watched: Dict[str, Optional[float]]          # '<leaf>' or '<leaf>:<conId>' -> the number last seen
    tree: Any = None
    happened: List[Occurrence] = field(default_factory=list)            # in order of their moment
    leaves: List[Leaf] = field(default_factory=list)
    window: float = 0.0
    waits: List[Tuple[Tuple[int, ...], float]] = field(default_factory=list)      # what can be complete by something NOT happening
    kinds: frozenset = frozenset()
    states: Set[int] = field(default_factory=set)                       # leaves that are so or not
    silences: List[conditions.Silence] = field(default_factory=list)
    ends: Dict[int, Tuple[int, float]] = field(default_factory=dict)          # see ``conditions.ends_of``
    vetoes: Set[int] = field(default_factory=set)                       # leaves that stand in the way of something
    turns: Dict[str, List[Tuple[float, float]]] = field(default_factory=dict)  # of what is so or not: when it turned, and to what number; since this process began
    behind: bool = False                         # there was more to look at than one step takes: it is not over yet
    windows: Dict[str, List[Tuple[float, float]]] = field(default_factory=dict)       # of a fall or a rise "within": see ``conditions.extreme_of``
    seen: Dict[str, List[Tuple[float, float, str, Dict[str, Any]]]] = field(default_factory=dict)      # like ``watched``: the last numbers, when, of what, and what was said of each; since this process began
    pending: Set[int] = field(default_factory=set)                      # of what happened, by number: not looked at yet
    looked: Tuple[float, float] = (-math.inf, 0.0)                      # the moment up to which what happened has been looked at
    judged: float = -math.inf                    # and up to when what did not
    sources: frozenset = frozenset()             # of a condition where it matters what came first: where the things come from
    logs: frozenset = frozenset()                # that it puts together with prices, holdings or a clock: those are heard of at once, and what a log says a second later
    rests: List[float] = field(default_factory=list)                    # with a cooldown: the last moments at which it fired


def named(text: Any, what: str) -> str:
    """The one spelling of a name; ``ValueError`` for what is none."""
    name = str(text or '').strip()
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,39}', name):
        raise ValueError(f'{what} is 1 to 40 letters, digits, dots, dashes or underscores, not {str(text)[:60]!r}')
    return name


def when_busy(stated: Any, leaves: List[Leaf]) -> Dict[str, Any]:
    """``latest`` | ``batch[:SECONDS[:MAX]]`` | ``queue[:MAX]`` | ``drop`` as a mapping. Nothing stated: the
    newest of a price or a time, and everything else together, two seconds after the first of it."""
    may_drop = not any(leaf.kind in (ORDER, POSITION) for leaf in leaves)
    if stated in (None, ''):
        stated = LATEST if all(leaf.kind in (PRICE, TIME) for leaf in leaves) else BATCH
    how, _, rest = str(stated).strip().lower().partition(':')
    limits = rest.split(':') if rest else []
    try:
        if how in (LATEST, DROP) and not limits:
            answer = {'how': how}
        elif how == BATCH and len(limits) <= 2:
            answer = {'how': BATCH, 'seconds': conditions.seconds(limits[0]) if limits else 2.0,
                      'max': int(limits[1]) if len(limits) > 1 else 20}
        elif how == QUEUE and len(limits) <= 1:
            answer = {'how': QUEUE, 'max': int(limits[0]) if limits else (20 if may_drop else 500)}
        else:
            raise ValueError
        if not 1 <= answer.get('max', 1) <= (100 if how == BATCH else 500) or answer.get('seconds', 1) > 3600:
            raise ValueError
    except ValueError:
        raise ValueError(f'when busy: latest, batch[:SECONDS[:MAX]] (at most 1h and 100), queue[:MAX] (at most 500) or drop; '
                         f'not {stated!r}') from None
    if not may_drop and how in (DROP, LATEST):
        raise ValueError(f'"{how}" loses signals, and this trigger is about orders or holdings: use batch or queue')
    return answer


class TriggerBook:
    """See the module."""

    def __init__(self, path: str):
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        version = self.db.execute('PRAGMA user_version').fetchone()[0]
        if version not in (0, _VERSION) or (version == 0 and self.db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table'").fetchone()):
            self.db.close()
            raise ValueError(f'{path} was written by another version of the triggers ({version}, this is {_VERSION}): move it away to start with an empty inbox')
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=NORMAL')
        try:
            self.db.executescript(f'BEGIN IMMEDIATE; {_SCHEMA} PRAGMA user_version = {_VERSION}; COMMIT;')    # all of it, or a file that is still empty
        except sqlite3.Error:
            self.db.close()
            raise
        up_to = {row['kind']: row['up_to'] for row in self.db.execute('SELECT * FROM known')}
        self.known: Dict[str, float] = {kind: at for kind, at in up_to.items() if ' ' not in kind}      # kind -> up to when what happened of it is known
        self.blind: List[Tuple[str, float, float]] = [tuple(row) for row in self.db.execute('SELECT kind, from_at, to_at FROM blind')]       # (kind, from, to): nobody could look
        self.away: Set[str] = set()                          # kinds that nobody can look at just now: the service keeps it
        self.fate: Callable[[Trigger, List[Leaf], float], List[Dict[str, Any]]] = lambda _trigger, _leaves, _at: []          # what became of the orders that these are about, if all have ended: the service knows
        # conId -> since when nobody can see its price, where that of others can be seen; kept, for a restart does not make it seen
        self.dark: Dict[int, float] = {int(kind.partition(' ')[2]): at for kind, at in up_to.items() if ' ' in kind}
        self._read_here: Set[str] = set()                    # kinds that this process has read to their end once
        self._lagging: Dict[str, float] = {}                 # kind -> since when something waits for it to say more
        self._last_at = -math.inf                            # when anything was last asked of this
        self.unread: Set[str] = set()                        # logs that have more than what was handed over
        self._clock_again: Dict[Tuple[int, int], float] = {}     # (trigger, leaf) -> when its calendar is asked again
        self._tidied_at = self._noted_at = -math.inf
        self._load()

    def _load(self) -> None:
        self._active: Dict[int, Trigger] = {}
        for row in self.db.execute('SELECT * FROM triggers WHERE state = ? ORDER BY id', [_ACTIVE]).fetchall():
            try:
                self._active[row['id']] = self._read(row)
            except (ValueError, KeyError, TypeError) as ex:          # written by an earlier release that took it: the others go on
                logging.warning('triggers: %s of %s is not understood any more and has ended: %s', row['name'], row['agent'], ex)
                self.db.execute('UPDATE triggers SET state = ?, expires_at = MIN(expires_at, ?) WHERE id = ?', [_UNREAD, time.time(), row['id']])

    def close(self) -> None:
        with contextlib.suppress(sqlite3.Error):
            self._note_numbers()
        self.db.close()

    def _note_numbers(self) -> None:
        """The last prices, and the highest that a fall counts from: they are not written down with every price."""
        self.db.executemany('UPDATE triggers SET watched = ? WHERE id = ?', [
            (json.dumps(trigger.watched), trigger.id) for trigger in self.active() if any(leaf.test in conditions.MOVES for leaf in trigger.leaves)])

    @contextlib.contextmanager
    def _durably(self) -> Iterator[None]:
        """It is on the disk when this ends, and all that was written before it: leave to act that a power failure takes back is given twice."""
        self.db.executescript('PRAGMA synchronous=FULL; PRAGMA fullfsync=ON')
        try:
            yield
        finally:
            self.db.executescript('PRAGMA synchronous=NORMAL; PRAGMA fullfsync=OFF')

    def _memory(self, of: Optional[List[Trigger]] = None) -> Dict[int, Dict[str, Any]]:
        """What is not written with every price: where each number stands, the highest that a fall counts from, when it turned."""
        return {trigger.id: {'watched': dict(trigger.watched), 'looked': trigger.looked, 'judged': trigger.judged, 'behind': trigger.behind,
                             **{name: {key: list(each) for key, each in getattr(trigger, name).items()} for name in ('seen', 'windows', 'turns')}}
                for trigger in (self.active() if of is None else of)}

    @contextlib.contextmanager
    def _whole(self, before: Optional[Dict[int, Dict[str, Any]]] = None) -> Iterator[None]:
        """All of it is written, or none of it, and then what is in memory is what it was (``before``: taken earlier than now)."""
        if self.db.in_transaction:                           # part of a larger one
            yield
            return
        before = self._memory() if before is None else before
        known, blind = dict(self.known), self.blind
        try:
            self.db.execute('BEGIN IMMEDIATE')
            yield
            self.db.execute('COMMIT')
        except BaseException:
            if self.db.in_transaction:                       # a full disk has rolled it back by itself
                self.db.execute('ROLLBACK')
            self.known, self.blind = known, blind
            before = {**self._memory(), **before}            # of those that were not touched
            self._load()
            for number, kept in before.items():
                if number in self._active:
                    vars(self._active[number]).update(kept)
            raise

    def _read(self, row) -> Trigger:
        fields = {name: row[name] for name in row.keys() if name != 'dropped_said'}
        trigger = Trigger(**{**fields, **{name: json.loads(row[name]) for name in ('spec', 'watched', 'since', 'rests')}})
        trigger.tree = conditions.parse(trigger.spec['when'])
        trigger.leaves = conditions.leaves(trigger.tree)
        trigger.kinds = frozenset(leaf.kind for leaf in trigger.leaves)
        trigger.window, trigger.waits = conditions.longest_window(trigger.tree), conditions.waits(trigger.tree)
        trigger.states, trigger.silences = conditions.states(trigger.tree), conditions.silences(trigger.tree)
        trigger.vetoes = conditions.stand_against(trigger.tree)
        contract = {leaf.index: trigger.spec['listings'].get(str(leaf.index), {}).get('conId', leaf.subject.upper()) for leaf in trigger.leaves}
        trigger.ends = conditions.ends_of(trigger.tree, lambda one, other: contract[one.index] == contract[other.index])
        trigger.happened = sorted((Occurrence(each['number'], each['at'], tuple(json.loads(each['leaves'])), each['conid'], each['symbol'],
                                              bool(each['spent']), json.loads(each['data'])) for each in self.db.execute(
            'SELECT * FROM happened WHERE trigger_id = ?', [trigger.id])), key=lambda each: each.moment)
        trigger.pending = {number for (number,) in self.db.execute('SELECT number FROM happened WHERE trigger_id = ? AND pending = 1', [trigger.id])}
        trigger.looked = max((each.moment for each in trigger.happened if each.number not in trigger.pending), default=trigger.looked)
        sources = frozenset(leaf.kind for leaf in trigger.leaves if leaf.index not in trigger.states)
        joined = not conditions.stands_alone(trigger.tree)
        trigger.sources = sources - {TIME, START} if trigger.waits or trigger.spec['cooldown_s'] or joined else frozenset()
        trigger.logs = sources & {SIGNAL, ORDER} if joined and sources - {SIGNAL, ORDER, START} else frozenset()
        return trigger

    # ── triggers ─────────────────────────────────────────────────────────────

    def active(self, agent: Optional[str] = None) -> List[Trigger]:
        return [each for each in self._active.values() if agent is None or each.agent == agent]

    def add(self, agent: str, name: str, spec: Dict[str, Any], now: float, since: Optional[Dict[str, int]] = None) -> Trigger:
        """``spec``: ``when`` (a condition), ``expires_s``, and optionally ``ask``, ``note``, ``attach``, ``repeat``,
        ``cooldown_s``, ``priority``, ``when_busy``; and ``listings``, what a price leaf was resolved to. ``since``:
        the newest row of each log; what is older is not this trigger's."""
        agent, name = named(agent, 'an agent'), named(name, "a trigger's name")
        if any(each.name == name for each in self.active(agent)):
            raise ValueError(f'{agent} has an active trigger called {name!r}: remove it first, or take another name')
        if len(self._active) >= MAX_TRIGGERS:
            raise ValueError(f'{MAX_TRIGGERS} triggers are active, which is the most there can be')
        if (waiting := self.waiting(agent) + len(self._losses(agent))) >= MAX_WAITING:
            raise ValueError(f'{waiting} signals of {agent} wait and nobody collects them: `mmr triggers wait` first')
        tree = conditions.parse(spec['when'])
        leaves = conditions.leaves(tree)
        life, cooldown, priority = spec.get('expires_s'), spec.get('cooldown_s'), spec.get('priority') or 0
        if isinstance(life, bool) or not isinstance(life, (int, float)) or not 0 < life <= MAX_LIFE_S:
            raise ValueError('a trigger states when it expires, at most 90d from now')
        if cooldown is not None and (isinstance(cooldown, bool) or not isinstance(cooldown, (int, float)) or not 0 <= cooldown <= MAX_LIFE_S):
            raise ValueError(f'a cooldown is a number of seconds, not {cooldown!r}')
        if cooldown and not spec.get('repeat'):
            raise ValueError('a cooldown is for a trigger that repeats')
        if isinstance(priority, bool) or not isinstance(priority, int) or abs(priority) > 1000:
            raise ValueError(f'a priority is a whole number up to 1000, not {priority!r}')
        if spec.get('repeat') and cooldown is None and all(leaf.kind in (PRICE, POSITION) for leaf in leaves):
            cooldown = PRICE_COOLDOWN_S         # a price that trembles around its level gets there again and again
        words = {name: str(spec.get(name) or '') for name in ('ask', 'note')}
        attach = [str(each) for each in spec.get('attach') or []]
        for which, text in words.items():
            if len(text) > MAX_WORDS:                        # half an instruction can be the opposite of the whole one
                raise ValueError(f'--{which} has {len(text)} characters, and {MAX_WORDS} is the most: nothing of it is left out, say it shorter')
        if len(attach) > 10 or any(len(each) > MAX_COMMAND for each in attach):
            raise ValueError(f'at most 10 commands are attached, of at most {MAX_COMMAND} characters each')
        kept = {'when': spec['when'], **words, 'attach': attach, 'repeat': bool(spec.get('repeat')),
                'cooldown_s': float(cooldown or 0.0), 'priority': priority, 'when_busy': when_busy(spec.get('when_busy'), leaves),
                'listings': dict(spec.get('listings') or {}), 'pairs': dict(spec.get('pairs') or {}), 'role': str(spec.get('role') or 'operator')[:40],
                'only_reduces': bool(spec.get('only_reduces'))}
        with self._whole():
            number = self.db.execute('INSERT INTO triggers (agent, name, spec, state, created_at, expires_at, since) VALUES (?, ?, ?, ?, ?, ?, ?)',
                                     [agent, name, json.dumps(kept), _ACTIVE, now, now + life, json.dumps(since or {})]).lastrowid
            trigger = self._active[number] = self._read(self.db.execute('SELECT * FROM triggers WHERE id = ?', [number]).fetchone())
            for leaf in leaves:
                if leaf.kind == TIME:
                    moment = trigger.watched[f'next:{leaf.index}'] = clock.next_after(clock.read(leaf.subject), now, now)
                    if moment is None:
                        raise ValueError(f'{leaf.subject} is over')
                    if moment >= trigger.expires_at and all(each.kind == TIME for each in leaves):
                        raise ValueError(f'it expires before it is {leaf.subject}: state a longer --expires')
            for silence in trigger.silences:
                self._begins(trigger, now, silence, 'it was set')
            self._save(trigger)
        return trigger

    def _begins(self, trigger: Trigger, at: float, silence: conditions.Silence, since: str, over: bool = False) -> None:
        """From here on it is counted how long nothing came. Each "no" has starts of its own; one that can never be complete is forgotten. ``over``: what it
        waits for cannot come any more."""
        ended = [each.number for each in trigger.happened if silence.start in each.leaves and each.at <= at <= each.at + silence.within]
        self._forget(trigger, ended)
        if not over and (not silence.for_good or since != 'it came' and not any(at <= each.at <= at + silence.within and not silence.ends.isdisjoint(each.leaves) for each in trigger.happened)):
            what = ' or '.join(conditions.leaf_in_words(leaf) for leaf in trigger.leaves if leaf.index in silence.ends)
            self._remember(trigger, Occurrence(self.advance('events', 1), at, (silence.start,), data={'kind': START, 'at': at, 'since': since, 'of': what}))
        elif conditions.is_only_silences(trigger.tree) and not any(each.start in one.leaves for each in trigger.silences for one in trigger.happened):
            self._end(trigger, _ENDED if over else _OVER)  # it came, and does not come twice: nothing is waited for any more, or still to be told

    def _forget(self, trigger: Trigger, numbers: List[int]) -> None:
        if numbers:
            trigger.happened = [each for each in trigger.happened if each.number not in numbers]
            trigger.pending.difference_update(numbers)
            self.db.executemany('DELETE FROM happened WHERE trigger_id = ? AND number = ?', [(trigger.id, number) for number in numbers])

    def _remember(self, trigger: Trigger, one: Occurrence, pending: bool = False) -> None:
        bisect.insort(trigger.happened, one, key=lambda each: each.moment)
        if pending:
            trigger.pending.add(one.number)
        self.db.execute('INSERT INTO happened VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                        [trigger.id, one.number, one.at, json.dumps(one.leaves), one.conid, one.symbol, one.spent, json.dumps(one.data), pending])

    def remove(self, agent: str, name: str) -> Tuple[Trigger, int]:
        """The trigger, and how many of its signals waited and are not told any more."""
        agent = named(agent, 'an agent')
        trigger = next((each for each in self.active(agent) if each.name == str(name).strip()), None)
        if trigger is None:
            known = ', '.join(sorted(each.name for each in self.active(agent)))
            raise ValueError(f'{agent} has no active trigger called {name!r}' + (f'; there are: {known}' if known else ''))
        with self._whole():
            untold = self.db.execute('SELECT COALESCE(SUM(merged), 0) FROM inbox WHERE trigger_id = ? AND call_id IS NULL', [trigger.id]).fetchone()[0]
            self.db.execute('DELETE FROM inbox WHERE trigger_id = ? AND call_id IS NULL', [trigger.id])
            trigger.dropped += untold
            self._end(trigger, _REMOVED)                     # its answer says so, and `list --all` keeps it: no call is made of it
            self.db.execute('UPDATE triggers SET dropped_said = dropped_said + ? WHERE id = ?', [untold, trigger.id])
        return trigger, untold

    def _end(self, trigger: Trigger, state: str) -> None:
        trigger.state = state
        if state == _EXPIRED:
            trigger.watched['untold'] = True                  # until the next call of its agent has named it
        self._active.pop(trigger.id, None)
        self._save(trigger)
        self.db.execute('DELETE FROM happened WHERE trigger_id = ?', [trigger.id])

    def _save(self, trigger: Trigger) -> None:
        self.db.execute('UPDATE triggers SET state = ?, watched = ?, fired = ?, last_fired_at = ?, dropped = ? WHERE id = ?', [
            trigger.state, json.dumps(trigger.watched), trigger.fired, trigger.last_fired_at, trigger.dropped, trigger.id])

    # ── what happened ────────────────────────────────────────────────────────

    def event(self, at: float, now: float, conid: int, event: Dict[str, Any], place: Optional[int] = None, also: str = '') -> List[str]:
        """A row of a log - a signal, what became of an order - for every trigger that asks for it. The names of
        the triggers that fired. ``also``: another name of its instrument. ``place``: its number there, kept with what it did, so that a restart in between
        neither misses it nor takes it twice."""
        self._goes_on(now)
        with self._whole():
            asked = self._write_down(at, now, conid, event, place, also)
            return [trigger.name for trigger in asked if self._look(trigger, now)]

    def _write_down(self, at: float, now: float, conid: int, event: Dict[str, Any], place: Optional[int], also: str) -> List[Trigger]:
        """For every trigger that asks for it: those."""
        kind, event = SIGNAL if event['kind'] == SIGNAL else ORDER, {'at': min(at, now), **event}
        stated, at = at, max(min(at, now), math.nextafter(self.known.get(kind, -math.inf), math.inf))
        if at > stated:                                      # and after a restart it counts as from the same moment
            self._note_known()
        asking = []
        for trigger in self.active():
            asked = [leaf.index for leaf in trigger.leaves if conditions.is_asked_for(leaf, event) or also and conditions.is_asked_for(leaf, {**event, 'symbol': also})]
            if asked and (place is None or place > trigger.since.get(kind, 0)):
                self._happens(trigger, asked, at, conid, event)
                asking.append(trigger)
        if place is not None:
            self.set_place(kind, place)
        return asking

    def rows(self, rows: List[Tuple[float, str, int, Optional[Dict[str, Any]], str]], places: Dict[str, int], unread: Set[str], now: float) -> List[str]:
        """What was read of the logs, ``(when, kind, its number there, the event, another name of its instrument)``, and up to where each is
        read: all of it or nothing. ``unread``: the logs that have more, or that could not be read; who puts together what comes from
        there and from elsewhere looks at nothing before it has all."""
        self._goes_on(now)
        self.unread = unread | {row[1] for row in rows}      # until it is written down it was not read
        with self._whole():
            for at, kind, number, event, also in sorted(rows, key=lambda row: row[0]):
                if event is not None and 'lost' in event:
                    self.lose(kind, event['lost'], number, now)
                elif event is not None:
                    self._write_down(event['at'], now, event['conid'], event, number, also)
            for kind, place in places.items():
                self.set_place(kind, place)
        self.unread = unread
        # All of it is there before any of it is looked at.
        with self._whole():
            return [trigger.name for trigger in self.active() if trigger.pending and self._look(trigger, now)]

    def level(self, at: float, conid: int, kind: str, number: float, said: Dict[str, Any], now: Optional[float] = None) -> List[str]:
        """A new price of an instrument, or the day's result of a holding in percent."""
        at = max(at, math.nextafter(self.known.get(kind, -math.inf), math.inf))
        self._goes_on(at if now is None else now)
        asking = [trigger for trigger in self.active() if any(
            leaf.kind == kind and trigger.spec['listings'].get(str(leaf.index), {}).get('conId', conid) == conid for leaf in trigger.leaves)]
        before_it = self._memory(asking)                     # an input that cannot be written is given again, and finds all as it was
        details = {name: said[name] for name in ('data', 'traded_at', 'instrument') if name in said}
        seen: List[tuple] = []
        highs: List[Trigger] = []                            # with a new high or low that a move counts from, however long: a restart would miss it
        stood: Dict[int, float] = {}                         # trigger -> where the number was before this, wherever a move counts from
        for trigger in asking:
            for leaf in trigger.leaves:
                if leaf.kind != kind or trigger.spec['listings'].get(str(leaf.index), {}).get('conId', conid) != conid:
                    continue
                if kind == POSITION and leaf.subject != 'any' and leaf.subject.upper() != str(said.get('symbol')).upper():
                    continue
                key = f'{leaf.index}:{conid}' if kind == POSITION else str(leaf.index)
                before = trigger.watched.get(key)
                last = trigger.watched.get(f'last:{key}') if leaf.test in conditions.MOVES else before
                if last is not None:
                    stood[trigger.id] = last
                if leaf.test in conditions.MOVES:
                    trigger.watched[f'last:{key}'] = number
                trigger.seen[key] = [*trigger.seen.get(key, []), (number, at, str(said.get('symbol') or ''), details)][-LAST_ONES if leaf.index in trigger.states else -1:]
                if leaf.within and number > 0:
                    extreme = conditions.extreme_of(leaf, trigger.windows.setdefault(key, []), at, number)
                    before = extreme if before is not None else None
                after, there = conditions.level_reached(leaf, before, number)
                if there and leaf.within and not (self._cooling(trigger, at) and not trigger.waits):
                    trigger.windows[key] = [(at, number)]    # the next fall is one from here
                there = there and leaf.index not in trigger.states and at >= trigger.created_at      # it is so from now on, or was so before anybody asked: nothing that happened
                if there and leaf.test in conditions.MOVES and self._cooling(trigger, at) and not trigger.waits:
                    continue                    # where it counts from stays: what is left of the move is told after the rest
                if there or (before is None) != (after is None) or conditions.is_there(leaf, before) != conditions.is_there(leaf, after):
                    seen.append((trigger, leaf, key, before, after, there))
                else:
                    trigger.watched[key] = after        # it only moved: not worth a write, and nothing that a restart would miss
                    if after != before and leaf.test in ('falls_pct', 'rises_pct') and not leaf.within:
                        highs.append(trigger)
        if not seen and not highs:
            return []
        fired: List[str] = []
        with self._whole(before_it):
            for trigger in highs:
                self._save(trigger)
            # From 9 to 11 it passed 10 before it got to 11: two things that happened, in that order.
            asked: Dict[Tuple[int, float], Tuple[Trigger, List[int], Optional[float]]] = {}
            for trigger, leaf, key, before, after, there in seen:
                began = self._cannot_be_judged(trigger) if before is None and trigger.waits else math.inf
                trigger.watched[key] = after
                if began < math.inf:
                    self._can_be_judged_from(trigger, began)
                if leaf.index in trigger.states:             # it is so from now on, or no more
                    trigger.turns[key] = [*trigger.turns.get(key, []), (at, number)][-50:]
                if before is None:
                    trigger.watched[f'since:{key}'] = at
                if there:
                    way = conditions.way_to(leaf, before, stood.get(trigger.id, before), number)
                    asked.setdefault((trigger.id, way), (trigger, [], before))[1].append(leaf.index)
                else:
                    self._save(trigger)
            for (_id, _way), (trigger, leaves, before) in sorted(asked.items(), key=lambda each: each[0]):
                if trigger.state == _ACTIVE:
                    self._happens(trigger, leaves, at, conid, {**said, 'was': before})
                    if self._look(trigger, at if now is None else now) and trigger.name not in fired:
                        fired.append(trigger.name)
        return fired

    def tick(self, now: float, read_to: Union[float, Dict[str, float], None] = None) -> List[str]:
        """What the passing of time alone does: conditions that something did NOT happen, and expiry. ``read_to``: at
        this moment every source, or these kinds of it, had been read to its end."""
        self._goes_on(now)
        if read_to is not None:
            for kind in (SIGNAL, ORDER, PRICE, POSITION):
                stated = read_to.get(kind) if isinstance(read_to, dict) else read_to
                if stated is not None:
                    self._looked_up_to(kind, min(stated, now))
            if now - self._noted_at >= 2.0:              # what was decided up to there stands after a restart as well
                self._noted_at = now
                self._note_known()
                self._note_numbers()
        due = [trigger for trigger in self.active() if trigger.pending or (trigger.waits and trigger.happened) or self._over(trigger, now)
               or TIME in trigger.kinds and self._next_time(trigger, now)[0] <= now]
        fired: List[str] = []
        if due or now - self._tidied_at > 86400:
            with self._whole():
                self._tidy(now)
                for trigger in due:
                    if trigger.state == _ACTIVE and self._look(trigger, now):
                        fired.append(trigger.name)
                    if trigger.state == _ACTIVE and self._over(trigger, now) and not trigger.behind:
                        self._end(trigger, _EXPIRED)
        return fired

    def _next_time(self, trigger: Trigger, now: float) -> Tuple[float, List[Leaf]]:
        """The earliest moment of its times that has not been dealt with, and all that say it. A calendar that could not be read is asked again once a minute."""
        comes: List[Tuple[float, Leaf]] = []
        for leaf in trigger.leaves:
            if leaf.kind != TIME:
                continue
            key, last = f'next:{leaf.index}', trigger.watched.get(f'unread:{leaf.index}')
            if last is not None and now >= self._clock_again.get((trigger.id, leaf.index), -math.inf):
                self._comes_after(trigger, leaf, last, now)
            moment = trigger.watched.get(key)
            if moment is not None:
                comes.append((moment, leaf))
        first = min((moment for moment, _leaf in comes), default=math.inf)
        return first, [leaf for moment, leaf in comes if moment == first]

    def _comes_after(self, trigger: Trigger, leaf: Leaf, last: float, now: float) -> None:
        """When it comes after ``last``, which was dealt with; where nobody can tell, that is kept and asked again."""
        key, unread = f'next:{leaf.index}', f'unread:{leaf.index}'
        try:
            trigger.watched[key] = clock.next_after(clock.read(leaf.subject), last, trigger.created_at)
            trigger.watched.pop(unread, None)
        except ValueError as ex:
            logging.warning('triggers: when %s comes next is not known, and asked again: %s', leaf.subject, ex)
            trigger.watched[key], trigger.watched[unread] = None, last
            self._clock_again[trigger.id, leaf.index] = now + 60.0

    def _times_came(self, trigger: Trigger, now: float) -> bool:
        """Every moment up to now is a thing that happened, each once, however many ask for it: a moment ago, or while this service was away.
        False: there are more than one step takes."""
        for _ in range(AT_ONCE):
            at, leaves = self._next_time(trigger, now)
            if not leaves or at > now or at >= trigger.expires_at or trigger.state != _ACTIVE:
                return True
            says: Dict[str, None] = {}
            for leaf in leaves:
                self._comes_after(trigger, leaf, at, now)    # first: it is dealt with, whatever comes of finding the next
                try:
                    says[clock.in_words(clock.read(leaf.subject), at)] = None
                except ValueError as ex:
                    says[str(ex)] = None
            self._happens(trigger, [leaf.index for leaf in leaves], at, 0, {
                'kind': TIME, 'time': ' and '.join(dict.fromkeys(leaf.subject for leaf in leaves)), 'at': at, 'says': '; '.join(filter(None, says))})
        return False

    def held(self, conids: Set[int], at: float) -> None:
        """These holdings there are: one that is gone loses nothing any more."""
        for trigger in self.active():
            sold = [key for leaf in trigger.leaves if leaf.index in trigger.states and leaf.kind == POSITION for key in list(trigger.watched)
                    if key.startswith(f'{leaf.index}:') and int(key.partition(':')[2]) not in conids]
            for key in sold:
                trigger.seen[key] = [*(before := trigger.seen.get(key, [])), (0.0, at, before[-1][2] if before else '', {})][-LAST_ONES:]
            gone = [key for key in sold if trigger.watched[key] != 0.0]
            for key in gone:
                trigger.watched[key] = 0.0
                trigger.turns[key] = [*trigger.turns.get(key, []), (at, 0.0)][-50:]
            if gone:
                self._save(trigger)

    def _are_so(self, trigger: Trigger, at: float) -> Tuple[List[int], List[Dict[str, Any]]]:
        """Of what has to be so, what was AT that moment (``~index``: nobody knows), and the numbers that say it. An event can be
        read a moment after the price that followed it, or long after."""
        so, said = [], []
        for leaf in trigger.leaves:
            if leaf.index not in trigger.states:
                continue
            keys = [key for key in trigger.watched if key == str(leaf.index) or leaf.kind == POSITION and re.fullmatch(rf'{leaf.index}:\d+', key)]
            views = {key: self._view(trigger, leaf.kind, key, at) for key in keys}
            there = [key for key, view in views.items() if view is not None and conditions.is_there(leaf, view[0])]
            nobody_looked = not keys and (leaf.kind == PRICE or leaf.kind not in self._read_here or self.known.get(leaf.kind, -math.inf) < trigger.created_at)
            if leaf.kind in self.away or leaf.kind == PRICE and self._contract(trigger, leaf) in self.dark or not there and (nobody_looked or None in views.values()):
                so.append(~leaf.index)
            elif there:
                so.append(leaf.index)
            for key in (there or keys)[:3]:
                if (view := views[key]) is None:
                    continue
                number, when, details = view
                of = trigger.seen[key][-1][2] or leaf.subject
                if details is None:                          # on which side it was is known, and not where
                    last = trigger.seen[key][-1][3].get('instrument')
                    said.append({'kind': leaf.kind, 'of': of, 'is': conditions.leaf_in_words(leaf), 'so': conditions.is_there(leaf, number), 'since_at': when, **({'instrument': last} if last else {})})
                elif leaf.kind == PRICE:
                    said.append({'kind': PRICE, 'of': of, 'price': number, 'quoted_in': trigger.spec['listings'].get(str(leaf.index), {}).get('quoted_in', 'not known'), 'at': when, **details})
                else:
                    said.append({'kind': POSITION, 'of': of, 'day_pct': round(number, 2), 'at': when, **details})
        return so, said

    def _view(self, trigger: Trigger, kind: str, key: str, at: float) -> Optional[Tuple[float, float, Optional[Dict[str, Any]]]]:
        """``(number, when, what was said of it)`` of what was so at that moment; of longer ago only where the number was when it turned is
        kept, and nothing is said. None: not known, for this process had not seen one yet, or nobody could look since the last one."""
        details: Optional[Dict[str, Any]] = None
        number, when, _name, details = next((each for each in reversed(trigger.seen.get(key, [])) if each[1] <= at), (0.0, math.inf, '', None))
        if details is None:
            when, number = next(((turned, to) for turned, to in reversed(trigger.turns.get(key, [])) if turned <= at), (math.inf, 0.0))
        kinds = (kind, f'{PRICE} {trigger.spec["listings"].get(key, {}).get("conId")}' if kind == PRICE else kind)
        if when > at or any(each in kinds and since < at and until > when for each, since, until in self.blind):
            return None
        return number, when, details

    def missed(self, kind: str, until: float, at_least: float = 0.0) -> None:
        """Nobody could look until now, for however short a time, and it is known that nobody could."""
        since = max(self.known.get(kind, -math.inf), min((trigger.created_at for trigger in self.active() if kind in trigger.kinds), default=until))
        if until - since > at_least:
            with self._whole():
                self._is_blind(kind, since, until)
        self.known[kind] = max(self.known.get(kind, -math.inf), until - SETTLES_S)            # there is no more to know of it

    def _looked_up_to(self, kind: str, stated: float) -> None:
        """All there was of this kind up to ``stated`` is known: but for the time that nobody looked."""
        self._read_here.add(kind)
        if stated - SETTLES_S > self.known.get(kind, -math.inf):
            self._lagging.pop(kind, None)
        asking = [trigger.created_at for trigger in self.active() if kind in trigger.kinds]
        since = max(self.known.get(kind, -math.inf), min(asking, default=stated))
        if stated - since > BLIND_S.get(kind, math.inf) + SETTLES_S:
            self._is_blind(kind, since, stated)
        self.known[kind] = max(self.known.get(kind, -math.inf), stated - SETTLES_S)

    def _is_blind(self, kind: str, since: float, until: float) -> None:
        self.blind = [each for each in self.blind if each[2] > until - conditions.MAX_WINDOW_S - KEPT_S] + [(kind, since, until)]
        self.db.execute('INSERT INTO blind VALUES (?, ?, ?)', self.blind[-1])

    def _note_known(self) -> None:
        self.db.executemany('INSERT OR REPLACE INTO known VALUES (?, ?)', list(self.known.items()))

    def _not_known(self, trigger: Trigger, match: conditions.Match) -> List[Dict[str, Any]]:
        """Of what the match says did not happen: where nobody could have seen it."""
        said = []
        for begins, ends, indices in match.absent:
            for leaf in trigger.leaves:
                if leaf.index not in indices:
                    continue
                if leaf.index in trigger.states:
                    said.append({'leaf': 'state', 'of': conditions.leaf_in_words(leaf), 'from_at': begins, 'to_at': ends})
                    continue
                kinds = (leaf.kind, f'{PRICE} {self._contract(trigger, leaf)}' if leaf.kind == PRICE else leaf.kind)
                gaps = [(since, until) for kind, since, until in self.blind if kind in kinds and since < ends and until > begins]
                first = trigger.watched.get(f'since:{leaf.index}') if leaf.kind == PRICE else None
                if first is not None and first > begins and first - trigger.created_at >= 1.0:         # it takes a moment to see a first price
                    gaps.append((trigger.created_at, first))
                if gaps:
                    said.append({'leaf': leaf.kind, 'of': leaf.subject, 'from_at': max(begins, min(gap[0] for gap in gaps)), 'to_at': min(ends, max(gap[1] for gap in gaps))})
        for leaf in trigger.leaves:                          # it was not waited for any longer, and another one may have belonged to it
            known = self.known.get(leaf.kind, -math.inf)
            if leaf.kind in (trigger.sources & {SIGNAL, ORDER} if trigger.waits else trigger.logs) and leaf.index not in trigger.states and known < match.last[0] \
                    and not any(each['leaf'] == leaf.kind and each['of'] == leaf.subject for each in said):
                said.append({'leaf': leaf.kind, 'of': leaf.subject, 'from_at': max(known, match.first[0], trigger.created_at), 'to_at': match.last[0]})
        return said

    @staticmethod
    def _did_not_come(trigger: Trigger, match: conditions.Match) -> List[Dict[str, Any]]:
        """What the match says did not happen: of two silences or more it is not clear otherwise which one it was."""
        return [{'of': ' or '.join(conditions.leaf_in_words(leaf) for leaf in trigger.leaves if leaf.index in indices), 'from_at': begins, 'to_at': ends}
                for begins, ends, indices in match.absent if trigger.states.isdisjoint(indices)]

    def _known(self, trigger: Trigger, now: float) -> float:
        """Up to when it is known what happened, and what did not, of all that this trigger asks for."""
        # What comes after a moment of its clock that was not dealt with yet is not known before that.
        clocks = [math.nextafter(self._next_time(trigger, now)[0], -math.inf)] if TIME in trigger.kinds else []
        return min([now, *clocks, *(self.known.get(kind, -math.inf) for kind in trigger.kinds - {TIME, START})])

    @staticmethod
    def _contract(trigger: Trigger, leaf: Leaf) -> Any:
        return trigger.spec['listings'].get(str(leaf.index), {}).get('conId')

    def _seen_to(self, trigger: Trigger) -> Dict[int, float]:
        """The leaves of prices of which nothing is known just now, to up to when it is: never, where none has come yet."""
        return {leaf.index: -math.inf if trigger.watched.get(str(leaf.index)) is None else self.dark[self._contract(trigger, leaf)] for leaf in trigger.leaves
                if leaf.kind == PRICE and leaf.index not in trigger.states and (trigger.watched.get(str(leaf.index)) is None or self._contract(trigger, leaf) in self.dark)}

    def unlit(self, conid: int, since: float) -> None:
        """Nobody can see the price of this contract any more; it could be seen up to then."""
        if conid not in self.dark:
            with self._whole():
                self.db.execute('INSERT OR REPLACE INTO known VALUES (?, ?)', [f'{PRICE} {conid}', since])
            self.dark[conid] = since

    def lit(self, conid: int, until: float, gap: bool = True) -> None:
        """It can be seen again. ``gap`` False: it could be all the time."""
        with self._whole():
            if gap and until > self.dark[conid]:
                self._is_blind(f'{PRICE} {conid}', self.dark[conid], until)
            self.db.execute('DELETE FROM known WHERE kind = ?', [f'{PRICE} {conid}'])
        for trigger in self.active():
            if any(leaf.kind == PRICE and self._contract(trigger, leaf) == conid for leaf in trigger.leaves):
                self._can_be_judged_from(trigger, self._cannot_be_judged(trigger))
        del self.dark[conid]

    @staticmethod
    def _can_be_judged_from(trigger: Trigger, began: float) -> None:
        """What began then waited for something of which nothing was known. Something is now: all from there on is looked at again, in its order."""
        trigger.judged, trigger.looked = min(trigger.judged, began), min(trigger.looked, (began, -math.inf))

    def _cannot_be_judged(self, trigger: Trigger) -> float:
        """When the first thing began that waits for something not to happen of which it is not known whether it did: the next price will say
        of what time that is. ``inf``: there is none."""
        seen_to = self._seen_to(trigger) if trigger.waits else {}
        unknown = [each for each in conditions.waits_for(trigger.tree, seen_to) if each.until < math.inf] if seen_to else []
        return min((one.at for one in trigger.happened for each in unknown if not one.spent and one.at + each.within > each.until and not each.begins.isdisjoint(one.leaves)), default=math.inf)

    def _over(self, trigger: Trigger, now: float) -> bool:
        """Its time is up, and nothing from before that can turn up any more. A row of a log can, however long the log
        cannot be read; a price or a holding is waited for only where its absence would mean something, and not for ever."""
        if now < trigger.expires_at:
            return False
        logs = min([now, *(self.known.get(kind, -math.inf) for kind in trigger.kinds & {SIGNAL, ORDER})])
        return logs >= trigger.expires_at and (not trigger.waits or now >= trigger.expires_at + LATE_S
                                               or self._known(trigger, now) >= trigger.expires_at and self._cannot_be_judged(trigger) == math.inf)

    @staticmethod
    def _cooling(trigger: Trigger, at: float) -> bool:
        rest = trigger.spec['cooldown_s']                     # what is heard of late can be from long before the last time, and between two
        if not rest or not trigger.rests:
            return False
        nearest = bisect.bisect(trigger.rests, at)
        return any(abs(at - moment) < rest for moment in trigger.rests[max(0, nearest - 1):nearest + 1]) or len(trigger.rests) >= MAX_RESTS and nearest == 0

    def _rests(self, trigger: Trigger, at: float) -> None:
        """It fired at this moment. The moments are kept for as long as a log can still say something of that time."""
        old = min([at, *(self.known.get(kind, -math.inf) for kind in trigger.sources & {SIGNAL, ORDER})]) - trigger.spec['cooldown_s'] - SETTLES_S
        trigger.rests = sorted([*(moment for moment in trigger.rests if moment >= old), at])[-MAX_RESTS:]
        self.db.execute('UPDATE triggers SET rests = ? WHERE id = ?', [json.dumps(trigger.rests), trigger.id])

    def _happens(self, trigger: Trigger, leaves: List[int], at: float, conid: int, event: Dict[str, Any]) -> None:
        """``event`` is what these leaves asked for: it is written down, and ``_look`` looks at it when its turn has come."""
        at = max(at, trigger.created_at)                     # what happened before it was set, and is heard of now, counts as from then
        if trigger.state != _ACTIVE or at >= trigger.expires_at or not trigger.sources and self._cooling(trigger, at):
            return self._save(trigger)
        leaves = self._ends_what_waited(trigger, leaves, at)
        if not leaves:
            return self._save(trigger)
        so, said = self._are_so(trigger, at) if trigger.states else ([], [])
        self._remember(trigger, Occurrence(self.advance('events', 1), at, (*leaves, *so), conid, str(event.get('symbol') or ''), False,
                                           {**event, 'at': event.get('at', at), **({'while': said} if said else {})}), pending=True)
        if len(trigger.pending) > MAX_PENDING:
            trigger.dropped += 1
            self._forget(trigger, [next(each.number for each in trigger.happened if each.number in trigger.pending)])
        before = (at, -math.inf)                             # heard of late: what was looked at after its moment is looked at again
        trigger.looked, trigger.judged = min(trigger.looked, before), min(trigger.judged, at) if trigger.looked > before else trigger.judged

    def _ends_what_waited(self, trigger: Trigger, leaves: List[int], at: float) -> List[int]:
        """A price that was to stay, and went back: what began is over, and neither is kept. A price that trembles around its level does so hundreds
        of times an hour, and what is kept is bounded. The leaves that are something else as well."""
        for index in [each for each in leaves if each in trigger.ends]:
            begins, within = trigger.ends[index]
            for one in [each for each in trigger.happened if begins in each.leaves and at <= each.at + within]:       # what was complete before this stays: it is told
                rest = tuple(each for each in one.leaves if each != begins)
                if any(each >= 0 and each not in trigger.states for each in rest):      # what was so at that moment is nothing by itself
                    trigger.happened[trigger.happened.index(one)] = replace(one, leaves=rest)
                    self.db.execute('UPDATE happened SET leaves = ? WHERE trigger_id = ? AND number = ?', [json.dumps(rest), trigger.id, one.number])
                else:
                    self._forget(trigger, [one.number])
        return [each for each in leaves if each not in trigger.ends]

    def _goes_on(self, now: float) -> None:
        """After a time when this stood still, with the machine asleep, nothing has been waited for yet."""
        if now - self._last_at > PATIENCE_S:
            self._lagging.clear()
        self._last_at = now

    def _certain(self, trigger: Trigger, now: float) -> float:
        """Up to when it is certain what came before what: who puts together what several sources say, or waits for what does not come, looks at
        it in the order in which it happened and not in which it was heard of. A log that is not read to its end is waited for. A source that is
        behind with what it knows (a service is down) for long is not, or a level would not be told because no strategy runs."""
        waited_for, slow = trigger.sources & self.unread, set()
        if trigger.waits or trigger.logs:
            waited_for = trigger.sources if trigger.waits else trigger.logs
            first = next((each.at for each in trigger.happened if each.number in trigger.pending), math.inf)
            slow = {kind for kind in waited_for - self.unread if self.known.get(kind, -math.inf) < first < math.inf and now - self._lagging.setdefault(kind, now) > PATIENCE_S}
        clocks = [math.nextafter(self._next_time(trigger, now)[0], -math.inf)] if TIME in trigger.kinds else []
        return min([now, *clocks, *(self.known.get(kind, -math.inf) for kind in waited_for - slow)])

    def _look(self, trigger: Trigger, now: float) -> bool:
        """Look at what happened and at what did not, one after the other in the order of their moments, as far as that is certain, and fire
        for every match there is. Did it?"""
        all_times = TIME not in trigger.kinds or self._times_came(trigger, now)
        certain, known, fired, ends = self._certain(trigger, now), min(self._known(trigger, now), trigger.expires_at), False, time.monotonic() + TURN_S
        for step in range(AT_ONCE):
            if trigger.state != _ACTIVE:
                return fired
            turn = next((each for each in trigger.happened if each.at <= certain and (
                each.number in trigger.pending or each.moment > trigger.looked and not each.spent and each.data.get('kind') != START)), None)
            until = known if turn is None else min(known, math.nextafter(turn.at, -math.inf))
            due = min((each.at + within for begins, within in trigger.waits for each in trigger.happened
                       if not each.spent and trigger.judged < each.at + within <= until and not set(begins).isdisjoint(each.leaves)), default=None)
            if due is not None:                              # something did not happen: that comes before what happened after it
                trigger.judged = due
                fired = self._fire(trigger, (due, math.inf), due, now) or fired
            elif turn is not None:
                trigger.looked = turn.moment
                if turn.number in trigger.pending:
                    self._its_turn(trigger, turn)
                # What was due at this very moment is judged when all that came at it has been looked at.
                fired = trigger.state == _ACTIVE and self._fire(trigger, turn.moment, min(math.nextafter(turn.at, -math.inf), known), now) or fired
            else:
                trigger.judged = max(trigger.judged, known)
                break
            if step and time.monotonic() > ends:
                step = AT_ONCE
                break
        trigger.behind = not all_times or step >= AT_ONCE - 1
        if trigger.state == _ACTIVE:
            self._leave_behind(trigger)
            self._save(trigger)
        return fired

    def _its_turn(self, trigger: Trigger, one: Occurrence) -> None:
        """While a trigger rests nothing begins, but what happens still stands in the way of what had begun; and a silence is counted all the time."""
        trigger.pending.discard(one.number)
        resting = self._cooling(trigger, one.at)
        if resting:
            trigger.happened = self._spend(trigger, trigger.happened, (one.number,))
            self._write_what_was_spent(trigger, (one.number,))
        self.db.execute('UPDATE happened SET pending = 0 WHERE trigger_id = ? AND number = ?', [trigger.id, one.number])
        for silence in trigger.silences:
            if trigger.state == _ACTIVE and not silence.ends.isdisjoint(one.leaves):
                self._begins(trigger, one.at, silence, 'it came')

    def _leave_behind(self, trigger: Trigger) -> None:
        """What is too old for anything that can still come (nothing comes from before what is known) is forgotten; and the oldest where there is too much, but never where a silence
        last began: nothing else says that it goes on."""
        old = min([trigger.looked[0], *([trigger.judged] if trigger.waits else []), *(self.known.get(leaf.kind, -math.inf) for leaf in trigger.leaves
                                                                                     if leaf.kind not in (TIME, START) and leaf.index not in trigger.states)]) - trigger.window
        old = min(old, self._cannot_be_judged(trigger) - trigger.window)       # and what a condition around it needs from before that
        looked_at = [each for each in trigger.happened if each.number not in trigger.pending]
        gone = [each for each in looked_at if each.at < old]
        if len(looked_at) - len(gone) > MAX_KEPT:
            gone += self._stand_against_nothing(trigger, [each for each in looked_at if each.at >= old])
        if len(looked_at) - len(gone) > MAX_KEPT:
            begins = {each.leaves[0]: each.number for each in looked_at if each.data.get('kind') == START}
            too_many = [each for each in looked_at if each.at >= old and each.number not in begins.values()][:len(looked_at) - len(gone) - MAX_KEPT]
            trigger.dropped += sum(not each.spent for each in too_many)
            gone += too_many
        self._forget(trigger, [each.number for each in gone])

    def _stand_against_nothing(self, trigger: Trigger, kept: List[Occurrence]) -> List[Occurrence]:
        """What came and would have stood in the way of something, where nothing has begun that it could stand in the way of, and nothing
        can be heard of any more that began before it. A price that trembles around its level leaves hundreds of these."""
        waits, kinds = conditions.waits_for(trigger.tree, {}), {leaf.index: leaf.kind for leaf in trigger.leaves}
        heard = {kind: self.known.get(kind, -math.inf) if kind in (SIGNAL, ORDER) else math.nextafter(self._next_time(trigger, self._last_at)[0], -math.inf) if kind == TIME
                 else trigger.judged if kind == START else math.inf for kind in trigger.kinds}           # a "no" that repeats begins again when it is told: up to there none does any more
        begun = [[one.moment for one in trigger.happened if not one.spent and not each.begins.isdisjoint(one.leaves)] for each in waits]           # in their order

        def is_needed(one: Occurrence) -> bool:
            events = {index for index in one.leaves if index >= 0 and index not in trigger.states}
            if not events <= trigger.vetoes:
                return True
            return any(one.at > min((heard[kinds[index]] for index in each.begins), default=math.inf)
                       or (before := bisect.bisect_left(starts, one.moment)) > 0 and one.at <= starts[before - 1][0] + each.within
                       for each, starts in zip(waits, begun) if not events.isdisjoint(each.vetoes))
        return [one for one in kept if one.data.get('kind') != START and not is_needed(one)]

    def _fire(self, trigger: Trigger, moment: Tuple[float, float], known: float, now: float) -> bool:
        """For every match there is among what happened up to this moment."""
        fired, seen_to = False, self._seen_to(trigger) if trigger.waits else {}
        tree = conditions.as_far_as_known(trigger.tree, seen_to) if seen_to else trigger.tree
        while trigger.state == _ACTIVE:
            match = conditions.find(tree, [each for each in trigger.happened if each.moment <= moment and each.at >= moment[0] - trigger.window
                                                   and each.number not in trigger.pending], known)
            if match is None:
                break
            used = [each for each in trigger.happened if each.number in match.used]
            trigger.happened = self._spend(trigger, trigger.happened, match.used)
            self._write_what_was_spent(trigger, match.used)
            complete = match.last[0]
            over = [silence for silence in trigger.silences if any(silence.start in each.leaves for each in used)]
            if over:                                         # its start is not among what did happen, and stands in the way of nothing
                self._forget(trigger, list(match.used))
            fates = {silence.start: fate for silence in over if (fate := self.fate(trigger, [leaf for leaf in trigger.leaves if leaf.index in silence.ends], complete))}
            if fates or not self._cooling(trigger, complete):       # the last that is said of it is said, whether it rests or not
                trigger.fired, trigger.last_fired_at, fired = trigger.fired + 1, max(complete, trigger.last_fired_at or complete), True
                if trigger.spec['cooldown_s']:
                    self._rests(trigger, complete)
                self._found(trigger, [{**each.data, **next(({'fate': fates[leaf]} for leaf in each.leaves if leaf in fates), {})} for each in used], complete, now,
                            self._not_known(trigger, match), self._did_not_come(trigger, match))
                if not trigger.spec['repeat']:
                    self._end(trigger, _DONE)
                    break
            for silence in over:
                self._begins(trigger, complete, silence, 'it was told', silence.start in fates)
        return fired

    @staticmethod
    def _spend(trigger: Trigger, happened: List[Occurrence], used: Tuple[int, ...]) -> List[Occurrence]:
        """What a match used is kept only where it can still stand in the way of another."""
        return [replace(each, spent=True) if each.number in used else each for each in happened
                if each.number not in used or not trigger.vetoes.isdisjoint(each.leaves)]

    def _write_what_was_spent(self, trigger: Trigger, used: Sequence[int]) -> None:
        kept = {each.number for each in trigger.happened}
        self.db.executemany('UPDATE happened SET spent = 1 WHERE trigger_id = ? AND number = ?', [(trigger.id, number) for number in used if number in kept])
        self.db.executemany('DELETE FROM happened WHERE trigger_id = ? AND number = ?', [(trigger.id, number) for number in used if number not in kept])

    def lose(self, kind: str, count: int, place: int, now: float) -> None:
        """The log itself says that so many rows are not in it. Whoever asks for that kind is told that some were lost."""
        with self._whole():
            self._is_blind(kind, self.known.get(kind, -math.inf), now)
            for trigger in self.active():
                if kind in trigger.kinds and place > trigger.since.get(kind, 0):
                    trigger.dropped += count
                    self._save(trigger)
            self.set_place(kind, place)

    # ── the inbox ────────────────────────────────────────────────────────────

    def _found(self, trigger: Trigger, events: List[Dict[str, Any]], at: float, now: float, not_known: Sequence[Dict[str, Any]] = (), absent: Sequence[Dict[str, Any]] = ()) -> None:
        # When it happened by its own account: a row that was read late counts as from then, and is old all the same.
        newest = max([*(float(event['at']) for event in events if event.get('kind') != START), *(each['to_at'] for each in absent)], default=at)
        shown = [{name: value for name, value in event.items() if not name.startswith('_')} for event in events[-SHOWN:]]
        policy, signal = trigger.spec['when_busy'], {'at': at, 'newest': newest, 'events': shown, 'of': len(events), **({'not_known': list(not_known)} if not_known else {}),
                                                     **({'absent': list(absent)} if absent else {})}
        waiting = self.db.execute('SELECT id, merged, ready_at, first_at, last_at FROM inbox WHERE trigger_id = ? AND call_id IS NULL ORDER BY id', [trigger.id]).fetchall()
        how, most = policy['how'], policy.get('max', 1)
        if how == DROP and (waiting or self._outstanding(trigger.agent) is not None):
            trigger.dropped += 1
            return
        if how == QUEUE and len(waiting) >= most:
            self.db.execute('DELETE FROM inbox WHERE id = ?', [waiting[0]['id']])
            trigger.dropped += 1
        last = waiting[-1] if waiting else None
        full = last is not None and len(waiting) >= MAX_BATCHES
        if last is not None and (how == LATEST or how == BATCH and (full or (last['merged'] < most and now < last['ready_at']))):
            kept = json.loads(self.db.execute('SELECT events FROM inbox WHERE id = ?', [last['id']]).fetchone()['events'])
            kept = sorted([*kept, signal], key=lambda each: each['newest'])[-(1 if how == LATEST else most):]
            merged = last['merged'] + 1
            ready = now if how == BATCH and merged >= most else last['ready_at']
            self.db.execute('UPDATE inbox SET events = ?, merged = ?, first_at = ?, last_at = ?, ready_at = MIN(ready_at, ?) WHERE id = ?',
                            [json.dumps(kept), merged, min(last['first_at'], newest), max(last['last_at'], newest), ready, last['id']])
            return
        held = policy['seconds'] if how == BATCH and most > 1 else 0.0
        self.db.execute('INSERT INTO inbox (trigger_id, agent, priority, how, first_at, last_at, ready_at, events) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                        [trigger.id, trigger.agent, trigger.spec['priority'], how, newest, newest, now + held, json.dumps([signal])])

    def _outstanding(self, agent: str):
        return self.db.execute('SELECT * FROM calls WHERE agent = ? AND done_at IS NULL ORDER BY id LIMIT 1', [agent]).fetchone()

    def limits(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> Dict[str, Any]:
        """How often this agent is given a call; stated, it is changed first."""
        agent = named(agent, 'an agent')
        row = self.db.execute('SELECT * FROM agents WHERE agent = ?', [agent]).fetchone()
        now = {'max_per_day': row['max_per_day'], 'min_gap_s': row['min_gap_s']} if row else {'max_per_day': 200, 'min_gap_s': 0.0}
        if max_per_day is not None or min_gap_s is not None:
            now = {'max_per_day': now['max_per_day'] if max_per_day is None else int(max_per_day),
                   'min_gap_s': now['min_gap_s'] if min_gap_s is None else float(min_gap_s)}
            if not 1 <= now['max_per_day'] <= 10_000 or not 0 <= now['min_gap_s'] <= 86400:
                raise ValueError('calls a day: 1 to 10000; the gap between two: 0 to 1d')
            self.db.execute('INSERT OR REPLACE INTO agents VALUES (?, ?, ?)', [agent, now['max_per_day'], now['min_gap_s']])
        return now

    def reads(self, agent: str, reader: str, until: float, now: float, comes: bool) -> None:
        """One reader takes the calls of an agent, or two would act on the same one: until then it is this one. ``comes``:
        it takes the place, which a newer ``wait`` may do to an older one, and nobody to a runner that says it is
        there. Without it, it was there: once another has been, it is not again. Written down, for a restart of the
        service does not let a second one in."""
        row = self.db.execute('SELECT reader, until FROM readers WHERE agent = ?', [agent]).fetchone()
        if row is not None and row['reader'].startswith('run:') and row['reader'] != reader and now < row['until']:
            raise ValueError(f'`mmr triggers run` takes the calls of {agent}: end it first, or use a name of your own (--as). '
                             f'If it was killed: what it had begun may go on for {row["until"] - now:.0f} s, and then you can')
        if not comes and (row is None or row['reader'] != reader):
            raise ValueError(f'another reader has taken the calls of {agent}: this one ends')
        self.db.execute('INSERT OR REPLACE INTO readers VALUES (?, ?, ?)', [agent, reader, until])

    def reader(self, agent: str) -> Optional[str]:
        row = self.db.execute('SELECT reader FROM readers WHERE agent = ?', [agent]).fetchone()
        return None if row is None else row['reader']

    def _its_call(self, agent: str, call: int):
        row = self.db.execute('SELECT * FROM calls WHERE id = ? AND agent = ?', [call, named(agent, 'an agent')]).fetchone()
        if row is None:
            raise ValueError(f'{agent} was given no call {call}')
        return row

    def begin(self, agent: str, call: int, by: str, now: float) -> bool:
        """From here on ``by`` may act on this call. Somebody else could before: then it is the second time, to put
        right what was left half done, and there is no third. Asked again by the same (the answer was lost), it
        is the same time."""
        row = self._its_call(agent, call)
        if row['done_at'] is not None or (row['begun'] >= 2 and row['begun_by'] != by):
            return False
        if row['begun_by'] != by:
            with self._durably():
                self.db.execute('UPDATE calls SET begun = begun + 1, begun_at = ?, counted_at = ?, begun_by = ? WHERE id = ?', [now, now, by, call])
        return True

    def done(self, agent: str, call: int, outcome: str = '', now: float = 0.0) -> None:
        """What came of a call is said once: a later word does not change it."""
        self._its_call(agent, call)
        self.db.execute("UPDATE calls SET outcome = CASE WHEN outcome = '' THEN ? ELSE outcome END, done_at = COALESCE(done_at, ?) WHERE id = ?",
                        [str(outcome or '')[:2000], now, call])

    def take(self, agent: str, now: float, by: str = 'wait:', new: bool = True) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """``(call, None)``, or ``(None, why nothing is given)``; the reason is None when there is nothing. ``by``: a
        session that waits may act on what it is given at once; a runner (``run:``) begins it in a step of its
        own. ``begun`` of the answer: 0 when nobody can have acted on it before. ``new``: also what was given to nobody yet."""
        agent, at_once = named(agent, 'an agent'), not by.startswith('run:')
        given = self._outstanding(agent)
        if given is not None:
            self.db.execute('UPDATE calls SET times = times + 1 WHERE id = ?', [given['id']])
            if at_once:
                with self._durably():
                    self.db.execute('UPDATE calls SET begun = MAX(begun, 1), begun_at = COALESCE(begun_at, ?), begun_by = ? WHERE id = ?', [now, by, given['id']])
            return {**json.loads(given['content']), 'call': given['id'], 'again': True, 'begun': given['begun'], 'given_at': given['given_at']}, None
        if not new:
            return None, None
        ready = self.db.execute(
            'SELECT * FROM inbox WHERE agent = ? AND call_id IS NULL AND ready_at <= ? ORDER BY priority DESC, id LIMIT ?', [agent, now, MAX_CHOSEN]).fetchall()
        lost = self._losses(agent) if ready or not self._more_comes(agent) else []
        if not ready and not lost:
            return None, None
        limit = self.limits(agent)
        last = self.db.execute('SELECT MAX(counted_at) AS at, COUNT(*) AS day FROM calls WHERE agent = ? AND counted_at > ?', [agent, now - 86400]).fetchone()
        waits = f'{self.waiting(agent)} signal(s) wait'
        if last['at'] is not None and now - last['at'] < limit['min_gap_s']:
            return None, f'{waits}: the next call is {limit["min_gap_s"] - (now - last["at"]):.0f} s away (the gap between two)'
        if last['day'] >= limit['max_per_day']:
            return None, f'{waits}: {limit["max_per_day"]} calls in 24 hours, which is the most this agent takes'
        # One that is a call of its own goes alone, and nothing that is less urgent goes before it.
        queued = [entry['priority'] for entry in ready if entry['how'] == QUEUE]
        chosen = ready[:1] if ready and ready[0]['how'] == QUEUE else [
            entry for entry in ready if entry['how'] != QUEUE and (not queued or entry['priority'] >= queued[0])]
        signals, events = [], 0
        for entry in chosen:                                 # what a model can read, and what is asked for each event, is bounded: the rest is the next call's
            signal = self._signal(entry)
            events += sum(len(found['events']) for found in signal['found'])
            if signals and events > MAX_EVENTS:
                break
            signals.append(signal)
        chosen = chosen[:len(signals)]
        content: Dict[str, Any] = {'signals': signals}
        if lost:
            # With the rights of who asked: a call that says no more than this is one that somebody acts on, too.
            content['dropped'] = [{'trigger': each['name'], 'signals': each['signals'], **{name: spec[key] for name, key, usual in (('asked_as', 'role', 'operator'), ('only_reduces', 'only_reduces', False))
                                                                                                                  if spec.get(key, usual) != usual}}
                                  for each in lost for spec in (json.loads(each['spec']),)]
        over = self.db.execute('SELECT id, name, spec, expires_at, fired FROM triggers WHERE state = ? AND agent = ? AND watched LIKE ? ORDER BY expires_at DESC, id DESC',
                               [_EXPIRED, agent, f'%{_UNTOLD}%']).fetchall()
        again = {each.name for each in self.active(agent)}   # set anew since: it is watched
        gone = [each for each in over if each['name'] not in again]
        if gone:                                             # nobody was called for it, and who set it may count on being called. Twenty a call: the rest is the next one's
            content['expired'] = [{'trigger': each['name'], 'expired_at': each['expires_at'], 'fired': each['fired'], 'when': json.loads(each['spec'])['when']} for each in gone[:20]]
            later = {each['id'] for each in gone[20:]}
            over = [each for each in over if each['id'] not in later]
        with self._durably() if at_once else contextlib.nullcontext(), self._whole():
            call = self.db.execute('INSERT INTO calls (agent, given_at, counted_at, begun, begun_at, begun_by, content) VALUES (?, ?, ?, ?, ?, ?, ?)',
                                   [agent, now, now, int(at_once), now if at_once else None, by if at_once else None, json.dumps(content)]).lastrowid
            self.db.executemany('UPDATE inbox SET call_id = ? WHERE id = ?', [(call, entry['id']) for entry in chosen])
            self.db.executemany('UPDATE triggers SET dropped_said = dropped_said + ? WHERE id = ?', [(each['signals'], each['id']) for each in lost])
            self.db.executemany('UPDATE triggers SET watched = ? WHERE id = ?', [('{}', each['id']) for each in over])
        return {**content, 'call': call, 'again': False, 'begun': 0, 'given_at': now}, None

    def _signal(self, entry) -> Dict[str, Any]:
        row = self.db.execute('SELECT name, spec, state FROM triggers WHERE id = ?', [entry['trigger_id']]).fetchone()
        spec, found, room = json.loads(row['spec']), json.loads(entry['events']), MAX_EVENTS
        for index in range(len(found) - 1, -1, -1):          # the newest of them
            room -= len(found[index]['events'])
            if room < 0:
                found = found[index + 1:]
                break
        return {'trigger': row['name'], 'ask': spec['ask'], 'note': spec['note'], 'priority': spec['priority'], 'when': spec['when'],
                'attach': spec['attach'], 'merged': entry['merged'], 'first_at': entry['first_at'], 'last_at': entry['last_at'],
                'asked_as': spec.get('role', 'operator'), 'only_reduces': spec.get('only_reduces', False), 'found': found, 'not_shown': entry['merged'] - len(found), 'active': row['state'] == _ACTIVE}

    def _losses(self, agent: str) -> list:
        return self.db.execute('SELECT id, name, spec, dropped - dropped_said AS signals FROM triggers WHERE agent = ? AND dropped > dropped_said', [agent]).fetchall()

    def _more_comes(self, agent: str) -> bool:
        return bool(self.active(agent)) or self.db.execute('SELECT 1 FROM inbox WHERE agent = ? AND call_id IS NULL LIMIT 1', [agent]).fetchone() is not None

    def waiting(self, agent: str) -> int:
        """What this agent will still be told: signals, and, when nothing else comes, that some were dropped."""
        return self.db.execute('SELECT COUNT(*) FROM inbox WHERE agent = ? AND call_id IS NULL', [agent]).fetchone()[0] or (
            0 if self._more_comes(agent) else len(self._losses(agent)))

    # ── for the listing, and where the readers of the logs are ───────────────

    def listed(self, agent: Optional[str], everything: bool, limit: int = 200) -> List[Dict[str, Any]]:
        """Every active trigger; with ``everything`` also the newest ``limit`` of those that ended."""
        rows = self.db.execute('SELECT * FROM triggers WHERE (? IS NULL OR agent = ?) AND state = ? ORDER BY id DESC', [agent, agent, _ACTIVE]).fetchall()
        if everything:
            rows += self.db.execute('SELECT * FROM triggers WHERE (? IS NULL OR agent = ?) AND state != ? ORDER BY id DESC LIMIT ?',
                                    [agent, agent, _ACTIVE, limit]).fetchall()
        return [{'name': row['name'], 'agent': row['agent'], 'state': row['state'], 'created_at': row['created_at'], 'expires_at': row['expires_at'],
                 'fired': row['fired'], 'last_fired_at': row['last_fired_at'], 'dropped': row['dropped'],
                 **{key: value for key, value in json.loads(row['spec']).items() if key not in ('listings', 'pairs')}} for row in rows]

    def expired_lately(self, agent: str, now: float) -> List[Dict[str, Any]]:
        """Those that ran out within a week without ever having fired, or that this release does not understand: nobody else will say so."""
        return [{'trigger': row['name'], 'expired_at': row['expires_at'], **({'why': 'this release of MMR does not understand its condition: add it again'} if row['state'] == _UNREAD else {})}
                for row in self.db.execute(
            'SELECT name, state, expires_at FROM triggers WHERE (state = ? AND fired = 0 OR state = ?) AND agent = ? AND expires_at > ? ORDER BY expires_at DESC LIMIT 20',
            [_EXPIRED, _UNREAD, agent, now - 7 * 86400])]

    def calls(self, agent: Optional[str], limit: int = 20) -> List[Dict[str, Any]]:
        return [{'call': row['id'], 'agent': row['agent'], 'given_at': row['given_at'], 'times': row['times'], 'begun': row['begun'], 'begun_at': row['begun_at'],
                 'done_at': row['done_at'], 'outcome': row['outcome'], **json.loads(row['content'])} for row in self.db.execute(
                     'SELECT * FROM calls WHERE ? IS NULL OR agent = ? ORDER BY id DESC LIMIT ?', [agent, agent, limit])]

    def place(self, name: str) -> Optional[int]:
        row = self.db.execute('SELECT value FROM place WHERE name = ?', [name]).fetchone()
        return None if row is None else row['value']

    def set_place(self, name: str, value: int) -> None:
        self.db.execute('INSERT OR REPLACE INTO place VALUES (?, ?)', [name, value])

    def advance(self, name: str, by: int) -> int:
        """The next number of a count that outlives the process."""
        value = (self.place(name) or 0) + by
        self.set_place(name, value)
        return value

    def _tidy(self, now: float) -> None:
        """Once a day. What is over, and was told, is forgotten after ``KEPT_S``; a signal that nobody collected for as long is dropped, and counted."""
        if now - self._tidied_at <= 86400:
            return
        self._tidied_at = now
        for row in self.db.execute('SELECT trigger_id, SUM(merged) AS signals FROM inbox WHERE call_id IS NULL AND last_at < ? GROUP BY trigger_id', [now - KEPT_S]).fetchall():
            active = self._active.get(row['trigger_id'])
            if active is not None:
                active.dropped += row['signals']
            self.db.execute('UPDATE triggers SET dropped = dropped + ? WHERE id = ?', [row['signals'], row['trigger_id']])
        self.db.execute('DELETE FROM inbox WHERE (call_id IS NULL AND last_at < ?) OR call_id IN (SELECT id FROM calls WHERE done_at < ?)', [now - KEPT_S, now - KEPT_S])
        self.db.execute('DELETE FROM calls WHERE done_at < ?', [now - KEPT_S])
        self.db.execute('DELETE FROM readers WHERE until < ?', [now - KEPT_S])
        self.db.execute('DELETE FROM blind WHERE to_at < ?', [now - KEPT_S])
        # One whose losses nobody was told of stays, however long: `add` refuses more before there are many.
        self.db.execute('DELETE FROM triggers WHERE state != ? AND expires_at < ? AND dropped = dropped_said AND id NOT IN (SELECT trigger_id FROM inbox)', [_ACTIVE, now - KEPT_S])
