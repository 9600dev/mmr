"""The triggers an LLM has registered and the inbox of what they found: one SQLite file.

An AGENT (a name; ``default`` unless one is stated) registers triggers and takes CALLS. A call
is one answer to "is there something for me": every signal that is ready, together. It is given
again until the agent says that it is done with it, so a call whose reader died is not lost.

WHILE THE AGENT IS BUSY signals keep coming, and each trigger says what becomes of its own:

    latest              only the newest is kept (a price: the old one is worth nothing)
    batch[:S[:N]]       held for S seconds from the first, or until there are N, and given as one
    queue[:N]           each is a call of its own, in order; beyond N the oldest is dropped
    drop                nothing is kept while the agent is busy with a call

Nothing disappears in silence: a signal says how many it stands for (``merged``) and since when,
and the next call names what was dropped and why. A trigger on orders or holdings may not drop.

One process owns the file (trader.trigger_service) and every method is called on its loop. The
time is always handed in, so all of this can be replayed.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from trader.triggers import conditions
from trader.triggers.conditions import ORDER, POSITION, PRICE, BadCondition, Leaf, Occurrence

LATEST, BATCH, QUEUE, DROP = 'latest', 'batch', 'queue', 'drop'
MAX_TRIGGERS = 100                    # active ones, of all agents
MAX_LIFE_S = 90 * 86400.0
PRICE_COOLDOWN_S = 60.0               # of a price or a holding that repeats, when none is stated
MAX_KEPT = 2000                       # occurrences of one trigger that wait for the rest of its condition
MAX_IN_BATCH = 50
LEASE_S = 900.0                       # a call that nobody is done with is given to the next who asks, at once or after this
SHOWN = 20                            # single events named in one signal
_ACTIVE, _DONE, _REMOVED, _EXPIRED = 'active', 'fired', 'removed', 'expired'

_SCHEMA = '''
CREATE TABLE IF NOT EXISTS triggers (
    id INTEGER PRIMARY KEY, agent TEXT NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL, state TEXT NOT NULL,
    created_at REAL NOT NULL, expires_at REAL NOT NULL, fired INTEGER NOT NULL DEFAULT 0, last_fired_at REAL,
    dropped INTEGER NOT NULL DEFAULT 0, dropped_said INTEGER NOT NULL DEFAULT 0,
    happened TEXT NOT NULL DEFAULT '[]', watched TEXT NOT NULL DEFAULT '{}');
CREATE UNIQUE INDEX IF NOT EXISTS one_active_name ON triggers (agent, name) WHERE state = 'active';
CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY, trigger_id INTEGER NOT NULL, agent TEXT NOT NULL, first_at REAL NOT NULL, last_at REAL NOT NULL,
    ready_at REAL NOT NULL, merged INTEGER NOT NULL DEFAULT 1, events TEXT NOT NULL, call_id INTEGER);
CREATE INDEX IF NOT EXISTS waiting ON inbox (agent, call_id);
CREATE TABLE IF NOT EXISTS calls (
    id INTEGER PRIMARY KEY, agent TEXT NOT NULL, given_at REAL NOT NULL, times INTEGER NOT NULL DEFAULT 1,
    done_at REAL, outcome TEXT NOT NULL DEFAULT '', content TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS agents (agent TEXT PRIMARY KEY, max_per_day INTEGER NOT NULL, min_gap_s REAL NOT NULL);
CREATE TABLE IF NOT EXISTS place (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
'''


class Refused(ValueError):
    """What was asked for is not done, and why."""


@dataclass
class Trigger:
    id: int
    agent: str
    name: str
    spec: Dict[str, Any]
    state: str
    created_at: float
    expires_at: float
    fired: int
    last_fired_at: Optional[float]
    dropped: int
    tree: Any
    happened: List[Occurrence]
    watched: Dict[str, Optional[float]]          # '<leaf>' or '<leaf>:<conId>' -> the number last seen
    window: float = 0.0
    waits: bool = False                          # is it complete by something NOT happening?

    @property
    def leaves(self) -> List[Leaf]:
        return conditions.leaves(self.tree)


def when_busy(stated: Any, leaves: List[Leaf]) -> Dict[str, Any]:
    """``latest`` | ``batch[:SECONDS[:MAX]]`` | ``queue[:MAX]`` | ``drop`` as a mapping. Nothing stated: the
    newest of a price, and everything else together, two seconds after the first of it."""
    may_drop = not any(leaf.kind in (ORDER, POSITION) for leaf in leaves)
    if stated in (None, ''):
        stated = LATEST if all(leaf.kind == PRICE for leaf in leaves) else BATCH
    how, _, rest = str(stated).strip().lower().partition(':')
    limits = rest.split(':') if rest else []
    try:
        if how == LATEST and not limits:
            answer = {'how': LATEST}
        elif how == DROP and not limits:
            answer = {'how': DROP}
        elif how == BATCH and len(limits) <= 2:
            answer = {'how': BATCH, 'seconds': conditions.seconds(limits[0]) if limits else 2.0,
                      'max': int(limits[1]) if len(limits) > 1 else 20}
        elif how == QUEUE and len(limits) <= 1:
            answer = {'how': QUEUE, 'max': int(limits[0]) if limits else (20 if may_drop else 500)}
        else:
            raise ValueError
        if not 1 <= answer.get('max', 1) <= 500 or answer.get('seconds', 1) > 3600:
            raise ValueError
    except ValueError:
        raise Refused(f'when busy: latest, batch[:SECONDS[:MAX]], queue[:MAX] or drop (MAX at most 500, SECONDS at most 1h); '
                      f'not {stated!r}') from None
    if not may_drop and how in (DROP, LATEST):
        raise Refused(f'"{how}" loses signals, and this trigger is about orders or holdings: use batch or queue')
    return answer


class TriggerBook:
    """See the module."""

    def __init__(self, path: str):
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=NORMAL')
        self.db.executescript(_SCHEMA)
        self._active: Dict[int, Trigger] = {row['id']: self._read(row) for row in self.db.execute(
            'SELECT * FROM triggers WHERE state = ?', [_ACTIVE])}

    def close(self) -> None:
        self.db.close()

    @staticmethod
    def _read(row) -> Trigger:
        spec = json.loads(row['spec'])
        tree = conditions.parse(spec['when'])
        return Trigger(row['id'], row['agent'], row['name'], spec, row['state'], row['created_at'], row['expires_at'], row['fired'],
                       row['last_fired_at'], row['dropped'], tree, [Occurrence(**each) for each in json.loads(row['happened'])],
                       json.loads(row['watched']), conditions.longest_window(tree), conditions.waits_for_nothing(tree))

    # ── triggers ─────────────────────────────────────────────────────────────

    def active(self, agent: Optional[str] = None) -> List[Trigger]:
        return [each for each in self._active.values() if agent is None or each.agent == agent]

    def add(self, agent: str, name: str, spec: Dict[str, Any], now: float) -> Trigger:
        """``spec``: ``when`` (a condition), ``expires_s``, and optionally ``ask``, ``note``, ``attach``,
        ``repeat``, ``cooldown_s``, ``priority``, ``when_busy``; and ``listings``, what a price leaf was resolved to."""
        agent, name = (agent or 'default').strip(), (name or '').strip()
        if not name or len(name) > 60:
            raise Refused('a trigger has a name of 1 to 60 characters')
        if any(each.name == name for each in self.active(agent)):
            raise Refused(f'{agent} has an active trigger called {name!r}: remove it first, or take another name')
        if len(self._active) >= MAX_TRIGGERS:
            raise Refused(f'{MAX_TRIGGERS} triggers are active, which is the most there can be')
        tree = conditions.parse(spec['when'])
        life = spec.get('expires_s')
        if isinstance(life, bool) or not isinstance(life, (int, float)) or not 0 < life <= MAX_LIFE_S:
            raise Refused('a trigger states when it expires, at most 90d from now')
        cooldown = spec.get('cooldown_s') or 0.0
        if cooldown and not spec.get('repeat'):
            raise Refused('a cooldown is for a trigger that repeats')
        if spec.get('repeat') and spec.get('cooldown_s') is None and all(leaf.kind in (PRICE, POSITION) for leaf in conditions.leaves(tree)):
            cooldown = PRICE_COOLDOWN_S         # a price that trembles around its level gets there again and again
        kept = {'when': spec['when'], 'ask': str(spec.get('ask') or ''), 'note': str(spec.get('note') or ''),
                'attach': list(spec.get('attach') or []), 'repeat': bool(spec.get('repeat')), 'cooldown_s': float(cooldown),
                'priority': int(spec.get('priority') or 0), 'when_busy': when_busy(spec.get('when_busy'), conditions.leaves(tree)),
                'listings': dict(spec.get('listings') or {})}
        cursor = self.db.execute('INSERT INTO triggers (agent, name, spec, state, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)',
                                 [agent, name, json.dumps(kept), _ACTIVE, now, now + life])
        trigger = self._read(self.db.execute('SELECT * FROM triggers WHERE id = ?', [cursor.lastrowid]).fetchone())
        self._active[trigger.id] = trigger
        return trigger

    def remove(self, agent: str, name: str) -> Trigger:
        trigger = next((each for each in self.active(agent) if each.name == name), None)
        if trigger is None:
            known = ', '.join(sorted(each.name for each in self.active(agent)))
            raise Refused(f'{agent} has no active trigger called {name!r}' + (f'; there are: {known}' if known else ''))
        self._end(trigger, _REMOVED)
        self.db.execute('DELETE FROM inbox WHERE trigger_id = ? AND call_id IS NULL', [trigger.id])
        return trigger

    def _end(self, trigger: Trigger, state: str) -> None:
        trigger.state = state
        self._active.pop(trigger.id, None)
        self.db.execute('UPDATE triggers SET state = ? WHERE id = ?', [state, trigger.id])

    def _save(self, trigger: Trigger) -> None:
        self.db.execute('UPDATE triggers SET happened = ?, watched = ?, fired = ?, last_fired_at = ?, dropped = ? WHERE id = ?', [
            json.dumps([vars(each) for each in trigger.happened]), json.dumps(trigger.watched), trigger.fired, trigger.last_fired_at,
            trigger.dropped, trigger.id])

    # ── what happened ────────────────────────────────────────────────────────

    def event(self, at: float, conid: int, event: Dict[str, Any]) -> List[str]:
        """A recorded event - a signal, an order's end - for every trigger that asks for it. The names of
        the triggers that fired."""
        return self._offer(at, conid, event, lambda trigger, leaf: (conditions.is_asked_for(leaf, event), False))

    def level(self, at: float, conid: int, kind: str, value: Dict[str, float], said: Dict[str, Any]) -> List[str]:
        """A new price of an instrument (``value['price']``) or the day's result of a holding (``value['day_pct']``)."""
        number = next(iter(value.values()))

        def reached(trigger: Trigger, leaf: Leaf) -> Tuple[bool, bool]:
            if leaf.kind != kind or trigger.spec['listings'].get(str(leaf.index), {}).get('conId', conid) != conid:
                return False, False
            if kind == POSITION and leaf.subject != 'any' and leaf.subject.upper() != str(said.get('symbol')).upper():
                return False, False
            key = f'{leaf.index}:{conid}' if kind == POSITION else str(leaf.index)
            before = trigger.watched.get(key)
            trigger.watched[key], happened = conditions.level_reached(leaf, before, number)
            if happened:
                said.update(was=before, now=number)
            return happened, conditions.is_there(leaf, before) != conditions.is_there(leaf, trigger.watched[key])

        return self._offer(at, conid, said, reached)

    def _offer(self, at: float, conid: int, event: Dict[str, Any], asks) -> List[str]:
        """``asks(trigger, leaf)``: does the leaf ask for this event, and has what it remembers changed?"""
        fired, number = [], None
        for trigger in self.active():
            answers = [(leaf, *asks(trigger, leaf)) for leaf in trigger.leaves]
            asked = [leaf for leaf, wanted, _ in answers if wanted]
            if not asked or at >= trigger.expires_at or self._cooling(trigger, at):
                if any(changed for _, _, changed in answers):
                    self._save(trigger)
                continue
            number = number or self.advance('events', 1)            # one event, one number, for all who ask for it
            trigger.happened = [each for each in trigger.happened if at - each.at <= trigger.window][-MAX_KEPT:]
            trigger.happened += [Occurrence(number, leaf.index, at, conid, {**event, 'at': at}) for leaf in asked]
            if self._look(trigger, at):
                fired.append(trigger.name)
        return fired

    @staticmethod
    def _cooling(trigger: Trigger, now: float) -> bool:
        return trigger.last_fired_at is not None and now - trigger.last_fired_at < trigger.spec['cooldown_s']

    def _look(self, trigger: Trigger, now: float) -> bool:
        match = conditions.find(trigger.tree, trigger.happened, now)
        if match is None and trigger.waits:
            due = conditions.next_due(trigger.tree, trigger.happened, now)
            if due is None:
                trigger.happened = [each for each in trigger.happened if now - each.at <= trigger.window]
        if match is not None:
            used = [each for each in trigger.happened if each.number in match.used]
            trigger.happened = [each for each in trigger.happened if each.number not in match.used]
            self._found(trigger, list({each.number: each.data for each in used}.values()), now)
        self._save(trigger)
        if match is not None and not trigger.spec['repeat']:
            self._end(trigger, _DONE)
        return match is not None

    def tick(self, now: float) -> List[str]:
        """What the passing of time alone does: conditions that something did NOT happen, and expiry."""
        fired = []
        for trigger in self.active():
            if trigger.waits and trigger.happened and not self._cooling(trigger, now) and self._look(trigger, now):
                fired.append(trigger.name)
            elif now >= trigger.expires_at and trigger.state == _ACTIVE:
                self._end(trigger, _EXPIRED)
        return fired

    # ── the inbox ────────────────────────────────────────────────────────────

    def _found(self, trigger: Trigger, events: List[Dict[str, Any]], now: float) -> None:
        trigger.fired, trigger.last_fired_at = trigger.fired + 1, now
        policy, signal = trigger.spec['when_busy'], [{'at': now, 'events': events[-SHOWN:], 'of': len(events)}]
        waiting = self.db.execute('SELECT * FROM inbox WHERE trigger_id = ? AND call_id IS NULL ORDER BY id', [trigger.id]).fetchall()
        if policy['how'] == DROP and (waiting or self._outstanding(trigger.agent) is not None):
            trigger.dropped += 1
            return
        if policy['how'] in (LATEST, BATCH) and waiting:
            entry = waiting[-1]
            kept = signal if policy['how'] == LATEST else (json.loads(entry['events']) + signal)[-min(MAX_IN_BATCH, policy['max']):]
            merged = entry['merged'] + 1
            ready = now if policy['how'] == LATEST or merged >= policy['max'] else entry['ready_at']
            self.db.execute('UPDATE inbox SET events = ?, merged = ?, last_at = ?, ready_at = MIN(ready_at, ?) WHERE id = ?',
                            [json.dumps(kept), merged, now, ready, entry['id']])
            return
        if policy['how'] == QUEUE and len(waiting) >= policy['max']:
            self.db.execute('DELETE FROM inbox WHERE id = ?', [waiting[0]['id']])
            trigger.dropped += 1
        self.db.execute('INSERT INTO inbox (trigger_id, agent, first_at, last_at, ready_at, events) VALUES (?, ?, ?, ?, ?, ?)',
                        [trigger.id, trigger.agent, now, now, now + policy.get('seconds', 0.0), json.dumps(signal)])

    def _outstanding(self, agent: str):
        return self.db.execute('SELECT * FROM calls WHERE agent = ? AND done_at IS NULL ORDER BY id LIMIT 1', [agent]).fetchone()

    def limits(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> Dict[str, Any]:
        """How often this agent is given a call; stated, it is changed first."""
        row = self.db.execute('SELECT * FROM agents WHERE agent = ?', [agent]).fetchone()
        now = {'max_per_day': row['max_per_day'], 'min_gap_s': row['min_gap_s']} if row else {'max_per_day': 200, 'min_gap_s': 0.0}
        if max_per_day is not None or min_gap_s is not None:
            now = {'max_per_day': now['max_per_day'] if max_per_day is None else int(max_per_day),
                   'min_gap_s': now['min_gap_s'] if min_gap_s is None else float(min_gap_s)}
            if not 1 <= now['max_per_day'] <= 10_000 or not 0 <= now['min_gap_s'] <= 86400:
                raise Refused('calls a day: 1 to 10000; the gap between two: 0 to 1d')
            self.db.execute('INSERT OR REPLACE INTO agents VALUES (?, ?, ?)', [agent, now['max_per_day'], now['min_gap_s']])
        return now

    def done(self, agent: str, call: int, outcome: str = '', now: float = 0.0) -> None:
        row = self.db.execute('SELECT * FROM calls WHERE id = ? AND agent = ?', [call, agent]).fetchone()
        if row is None:
            raise Refused(f'{agent} was given no call {call}')
        self.db.execute('UPDATE calls SET done_at = COALESCE(done_at, ?), outcome = CASE WHEN ? = \'\' THEN outcome ELSE ? END WHERE id = ?',
                        [now, outcome, outcome, call])

    def take(self, agent: str, now: float) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """``(call, None)``, or ``(None, why nothing is given)``; the reason is None when there is nothing."""
        given = self._outstanding(agent)
        if given is not None:
            self.db.execute('UPDATE calls SET times = times + 1 WHERE id = ?', [given['id']])
            return {**json.loads(given['content']), 'call': given['id'], 'again': True, 'given_at': given['given_at']}, None
        ready = self.db.execute('SELECT * FROM inbox WHERE agent = ? AND call_id IS NULL AND ready_at <= ? ORDER BY id', [agent, now]).fetchall()
        if not ready:
            return None, None
        limit = self.limits(agent)
        last = self.db.execute('SELECT MAX(given_at) AS at, SUM(given_at > ?) AS day FROM calls WHERE agent = ?', [now - 86400, agent]).fetchone()
        if last['at'] is not None and now - last['at'] < limit['min_gap_s']:
            return None, f'{len(ready)} signal(s) wait: the next call is {limit["min_gap_s"] - (now - last["at"]):.0f} s away (the gap between two)'
        if (last['day'] or 0) >= limit['max_per_day']:
            return None, f'{len(ready)} signal(s) wait: {limit["max_per_day"]} calls in 24 hours, which is the most this agent takes'
        rows = {row['id']: row for row in self.db.execute(
            f'SELECT * FROM triggers WHERE id IN ({",".join("?" * len(ready))})', [entry['trigger_id'] for entry in ready])}
        specs = {number: json.loads(row['spec']) for number, row in rows.items()}
        ready.sort(key=lambda entry: (-specs[entry['trigger_id']]['priority'], entry['id']))
        alone = specs[ready[0]['trigger_id']]['when_busy']['how'] == QUEUE
        chosen = ready[:1] if alone else [entry for entry in ready if specs[entry['trigger_id']]['when_busy']['how'] != QUEUE]
        signals = [self._signal(entry, rows[entry['trigger_id']], specs[entry['trigger_id']]) for entry in chosen]
        content = {'signals': signals}
        lost = [dict(row) for row in self.db.execute(
            'SELECT id, name, dropped - dropped_said AS signals FROM triggers WHERE agent = ? AND dropped > dropped_said', [agent])]
        if lost:
            content['dropped'] = [{'trigger': each['name'], 'signals': each['signals']} for each in lost]
        self.db.execute('BEGIN')
        try:
            call = self.db.execute('INSERT INTO calls (agent, given_at, content) VALUES (?, ?, ?)', [agent, now, json.dumps(content)]).lastrowid
            self.db.executemany('UPDATE inbox SET call_id = ? WHERE id = ?', [(call, entry['id']) for entry in chosen])
            self.db.executemany('UPDATE triggers SET dropped_said = dropped WHERE id = ?', [(each['id'],) for each in lost])
            self.db.execute('COMMIT')
        except BaseException:
            self.db.execute('ROLLBACK')
            raise
        return {**content, 'call': call, 'again': False, 'given_at': now}, None

    @staticmethod
    def _signal(entry, row, spec: Dict[str, Any]) -> Dict[str, Any]:
        found = json.loads(entry['events'])
        return {'trigger': row['name'], 'ask': spec['ask'], 'note': spec['note'], 'priority': spec['priority'], 'when': spec['when'],
                'attach': spec['attach'], 'merged': entry['merged'], 'first_at': entry['first_at'], 'last_at': entry['last_at'],
                'found': found, 'active': row['state'] == _ACTIVE}

    def waiting(self, agent: str) -> int:
        return self.db.execute('SELECT COUNT(*) FROM inbox WHERE agent = ? AND call_id IS NULL', [agent]).fetchone()[0]

    # ── for the listing, and where the reader of the event log is ─────────────

    def listed(self, agent: Optional[str], everything: bool, limit: int = 50) -> List[Dict[str, Any]]:
        rows = self.db.execute('SELECT * FROM triggers WHERE (? IS NULL OR agent = ?) AND (? OR state = ?) ORDER BY id DESC LIMIT ?',
                               [agent, agent, everything, _ACTIVE, limit]).fetchall()
        return [{'name': row['name'], 'agent': row['agent'], 'state': row['state'], 'created_at': row['created_at'], 'expires_at': row['expires_at'],
                 'fired': row['fired'], 'last_fired_at': row['last_fired_at'], 'dropped': row['dropped'],
                 **{key: value for key, value in json.loads(row['spec']).items() if key != 'listings'}} for row in rows]

    def calls(self, agent: Optional[str], limit: int = 20) -> List[Dict[str, Any]]:
        return [{'call': row['id'], 'agent': row['agent'], 'given_at': row['given_at'], 'times': row['times'], 'done_at': row['done_at'],
                 'outcome': row['outcome'], **json.loads(row['content'])} for row in self.db.execute(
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
