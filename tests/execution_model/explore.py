"""The explorer: EVERY sequence over a scenario's alphabet, to its depth.

A scenario (``catalogue.Scenario``) is one world (an environment, a starting inventory, a
broker of one disposition, a boot interleaving), an alphabet of symbols and a depth. Its
exploration is every sequence of at most ``depth`` symbols of the alphabet in which every
symbol APPLIES when its turn comes, each sequence in a world of its own, each step judged by
the specification as every step of the model is (``judge.py``):

    for length 1, 2, ... depth                      shortest first
        for sequence in product(alphabet, length)   in the alphabet's own order
            a new world; what the family says is GIVEN; the sequence; one second more

Nothing is sampled and nothing is drawn: the order is ``itertools.product`` over the order
the alphabet is declared in, so the first sequence that shows a thing is the shortest that
does, and the same sequences are run in every process.

DEAD PREFIXES. A symbol that does not apply where a sequence has got to (there is no order
to fill, no request to make again, no cancel to confirm) ends it: that prefix is DEAD, it
is no sequence, and nothing that extends it is one either. How many prefixes died is
counted and pinned with everything else, so an alphabet that quietly stopped applying is a
record that changed.

    Whether a symbol applies is ASKED, and not found out by spending a world on it. After
    the last symbol of a sequence, and before the second that ends it, every symbol of the
    alphabet is asked ``applies(scene)``: the question its ``run`` puts first, which does
    nothing (``catalogue.Symbol``). The sequences one longer are then the ones whose last
    symbol said yes. A symbol that said yes and then does not run is a fault of the harness
    and is raised (``ExploreError``); and ``explore(..., ask=False)`` asks nothing and finds
    every dead prefix the slow way, by running into it: the two give the same record, and a
    test holds them to that.

THE SECOND THAT ENDS A SEQUENCE. A sequence is judged after each of its steps, and once
more ``EPILOGUE`` seconds after the last: what the broker was late with has landed by then
(an acknowledgement, a cancel's confirmation, the fill that raced it, a position report),
and the envelope is taken over the book as that leaves it. Without it, whatever the last
symbol of a sequence set in motion would be judged by nobody. What a broker HOLDS back is
not delivered by a second: that takes its event.

WHAT IS COUNTED. Per scenario (``Record``): the sequences, the symbols they performed, the
judgments, the order frames on the wire, the dead prefixes; in how many sequences each
symbol of the alphabet is a step; what every pinned finding answered for; every verdict
that nothing answers for, by rule and clause; the pairs of symbol classes that ran one
straight after the other (what is given included: the last of it and the first symbol of
a sequence are such a pair); and a SHA-256 over what the caller, the judge and the broker
saw at every step of every sequence, in order. All of it is pinned
(``expected_counts.json``); re-recording is a reviewed act.

FINDINGS. The step is always run and the strict specification says what it says. A pinned
finding may then answer for a verdict by its exact predicate, counted, and for no more
than the ceiling this scenario has on record: the recorded count itself. One verdict more
than was recorded stands, and is counted as over its ceiling. A verdict that two findings
answer for is refused (``findings.Ambiguous``), and says in which sequence. The register an
exploration is judged with is ``explored.PINNED``: the findings' own (``findings.PINNED``),
and what the exploration itself found that those have no predicate for.

WHAT IT DOES NOT DO. One request at a time, and one world a sequence: two callers racing,
a process killed at an await, and a state reached by two sequences explored once are the
later components' (faults, crash points and fingerprints). And a sequence is its symbols:
where in a call a late answer lands is the broker's disposition, a scenario's parameter,
and not something the explorer enumerates.

Run as a module, it prints the record of the scenarios named, as JSON::

    python -m execution_model.explore [--events memory|duckdb] [--all-of-tier N] [NAME ...]

which is how a scenario is explored in another process, under another ``PYTHONHASHSEED``.
"""
from __future__ import annotations

import dataclasses
import hashlib
import itertools
import json
import sys
import time
from collections import Counter
from typing import Mapping, Optional, Sequence

from . import explored, findings
from .catalogue import SCENARIOS, Scenario, Scene, named, scenarios

__all__ = ['EPILOGUE', 'ExploreError', 'Explored', 'GENEROUS', 'Played', 'Record', 'explore', 'play', 'sequences_of']

EPILOGUE = 1.0                      # virtual seconds after the last symbol of a sequence, and then it is judged again
GENEROUS = 10 ** 9                  # a ceiling nothing reaches: for taking a record, never for holding to one


class ExploreError(Exception):
    """The exploration could not be run as it is defined. A fault in the harness or in the
    catalogue (a given that does not apply, a symbol that said it applies and did not run),
    never a verdict."""


@dataclasses.dataclass(frozen=True)
class Record:
    """What the exploration of a scenario came to. Everything here is pinned."""
    sequences: int                  # sequences in which every symbol applied
    steps: int                      # the symbols they performed
    judged: int                     # the judgments of them: what is given and the second that ends each included
    orders: int                     # order frames on the wire, margin previews left out
    dead: int                       # prefixes that end in a symbol that does not apply there
    performed: tuple = ()           # ((symbol, sequences it is a step of), ...): every symbol of the alphabet
    attributed: tuple = ()          # ((finding, verdicts it answered for), ...)
    stand: tuple = ()               # ((rule/clause, verdicts nothing answers for), ...)
    pairs: tuple = ()               # ('class>class', ...): classes of symbols that ran one straight after the other
    digest: str = ''                # over everything the caller, the judge and the broker saw, sequence by sequence

    def as_json(self) -> dict:
        return {'sequences': self.sequences, 'steps': self.steps, 'judged': self.judged, 'orders': self.orders,
                'dead': self.dead, 'performed': dict(self.performed), 'attributed': dict(self.attributed),
                'stand': dict(self.stand), 'pairs': list(self.pairs), 'digest': self.digest}

    @classmethod
    def from_json(cls, recorded: Mapping) -> 'Record':
        return cls(recorded['sequences'], recorded['steps'], recorded['judged'], recorded['orders'],
                   recorded['dead'], tuple(sorted(recorded['performed'].items())),
                   tuple(sorted(recorded['attributed'].items())), tuple(sorted(recorded['stand'].items())),
                   tuple(recorded['pairs']), recorded['digest'])


@dataclasses.dataclass(frozen=True)
class Played:
    """One sequence, as it ended."""
    names: tuple                    # the symbols, in order
    digest: str                     # of its world: the judge's transcript and the broker's
    judged: int                     # the judgments of its world
    stands: tuple                   # ('rule/clause', ...) of every verdict nothing answers for, in order
    answered: tuple                 # ((finding, 'rule/clause'), ...) of every verdict a finding answers for
    told: str                       # every step of its world for a person, if anything stands; else ''
    following: Optional[tuple]      # the symbols that apply after it; None: nobody asked


@dataclasses.dataclass(frozen=True)
class Explored:
    scenario: Scenario
    record: Record
    played: tuple                   # Played, in the order they were run
    over: tuple                     # ((finding, verdicts it matched beyond its ceiling), ...)
    worlds: int                     # the worlds that were booted
    seconds: float                  # REAL seconds it took

    def idle(self) -> list:
        """The symbols of the alphabet that applied in no sequence."""
        return [name for name, count in self.record.performed if not count]

    def standing(self, most: int = 6) -> str:
        """The first sequences in which a verdict stands, for a person: the shortest first."""
        found = [f'--- {" > ".join(each.names)}: {", ".join(each.stands)}\n{each.told}'
                 for each in self.played if each.stands]
        more = f'\n... and {len(found) - most} more sequences' if len(found) > most else ''
        return '\n'.join(found[:most]) + more

    def answers(self) -> dict:
        """(finding, 'rule/clause') -> how many verdicts it answered for."""
        return dict(Counter(pair for each in self.played for pair in each.answered))


def sequences_of(alphabet: Sequence[str], depth: int, dead: set) -> itertools.chain:
    """Every tuple over ``alphabet`` of length 1 to ``depth``, shortest first and in the
    alphabet's own order, but those that begin with a prefix in ``dead``. ``dead`` is read
    when a tuple's turn comes, so what the caller adds to it while going prunes what follows."""
    def of(length: int):
        for sequence in itertools.product(alphabet, repeat=length):
            if not any(sequence[:cut] in dead for cut in range(1, length + 1)):
                yield sequence
    return itertools.chain.from_iterable(of(length) for length in range(1, depth + 1))


def _kept(tally: findings.Tally) -> tuple:
    return (Counter(tally.steps), tally.orders, Counter(tally.verdicts), Counter(tally.suppressed), Counter(tally.over))


def _put_back(tally: findings.Tally, kept: tuple) -> None:
    tally.steps, tally.orders, tally.verdicts, tally.suppressed, tally.over = kept


class _Exploration:
    def __init__(self, scenario: Scenario, events: str, ceilings: Optional[Mapping], ask: bool, pinned: Sequence):
        self.scenario, self.events, self.ask, self.pinned = scenario, events, ask, tuple(pinned)
        self.ceilings = {finding.id: GENEROUS for finding in pinned} if ceilings is None else dict(ceilings)
        self.tally = findings.Tally()
        self.worlds = 0

    def open(self) -> Scene:
        """A world of the scenario, with what its family says is given already so."""
        scenario = self.scenario
        self.worlds += 1
        scene = Scene(scenario.environment, scenario.start, disposition=scenario.disposition, events=self.events,
                      attribution=findings.Attribution(self.pinned, self.ceilings, self.tally),
                      zmq_start=scenario.zmq_start)
        try:
            for name in scenario.family.given:
                if named(name).run(scene) is None:
                    raise ExploreError(f'{scenario.name}: {name} is given, and does not apply at the start')
        except BaseException:
            scene.world.close(strict=False)
            raise
        return scene

    def applying(self, scene: Scene) -> tuple:
        """The symbols of the alphabet that apply in the world as it stands. Asked, not run."""
        return tuple(name for name in self.scenario.alphabet if named(name).applies(scene))

    def play(self, names: tuple, scene: Optional[Scene] = None, steps: Optional[list] = None) -> Optional[Played]:
        """One sequence, in a world of its own (``scene``: one that is at the start already).
        None: its last symbol did not apply, and the tally is as it was before. ``steps``: a
        list that is handed every judged step of the world, once the sequence has ended."""
        scenario, kept = self.scenario, _kept(self.tally)
        try:
            with (scene or self.open()) as scene:
                for index, name in enumerate(names):
                    if named(name).run(scene) is None:
                        if self.ask or index < len(names) - 1:
                            raise ExploreError(f'{name} was to apply after {" > ".join(names[:index]) or "the start"}, '
                                               f'and did not run')
                        _put_back(self.tally, kept)
                        return None
                following = self.applying(scene) if self.ask and len(names) < scenario.depth else None
                judge = scene.judge
                judge.wait(EPILOGUE, f'{EPILOGUE:g}s later')
                stands = tuple(f'{verdict.rule}/{verdict.clause}' for verdict in judge.verdicts)
                answered = tuple((finding, f'{verdict.rule}/{verdict.clause}')
                                 for step in judge.steps for finding, verdict in step.attributed)
                played = Played(names, judge.digest(), len(judge.steps), stands, answered,
                                judge.explain() if stands else '', following)
                if steps is not None:
                    steps.extend(judge.steps)
            return played
        except findings.Ambiguous as error:
            raise findings.Ambiguous(f'{scenario.name}: {" > ".join(names)}: {error}') from error
        except ExploreError as error:
            raise ExploreError(f'{scenario.name}: {error}') from error
        except Exception as error:      # noqa: BLE001 - whatever the harness raised, it is said of WHICH sequence
            raise ExploreError(f'{scenario.name}: {" > ".join(names)}: {type(error).__name__}: {error}') from error

    def run(self) -> Explored:
        began = time.perf_counter()
        scenario = self.scenario
        alphabet, depth = scenario.alphabet, scenario.depth
        played: list = []
        dead: set = set()
        root: Optional[Scene] = None
        if self.ask:
            # The first world serves twice: it is asked what applies at the start, and is then
            # the world of the first sequence (or, if nothing applies there, of none).
            root = self.open()
            try:
                dead.update((name,) for name in set(alphabet) - set(self.applying(root)))
            except BaseException:
                root.world.close(strict=False)
                raise
        for names in sequences_of(alphabet, depth, dead):
            each, root = self.play(names, root), None
            if each is None:
                dead.add(names)
                continue
            played.append(each)
            if each.following is not None:
                dead.update(names + (name,) for name in set(alphabet) - set(each.following))
        if root is not None:                            # nothing applies at the start: no sequence used the world
            with root:
                pass
        return Explored(scenario, self.record(played, dead), tuple(played), tuple(sorted(self.tally.over.items())),
                        self.worlds, time.perf_counter() - began)

    def record(self, played: Sequence[Played], dead: set) -> Record:
        given = self.scenario.family.given
        pairs = set()
        for each in played:
            classes = [named(name).cls for name in given + each.names]
            pairs.update(f'{before}>{after}' for before, after in zip(classes, classes[1:]))
        stand = Counter(kind for each in played for kind in each.stands)
        performed = Counter({name: 0 for name in self.scenario.alphabet})
        for each in played:
            performed.update(set(each.names))
        lines = [f'{" > ".join(each.names)} {each.digest}' for each in played]
        return Record(
            sequences=len(played), steps=sum(len(each.names) for each in played),
            judged=sum(each.judged for each in played), orders=self.tally.orders, dead=len(dead),
            performed=tuple(sorted(performed.items())),
            attributed=tuple(sorted(self.tally.suppressed.items())), stand=tuple(sorted(stand.items())),
            pairs=tuple(sorted(pairs)), digest=hashlib.sha256('\n'.join(lines).encode()).hexdigest())


def explore(scenario: Scenario, events: str = 'memory', ceilings: Optional[Mapping] = None, *, ask: bool = True,
            pinned: Sequence = explored.PINNED) -> Explored:
    """Explore a scenario: every sequence, each judged. ``ceilings``: what each pinned finding
    may answer for in this scenario, all sequences together (None: as much as it matches, for
    taking a record). ``ask`` False: every dead prefix is found by running into it."""
    return _Exploration(scenario, events, ceilings, ask, pinned).run()


def play(scenario: Scenario, names: Sequence[str], events: str = 'memory', ceilings: Optional[Mapping] = None, *,
         pinned: Sequence = explored.PINNED, steps: Optional[list] = None) -> Played:
    """ONE sequence of a scenario, as the exploration runs it: in a world of its own, after what
    is given, with the second that ends it. Every symbol has to apply. ``ceilings`` as for
    ``explore``; ``steps``: a list that is handed every judged step of its world."""
    played = _Exploration(scenario, events, ceilings, False, pinned).play(tuple(names), steps=steps)
    if played is None:
        raise ExploreError(f'{scenario.name}: {names[-1]} does not apply after {" > ".join(names[:-1]) or "the start"}')
    return played


def main(arguments: Sequence[str]) -> int:
    events, chosen, arguments = 'memory', [], list(arguments)
    while arguments:
        argument = arguments.pop(0)
        if argument == '--events':
            events = arguments.pop(0)
        elif argument == '--all-of-tier':
            chosen += scenarios(int(arguments.pop(0)))
        else:
            chosen.append(SCENARIOS[argument])
    json.dump({scenario.name: explore(scenario, events).record.as_json() for scenario in chosen}, sys.stdout,
              indent=1, sort_keys=True)
    sys.stdout.write('\n')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
