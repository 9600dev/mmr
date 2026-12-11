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
    every dead prefix the slow way, by running into it. The two give the same record, and
    that is held of EVERY scenario and not of a sample: the record is TAKEN the slow way
    (``tests/test_execution_model.py``, RECORDING) and every scenario is then held to it
    by asking. A symbol whose ``applies`` said "no" where its ``run`` would have acted
    cannot be pinned together with the sequences it pruned.

THE SECOND THAT ENDS A SEQUENCE. A sequence is judged after each of its steps, and once
more ``EPILOGUE`` seconds after the last: what the broker was late with has landed by then
(an acknowledgement, a cancel's confirmation, the fill that raced it, a position report),
and the envelope is taken over the book as that leaves it. Without it, whatever the last
symbol of a sequence set in motion would be judged by nobody. What a broker HOLDS back is
not delivered by a second: that takes its event.

WHAT IS COUNTED. Per scenario (``Record``): the sequences, the symbols they performed, the
judgments, the order frames on the wire (and how many of those what is GIVEN put there: a
family whose sequences place nothing has to say so, whatever its given placed), the dead
prefixes; in how many sequences each symbol of the alphabet is a step; what every pinned
finding answered for, IN WHICH SEQUENCE; every verdict that nothing answers for, by rule and
clause; the pairs of symbol classes that ran one straight after the other (what is given
included: the last of it and the first symbol of a sequence are such a pair); and a SHA-256
over what the caller, the judge and the broker saw at every step of every sequence, in
order. All of it is pinned (``expected_counts.json``); re-recording is a reviewed act.

FINDINGS. The step is always run and the strict specification says what it says. A pinned
finding may then answer for a verdict by its exact predicate, counted, and for no more
than the ceiling on record FOR THAT SEQUENCE: the count that was recorded for the finding
in it. One verdict more than was recorded stands, in the sequence it is in, and is counted
as over its ceiling. So the sequences in which something stands are the ones in which
something is NEW, and the first of them is the shortest that shows it: a ceiling is not a
budget that an earlier sequence can use up for a later one. (A scenario-wide count was:
a new verdict with a finding's shape was answered for, and an old one of the same finding
stood in its place, in whatever sequence came last.) A verdict that two findings answer
for is refused (``findings.Ambiguous``), and says in which sequence. The register an
exploration is judged with is ``explored.PINNED``: the findings' own (``findings.PINNED``),
and what the exploration itself found that those have no predicate for.

A VERDICT THAT STANDS IS TAGGED with the broker behaviours its world rested on that nobody
has measured (``SimGateway.unverified_exercised``, the rows of ``UNVERIFIED.md``): until
they are measured it may be a verdict about the model, and whoever reads it is told so.

WHAT IT DOES NOT DO. One request at a time, and one world a sequence: two callers racing,
a process killed at an await, and a state reached by two sequences explored once are the
later components' (faults, crash points and fingerprints). And a sequence is its symbols:
where in a call a late answer lands is the broker's disposition, a scenario's parameter,
and not something the explorer enumerates.

Run as a module, it prints the record of the scenarios named, as JSON::

    python -m execution_model.explore [--events memory|duckdb] [--all-of-tier N] [--sequences] [NAME ...]

which is how a scenario is explored in another process, under another ``PYTHONHASHSEED``.
With ``--sequences`` it prints one line per sequence instead (the digest of its world, and
its symbols): two trees that disagree about a scenario's digest and about none of its counts
are told apart by ``diff`` over those lines, which names the first sequence that differs.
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

__all__ = ['EPILOGUE', 'ExploreError', 'Explored', 'GENEROUS', 'Played', 'Record', 'SEPARATOR', 'explore', 'play',
           'sequences_of']

EPILOGUE = 1.0                      # virtual seconds after the last symbol of a sequence, and then it is judged again
GENEROUS = 10 ** 9                  # a ceiling nothing reaches: for taking a record, never for holding to one
SEPARATOR = ' > '                   # between the symbols of a sequence, where one is named in a line (no name has it)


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
    orders: int                     # order frames on the wire, margin previews left out: of every world, all of it
    given: int                      # ... of which what is GIVEN put there (the same in every world, counted in each)
    dead: int                       # prefixes that end in a symbol that does not apply there
    performed: tuple = ()           # ((symbol, sequences it is a step of), ...): every symbol of the alphabet
    attributed: tuple = ()          # ((finding, verdicts it answered for), ...): what ``answers`` adds up to
    answers: tuple = ()             # ((finding, ((sequence, verdicts it answered for in it), ...)), ...)
    stand: tuple = ()               # ((rule/clause, verdicts nothing answers for), ...)
    pairs: tuple = ()               # ('class>class', ...): classes of symbols that ran one straight after the other
    digest: str = ''                # over everything the caller, the judge and the broker saw, sequence by sequence

    def as_json(self) -> dict:
        return {'sequences': self.sequences, 'steps': self.steps, 'judged': self.judged, 'orders': self.orders,
                'given': self.given, 'dead': self.dead, 'performed': dict(self.performed),
                'attributed': dict(self.attributed), 'answers': {finding: dict(by) for finding, by in self.answers},
                'stand': dict(self.stand), 'pairs': list(self.pairs), 'digest': self.digest}

    @classmethod
    def from_json(cls, recorded: Mapping) -> 'Record':
        answers = tuple(sorted((finding, tuple(sorted(by.items()))) for finding, by in recorded['answers'].items()))
        return cls(recorded['sequences'], recorded['steps'], recorded['judged'], recorded['orders'],
                   recorded['given'], recorded['dead'], tuple(sorted(recorded['performed'].items())),
                   tuple(sorted(recorded['attributed'].items())), answers, tuple(sorted(recorded['stand'].items())),
                   tuple(recorded['pairs']), recorded['digest'])

    def ceilings(self) -> dict:
        """sequence (its symbols, a tuple) -> {finding: the verdicts it may answer for in it}: what
        an exploration that is HELD to this record is explored with. A sequence that is not in
        it has no finding on record, and none answers for anything in it."""
        held: dict = {}
        for finding, by in self.answers:
            for sequence, count in by:
                held.setdefault(tuple(sequence.split(SEPARATOR)), {})[finding] = count
        return held


@dataclasses.dataclass(frozen=True)
class Played:
    """One sequence, as it ended."""
    names: tuple                    # the symbols, in order
    digest: str                     # of its world: the judge's transcript and the broker's
    judged: int                     # the judgments of its world
    orders: int                     # the order frames its world put on the wire, margin previews left out
    given: int                      # ... of which what is given put there, before the first symbol
    stands: tuple                   # ('rule/clause', ...) of every verdict nothing answers for, in order
    shaped: tuple                   # of each of those: the finding whose shape it has (one more than that finding
    #                                 has on record for this sequence), or '' for a verdict of no finding's shape
    answered: tuple                 # ((finding, 'rule/clause'), ...) of every verdict a finding answers for
    told: str                       # every step of its world for a person, if anything stands; else ''
    rests_on: tuple                 # if anything stands: the unmeasured broker behaviours its world exercised
    following: Optional[tuple]      # the symbols that apply after it; None: nobody asked

    def over(self) -> Counter:
        """finding -> the verdicts of its shape here beyond what is on record for this sequence."""
        return Counter(finding for finding in self.shaped if finding)

    def answers(self) -> Counter:
        """finding -> the verdicts it answered for in this sequence."""
        return Counter(finding for finding, _kind in self.answered)


@dataclasses.dataclass(frozen=True)
class Explored:
    scenario: Scenario
    record: Record
    played: tuple                   # Played, in the order they were run
    over: tuple                     # ((finding, verdicts it matched beyond its ceilings), ...): all sequences together
    worlds: int                     # the worlds that were booted
    seconds: float                  # REAL seconds it took

    def idle(self) -> list:
        """The symbols of the alphabet that applied in no sequence."""
        return [name for name, count in self.record.performed if not count]

    def standing(self, most: int = 6) -> str:
        """The first sequences in which a verdict stands, for a person: the shortest first. Of
        each verdict, whether any finding has its shape; and what of the broker's modelled
        behaviour the sequence rested on that nobody has measured."""
        def said(each: Played) -> str:
            return ', '.join(
                kind + (f' [the shape of {finding}: more than is on record for it in this sequence]' if finding
                        else ' [no finding has this shape]') for kind, finding in zip(each.stands, each.shaped))
        found = [f'--- {SEPARATOR.join(each.names)}: {said(each)}\n'
                 f'    (rests on what nobody has measured of the broker: {", ".join(each.rests_on) or "nothing"})\n'
                 f'{each.told}' for each in self.played if each.stands]
        more = f'\n... and {len(found) - most} more sequences' if len(found) > most else ''
        return '\n'.join(found[:most]) + more

    def answers(self) -> dict:
        """(finding, 'rule/clause') -> how many verdicts it answered for."""
        return dict(Counter(pair for each in self.played for pair in each.answered))

    def lines(self) -> list:
        """One line a sequence: the digest of its world and its symbols, in the order they ran."""
        return [f'{each.digest}  {SEPARATOR.join(each.names)}' for each in self.played]


def sequences_of(alphabet: Sequence[str], depth: int, dead: set) -> itertools.chain:
    """Every tuple over ``alphabet`` of length 1 to ``depth``, shortest first and in the
    alphabet's own order, but those that begin with a prefix in ``dead``. ``dead`` is read
    when a tuple's turn comes, so what the caller adds to it while going prunes what follows."""
    def of(length: int):
        for sequence in itertools.product(alphabet, repeat=length):
            if not any(sequence[:cut] in dead for cut in range(1, length + 1)):
                yield sequence
    return itertools.chain.from_iterable(of(length) for length in range(1, depth + 1))


class _Exploration:
    def __init__(self, scenario: Scenario, events: str, ceilings: Optional[Mapping], ask: bool, pinned: Sequence):
        self.scenario, self.events, self.ask, self.pinned = scenario, events, ask, tuple(pinned)
        if any(SEPARATOR.strip() in name or ' ' in name for name in scenario.alphabet):
            raise ExploreError(f'{scenario.name}: a symbol is named with a space or a "{SEPARATOR.strip()}" in it')
        self.ceilings = None if ceilings is None else {tuple(names): dict(each) for names, each in ceilings.items()}
        self.worlds = 0

    def ceilings_of(self, names: tuple) -> dict:
        """What each finding may answer for in the world of ONE sequence: as much as it matches
        where a record is being taken, and otherwise what is on record for that sequence."""
        if self.ceilings is None:
            return {finding.id: GENEROUS for finding in self.pinned}
        return self.ceilings.get(tuple(names), {})

    def open(self, names: tuple) -> Scene:
        """A world of the scenario for the sequence ``names``, with what its family says is given
        already so. Its judge counts for itself: a world's tally is its sequence's."""
        scenario = self.scenario
        self.worlds += 1
        scene = Scene(scenario.environment, scenario.start, disposition=scenario.disposition, events=self.events,
                      attribution=findings.Attribution(self.pinned, self.ceilings_of(names), findings.Tally()),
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
        """One sequence, in a world of its own (``scene``: one that was opened for it and is at
        the start). None: its last symbol did not apply, and nothing of that world is counted.
        ``steps``: a list that is handed every judged step of the world, once the sequence has
        ended."""
        scenario = self.scenario
        try:
            with (scene or self.open(names)) as scene:
                judge = scene.judge
                given = judge.tally.orders                  # what is given put these on the wire, and no symbol did
                for index, name in enumerate(names):
                    if named(name).run(scene) is None:
                        if self.ask or index < len(names) - 1:
                            raise ExploreError(f'{name} was to apply after '
                                               f'{SEPARATOR.join(names[:index]) or "the start"}, and did not run')
                        return None
                following = self.applying(scene) if self.ask and len(names) < scenario.depth else None
                judge.wait(EPILOGUE, f'{EPILOGUE:g}s later')
                record = tuple(judge.steps)
                stands, shaped = [], []
                for step in record:
                    for verdict in step.unattributed:
                        # (Put to every finding once more: it stands for want of a finding, or for want of room
                        # under the ceiling of the one whose shape it has.)
                        finding = judge.attribution.finding_for(verdict, step, record[:step.number])
                        stands.append(f'{verdict.rule}/{verdict.clause}')
                        shaped.append('' if finding is None else finding.id)
                answered = tuple((finding, f'{verdict.rule}/{verdict.clause}')
                                 for step in record for finding, verdict in step.attributed)
                played = Played(names, judge.digest(), len(record), judge.tally.orders, given, tuple(stands),
                                tuple(shaped), answered, judge.explain() if stands else '',
                                tuple(scene.world.gateway.unverified_exercised()) if stands else (), following)
                if steps is not None:
                    steps.extend(record)
            return played
        except findings.Ambiguous as error:
            raise findings.Ambiguous(f'{scenario.name}: {SEPARATOR.join(names)}: {error}') from error
        except ExploreError as error:
            raise ExploreError(f'{scenario.name}: {error}') from error
        except Exception as error:      # noqa: BLE001 - whatever the harness raised, it is said of WHICH sequence
            raise ExploreError(f'{scenario.name}: {SEPARATOR.join(names)}: {type(error).__name__}: {error}') from error

    def run(self) -> Explored:
        began = time.perf_counter()
        scenario = self.scenario
        alphabet, depth = scenario.alphabet, scenario.depth
        played: list = []
        dead: set = set()
        root: Optional[Scene] = None
        if self.ask:
            # What applies at the start is asked in the world of the FIRST sequence there can be: the
            # first symbol of the alphabet, alone. Where that symbol applies, the world then serves
            # twice (it was opened for that sequence, with that sequence's ceilings); where it does
            # not, it was the world of no sequence, and is closed.
            first = alphabet[:1]
            root = self.open(first)
            try:
                applies = set(self.applying(root))
            except BaseException:
                root.world.close(strict=False)
                raise
            dead.update((name,) for name in alphabet if name not in applies)
            if first in dead:
                with root:                                  # the world of no sequence: closed, and strictly
                    pass
                root = None
        for names in sequences_of(alphabet, depth, dead):
            each, root = self.play(names, root), None
            if each is None:
                dead.add(names)
                continue
            played.append(each)
            if each.following is not None:
                dead.update(names + (name,) for name in set(alphabet) - set(each.following))
        over = Counter()
        for each in played:
            over.update(each.over())
        return Explored(scenario, self.record(played, dead), tuple(played), tuple(sorted(over.items())),
                        self.worlds, time.perf_counter() - began)

    def record(self, played: Sequence[Played], dead: set) -> Record:
        given = self.scenario.family.given
        pairs = set()
        for each in played:
            classes = [named(name).cls for name in given + each.names]
            pairs.update(f'{before}>{after}' for before, after in zip(classes, classes[1:]))
        stand = Counter(kind for each in played for kind in each.stands)
        performed = Counter({name: 0 for name in self.scenario.alphabet})
        answers: dict = {}
        for each in played:
            performed.update(set(each.names))
            for finding, count in each.answers().items():
                answers.setdefault(finding, {})[SEPARATOR.join(each.names)] = count
        lines = [f'{SEPARATOR.join(each.names)} {each.digest}' for each in played]
        return Record(
            sequences=len(played), steps=sum(len(each.names) for each in played),
            judged=sum(each.judged for each in played), orders=sum(each.orders for each in played),
            given=sum(each.given for each in played), dead=len(dead), performed=tuple(sorted(performed.items())),
            attributed=tuple(sorted((finding, sum(by.values())) for finding, by in answers.items())),
            answers=tuple(sorted((finding, tuple(sorted(by.items()))) for finding, by in answers.items())),
            stand=tuple(sorted(stand.items())), pairs=tuple(sorted(pairs)),
            digest=hashlib.sha256('\n'.join(lines).encode()).hexdigest())


def explore(scenario: Scenario, events: str = 'memory', ceilings: Optional[Mapping] = None, *, ask: bool = True,
            pinned: Sequence = explored.PINNED) -> Explored:
    """Explore a scenario: every sequence, each judged. ``ceilings``: sequence (a tuple of its
    symbols) -> {finding: the verdicts it may answer for in that sequence}, as a record holds
    them (``Record.ceilings``); a sequence it does not name has no finding to answer for it.
    None: every finding answers for as much as it matches, for taking a record. ``ask``
    False: every dead prefix is found by running into it."""
    return _Exploration(scenario, events, ceilings, ask, pinned).run()


def play(scenario: Scenario, names: Sequence[str], events: str = 'memory', ceilings: Optional[Mapping] = None, *,
         pinned: Sequence = explored.PINNED, steps: Optional[list] = None) -> Played:
    """ONE sequence of a scenario, as the exploration runs it: in a world of its own, after what
    is given, with the second that ends it. Every symbol has to apply. ``ceilings``: {finding:
    the verdicts it may answer for in this sequence} (None: as much as it matches); ``steps``:
    a list that is handed every judged step of its world."""
    names = tuple(names)
    held = None if ceilings is None else {names: ceilings}
    played = _Exploration(scenario, events, held, False, pinned).play(names, steps=steps)
    if played is None:
        raise ExploreError(f'{scenario.name}: {names[-1]} does not apply after '
                           f'{SEPARATOR.join(names[:-1]) or "the start"}')
    return played


def main(arguments: Sequence[str]) -> int:
    events, lines, chosen, arguments = 'memory', False, [], list(arguments)
    while arguments:
        argument = arguments.pop(0)
        if argument == '--events':
            events = arguments.pop(0)
        elif argument == '--all-of-tier':
            chosen += scenarios(int(arguments.pop(0)))
        elif argument == '--sequences':
            lines = True
        else:
            chosen.append(SCENARIOS[argument])
    if lines:
        for scenario in chosen:
            sys.stdout.write('\n'.join([f'== {scenario.name}'] + explore(scenario, events).lines()) + '\n')
        return 0
    json.dump({scenario.name: explore(scenario, events).record.as_json() for scenario in chosen}, sys.stdout,
              indent=1, sort_keys=True)
    sys.stdout.write('\n')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
