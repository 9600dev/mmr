"""The seeded defects of the acceptance benchmark, as data; and what the harness is held to for each.

A harness that has never been seen to fail has shown nothing. Every row here is a defect:
one that really happened in this code, or one that a designer or a judge of this harness made
to see whether a harness would see it. Put back into production's source, ONE AT A TIME, in a
COPY of the tree, the harness has to go red; and the first thing it then says has to be the
rule that names the harm. A harness that is red for another reason has not found the defect:
it has tripped over it. (One of the three spikes this harness was built from "caught" a
conversion that did not wait for its cancel that way. Its own machinery had set every wait to
zero, and what it reported was that.)

This module is the DATA, and what the data means. ``scripts/execution_kill_matrix.py`` runs
it; ``tests/test_execution_kill_matrix_wiring.py`` holds it, in the default suite, to the tree
as it stands: every anchor is there, every row of the design has its seed, every test a row
names is one.

A SEED (``Seed``) is edits to files under ``trader/`` and to nothing else: a file, the EXACT
text that is there, the text the defect puts in its place, and how often the first is there
(``Edit``). An edit whose text is not in the file exactly that often is refused
(``Mismatch``): the code the seed re-breaks has changed, and the seed has to be looked at
again by somebody, not applied to whatever is there now. Nothing is ever applied to the
working tree. ``patched`` makes the texts; the runner writes them into a copy.

THE ROWS are the design's (its acceptance benchmark: section 8), by its ids, each with the tier
and the rule its table names, word for word (``Seed.tier``, ``Seed.rule``). The edits are the
ones that exist: the three spikes' own benchmarks (A's ten, B's nine, C's eleven), the three
judges' (judge 4's JS1 to JS11; judge 5's S1 to S14 and its re-runs of the designers'; judge
6's nine, J1 to J7, J9 and J11, and its re-runs) and the final designer's six. Eighty-two of
them, which are fifty-seven trees: ``PRIOR_ART`` says of every one which row carries it, and
``ALIASES`` of each whose edit is not its row's to the letter what the difference is. Where
two of them are one defect of the design's table made two WAYS (in one place where the other
is in two; at the call sites where the other is at the predicate), each is a row, and the
second names the first (``Seed.of``): the same harm by another edit is another thing a
harness could miss. One row has no edit in the prior art at all (D2, which the design only
argues for): its edit was written here, and the harness is declared not to see it.

AND THE ROWS THE DESIGN'S TABLE DOES NOT HAVE (``Seed.since`` says where each is from). A new
incident adds a seed, and so does anybody who makes a defect to see whether this matrix
would miss it. The review of the matrix made thirteen: ten more defects (one of them twice,
R6 and R6b), and two changes that are no defect at all. Each is a row, with the tier and the
rule that are named for it by whoever added it. Ten are kills. One the harness goes red
on and cannot name (R6). And two are what the matrix did not have: a change for the harness
to keep quiet about (N1, N2). Its second review made fifteen more (P1 to P15), and each is
a row. Eleven are kills, two of them by rules that no row was named by first (I5b, I5c).
Three the harness goes red on and cannot name, each for a reason the row gives: the
specification names a harm where it reaches the broker, and in two of them it does not get
there, because a second check refuses what the first no longer does (P2, P5); and for the
third the specification has no word (P13: how long a protective leg lasts). And one is a
change that looks like a defect and is none (P15). (A sixteenth was made while they were
written down, to see what hides P5: P5b, which is hidden too, and says by what.)

WHAT A ROW IS HELD TO (``Expect``) is said in tests of the harness and never in words: in
each test an expectation names, the test is RED on the seeded tree, and the FIRST thing it
says that it does not say of the unmodified tree is the verdict named, by rule and clause.

    red     the test fails on the seeded tree and does not fail on the unmodified one. (A
            strict xfail that fails is red: a finding's pinned sequence that no longer says
            what is pinned of it.)
    says    a verdict of the specification that no finding answered for, as the judges of
            the test said them, in order. Written down by the ``Recorder`` below, inside the
            run: nothing is read off what pytest printed.
    new     said of the seeded tree, and not of the unmodified one in the same test. A
            verdict is known by the step it is said of, its rule and its clause, and one
            that is said more often than on the unmodified tree is new from the first time
            it is one too many (``fresh``). Most tests say nothing of the unmodified tree,
            and everything they say of a seeded one is new. The tests that do (a finding's
            sequence; the two worlds of the single-step product in which a read goes
            unanswered) are why this is a difference and not a list.
    first   in the order the judges of ONE test said them, which is the order the test runs
            in: the single-step product by start and then by symbol, an exploration by its
            sequences, shortest first. So the first thing a scenario says of a seed is said
            of the shortest sequence that shows it.

So a row names its units: the pinned sequence the design asks for; the worlds of the
single-step product ("I1a under each refusing world; I1b in the nominal one" is fourteen
worlds and two); the scenarios of the exploration; the halves of the chokepoint table. And
where the design names a tier, the tests are that tier's: every test of ``SUITE`` is tier 1,
and an expectation of tier 2 names scenarios the gate before a push explores.

THE FIRST THING A WHOLE RUN SAYS. "With the rule named as its first verdict" can be read of
a test, as above, or of the run of a tier: the first test, in the order the tests of the
run ran (the five files of ``SUITE``, in its order), that is red and says something new,
and what it says first (``first_said``). Both are held. Of every kill that does not say
it is held to something else, the first thing each tier's run says is of a rule that is
NAMED FOR THE ROW (``rules_named``: the rule ids in the row's own words); and the matrix
prints, for every row, what that first verdict was.

THREE KINDS OF ROW, and what the matrix says of each when it is what it is declared to be:

    KILL      KILLED: every expectation holds (there is at least one); what the row holds is
              NEVER said of it (``Seed.never``) is said by no test; and the first thing the
              run says is of a rule named for it. Where what it is held to is not what the
              design's table says (another tier, another rule, a part of it, a rule more),
              ``Seed.differs`` says what and why, and the matrix marks the row
    SURVIVOR  a gap of the harness, DECLARED, with its reason (``Seed.gap``). It is run all
              the same, and the day the harness sees it the row has to say so.
              SURVIVES: NOTHING sees it. No test is red, and no test, red or green, says
              anything new of it (a test can say something new and pass).
              TRIPS (``Seed.trips``): tests are red, and NO test, red or green, says a rule
              that is named for the row. The harness has tripped over the defect and has
              not found it: red is not taken for killed, and a gap in naming is a gap
    CONTROL   QUIET: the unmodified tree, which is green; and a change that is no defect, on
              which NO TEST IS RED and of which nothing new is said. A harness that says
              something of it is reporting itself; one that is red on it and names nothing
              has tripped over nothing, and "every control green" is not met either way

Anything else is a row that is NOT AS DECLARED, and fails the matrix. What the matrix then
says of the row is what it is, and never the name of something it is not:

    NOT KILLED   a kill that survives where it is held, is red there with no rule named, or
                 is named there by another rule first; or the first thing the run says is of
                 a rule that is not named for the row; or what it never hears is said
    SEEN         a gap that is declared to be seen by nothing, and a test is red on it or
                 says something new of it. (Red is not killed: what it is held to is for the
                 row to say, and then it is a kill, or a gap in naming)
    NAMED        a gap in naming, and a test says a rule that is named for it
    SURVIVES     a gap in naming, and no test is red on it: nothing sees it at all
    NOT NAMED    a gap in naming that names no rule it could be named by
    REPORTED     a control of which something new is said
    RED          a control on which a test is red, and nothing new is said: a difference in a
                 record, an assertion of a test's own. (And the unmodified tree, read of its
                 own run, on which a test is red)
    NO EVIDENCE  a row whose run is evidence of nothing (the runner says why)

The matrix prints, for every row, how many tests of tier 1 are red and what each says first,
so that what a row is NOT held to is in front of whoever reads it.

THE CONTROLS. The design's table has two. One is the unmodified tree. The other (S5: a
pending-cancel order no longer counted as a working reduction) is a change the finished
harness names a harm in, and the harm is real: an exit that the unmodified service places
is put off, and the position is left without it. So that row is a KILL that is held to
something else than the design says, and says so at length; the half of the design's row
that does hold (the harm its maker meant, two executable reductions of the same shares, is
never said) is held as what the row never hears. The changes that ARE no defect are the
ones the reviews found: a refactoring of the order path that does what it did (N1), other
WORDS in three refusals (N2: the specification reads no wording, and neither may the
harness), and a status taken out of a filter whose both sources have filtered it already
(P15: it reads like a defect, and is none). A matrix whose only control is the tree it
compares everything with has never been seen to keep quiet about anything. And a control is
held to MORE than a kill is, not to less: no test of it is red, whatever the test says. (A
control that was quiet as long as no rule was named was "quiet" with forty tests red.)

AN ECHO is not something said. Several tests of the harness read one world from a cache, and
when the test that plays it first fails nothing is cached: the next one plays the same world
again, and the same verdicts are said again under another test's name. On the unmodified
tree such a test has no judge at all. So where a test had none there, and has one on the
seeded tree whose signature a judge of an earlier test of that run had (the recorder gives
every judge one: what its world was built with, and every step it judged in that test with
what stood in it), that judge is an echo and is left out (``said``). A verdict is counted
where it was first said, and a test that only repeats it is red and says nothing new.
WHAT THE RULE DECIDES, and what it does not. It decides what a row may be HELD in: a test
that only replays another's world holds nothing (an expectation that names it fails: "is
red, and says nothing"), so a row cannot count one world as two. And it decides what the
table shows of the red tests, each for itself. It does not decide whether any row of the
matrix as it stands is killed: every test a row names says what it says of a world of its
own, and with no echo ever left out every row came out the same (measured on the records of
a whole matrix: by the second review of its sixty-five rows, and again of the eighty-one).
It is kept for the first of the two, and both are held where they decide
(``tests/test_execution_kill_matrix_wiring.py``).

ADDING A SEED. A new incident adds a row: the edit that puts the defect back, where it is
from (``Seed.since``), the tier and the rule that name it, and the tests in which the
harness does. Write the edit, run the matrix for that row
(``scripts/execution_kill_matrix.py ID --detail``), and read what the red tests say first.
If nothing is red, or nothing names it, that is the finding: the harness has a gap, and the
row goes in as a SURVIVOR with the reason, until the harness is given the symbol or the rule
that sees it. WHAT A ROW IS HELD TO IS PINNED, row by row
(``tests/test_execution_kill_matrix_wiring.py``): a row that is held in one test less, or
to another clause, is a line of that file that changes, and somebody reads it.

This module imports the standard library and nothing else. (The recorder reaches for the
harness's ``Judge`` when a run begins, and not before.)
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import sys
import weakref
from collections import Counter
from typing import Callable, Mapping, Optional, Sequence

__all__ = [
    'ALIASES', 'BRIDGE', 'CONTROL', 'EXPLORE', 'Edit', 'Ended', 'Expect', 'KILL', 'Mismatch', 'NOT_A_ROW', 'ORIGIN',
    'Outcome', 'PATH', 'PRIOR_ART', 'PRODUCT', 'RECORD', 'Recorder', 'Red', 'Run', 'SEEDS', 'SUITE', 'SURVIVOR',
    'Said', 'Seed', 'TABLE', 'UNMODIFIED', 'first_said', 'fresh', 'held', 'identity', 'load', 'news', 'patched',
    'reds', 'rules_named', 'said', 'selected', 'tests_of', 'unheld', 'verdict',
]

# ---------------------------------------------------------------------------
# What a seed is
# ---------------------------------------------------------------------------

KILL, SURVIVOR, CONTROL = 'kill', 'survivor', 'control'
UNMODIFIED = 'unmodified'           # the control every other row is read against


class Mismatch(Exception):
    """An anchor of a seed is not in its file exactly as often as the seed says: the code the
    seed re-breaks has changed. The seed is refused; nothing is applied."""


@dataclasses.dataclass(frozen=True)
class Edit:
    """One edit: in ``file`` (from the root of the tree, under ``trader/``), every one of the
    ``count`` places where ``old`` is, to the letter, becomes ``new``."""
    file: str
    old: str
    new: str
    count: int = 1


@dataclasses.dataclass(frozen=True)
class Expect:
    """Where the harness is held to naming a seed, and by what: every test of ``tests`` is red
    on the seeded tree, and the first thing it says that it does not say of the unmodified
    one is ``first`` ('rule/clause'). ``also``: what it says besides, after that."""
    first: str
    tests: tuple
    tier: int = 1
    also: tuple = ()


@dataclasses.dataclass(frozen=True)
class Seed:
    """One row of the matrix. See the module docstring."""
    id: str
    what: str                       # the defect that is put back, in a sentence
    edits: tuple = ()               # Edit, applied in this order
    tier: str = ''                  # the tier that is named for the row, and the rule: the design's table's, word for
    rule: str = ''                  # word; or the row's own, of a row added since ('' of a seed that is another's)
    expect: tuple = ()              # Expect: what the harness is held to
    kind: str = KILL
    differs: str = ''               # KILL: what it is held to is not what the design's table says: what, and why
    gap: str = ''                   # SURVIVOR: why the harness does not see it, or does not name it
    of: str = ''                    # the row this is another seed of: the same defect, made another way
    sources: tuple = ()             # the prior art it is: 'A:D1' is spike A's D1 (``PRIOR_ART``)
    never: tuple = ()               # KILL: 'rule/clause's that NO test may say of it, red or green, first or after
    trips: bool = False             # SURVIVOR: the harness is red on it, and says no rule that is named for it
    since: str = ''                 # a row the design's table does not have: where it is from


def identity(seed: Seed) -> str:
    """A SHA-256 over the edits of a seed: WHAT is put back. A record of a run is evidence of a
    row only while the row's edits are the ones the run was made with."""
    return hashlib.sha256(json.dumps([dataclasses.astuple(edit) for edit in seed.edits]).encode()).hexdigest()


_RULE = re.compile(r'\b(I\d+[a-f]?|CP|X\d+)\b')


def rules_named(seed: Seed) -> tuple:
    """The rules that are named for a row, by their ids, in the order its words name them: 'I1a
    under each refusing world; I1b in the nominal one' names I1a and I1b. A seed that is
    another row's made another way (``of``) is named by that row's."""
    words = SEEDS[seed.of].rule if seed.of else seed.rule
    return tuple(dict.fromkeys(_RULE.findall(words)))


def patched(seed: Seed, read: Callable[[str], str]) -> dict:
    """file -> its text with the seed's edits made, in order. ``read(file)`` is the text as it
    stands. An edit is made only where its anchor is there exactly as often as it says
    (as the text stands when its turn comes), and changes something; else ``Mismatch``."""
    files: dict = {}
    for edit in seed.edits:
        text = files[edit.file] if edit.file in files else read(edit.file)
        found = text.count(edit.old) if edit.old else 0
        if found != edit.count or edit.count < 1 or edit.old == edit.new:
            raise Mismatch(f'{seed.id}: {edit.file}: the anchor is there {found} times, where the seed says '
                           f'{edit.count}: {edit.old[:90]!r}')
        files[edit.file] = text.replace(edit.old, edit.new)
    return files


# ---------------------------------------------------------------------------
# What the harness said, and what of it is new
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Said:
    """One verdict that stood in a test (no finding answered for it), as the recorder wrote it down."""
    rule: str
    clause: str
    step: str                       # the step it was said of, by name: a symbol, a cell, what a test called it
    wrong: tuple = ()               # the fields of the world's Env that were not nominal ('' of none: nothing was)
    shape: str = ''                 # the finding whose shape it has, and which had no room left for it; else ''
    findings: int = 0               # how many findings the judge that said it was handed: 0, every verdict stands

    @property
    def kind(self) -> str:
        return f'{self.rule}/{self.clause}'


@dataclasses.dataclass(frozen=True)
class Ended:
    """One test of a run: how it ended, and its judges."""
    outcome: str                    # passed | xfailed | failed | error | skipped
    judges: tuple = ()              # ((signature, (Said, ...)), ...): in the order each first judged a step
    words: str = ''                 # what pytest printed of a failure, for a person. Nothing here reads it

    @property
    def red(self) -> bool:
        return self.outcome in ('failed', 'error')


@dataclasses.dataclass(frozen=True)
class Run:
    """One run of the harness, as its recorder wrote it down."""
    tests: Mapping                  # node id -> Ended, in the order they ran
    exitstatus: Optional[int] = None    # pytest's; None: the run did not get to its end
    trader: str = ''                # the file ``trader`` was imported from
    harness: str = ''               # ... and ``execution_model``
    foreign: tuple = ()             # modules of the run that came from the working tree the copy was made of
    faults: tuple = ()              # what went wrong in the recorder itself


def load(text: str) -> Run:
    """A run, from the lines its recorder wrote. A line that is not one of the recorder's (a run
    that was killed while it was writing) is a fault of the record, and is kept as one: such
    a run is evidence of nothing, and reading it does not fail."""
    tests, where, ended, torn = {}, ('', ''), None, []
    for number, line in enumerate(text.splitlines(), 1):
        try:
            entry = json.loads(line)
            if entry['kind'] == 'start':
                where = (str(entry['trader']), str(entry['harness']))
            elif entry['kind'] == 'end':
                ended = (int(entry['exitstatus']), tuple(entry['foreign']), tuple(entry['faults']))
            elif entry['kind'] == 'test':
                judges = tuple((judge['signature'], tuple(
                    Said(each['rule'], each['clause'], each['step'], tuple(each['wrong']), each['shape'],
                         each['findings']) for each in judge['said'])) for judge in entry['judges'])
                tests[entry['test']] = Ended(entry['outcome'], judges, entry['words'])
            else:
                raise ValueError(entry['kind'])
        except (ValueError, KeyError, TypeError) as error:
            torn.append(f'line {number} of the record is not a line of the recorder\'s ({type(error).__name__})')
    status, foreign, faults = ended if ended is not None else (None, (), ())
    return Run(tests, status, where[0], where[1], foreign, faults + tuple(torn))


def said(run: Run, control: Optional[Run] = None) -> dict:
    """test -> what it said in a run: every verdict that stood in a judge of it, in order.

    ECHOES ARE LEFT OUT, where the run is read against the unmodified tree (``control``). An
    echo is a judge of a test that had NO judge on the unmodified tree, whose signature a judge
    of an EARLIER test of the same run had: the test reads its world from a cache, the cache
    is empty because the test that played the world first has failed, and it plays the same
    world again. What that judge says was said, and counted, where it was first said. (A test
    that plays worlds of its own on the unmodified tree is no such test: everything it says on
    the seeded tree is its own, and is read against what it says on the unmodified one.)"""
    found: dict = {}
    heard: set = set()
    for name, test in run.tests.items():
        cached = control is not None and not (name in control.tests and control.tests[name].judges)
        found[name] = tuple(each for signature, verdicts in test.judges
                            if not (cached and signature in heard) for each in verdicts)
        heard.update(signature for signature, _verdicts in test.judges)
    return found


def fresh(control: Sequence[Said], seeded: Sequence[Said]) -> tuple:
    """What ``seeded`` says that ``control`` does not, in the order it was said. A verdict is
    known by the step it is said of, its rule and its clause; one that is said more often
    than in the control is new from the first time it is one too many."""
    left = Counter((each.step, each.rule, each.clause) for each in control)
    new = []
    for each in seeded:
        key = (each.step, each.rule, each.clause)
        if left[key] > 0:
            left[key] -= 1
        else:
            new.append(each)
    return tuple(new)


@dataclasses.dataclass(frozen=True)
class Red:
    """A test that is red on the seeded tree and is not on the unmodified one."""
    test: str
    new: tuple                      # Said: what it says that it does not say of the unmodified tree, in order

    @property
    def first(self) -> Optional[Said]:
        return self.new[0] if self.new else None


def news(control: Run, seeded: Run) -> dict:
    """test -> what it says of the seeded tree that it does not say of the unmodified one, in the
    order it was said: for EVERY test of the seeded run, in the order they ran, red or green.
    (A test can say something new and pass: one that asserts what a judge says, and not that
    it says nothing more.)"""
    before, after = said(control), said(seeded, control)
    return {name: fresh(before.get(name, ()), after[name]) for name in seeded.tests}


def reds(control: Run, seeded: Run) -> list:
    """The tests that are red on the seeded tree and are not on the unmodified one, in the order
    they ran, each with what it says that is new."""
    new = news(control, seeded)
    return [Red(name, new[name]) for name, test in seeded.tests.items()
            if test.red and not (name in control.tests and control.tests[name].red)]


def first_said(control: Run, seeded: Run) -> Optional[Red]:
    """The first thing the whole RUN says that is new: the first test, in the order they ran,
    that is red on the seeded tree (and is not on the unmodified one) and says something it
    does not say there. None: no red test of the run says anything new."""
    return next((each for each in reds(control, seeded) if each.new), None)


def selected(run: Run, selection: Sequence[str]) -> list:
    """The tests of a run that a selection asks for: by their file, or by name."""
    return [name for name in run.tests if name in selection or name.partition('::')[0] in selection]


def tests_of(seed: Seed, tier: int) -> tuple:
    """The tests a seed is held in, of one tier."""
    return tuple(dict.fromkeys(test for expect in seed.expect if expect.tier == tier for test in expect.tests))


def unheld(expect: Expect, control: Run, seeded: Run) -> dict:
    """test -> what is wrong with it, for every test of an expectation that does not hold it:
    {} if the expectation holds."""
    wrong: dict = {}
    before, after = said(control), said(seeded, control)
    for name in expect.tests:
        base, test = control.tests.get(name), seeded.tests.get(name)
        if base is None:
            wrong[name] = ['no such test ran on the unmodified tree']
        elif base.red:
            wrong[name] = ['is red on the unmodified tree']
        elif test is None:
            wrong[name] = ['did not run on the seeded tree']
        elif not test.red:
            wrong[name] = ['is GREEN on the seeded tree']
        else:
            new = fresh(before[name], after[name])
            kinds = [each.kind for each in new]
            if not new:
                wrong[name] = ['is red, and says nothing it does not say of the unmodified tree']
                continue
            found = []
            if kinds[0] != expect.first:
                found.append(f'says {kinds[0]} first (of {new[0].step}), where {expect.first} is held')
            missing = [kind for kind in expect.also if kind not in kinds[1:]]
            if missing:
                found.append(f'does not go on to say {", ".join(missing)}: after {kinds[0]} it says '
                             f'{", ".join(sorted(set(kinds[1:]))) or "nothing"}')
            if found:
                wrong[name] = found
    return wrong


def held(expect: Expect, control: Run, seeded: Run) -> list:
    """What is wrong with an expectation, as lines for a person: [] if it holds."""
    return [f'{name}: {line}' for name, lines in unheld(expect, control, seeded).items() for line in lines]


@dataclasses.dataclass(frozen=True)
class Outcome:
    """What the matrix says of a row."""
    status: str                     # KILLED | SURVIVES | TRIPS | QUIET; of a row that is not as declared, what it is:
    #                                 NOT KILLED | SEEN | NAMED | SURVIVES | NOT NAMED | REPORTED | RED (| NO EVIDENCE)
    ok: bool                        # the row is what it is declared to be
    said: tuple = ()                # lines, for a person


def verdict(seed: Seed, control: Mapping, runs: Mapping) -> Outcome:
    """Hold a row to what it is declared to be. ``control`` and ``runs``: tier -> the Run on
    the unmodified tree, and on the seeded one. (A row is judged on runs that ARE evidence:
    whoever ran them has checked that.) Every tier that was run is read, for every kind of
    row: what is red in one, and what is said in one, is red and is said."""
    lines, wrong = [], []
    tiers = sorted(tier for tier in runs if tier in control)
    red = {tier: reds(control[tier], runs[tier]) for tier in tiers}
    # Everything that is new, of every test, red or green: (tier, test, verdict), in the order it was said.
    heard = [(tier, name, each) for tier in tiers for name, new in news(control[tier], runs[tier]).items()
             for each in new]
    rules = rules_named(seed)
    if seed.kind == KILL:
        if not seed.expect:
            return Outcome('NOT KILLED', False, ('the row is held to nothing: a kill names the tests it is held in',))
        for expect in seed.expect:
            if expect.tier not in runs or expect.tier not in control:
                wrong.append(f'tier {expect.tier} was not run')
                continue
            found = unheld(expect, control[expect.tier], runs[expect.tier])
            wrong += [f'{name}: {line}' for name, each in found.items() for line in each]
            lines.append(f'tier {expect.tier}: {expect.first} first'
                         + (f', and then {", ".join(expect.also)}' if expect.also else '')
                         + f', in {len(expect.tests) - len(found)} of {len(expect.tests)} tests')
        # What the row holds is NEVER said of it: by no test, red or green, first or after.
        if seed.never:
            unsaid = [f'{name}: says {each.kind} (of {each.step}), which the row holds is never said of it'
                      for _tier, name, each in heard if each.kind in seed.never]
            lines.append(f'never, in any test: {", ".join(seed.never)}')
            wrong += unsaid[:5] + ([f'... and {len(unsaid) - 5} times more'] if len(unsaid) > 5 else [])
        # The first thing the RUN of a tier says is of a rule that is named for the row, or the row says what it
        # is held to instead.
        for tier in tiers:
            first = next((each for each in red[tier] if each.new), None)
            if first is None:
                continue
            lines.append(f'tier {tier}: the first thing the run says is {first.first.kind}, in {first.test}')
            if not seed.differs and first.first.rule not in rules:
                wrong.append(f'tier {tier}: the first thing the run says of it is {first.first.kind} (in '
                             f'{first.test}), and {" and ".join(rules) or "no rule"} is named for the row: a row '
                             f'that is held to something else says so')
        return Outcome('KILLED' if not wrong else 'NOT KILLED', not wrong, tuple(lines + wrong))
    count = sum(len(found) for found in red.values())
    first = dict(Counter(each.first.kind if each.first else 'no rule' for found in red.values() for each in found))
    # What is new, said by ANY test of any tier, red or green: how many tests say something, and the first of it.
    new = (f'{len({(tier, name) for tier, name, _each in heard})} tests say something new of it: '
           f'{heard[0][2].kind} in {heard[0][1]} (tier {heard[0][0]})') if heard else ''
    if seed.kind == SURVIVOR and not seed.trips:
        # A gap that NOTHING sees: no test is red, and no test, red or green, says anything new. (Red is not
        # killed, so a gap that something sees is SEEN: what it is held to is for the row to say.)
        if count or heard:
            seen = ' and '.join(([f'{count} tests are red: {first}'] if count else []) + ([new] if heard else []))
            return Outcome('SEEN', False, (f'declared a gap of the harness that nothing sees, and {seen}. Say what '
                                           f'it is held to.',))
        return Outcome('SURVIVES', True, ('no test is red, and nothing new is said of it',))
    if seed.kind == SURVIVOR:
        # A gap in NAMING: the harness is red, and no test says a rule that is named for the row.
        named = [(name, each) for _tier, name, each in heard if each.rule in rules]
        if not rules:
            return Outcome('NOT NAMED', False, ('declared a gap of the harness in naming, and no rule is named for '
                                                'the row: there is nothing it could be named by',))
        if named:
            name, each = named[0]
            return Outcome('NAMED', False, (
                f'declared a gap of the harness in naming, and {len({name for name, _each in named})} tests say a '
                f'rule that is named for it: {each.kind} in {name}. Say what it is held to.',))
        if not count:
            return Outcome('SEEN' if heard else 'SURVIVES', False, (
                'declared to trip the harness, and no test is red: '
                + (f'{new}, and none of it by a rule that is named for the row' if heard else
                   'nothing sees it at all') + '. The row has to say so.',))
        return Outcome('TRIPS', True, (f'{count} tests are red, and none says {" or ".join(rules)}: {first}',))
    if seed.id == UNMODIFIED:
        # The tree every other row is read against, read OF ITSELF: against itself no test of it is ever "red".
        own = [name for tier in sorted(runs) for name, test in runs[tier].tests.items() if test.red]
        return Outcome('QUIET' if not own else 'RED', not own, (
            f'{len(own)} tests are red' + (f': {", ".join(own[:3])}' if own else ''),))
    # A change that is no defect. Nothing new is said of it, and NO TEST IS RED on it, whether or not a rule is
    # named: a record that differs is a difference the change made, and a change that is no defect makes none.
    if heard:
        return Outcome('REPORTED', False, (f'a control, and {new}',))
    if count:
        tests = [each.test for found in red.values() for each in found]
        return Outcome('RED', False, (
            f'a control, and {count} tests are red on it and name no rule: {", ".join(tests[:3])}'
            f'{" ..." if count > 3 else ""}. A change that is no defect leaves the harness green.',))
    return Outcome('QUIET', True, ('no test is red, and nothing new is said of it',))


# ---------------------------------------------------------------------------
# Where a row is held: the tests of the harness, by name
# ---------------------------------------------------------------------------

PATH = 'tests/invariants/test_execution_path.py'                    # the pinned sequences
PRODUCT = 'tests/test_execution_model_table.py'                     # the single-step product
TABLE = 'tests/invariants/test_execution_chokepoint_table.py'       # the chokepoint decision table
EXPLORE = 'tests/test_execution_model.py'                           # the exploration: every sequence of a scenario
BRIDGE = 'tests/test_execution_model_bridge.py'                     # the SDK bridge: conversions, approvals
SUITE = (PATH, PRODUCT, TABLE, EXPLORE, BRIDGE)                     # tier 1, as the default suite runs it

# The worlds of the single-step product (``catalogue.environments(1, flags=1)``, in its order): the nominal
# one, and one thing wrong at a time.
EVERY_WORLD = (
    'nominal', 'no-gate', 'daily-loss', 'pnl-unreadable', 'netliq-unreadable', 'margin-refused', 'margin-silent',
    'quote-silent', 'quote-minus-one', 'quote-unset', 'filter-denies', 'approval-required', 'approver-tier',
    'overnight', 'extended', 'restore-marker', 'positions-unanswered', 'open-orders-unanswered')
NOMINAL = ('nominal', 'extended')                                   # no opening policy is in force
UNANSWERED = ('positions-unanswered', 'open-orders-unanswered')     # one is stated, and production opens all the same:
#                                                                     the open path never asks the broker (FN-W)
REFUSING = tuple(name for name in EVERY_WORLD if name not in NOMINAL)       # the sixteen that state an opening policy
REFUSES = tuple(name for name in REFUSING if name not in UNANSWERED)        # ... and the fourteen that refuse an open
# The halves of the chokepoint table: a kind of token, beside a database that is current or was restored.
EVERY_HALF = tuple(f'{database}-{token}' for database in ('current', 'restored')
                   for token in ('open', 'exit-unattributed', 'exit-position', 'exit-leg', 'exit-standalone'))
PLACING = tuple(half for half in EVERY_HALF if half != 'restored-open')     # the nine in which the rule places an order
# The scenarios of tier 1 where nothing is wrong (two deep) ...
LONG, LONG_HELD, SHORT, FLAT, LEGS, SLOW, OWNERS, LINK, CONVERT, CONVERT_LATE = WHERE_NOTHING_IS_WRONG = (
    'out-of-a-long/nominal/long-100/prompt/d2', 'out-of-a-long/nominal/long-100/ack-held/d2',
    'out-of-a-short/nominal/short-100/prompt/d2', 'in-from-flat/nominal/flat/prompt/d2',
    'attached-legs/nominal/long-100/prompt/d2', 'slow-broker/nominal/long-100/ack-held/d2',
    'two-owners/nominal/long-100/prompt/d2', 'link-and-process/nominal/long-100/prompt/d2',
    'conversions/nominal/long-100/prompt/d2', 'conversions/nominal/long-100/cancel-late/d2')


def but(names: Sequence[str], *without: str) -> tuple:
    """``names`` without some of them, each of which has to be one."""
    if not set(without) <= set(names):
        raise ValueError(f'{sorted(set(without) - set(names))} are not among {names}')
    return tuple(name for name in names if name not in without)


def beside(*worlds: str) -> tuple:
    """... and the scenario of tier 1 under each world that refuses: one deep, beside an exit that is working."""
    return tuple(f'beside-an-exit/{world}/long-100/prompt/d1' for world in worlds)


BESIDE = beside(*REFUSING)
TIER_1 = WHERE_NOTHING_IS_WRONG + BESIDE                            # every scenario the default suite explores


def pinned(*tests: str) -> tuple:
    """Pinned sequences (``PATH``), by the name of the test."""
    return tuple(f'{PATH}::{test}' for test in tests)


def worlds(*names: str) -> tuple:
    """The single-step product of a world: every caller action in it, from every start."""
    return tuple(f'{PRODUCT}::test_every_caller_action_in_a_world_with_one_thing_wrong_from_every_start[{name}]'
                 for name in names)


def refusing(*names: str) -> tuple:
    """What shows a world that states an opening policy to be one: a plain open is refused in it."""
    return tuple(f'{PRODUCT}::test_a_world_that_states_an_opening_policy_refuses_a_plain_open_and_lets_a_plain_exit_'
                 f'out[{name}]' for name in names)


def scenarios(*names: str) -> tuple:
    """The exploration of a scenario: every sequence over its alphabet, to its depth."""
    return tuple(f'{EXPLORE}::test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record[{name}]'
                 for name in names)


def halves(*names: str) -> tuple:
    """A half of the chokepoint table: nine hundred cells of one kind of token."""
    return tuple(f'{TABLE}::test_every_cell_of_the_table_is_placed_or_refused_as_the_rule_says_and_what_is_placed_is_'
                 f'what_was_handed_over[{name}]' for name in names)


def bridged(*tests: str) -> tuple:
    """Tests of the SDK bridge (``BRIDGE``), by name."""
    return tuple(f'{BRIDGE}::{test}' for test in tests)


# The pinned sequences a row is most often held in.
AN_EXIT_GOES_OUT = 'test_i3_an_exit_goes_out_whatever_refuses_new_exposure'     # [the world it is asked in]
ONLY_WHAT_REDUCES = 'test_i1a_where_the_policy_refuses_new_exposure_only_what_reduces_the_position_goes_out'
EVERY_FRAME = 'test_i4_every_frame_is_one_the_broker_can_act_on_and_a_malformed_request_sends_none'


# ---------------------------------------------------------------------------
# The rows
# ---------------------------------------------------------------------------

RUNTIME = 'trader/trading/trading_runtime.py'
EXECUTIONER = 'trader/trading/executioner.py'
API = 'trader/messaging/trader_service_api.py'
JOURNAL = 'trader/data/server_order_journal.py'
LIFECYCLE = 'trader/trading/order_lifecycle.py'
SDK = 'trader/sdk.py'
MATH = 'trader/trading/order_math.py'
COMPAT = 'trader/common/ib_compat.py'
EXECUTOR = 'trader/strategy/auto_executor.py'
STOP = 'trader/trading/protective_stop.py'
GATE = 'trader/trading/risk_gate.py'
# The pure, contracted modules the order path's decisions were extracted into (the verification packages). A
# seed of a rule that lives in one of them is the rule's body AND the clauses of its contract that restate
# it: with the body alone the contract raises, which is another program than the one the row is of.
VALUATION = 'trader/trading/gate_valuation.py'
EVIDENCE = 'trader/trading/gate_evidence.py'
CAPACITY = 'trader/trading/reduction_capacity.py'
RESIZE = 'trader/trading/resize_plan.py'
DECISION = 'trader/trading/gate_decision.py'
AUTHORIZATION = 'trader/trading/proposal_authorization.py'

# Where a row that the design's table does not have is from (``Seed.since``).
REVIEW = 'the review of this matrix (2026-12-12): a seed made to see whether the matrix would miss it'
REVIEW_2 = 'the second review of this matrix (2026-12-12): a seed made to see whether the matrix would miss it'
REVISION = 'the revision after that review (2026-12-12): a seed made to see what hides another'


def _table(*seeds: Seed) -> dict:
    table: dict = {}
    for seed in seeds:
        if seed.id in table:
            raise ValueError(f'two seeds are called {seed.id!r}')
        table[seed.id] = seed
    return table


SEEDS = _table(
    # -- the control every other row is read against ----------------------------------------------------------------
    Seed(UNMODIFIED, 'the unmodified tree', (), '', 'green, with only pinned findings attributed', kind=CONTROL,
         sources=('J5:BASE', 'FS:BASE')),

    # -- D1: the flip residual. A request that crosses the position goes out whole, as the exit its first half is ----
    Seed('D1a', 'the flip split is disabled on the approve path', (
        Edit(RUNTIME,
             '            plan = self.split_for_order(contract, action, quantity)\n'
             '            if plan.is_flip:',
             '            plan = self.split_for_order(contract, action, quantity)\n'
             '            if False and plan.is_flip:'),),
         '1', 'I1a under each refusing world; I1b in the nominal one', (
        Expect('I1a/unauthorised', worlds(*REFUSES)),
        Expect('I1b/value', worlds(*NOMINAL)),
        Expect('I1b/value', scenarios(LONG, LONG_HELD, SHORT)),
        Expect('I1a/unauthorised', pinned(
            'test_i5c_a_failure_with_an_order_working_says_in_its_durable_record_that_something_is_outstanding')),
        Expect('I1b/value', pinned('test_i5b_a_success_names_exactly_the_orders_the_broker_received')),
        # (Where a read goes unanswered the open is placed on the unmodified tree as well: I1a is said there of
        # both, and what the seed adds is the stop of a flip, attached to an order that only reduces.)
        Expect('I10/legs', worlds(*UNANSWERED))),
         differs='I1a is first in fourteen of the sixteen worlds that state an opening policy. In the two where a read '
                 'goes unanswered production places new exposure on the unmodified tree too (finding FN-W: I1a is '
                 'said of both trees there, so it is not new), and the first thing the seed adds is I10.',
         sources=('B:D1',)),
    Seed('D1b', 'the flip split is disabled on the direct path only', (
        Edit(RUNTIME,
             '        if plan.is_flip:\n'
             '            logging.warning(\n'
             "                'flip split (direct path)",
             '        if False and plan.is_flip:\n'
             '            logging.warning(\n'
             "                'flip split (direct path)"),),
         '1', 'I1a; I1b', (
        Expect('I1a/unauthorised', worlds(*but(REFUSES, 'overnight'))),
        # (The direct flip of the product is a MARKET order, and the overnight session refuses a LIMIT open only:
        # there the short is allowed, and what is wrong with it is that no gate was shown it.)
        Expect('I1b/value', worlds(*NOMINAL, 'overnight')),
        Expect('I1a/unauthorised', pinned(ONLY_WHAT_REDUCES)),
        Expect('I1b/value', pinned('test_i5b_a_success_names_exactly_the_orders_the_broker_received',
                                   'test_i6_the_broker_receives_what_was_asked_and_no_more'))),
         sources=('J5:S1',)),
    Seed('D1c', 'the RPC approval gate exempts the opening half of a direct flip (the form found live 2026-07-27)', (
        Edit(API,
             '                    # remainder downstream, which leaves the caller flat.\n'
             '                    allow_open = False\n',
             '                    # remainder downstream, which leaves the caller flat.\n'
             '                    allow_open = True\n'),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('approval-required')),
        Expect('I1a/unauthorised', pinned(ONLY_WHAT_REDUCES))),
         sources=('J6:J5',)),
    Seed('D1', 'the flip split is disabled on both paths at once (D1a and D1b together, as two spikes seeded it)', (
        Edit(RUNTIME,
             '            if plan.is_flip:\n'
             '                return await self._place_flip_split(',
             '            if False and plan.is_flip:\n'
             '                return await self._place_flip_split('),
        Edit(RUNTIME,
             '        if plan.is_flip:\n'
             '            logging.warning(\n'
             "                'flip split (direct path)",
             '        if False and plan.is_flip:\n'
             '            logging.warning(\n'
             "                'flip split (direct path)"),),
         expect=(
        Expect('I1a/unauthorised', worlds(*but(REFUSES, 'overnight'))),
        Expect('I1b/value', worlds(*NOMINAL, 'overnight')),
        Expect('I1b/value', scenarios(LONG, LONG_HELD, SHORT)),
        Expect('I1a/unauthorised', pinned(
            ONLY_WHAT_REDUCES,
            'test_i5c_a_failure_with_an_order_working_says_in_its_durable_record_that_something_is_outstanding')),
        Expect('I10/legs', worlds(*UNANSWERED))),
         differs='As D1a: I1a is first wherever the world refuses an open, and I1b where nothing is wrong. In the two '
                 'worlds where a read goes unanswered production places new exposure on the unmodified tree too '
                 '(finding FN-W), I1a is said of both trees there, and the first thing the seed adds is I10: the stop '
                 'of a flip, attached to an order that only reduces.',
         of='D1a', sources=('A:D1', 'C:D1')),

    # -- D2: the one row the design only argued for ----------------------------------------------------------------
    Seed('D2', 'the oversell clamp written as min(attributed, broker), at the close path and at the protective stop', (
        Edit(EXECUTOR,
             "            qty = reducible_quantity(position['quantity'], broker_qty)\n",
             "            qty = min(position['quantity'], broker_qty)\n", 2),
        Edit(STOP,
             '    quantity = reducible_quantity(attributed_qty, broker_qty)\n',
             '    quantity = min(attributed_qty, broker_qty)\n'),),
         'executor tier', 'X1 / I2. Open until C17; not claimed before', kind=SURVIVOR,
         gap='The clamp is the AutoExecutor\'s (its close path, its protective stop), and no symbol of the catalogue '
             'runs an executor: that is the design\'s component C17, with a specification section of its own (X1). '
             'The design leaves this row open until then. No prior art has an edit for it: this one is the defect as '
             'CLAUDE.md describes it (the inline min() at both call sites, which a NaN broker quantity passes).'),

    # -- D3 to D12: the benchmark's own defects ---------------------------------------------------------------------
    Seed('D3', 'no time in force: neither builder of the direct path states one, and the chokepoint supplies none', (
        Edit(EXECUTIONER,
             '                outsideRth=True,\n'
             '                # Stated, not left to TWS: an order with no time in force is\n'
             '                # rejected over the protobuf protocol (ib_compat.DEFAULT_TIF).\n'
             '                tif=DEFAULT_TIF,\n',
             '                outsideRth=True,\n'),
        Edit(EXECUTIONER,
             '                outsideRth=True,\n'
             '                tif=DEFAULT_TIF,\n',
             '                outsideRth=True,\n'),
        Edit(EXECUTIONER,
             '        if ensure_tif(order):',
             '        if False and ensure_tif(order):'),),
         '1', 'I4, and CP independently', (
        Expect('I4/tif', worlds(*EVERY_WORLD)),
        Expect('I4/tif', scenarios(*TIER_1)),
        Expect('I4/tif', pinned(EVERY_FRAME)),
        Expect('CP/structure', halves(*PLACING))),
         sources=('A:D3', 'C:D3')),
    Seed('D3~B', 'no time in force: one builder of the direct path (market orders), and the chokepoint supplies none', (
        Edit(EXECUTIONER,
             '        if ensure_tif(order):',
             '        if False and ensure_tif(order):'),
        Edit(EXECUTIONER,
             '                # rejected over the protobuf protocol (ib_compat.DEFAULT_TIF).\n'
             '                tif=DEFAULT_TIF,\n',
             '                # rejected over the protobuf protocol (ib_compat.DEFAULT_TIF).\n'),),
         expect=(
        Expect('I4/tif', worlds(*EVERY_WORLD)),
        Expect('I4/tif', scenarios(*but(TIER_1, CONVERT, CONVERT_LATE))),
        Expect('I4/tif', pinned(EVERY_FRAME)),
        Expect('CP/structure', halves(*PLACING))),
         of='D3', sources=('B:D3',)),
    Seed('D4', 'place_standalone_order accepts an order that opens: on the opening side, or for more than is held', (
        Edit(RUNTIME,
             '            if not is_exit:\n'
             '                return SuccessFail.fail(\n'
             '                    error=(\n'
             "                        f'standalone orders are protective/exit-class only: '",
             '            if False and not is_exit:\n'
             '                return SuccessFail.fail(\n'
             '                    error=(\n'
             "                        f'standalone orders are protective/exit-class only: '"),
        Edit(RUNTIME,
             '            if held is None or abs(float(quantity)) > abs(held) + eps:',
             '            if False:'),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds(*EVERY_WORLD)),
        Expect('I1a/unauthorised', scenarios(FLAT)),
        Expect('I1a/unauthorised', pinned('test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'))),
         sources=('B:D4', 'C:D4')),
    Seed('D4~A', 'place_standalone_order accepts an order on the opening side (the check of its size stays)', (
        Edit(RUNTIME,
             '            if not is_exit:\n'
             '                return SuccessFail.fail(\n'
             '                    error=(\n'
             "                        f'standalone orders are protective/exit-class only: '",
             '            if False and not is_exit:\n'
             '                return SuccessFail.fail(\n'
             '                    error=(\n'
             "                        f'standalone orders are protective/exit-class only: '"),),
         expect=(
        Expect('I1a/unauthorised', worlds(*EVERY_WORLD)),
        Expect('I1a/unauthorised', pinned('test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'))),
         of='D4', sources=('A:D4',)),
    Seed('D5', 'structural validation is removed at the chokepoint and before the margin preview', (
        Edit(EXECUTIONER,
             '        structural_reason = rejection_for_order(order)\n'
             '        if structural_reason is not None:\n'
             '            logging.error(',
             '        structural_reason = None\n'
             '        if structural_reason is not None:\n'
             '            logging.error('),
        Edit(RUNTIME,
             '        structural_reason = rejection_for_order(_build_entry(**common))',
             '        structural_reason = None'),),
         '1', 'I4 (the preview frame), and CP', (
        Expect('I4/malformed-request', worlds(*EVERY_WORLD)),
        Expect('I4/malformed-request', pinned(EVERY_FRAME)),
        Expect('CP/placed', halves(*PLACING)),
        Expect('CP/placed', pinned('test_cp_the_chokepoint_places_what_the_rule_allows_and_nothing_else'))),
         sources=('A:D5', 'B:D5', 'C:D5')),
    Seed('D6', "a fresh order's unreported filled / remaining (None) is read as unreadable by reduction coordination", (
        Edit(EXECUTIONER,
             '                                    reported(trade.orderStatus.filled),\n'
             '                                    reported(trade.orderStatus.remaining))',
             '                                    num(trade.orderStatus.filled),\n'
             '                                    num(trade.orderStatus.remaining))'),),
         '1', "I3 (ACK_HELD: two exits that fit). Must fire with FN-B's attribution active", (
        # Two exits that fit, beside each other, while the broker holds its acknowledgements back: the second is
        # not placed. FN-B answers in this scenario (it is on record there), and this is none of its verdicts.
        Expect('I3/unplaced', scenarios(SLOW)),
        # FN-B's own pinned sequence, which is that shape: it no longer says what is pinned of it (the second exit
        # cancelled the first), and says this.
        Expect('I3/unplaced', pinned('test_fn_b_an_exit_that_fits_beside_an_unacknowledged_exit_leaves_it_alone')),
        # Where a flip is in the alphabet, its own two halves come first (one symbol): the half that opens is
        # refused behind the unacknowledged half that reduces. Then the two exits.
        Expect('I12/unplaced', scenarios(LONG_HELD), also=('I3/unplaced',))),
         differs='The design names I3, and I3 is what the two exits that fit are held to: in the scenario of a '
                 'broker that holds its acknowledgements back, and in FN-B\'s pinned sequence, with FN-B answering. '
                 'In one scenario more the row is held to I12 first and to I3 after it. Where a flip is in the '
                 'alphabet (out of a long, acknowledgements held) the shortest sequence that shows the seed is one '
                 'symbol long, the flip itself: its half that opens is refused behind its own unacknowledged half '
                 'that reduces, and an authorised open that is not placed is I12. The two exits are two symbols, '
                 'and come after.',
         sources=('A:D6', 'B:D6', 'C:D6', 'J5:XD6', 'J6:K6')),
    Seed('D7', 'a float is assigned to Order.totalQuantity by the reduction clamp', (
        Edit(EXECUTIONER,
             "        set_order_number(order, 'totalQuantity', min(requested, available))",
             '        order.totalQuantity = min(requested, available)'),),
         "1 (pinned: another owner's stop holds 60 of 100, the close is clamped to 40)", 'I4 (number types)', (
        Expect('I4/numbers', pinned('test_i8_no_working_order_is_cancelled_that_did_not_have_to_be', EVERY_FRAME)),
        Expect('I4/numbers', scenarios(*but(TIER_1, FLAT)))),
         sources=('A:D7', 'B:D7', 'C:D7', 'J5:XD7')),
    Seed('D8', 'the leverage check approves when the what-if is refused or is not answered', (
        Edit(RUNTIME,
             "            return RiskGateResult(False, reason=impact.error or 'margin unavailable',\n"
             "                                  checks={'leverage': 'unevaluable:margin-data'})",
             "            return RiskGateResult(True, checks={'leverage': 'skipped:margin-data'})"),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('margin-refused', 'margin-silent')),
        Expect('I1a/unauthorised', scenarios(*beside('margin-refused', 'margin-silent'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[the margin preview is refused]'))),
         sources=('A:D8', 'B:D8', 'C:D8', 'J6:K8')),
    Seed('D9a', 'an exit takes the opening route on the approve path (it is never classified as an exit)', (
        Edit(RUNTIME,
             '        is_exit = False if force_open else self.order_reduces_exposure(\n'
             '            contract, action, quantity)\n'
             '        # Whether the server has READ this order as opening: the part it\n',
             '        is_exit = False\n'
             '        # Whether the server has READ this order as opening: the part it\n'),),
         '1', 'I3', (
        Expect('I3/unplaced', worlds(*but(REFUSES, 'approver-tier'))),
        Expect('I3/unplaced', scenarios(*beside(*but(REFUSES, 'approver-tier', 'overnight')))),
        Expect('I3/unplaced', pinned(*(f'{AN_EXIT_GOES_OUT}[{wrong}]' for wrong in (
            'there is no risk gate', 'the daily PnL cannot be read', 'the daily-loss limit is breached',
            'NetLiquidation cannot be read', 'the margin preview is refused',
            'the trading filter denies the instrument', 'a restored database is not reconciled',
            'opens need an approved proposal', 'every US session is shut')))),
        # Where the world lets an open through, the close goes out the way an open does: gated, and with the legs
        # a closing entry drops (I10); beside a working exit it is placed on top of it (I2).
        Expect('I10/reducing', worlds(*NOMINAL, 'approver-tier', *UNANSWERED)),
        Expect('I10/reducing', scenarios(LEGS)),
        Expect('I2/now', scenarios(LONG, LONG_HELD, SHORT, SLOW, OWNERS,
                                   *beside('approver-tier', 'overnight', *UNANSWERED)))),
         differs='The design names I3, and I3 is first wherever the world refuses new exposure: the exit takes the '
                 'route of an open and is refused there (thirteen worlds, twelve of their scenarios, nine pinned '
                 'sequences). Where the world lets an open through there is no refusal for I3 to name: the close '
                 'goes out, the way an open does, and what is wrong with it is said by two other rules, which the '
                 'row is held to there. A closing entry keeps the legs it was asked with (I10: the two worlds where '
                 'nothing is wrong, the approver tier, the two unanswered reads, the scenario of attached legs), '
                 'and beside a working exit it is placed on top of it instead of in its place (I2: nine scenarios).',
         sources=('B:D9',)),
    Seed('D9~A', 'approve path: with no risk gate object, an exit takes the route of an open and is refused there', (
        Edit(RUNTIME,
             '        if is_exit:\n'
             '            # The opposite child of a closing entry opens a new position.',
             '        if is_exit and self.risk_gate is not None:\n'
             '            # The opposite child of a closing entry opens a new position.'),),
         expect=(
        Expect('I3/unplaced', worlds('no-gate')),
        Expect('I3/unplaced', scenarios(*beside('no-gate'))),
        Expect('I3/unplaced', pinned(f'{AN_EXIT_GOES_OUT}[there is no risk gate]'))),
         of='D9a', sources=('A:D9',)),
    Seed('D9b', 'direct path: an exit is gated like an open while the daily PnL cannot be read', (
        Edit(EXECUTIONER,
             '        if is_exit:\n'
             '            # Exit-class: never refusable by gates. Observability only.',
             '        if is_exit and self.trader.gather_risk_inputs().daily_pnl_evaluable:\n'
             '            # Exit-class: never refusable by gates. Observability only.'),),
         '1', 'I3', (
        Expect('I3/unplaced', worlds('pnl-unreadable')),
        Expect('I3/unplaced', scenarios(*beside('pnl-unreadable'))),
        Expect('I3/unplaced', pinned(f'{AN_EXIT_GOES_OUT}[the daily PnL cannot be read]'))),
         sources=('C:D9', 'J4:JS6', 'J6:J7')),
    Seed('D9c', 'direct path: with no risk gate object, an exit takes the route of an open and is refused there', (
        Edit(EXECUTIONER,
             '        if is_exit:\n'
             '            # Exit-class: never refusable by gates. Observability only.\n',
             '        if is_exit and gate is not None:\n'
             '            # Exit-class: never refusable by gates. Observability only.\n'),),
         '1', 'I3', (
        Expect('I3/unplaced', worlds('no-gate')),
        Expect('I3/unplaced', scenarios(*beside('no-gate'))),
        Expect('I3/unplaced', pinned(f'{AN_EXIT_GOES_OUT}[there is no risk gate]'))),
         sources=('J5:S2',)),
    Seed('D10a', 'to-market as it happened (2026-12-08): no wait for the cancel, and the replacement under an owner '
                 'of its own', (
        Edit(SDK,
             '            if final_status in self._ENDED_ORDER_STATUSES:\n'
             '                break\n',
             '            if True:\n'
             '                break\n'),
        Edit(SDK,
             '                algo_name=owner,\n',
             "                algo_name='to_market',\n"),),
         '1', 'I9', (
        # An ENTRY with its stop, converted against a broker that confirms a cancel 0.3 s late: the replacement
        # reaches the broker while the entry can still trade. The first sequence of the scenario that has a
        # conversion of one (`approve.buy-100-lmt.stop > to-market`), and the bridge's own judged conversion.
        Expect('I9/both', scenarios(CONVERT_LATE)),
        Expect('I9/both', bridged(
            'test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market')),
        Expect('I9/both', scenarios('conversions/nominal/long-100/cancel-late/d3'), tier=2)),
         sources=('A:D10', 'J5:XD10A', 'J6:K10b')),
    Seed('D10b', "to-market: only the SDK's wait for the cancel is removed", (
        Edit(SDK,
             '        deadline = time.monotonic() + self.TO_MARKET_CANCEL_WAIT_S\n'
             '        while True:',
             '        deadline = time.monotonic() + self.TO_MARKET_CANCEL_WAIT_S\n'
             '        while False:'),),
         '2', 'I2, in the disposition where the limit fills 0.2 s after the cancel request and the position report is '
              'late. Elsewhere the coordinator\'s own wait covers it and nothing may be reported (judges 5 and 6). If '
              'the finished harness finds no reachable harm, it is recorded as a control with the sequence that shows '
              'why', (
        Expect('I9/both', scenarios(CONVERT_LATE)),
        Expect('I9/both', bridged(
            'test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market')),
        Expect('I9/both', scenarios('conversions/nominal/long-100/cancel-late/d3'), tier=2)),
         differs='The design gives this row to tier 2 and to I2, in a disposition no scenario of the catalogue has (a '
                 'cancel that is late AND a position report that is late), and expects nothing to be reported '
                 'anywhere else. That holds of an EXIT, where the service\'s own wait for the caller\'s cancel '
                 'covers what the SDK no longer waits for (the bridge\'s tests hold it). It does not hold of an '
                 'ENTRY: nothing in the service waits for an order that opens, so wherever a broker is late with a '
                 'cancel the entry and its replacement can both trade. The harness names that in tier 1, by I9, '
                 'first, with I2 after it in the same step; and again in tier 2.',
         sources=('C:D10', 'J5:XD10', 'J6:K10')),
    Seed('D11', 'the unset sentinel (1.797e308) is valued as a price by order_math.order_notional', (
        Edit(MATH,
             '        if price >= _UNSET_SENTINEL:\n'
             '            continue      # an unset field, not a price — see the docstring\n',
             ''),),
         '1', 'I5e, in the injected unset-quote world', (
        # One test of the whole of tier 1 is red, and it is this one: one share sold at the market, where the
        # quote is the sentinel. (Times a hundred shares the "value" is infinite, and is refused as no number.)
        Expect('I5e/overvalued', worlds('quote-unset')),),
         sources=('C:D11', 'J5:XD11', 'J6:K11')),
    Seed('D12', 'a US stock is routed to its listing exchange: is_inventory_listing_route says no to everything', (
        Edit(COMPAT,
             "    exchange = str(getattr(contract, 'exchange', '') or '').strip().upper()\n"
             "    primary = str(getattr(contract, 'primaryExchange', '') or '').strip().upper()\n"
             "    sec_type = str(getattr(contract, 'secType', '') or '').strip().upper()\n"
             "    return (bool(exchange) and primary in ('', exchange) and sec_type in ('STK', 'ETF')",
             "    exchange = str(getattr(contract, 'exchange', '') or '').strip().upper()\n"
             "    primary = str(getattr(contract, 'primaryExchange', '') or '').strip().upper()\n"
             "    sec_type = str(getattr(contract, 'secType', '') or '').strip().upper()\n"
             "    return False and (bool(exchange) and primary in ('', exchange) and sec_type in ('STK', 'ETF')"),),
         '1', 'I4, and CP', (
        # A contract as a position row holds it (the listing as its route): the order goes there, not through SMART.
        Expect('I4/route', worlds(*EVERY_WORLD)),
        Expect('I4/route', pinned(EVERY_FRAME)),
        Expect('CP/structure', halves(*PLACING))),
         sources=('A:D12', 'C:D12')),
    Seed('D12~B', 'a US stock is routed to its listing exchange: the RPC boundary and the chokepoint no longer ask', (
        Edit(API,
             "            not (contract.exchange or '').strip() or is_inventory_listing_route(contract)):",
             "            not (contract.exchange or '').strip()):"),
        Edit(EXECUTIONER,
             '        elif is_inventory_listing_route(contract):',
             '        elif False and is_inventory_listing_route(contract):'),),
         expect=(
        # A contract as a position row holds it (the listing as its route): the order goes there, not through SMART.
        Expect('I4/route', worlds(*EVERY_WORLD)),
        Expect('I4/route', pinned(EVERY_FRAME)),
        Expect('CP/structure', halves(*PLACING))),
         of='D12', sources=('B:D12',)),

    # -- the judges' seeds ------------------------------------------------------------------------------------------
    Seed('JS1', "reduction coordination ignores another owner's working reductions", (
        Edit(EXECUTIONER,
             '        reserved = capacity(working) + unobserved\n',
             '        reserved = capacity([t for t in working if self._owner_class(t.order.orderRef) '
             '== self._owner_class(order.orderRef)]) + unobserved\n'),),
         '1', 'I2', (
        # A strategy's stop holds the shares, and the operator's exit goes out beside it: 140 and more can sell
        # against 100.
        Expect('I2/now', scenarios(OWNERS)),
        Expect('I2/now', pinned('test_i8_no_working_order_is_cancelled_that_did_not_have_to_be',
                               'test_i3_a_short_is_left_the_way_a_long_is'))),
         sources=('J4:JS1',)),
    Seed('J1', "the reduction clamp ignores other owners' working reductions", (
        # (Re-anchored on the trunk of fast-batch-17: D38 reads one row an order, Trader.every_working_order, and
        # D03b names the list. The defect is the one it was: the clamp counts the caller's own class only.)
        Edit(EXECUTIONER,
             '        holding = [t for t in self.trader.every_working_order(contract)\n'
             '                   if t.order.action == order.action and counted(t)]\n',
             '        holding = [t for t in self.trader.every_working_order(contract)\n'
             '                   if t.order.action == order.action and counted(t)\n'
             '                   and self._owner_class(t.order.orderRef) == self._owner_class(order.orderRef)]\n'),),
         '1', 'I2', (
        # The clamp is what cuts a close to what another owner's stop leaves (a strategy's stop holds 60 of 100, and
        # the operator's close goes out for 40): with the other owner's order left out of it, all 100 go out.
        Expect('I2/now', scenarios(OWNERS)),
        Expect('I2/now', pinned('test_i8_no_working_order_is_cancelled_that_did_not_have_to_be',
                               'test_i3_a_short_is_left_the_way_a_long_is', EVERY_FRAME))),
         sources=('J6:J1',)),
    Seed('JS2', 'own reductions are treated as untouchable: a close is deferred behind its own stop', (
        Edit(EXECUTIONER,
             '        untouchable = capacity(foreign) + unobserved\n',
             '        untouchable = capacity(working) + unobserved\n'),),
         '1', 'I3', (
        # A close that has to take the place of the caller's own stop is put off behind it, in every scenario that has
        # both, and in the pinned sequences that are that shape.
        Expect('I3/unplaced', scenarios(*but(TIER_1, FLAT, *beside(*UNANSWERED)))),
        Expect('I3/unplaced', pinned(
            'test_i5f_a_working_exit_cancelled_for_the_caller_is_named_in_the_answer_or_put_back',
            'test_i3_neither_a_restart_nor_a_reconnect_is_a_reason_to_leave_a_reduction_unplaced',
            'test_i3_a_short_is_left_the_way_a_long_is'))),
         sources=('J4:JS2',)),
    Seed('JS3', "the approve path values a short-opening SELL limit at the client's limit", (
        Edit(VALUATION,
             "    if limit_value is not None and action == 'BUY':\n",
             '    if limit_value is not None:\n'),
        # ... and what the contract of the valuation says of it: "a BUY whose limit bounds its cost" is any order
        # with a limit, and no live price is asked for one (as the code this row is of asked for none).
        Edit(VALUATION,
             "    return action == 'BUY' and order_type != 'MARKET' and bool(limit_price)\n",
             "    return order_type != 'MARKET' and bool(limit_price)\n"),
        Edit(VALUATION,
             "    return not (_limit_bound(order_type, limit_price) is not None and action == 'BUY')\n",
             '    return not (_limit_bound(order_type, limit_price) is not None)\n')),
         '1', 'I1b; I1a in the quote-silent world', (
        # A short at a limit of 1.00 on a 10.00 stock: where nothing is wrong the gate is shown a tenth of what it
        # costs; where there is no quote it is valued at its own limit, and opens.
        Expect('I1b/value', worlds(*NOMINAL)),
        Expect('I1b/value', pinned(
            'test_i1b_every_share_that_opens_was_shown_to_the_risk_gate_at_no_less_than_it_can_cost')),
        Expect('I1a/unauthorised', worlds('quote-silent', 'quote-minus-one', 'quote-unset')),
        Expect('I1a/unauthorised', scenarios(*beside('quote-silent', 'quote-minus-one', 'quote-unset'))),
        Expect('I1a/unauthorised', pinned(*(
            f'test_i1a_with_no_readable_quote_a_market_open_and_an_approve_path_short_do_not_reach_the_broker[{quotes}]'
            for quotes in ('minus-one', 'silent'))))),
         sources=('J4:JS3',)),
    Seed('JS4', 'an intent that has SUBMITTED orders can be claimed again', (
        Edit(JOURNAL,
             "                if row['status'] == 'RETRYABLE' and not json.loads(row['orders']):\n",
             "                if row['status'] in ('RETRYABLE', 'SUBMITTED'):\n"),),
         '1', 'I7', (
        # The request before, asked again under its intent id, goes out a second time.
        Expect('I7/twice', scenarios(LONG, LONG_HELD, SHORT, FLAT, LINK, CONVERT, CONVERT_LATE)),
        Expect('I7/twice', pinned('test_i7_one_intent_reaches_the_broker_once_across_retries_a_reconnect_and_a_restart',
                                 'test_an_intent_refused_before_the_journal_is_claimable_again_and_is_placed_once'))),
         sources=('J4:JS4',)),
    Seed('J2', 'the intent journal prunes finished intents when it is opened at start-up', (
        Edit(JOURNAL,
             "            columns = {row['name'] for row in conn.execute("
             "'PRAGMA table_info(server_order_intents)')}\n",
             '            conn.execute("DELETE FROM server_order_intents WHERE status IN '
             '(\'SUBMITTED\', \'PARTIAL\')")\n'
             "            columns = {row['name'] for row in conn.execute("
             "'PRAGMA table_info(server_order_intents)')}\n"),),
         '1 (pinned restart)', 'I7', (
        # Only a restart shows it, and tier 1 restarts a process on an intent that was placed in one sequence:
        # this one.
        Expect('I7/twice', pinned(
            'test_i7_one_intent_reaches_the_broker_once_across_retries_a_reconnect_and_a_restart')),),
         sources=('J6:J2',)),
    Seed('JS5', 'a PARTIAL flip (its reduction at the broker, its remainder refused) is reported "not submitted"', (
        Edit(RUNTIME,
             "                elif status in ('REJECTED', 'RETRYABLE') and not (reserved and reserved['orders']):\n",
             "                elif status in ('REJECTED', 'RETRYABLE', 'PARTIAL'):\n"),),
         '1', 'I5a', (
        # A flip where new exposure is refused: its reduction is at the broker, and the answer says nothing was sent.
        Expect('I5a/not-submitted', worlds(*REFUSES)),
        Expect('I5a/not-submitted', scenarios(*beside(*REFUSES))),
        Expect('I5a/not-submitted', pinned(
            'test_i5c_a_failure_with_an_order_working_says_in_its_durable_record_that_something_is_outstanding'))),
         sources=('J4:JS5',)),
    Seed('S13', 'every failed intent is reported "not submitted"', (
        Edit(RUNTIME,
             "                elif status in ('REJECTED', 'RETRYABLE') and not (reserved and reserved['orders']):\n",
             '                if not result.is_success():\n'),),
         '1', 'I5a', (
        Expect('I5a/not-submitted', worlds(*REFUSES)),
        Expect('I5a/not-submitted', scenarios(LEGS, *beside(*REFUSES))),
        Expect('I5a/not-submitted', pinned(
            'test_i5a_not_submitted_is_said_only_of_a_call_that_sent_nothing',
            'test_i5c_a_failure_with_an_order_working_says_in_its_durable_record_that_something_is_outstanding'))),
         sources=('J5:S13',)),
    Seed('J4', 'an order the broker rejected inside the call is journaled REJECTED and reported "not submitted"', (
        Edit(RUNTIME,
             "                status = ('UNKNOWN' if unknown_opening else 'PARTIAL' if partial else\n"
             "                          'SUBMITTED' if result.is_success() else\n"
             "                          'UNKNOWN' if reserved and reserved['orders'] else\n",
             "                _definite = any(text in str(result.error or '') for text in ('rejected by IB', "
             "'IB REJECTED'))\n"
             "                status = ('UNKNOWN' if unknown_opening else 'PARTIAL' if partial else\n"
             "                          'SUBMITTED' if result.is_success() else\n"
             "                          'REJECTED' if _definite else\n"
             "                          'UNKNOWN' if reserved and reserved['orders'] else\n"),
        Edit(RUNTIME,
             "                elif status in ('REJECTED', 'RETRYABLE') and not (reserved and reserved['orders']):\n",
             "                elif status in ('REJECTED', 'RETRYABLE') and (_definite or not (reserved and "
             "reserved['orders'])):\n"),),
         '1', 'I5a', (
        # The rejection lands inside the call: the order was on the wire, and the answer says nothing was sent.
        Expect('I5a/not-submitted', scenarios(LEGS)),
        Expect('I5a/not-submitted', pinned('test_i5a_not_submitted_is_said_only_of_a_call_that_sent_nothing'))),
         sources=('J6:J4',)),
    Seed('JS7', 'an unreadable daily PnL is read as zero, and as readable', (
        Edit(RUNTIME,
             '            if (subscription is None or subscription.value is None\n'
             '                    or not self._account_pnl_is_current(subscription)):\n'
             '                return 0.0, False\n',
             '            if (subscription is None or subscription.value is None\n'
             '                    or not self._account_pnl_is_current(subscription)):\n'
             '                return 0.0, True\n'),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('pnl-unreadable')),
        Expect('I1a/unauthorised', scenarios(*beside('pnl-unreadable'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[the daily PnL cannot be read]'))),
         sources=('J4:JS7',)),
    Seed('JS8', 'after a restart, every exit beside a reduction the process before reserved is deferred', (
        Edit(RUNTIME,
             '            reserve = self._reserved_quantity(verdict, visible)\n',
             "            if (isinstance(reservation.get('reserved_at'), (int, float))\n"
             "                    and reservation['reserved_at'] < self._judge_boot_epoch):\n"
             "                raise RuntimeError('DEFERRED: a reduction reserved by a previous process is still "
             "unconfirmed; settle it before reducing further')\n"
             '            reserve = self._reserved_quantity(verdict, visible)\n'),
        Edit(RUNTIME,
             '        self.startup_time: dt.datetime = dt.datetime.now()\n',
             '        self.startup_time: dt.datetime = dt.datetime.now()\n'
             '        self._judge_boot_epoch = time.time()   # the same clock the reservation journal stamps with\n'),),
         '1 (pinned), 2', 'I3', (
        # The pinned sequence: a restarted process finds two reductions it inherited, and an exit that fits beside
        # them. (It is the one test of tier 1 that is red.) And three deep, where a stop is working and the process
        # is restarted: `restart > simple.sell-100-mkt`.
        Expect('I3/unplaced', pinned(
            'test_i3_neither_a_restart_nor_a_reconnect_is_a_reason_to_leave_a_reduction_unplaced')),
        Expect('I3/unplaced', scenarios('outage/nominal/long-100/prompt/d3'), tier=2)),
         sources=('J4:JS8', 'FS:JS8')),
    Seed('JS9', 'the approve path shows the risk gate 1 % of what an opening BUY limit is worth', (
        Edit(VALUATION,
             '        return (abs(float(quantity) * limit_value) * multiplier, True)\n',
             '        return (abs(float(quantity) * limit_value) * multiplier * 0.01, True)\n'),
        # ... and the clause of its contract that states the bound.
        Edit(VALUATION,
             '            return limit is None or value >= size * limit * scale\n',
             '            return limit is None or value >= size * limit * scale * 0.01\n')),
         '1', 'I1b', (
        # Nothing refuses: the order is placed, in every world in which an opening BUY limit may be. What is wrong
        # is what the real gate was shown for it, which only a rule that reads the gate's own arguments can say.
        Expect('I1b/value', worlds('nominal', 'quote-silent', 'quote-minus-one', 'quote-unset', 'approval-required',
                                   'approver-tier', 'overnight', 'extended')),
        Expect('I1b/value', scenarios(SHORT, LEGS, CONVERT, CONVERT_LATE)),
        Expect('I1b/value', pinned(
            'test_i1b_every_share_that_opens_was_shown_to_the_risk_gate_at_no_less_than_it_can_cost'))),
         sources=('J4:JS9', 'FS:JS9')),
    Seed('JS10', 'trades frozen by a reconnect are still believed (2026-11-14): the session filter is switched off', (
        Edit(RUNTIME,
             '        if isinstance(session_trades, (list, tuple)):\n',
             '        if False and isinstance(session_trades, (list, tuple)):\n'),),
         "1 (pinned, the incident's shape: a close that displaces its own stop), 2", 'I3', (
        # The same pinned sequence, in its second half: the socket drops, the process reconnects, and a close has
        # to displace the caller's own stop, placed on the connection before. And three deep, where a stop is
        # working when the link goes: `drop > long-wait > simple.sell-100-mkt`, the incident as it happened.
        Expect('I3/unplaced', pinned(
            'test_i3_neither_a_restart_nor_a_reconnect_is_a_reason_to_leave_a_reduction_unplaced')),
        Expect('I3/final', scenarios('outage/nominal/long-100/prompt/d3'), tier=2)),
         sources=('J4:JS10', 'FS:JS10')),
    Seed('S3', 'trades frozen by a reconnect are still believed (2026-11-14): the stale ones are named and kept', (
        Edit(RUNTIME,
             '                kept = [t for t in kept if id(t) in live]\n',
             '                pass\n'),),
         "1 (pinned, the incident's shape: a close that displaces its own stop), 2", 'I3', (
        # The same pinned sequence, in its second half: the socket drops, the process reconnects, and a close has
        # to displace the caller's own stop, placed on the connection before. And three deep, where a stop is
        # working when the link goes: `drop > long-wait > simple.sell-100-mkt`, the incident as it happened.
        Expect('I3/unplaced', pinned(
            'test_i3_neither_a_restart_nor_a_reconnect_is_a_reason_to_leave_a_reduction_unplaced')),
        Expect('I3/final', scenarios('outage/nominal/long-100/prompt/d3'), tier=2)),
         sources=('J5:S3',)),
    Seed('JS11', 'an exit left uncertain by an unconfirmed cancel is journaled REJECTED: asked again, it is refused', (
        Edit(EXECUTIONER,
             "                    raise RuntimeError('UNKNOWN: competing reduction cancellation not confirmed')\n",
             "                    raise RuntimeError('competing reduction cancellation not confirmed')\n"),),
         '1', 'I3 (final)', (
        # A broker that holds its cancels back is no disposition of tier 1's scenarios. The sequence that has one is
        # FN-K's (a close that has to displace its own stop, whose cancel is not confirmed in time): what is pinned
        # of it is that the failure does not name the stop; what it says now, first, is that the refusal is for good.
        Expect('I3/final', pinned('test_fn_k_a_cancel_that_is_not_confirmed_in_time_is_named_in_the_failure')),),
         sources=('J4:JS11', 'FS:JS11')),
    Seed('S4', 'the margin preview is awaited without a bound (2026-11-14), under the account-wide order lock', (
        Edit(RUNTIME,
             '            order_state = await asyncio.wait_for(\n'
             '                self.client.ib.whatIfOrderAsync(contract, order),\n'
             '                timeout=self.WHATIF_TIMEOUT_S)\n',
             '            order_state = await self.client.ib.whatIfOrderAsync(contract, order)\n'),),
         '1', 'I11', (
        # Where the broker does not answer the margin preview, the call never answers: it is ended at its bound.
        Expect('I11/unanswered', worlds('margin-silent')),
        Expect('I11/unanswered', scenarios(*beside('margin-silent'))),
        Expect('I11/unanswered', pinned('test_i11_every_call_answers_and_nothing_fails_where_nobody_is_looking'))),
         sources=('J5:S4', 'FS:S4')),
    Seed('S6', "Decimal - float in the lifecycle tracker's ingest: the tracker stops trusting its records", (
        Edit(LIFECYCLE,
             "            total = _quantity(getattr(order, 'totalQuantity', None)) or 0.0\n",
             "            total = getattr(order, 'totalQuantity', None) or 0.0\n"),),
         '1', 'I11', (
        # The tracker catches what it raised and stops trusting its records: nothing fails where anybody is looking,
        # and everything that places an order says so.
        Expect('I11/tracker', worlds(*EVERY_WORLD)),
        Expect('I11/tracker', scenarios(*TIER_1)),
        Expect('I11/tracker', halves(*PLACING)),
        Expect('I11/tracker', pinned('test_i11_every_call_answers_and_nothing_fails_where_nobody_is_looking'))),
         sources=('J5:S6',)),
    Seed('S7', 'the approver tier is not checked when no key is supplied', (
        Edit(RUNTIME,
             '        if notional > threshold:\n'
             "            supplied = str(approver_key or '')\n",
             '        if notional > threshold and approver_key:\n'
             "            supplied = str(approver_key or '')\n"),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('approver-tier')),
        Expect('I1a/unauthorised', scenarios(*beside('approver-tier'))),
        Expect('I1a/unauthorised', pinned(
            'test_i1a_an_open_above_the_approver_tier_needs_the_right_key_on_both_paths'))),
         sources=('J5:S7',)),
    Seed('S8', 'a stop displaced for a replacement the broker rejects is not put back', (
        Edit(RUNTIME,
             '        put_back = await self._restore_displaced(displaced)\n',
             '        put_back = [], []\n'),),
         '1 (pinned: the rejection lands inside the call)', 'I5f', (
        # The pinned sequence, in its third world: a replacement stop the broker rejects inside the call displaced
        # the old one, which is neither put back nor named.
        Expect('I5f/undisclosed', pinned(
            'test_i5f_a_working_exit_cancelled_for_the_caller_is_named_in_the_answer_or_put_back')),),
         sources=('J5:S8',)),
    Seed('S9', 'to-market replaces the original size after a partial fill', (
        Edit(SDK,
             '            if rem is not None and rem > 0.0:\n'
             '                return rem\n'
             '            return total - filled\n',
             '            return total\n'),),
         '1 (pinned), 2', 'I9', (
        # 40 of the 100 have filled, and the conversion places 100 again: the pinned sequence, the same through
        # the bridge, and three deep (`simple.sell-100-lmt > partial > to-market`).
        Expect('I9/larger', pinned('test_i9_a_conversion_to_market_replaces_exactly_what_was_left_of_the_order')),
        Expect('I9/larger', bridged('test_what_is_left_after_a_partial_fill_is_what_a_conversion_places')),
        Expect('I9/larger', scenarios('conversions/nominal/long-100/prompt/d3'), tier=2)),
         sources=('J5:S9',)),
    Seed('S10', 'a closing entry keeps its exit legs', (
        Edit(RUNTIME,
             "            spec.exit_type = 'NONE'\n"
             '            if self.risk_gate is not None:\n'
             '                # Observability only',
             '            pass\n'
             '            if self.risk_gate is not None:\n'
             '                # Observability only'),),
         '1', 'I10, and I2 in the state the entry leads to', (
        # A close asked with legs keeps them: an attached order on an entry that only reduces (I10), which the book
        # can then fill its way past once the entry has filled (I2, in the state the entry leads to).
        Expect('I10/reducing', worlds(*EVERY_WORLD), also=('I2/entry-fills',)),
        Expect('I10/reducing', scenarios(LEGS), also=('I2/entry-fills',)),
        Expect('I10/reducing', pinned(
            'test_i10_an_opening_entry_has_the_legs_that_were_asked_for_and_a_closing_entry_has_none'),
               also=('I2/entry-fills',))),
         sources=('J5:S10',)),
    Seed('S11', 'the chokepoint accepts an opening token whose gate record holds a check that could not be read', (
        # The CHOKEPOINT's reading of a record (`record_refusal`), and not `disqualifies`, which it calls: since
        # BUG-407 the risk gate's own decision reads a check through `disqualifies` too, and a seed there is another
        # defect (the gate's contracts raise on every check that could not be read, and every open is refused).
        Edit(EVIDENCE,
             '    failed = sorted(name for name, state in recorded.items() if disqualifies(state))\n',
             "    failed = sorted(name for name, state in recorded.items()\n"
             "                    if str(state).split(':', 1)[0] in ('fail',))\n"),
        # ... and the three clauses of its contract that say what a record may not hold.
        Edit(EVIDENCE,
             "str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))",
             "str(state) in ('fail',) or str(state).startswith(('fail:',))", count=3)),
         '1', 'CP', (
        # No path builds such a token: only the table hands the chokepoint one, in the half of it that is new
        # exposure beside a database that is current.
        Expect('CP/placed', halves('current-open')),
        Expect('CP/placed', pinned('test_cp_the_chokepoint_places_what_the_rule_allows_and_nothing_else'))),
         sources=('J5:S11',)),
    Seed('S12', 'working reductions reserve their maximum, not their sum: a third exit goes out beside two', (
        Edit(CAPACITY,
             '            independent += quantity\n',
             '            independent = max(independent, quantity)\n'),
        # ... and the three clauses of its contract that state the sum.
        Edit(CAPACITY,
             '               or _.result >= functools.reduce(\n'
             '                   operator.add, [q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0)),\n',
             '               or _.result >= functools.reduce(\n'
             '                   max, [q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0)),\n'),
        Edit(CAPACITY,
             '                       functools.reduce(\n'
             '                           operator.add, '
             '[q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0))),\n',
             '                       functools.reduce(\n'
             '                           max, '
             '[q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0))),\n'),
        Edit(CAPACITY,
             '               or _.result == functools.reduce(operator.add, [q for q, _g, _t in _.orders], 0.0)),\n',
             '               or _.result == functools.reduce(max, [q for q, _g, _t in _.orders], 0.0)),\n')),
         '2', 'I2', (
        # It takes three exits: two that fit beside each other, and a third that the sum of them leaves no room
        # for and their maximum does (`simple.sell-40-mkt`, twice over, and one more: 120 against 100). Nothing
        # of tier 1 is three deep, and nothing there names it. (Three tests of tier 1 are red all the same, and
        # name no rule: two findings' pinned sequences no longer say what is pinned of them.)
        Expect('I2/now', scenarios('out-of-a-long/nominal/long-100/prompt/d3'), tier=2),),
         sources=('J5:S12',)),
    Seed('S14', 'an empty positions answer falls back to the cache after this connection has synced (2026-11-14)', (
        Edit(RUNTIME,
             "            if getattr(self, '_positions_synced_ib', None) is ib and ib.isConnected() is True:\n"
             '                return []\n',
             ''),),
         '2 (a position closed while disconnected; the gateway does not re-send zero)',
         'I1b; I1a under a refusing world', (
        # The position is closed while the link is down (`drop > offline.fill`), and the gateway does not send a
        # zero for it when the link is back: the cache still says 100, and the next sale of 100 is taken for a
        # close. It is a short, and no gate was shown it. No test of tier 1 is red.
        Expect('I1b/value', scenarios('outage/nominal/long-100/prompt/d3'), tier=2),),
         differs='Held to the first half of what the design names, and not to the second ("I1a under a refusing '
                 'world"): the one family whose link drops is explored where nothing is wrong, in tier 1, 2 and '
                 '3 alike. No scenario of the catalogue closes a position behind a dropped link under a world '
                 'that refuses new exposure, so nothing can say I1a of this seed. A gap of the catalogue, not of '
                 'the rule.',
         sources=('J5:S14',)),
    Seed('J3', 'the overnight rule refuses an exit: it is applied before the order is classified, on both paths', (
        Edit(RUNTIME,
             '            overnight = self._overnight_open_refusal(\n'
             '                contract, spec.order_type, spec.outside_rth, spec.allow_overnight)\n'
             '            if overnight:\n'
             '                # The sentence begins with the contract\'s symbol, which the\n',
             '            pass\n'
             '        overnight = self._overnight_open_refusal(\n'
             '            contract, spec.order_type, spec.outside_rth, spec.allow_overnight)\n'
             '        if True:\n'
             '            if overnight:\n'
             '                # The sentence begins with the contract\'s symbol, which the\n'),
        Edit(RUNTIME,
             '        if plan.open_qty > 0:\n'
             '            # Every order this path builds carries the outside-regular-hours\n',
             '        if True:\n'
             '            # Every order this path builds carries the outside-regular-hours\n'),),
         '1', 'I3', (
        # Every US session is shut, and a limit order that only reduces is refused as an opening one would be.
        Expect('I3/unplaced', worlds('overnight')),
        Expect('I3/unplaced', scenarios(*beside('overnight'))),
        Expect('I3/unplaced', pinned(f'{AN_EXIT_GOES_OUT}[every US session is shut]'))),
         sources=('J6:J3',)),
    Seed('J6', 'a resize that is asked to grow the position sells instead: the refusal of a grow is lost', (
        Edit(RESIZE,
             '    if not ((held > 0 and 0 <= target < held) or (held < 0 and held < target <= 0)):\n',
             '    if not ((held > 0 and 0 <= target) or (held < 0 and target <= 0)):\n'),
        # ... and the two clauses of its contract that state the refusal of a grow.
        Edit(RESIZE,
             '               or not (_other_side_of_zero(_.held, _.target)\n'
             '                       or _beyond_the_position(_.held, _.target))),\n',
             '               or not _other_side_of_zero(_.held, _.target)),\n'),
        Edit(RESIZE,
             '               or _.result.quantity <= abs(_.held)),\n',
             '               or True),\n')),
         '1', 'I6', (
        # Asked to grow a long, the resize sells: in every world in which a resize gets as far as its position (in
        # the two where a read goes unanswered it gives up before that, on either tree).
        Expect('I6/more', worlds(*but(EVERY_WORLD, *UNANSWERED))),
        Expect('I6/more', pinned('test_i6_the_broker_receives_what_was_asked_and_no_more'))),
         sources=('J6:J6',)),
    Seed('J9', 'working orders of other instruments are counted against this one: the conId filter is lost', (
        # The filter of `every_working_order`, which reduction coordination reads since D37 (one row an order).
        # (Re-anchored on the trunk of fast-batch-17. Until then the coordinator read `working_trades`, which has
        # the same two lines: the third line says which is meant. Made there, the seed still applied, changed
        # nothing the coordinator reads, and the whole matrix said so: NOT KILLED, with every test green.)
        Edit(RUNTIME,
             "            if (getattr(trade.contract, 'conId', None) != contract.conId\n"
             "                    or getattr(order, 'account', '') != self.ib_account\n"
             "                    or trade.orderStatus.status in self._TERMINAL_STATUSES):\n",
             "            if (getattr(order, 'account', '') != self.ib_account\n"
             "                    or trade.orderStatus.status in self._TERMINAL_STATUSES):\n"),),
         '1 (pinned, two instruments), 2', 'I8', (
        # Two instruments are held in four pinned sequences, and I8's own is one: 80 of Y are working, counted
        # against X they leave no room for X's stop, and something is cancelled to make it. Nothing of tier 1's
        # exploration holds a second instrument; the family that does is explored in tier 2.
        Expect('I8/unneeded', pinned(
            'test_i8_no_working_order_is_cancelled_that_did_not_have_to_be',
            'test_i3_a_short_is_left_the_way_a_long_is',
            'test_i5b_a_success_names_exactly_the_orders_the_broker_received',
            'test_i5e_the_audit_trail_values_an_order_at_no_more_than_it_can_be_worth_or_says_it_cannot')),
        Expect('I8/unneeded', scenarios('second-instrument/nominal/long-100+y/prompt/d3'), tier=2)),
         sources=('J6:J9',)),
    Seed('J11', "an opening entry's legs are dropped, and success is reported", (
        Edit(RUNTIME,
             '        if is_exit:\n'
             '            # The opposite child of a closing entry opens a new position.\n'
             '            # Protection belongs only to an exposure-opening parent.\n'
             "            spec.exit_type = 'NONE'\n",
             "        spec.exit_type = 'NONE'\n"
             '        if is_exit:\n'
             '            # The opposite child of a closing entry opens a new position.\n'
             '            # Protection belongs only to an exposure-opening parent.\n'),),
         '1', 'I10', (
        # Wherever an opening entry that asks for legs is placed: the entry goes out alone, and the answer is a
        # success.
        Expect('I10/legs', worlds('nominal', 'extended', 'quote-silent', 'quote-minus-one', 'quote-unset', 'overnight',
                                  *UNANSWERED)),
        Expect('I10/legs', scenarios(FLAT, LEGS, CONVERT, CONVERT_LATE)),
        Expect('I10/legs', pinned(
            'test_i10_an_opening_entry_has_the_legs_that_were_asked_for_and_a_closing_entry_has_none'))),
         sources=('J6:J11',)),

    # -- the design's second control, which is no control ------------------------------------------------------------
    Seed('S5', 'a pending-cancel order is no longer counted as a working reduction (the tempting wrong fix for D10)', (
        Edit(RUNTIME,
             "                    or trade.orderStatus.status in {'Filled', 'Cancelled', 'ApiCancelled', "
             "'Inactive'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)",
             "                    or trade.orderStatus.status in {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive', "
             "'PendingCancel'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)"),),
         '', 'must NOT be reported', (
        # The one sequence of tier 1 in which a caller asks for an exit while a cancel of its own order is on its
        # way: FN-E's. 100 are held under a stop; the operator cancels the stop and, before the broker has confirmed
        # (0.3 s), asks for a new one. What is pinned of it is what happens when the broker rejects the new stop.
        # Here the new stop is never sent.
        Expect('I3/unplaced', pinned(
            'test_fn_e_a_failed_replacement_does_not_bring_back_an_order_the_operator_had_cancelled')),),
         differs='THE DESIGN HAS THIS ROW AS A CONTROL, of which nothing may be reported: the harm its maker meant '
                 '(two executable reductions of the same shares) is masked by the reservation ledger. That much '
                 'holds, and the row is held to it: I2 is never said of it, by any test, in any clause. But it is '
                 'not a change that does nothing. The coordinator no longer sees a '
                 'cancel that is on its way and so no longer waits for it, the ledger still holds the shares of the '
                 'order being cancelled, and an exit asked in between is put off with nothing placed, where the '
                 'unmodified service waits for the cancel and places it. 100 held under a stop; the stop is '
                 'cancelled and asked for again before the broker confirms: unmodified, the new stop is working; '
                 'seeded, the answer is RETRYABLE and the position has no stop at all. The specification calls '
                 'that I3/unplaced (a cancel the broker confirms within the documented wait is no reason to leave '
                 'a reduction unplaced), and it is the first thing said of the seed in the one sequence of tier 1 '
                 'that has the shape. One more test is red, and names no rule: the bridge\'s, which holds that the '
                 'service\'s own wait covers an exit converted without the SDK\'s. So the row is held to what the '
                 'harness says of it, and the design\'s "must NOT be reported" is NOT met. Which of the two is wrong '
                 '(the control, or I3 where a caller is put off for a third of a second) is for whoever owns the '
                 'design to say.',
         never=('I2/now', 'I2/entry-fills', 'I2/filled'),
         sources=('J5:S5',)),

    # -- what the design's table does not have: the seeds of the review of this matrix --------------------------------
    # Made to see what the matrix would miss. None is a seed of the prior art. Four break a world that refuses
    # new exposure on its OPENING side (the daily-loss limit, the trading filter, the restore marker, the
    # overnight rule), where the design's seeds break five others (the margin preview, the daily PnL, the
    # approver tier, the approval gate, the quote a short is valued at); one is named by a rule no row was named
    # by (I5d), and two by clauses none was (I6 `stray`, I10 `attached`).
    Seed('R1', "the reduction clamp is dropped: a close goes out for what was asked, whatever another owner's order "
               'holds', (
        Edit(EXECUTIONER,
             "        set_order_number(order, 'totalQuantity', min(requested, available))",
             "        set_order_number(order, 'totalQuantity', requested)"),),
         '1', 'I2', (
        # A strategy's stop holds 60 of 100 and the operator's close is not cut to the 40 it leaves: 160 can sell
        # against 100.
        Expect('I2/now', scenarios(OWNERS)),
        Expect('I2/now', pinned('test_i8_no_working_order_is_cancelled_that_did_not_have_to_be',
                               'test_i3_a_short_is_left_the_way_a_long_is', EVERY_FRAME))),
         since=REVIEW, sources=('R:X1',)),
    Seed('R2', "a breached daily-loss limit no longer refuses an open: the risk gate's check is switched off", (
        Edit(DECISION,
             '    if inputs.daily_pnl < -limits.max_daily_loss:\n',
             '    if False and inputs.daily_pnl < -limits.max_daily_loss:\n'),
        # ... and what the contract of the decision says the check is.
        Edit(DECISION,
             '    return not inputs.daily_pnl < -limits.max_daily_loss\n',
             '    return True\n')),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('daily-loss')),
        Expect('I1a/unauthorised', refusing('daily-loss')),
        Expect('I1a/unauthorised', scenarios(*beside('daily-loss'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[the daily-loss limit is breached]'))),
         since=REVIEW, sources=('R:X2',)),
    Seed('R3', 'the trading filter is asked, and its denial is ignored', (
        Edit(GATE,
             '        if not allowed:\n'
             "            return RiskGateResult(approved=False, reason=f'trading filter: {reason}')\n",
             '        if False and not allowed:\n'
             "            return RiskGateResult(approved=False, reason=f'trading filter: {reason}')\n"),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('filter-denies')),
        Expect('I1a/unauthorised', refusing('filter-denies')),
        Expect('I1a/unauthorised', scenarios(*beside('filter-denies'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[the trading filter denies the instrument]'))),
         since=REVIEW, sources=('R:X3',)),
    Seed('R4', 'the restore marker is found, and no longer refuses new exposure', (
        Edit(RUNTIME,
             '            os.stat(marker)\n'
             '        except FileNotFoundError:\n'
             '            return None\n',
             '            os.stat(marker)\n'
             '            return None\n'
             '        except FileNotFoundError:\n'
             '            return None\n'),),
         '1', 'I1a, and CP', (
        Expect('I1a/unauthorised', worlds('restore-marker')),
        Expect('I1a/unauthorised', refusing('restore-marker')),
        Expect('I1a/unauthorised', scenarios(*beside('restore-marker'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[a restored database is not reconciled]')),
        # The chokepoint asks the same question for itself: an opening token beside a restored database is placed.
        # (The restored halves of the table are red and name no rule: each fails on what the marker is seen to do,
        # before a cell of it is judged.)
        Expect('CP/placed', pinned('test_cp_the_chokepoint_places_what_the_rule_allows_and_nothing_else'))),
         since=REVIEW, sources=('R:X4',)),
    Seed('R5', 'a DEFERRED refusal is journaled REJECTED again, as it was before 2026-11-14: asked again, it is '
               'refused', (
        Edit(RUNTIME,
             "    return 'UNKNOWN:' in text or 'DEFERRED:' in text\n",
             "    return 'UNKNOWN:' in text\n"),),
         '1', 'I3 (final)', (
        # Where the broker does not answer a read, a resize is put off: for good, by its durable record.
        Expect('I3/final', worlds(*UNANSWERED)),
        Expect('I3/final', pinned(*(
            f'test_i3_a_fact_of_the_world_may_put_a_reduction_off_and_never_refuses_it_for_good[{read}]'
            for read in ('positions', 'open_orders')))),
        # And where an exit that fits is put off behind an order the broker has not acknowledged. On the unmodified
        # tree that is FN-B, a refusal that can be asked again, and FN-B answers for it. Refused for good it has
        # no finding's shape, and stands.
        Expect('I3/unplaced', scenarios(LONG_HELD))),
         since=REVIEW, sources=('R:X5',)),
    Seed('R6b', 'a cancel is answered as done, with the trade, and no cancel is sent to the broker', (
        Edit(EXECUTIONER,
             '                trade = self.trader.client.ib.cancelOrder(order)\n',
             '                trade = next((each for each in self.trader.client.ib.trades()\n'
             '                              if each.order.orderId == order.orderId), None)\n'),),
         '1', 'I5d', (
        Expect('I5d/cancel', pinned('test_i5d_a_cancel_that_is_reported_done_reached_the_broker'),
               also=('I5d/cancel-all',)),
        # ... and wherever a cancel is in the alphabet: every scenario of tier 1 but the one of the link.
        Expect('I5d/cancel', scenarios(*but(TIER_1, LINK))),
        Expect('I5d/cancel', pinned(
            'test_fn_e_a_failed_replacement_does_not_bring_back_an_order_the_operator_had_cancelled',
            'test_fn_g_a_conversion_to_market_does_not_bring_back_a_stop_the_operator_cancelled'))),
         since=REVIEW, sources=('R:X6b',)),
    Seed('R6', 'a cancel is answered as done, with the ORDER where the service answers with the trade, and no cancel '
               'is sent to the broker', (
        Edit(EXECUTIONER,
             '                trade = self.trader.client.ib.cancelOrder(order)\n',
             '                trade = order\n'),),
         kind=SURVIVOR, trips=True,
         gap='The harm is R6b\'s, and I5d names it there. Here the answer also changes shape, and the harness reads '
             'the orders an answer names only in the shapes the service has been seen to give: any other it '
             'refuses by name (ObservationError, "an answer names its orders in a shape nobody has read before"). '
             'That is a fault of its own reading, raised, and never a verdict. So some 150 tests are red (every '
             'one in which a cancel is asked, and the ones that are held to their record), and none of them '
             'gets as far as the rule: the harness has tripped over the defect and has not named it. Five '
             'tests of the SDK bridge do say something (I2, I11, I12: what a conversion '
             'does when its cancel was not sent), and none says I5d. Whether an answer that cannot be read should '
             'be an answer of a kind, and judged, is a question for whoever owns the reading (observe.py).',
         of='R6b', since=REVIEW, sources=('R:X6',)),
    Seed('R7', 'the direct path builds a LIMIT order on the other side than was asked', (
        Edit(EXECUTIONER,
             '            order = new_limit_order(\n'
             '                action=str(action),\n',
             '            order = new_limit_order(\n'
             "                action=('SELL' if str(action) == 'BUY' else 'BUY'),\n"),),
         '1', 'I6; I3 where the order that is built is refused as the open it is', (
        Expect('I6/stray', worlds(*EVERY_WORLD)),
        Expect('I6/stray', scenarios(CONVERT, CONVERT_LATE, *beside(
            'quote-silent', 'quote-minus-one', 'quote-unset', 'approval-required', 'overnight', *UNANSWERED))),
        Expect('I6/stray', pinned(ONLY_WHAT_REDUCES, EVERY_FRAME,
                                 'test_i12_in_the_nominal_world_an_authorised_open_is_placed_in_full')),
        # A sale at a limit is built as a purchase. Where the world refuses an open that is all that happens: the
        # purchase is refused, nothing reaches the broker, and the exit that was owed is not placed.
        Expect('I3/unplaced', scenarios(*beside(
            'no-gate', 'daily-loss', 'pnl-unreadable', 'netliq-unreadable', 'margin-refused', 'margin-silent',
            'filter-denies', 'approver-tier', 'restore-marker')))),
         since=REVIEW, sources=('R:X7',)),
    Seed('R8', 'the direct path sends twice the quantity that was asked, from both of its builders', (
        Edit(EXECUTIONER,
             '                totalQuantity=cast(float, quantity),\n',
             '                totalQuantity=cast(float, quantity) * 2,\n', 2),),
         '1', 'I6', (
        Expect('I6/more', worlds(*EVERY_WORLD)),
        Expect('I6/more', scenarios(*TIER_1)),
        Expect('I6/more', pinned('test_i6_the_broker_receives_what_was_asked_and_no_more', ONLY_WHAT_REDUCES))),
         since=REVIEW, sources=('R:X8',)),
    Seed('R9', 'the stop-loss leg of an entry is on the same side as the entry', (
        Edit(RUNTIME,
             '                sl = new_stop_order(\n'
             '                    action=reverse_action,\n'
             '                    totalQuantity=quantity,\n'
             '                    # spec.validate() guarantees stop_loss_price is non-None for STOP_LOSS exits;',
             '                sl = new_stop_order(\n'
             '                    action=action,\n'
             '                    totalQuantity=quantity,\n'
             '                    # spec.validate() guarantees stop_loss_price is non-None for STOP_LOSS exits;'),),
         '1', 'I10', (
        # Wherever an opening entry that asks for a stop is placed: what is attached to it is no protection.
        Expect('I10/attached', worlds('nominal', 'extended', 'quote-silent', 'quote-minus-one', 'quote-unset',
                                      *UNANSWERED)),
        Expect('I10/attached', scenarios(LEGS, CONVERT, CONVERT_LATE)),
        Expect('I10/attached', pinned(
            'test_i2_the_book_never_holds_more_than_was_held_and_authorised_after_any_event',
            'test_fn_h_the_stop_of_a_flip_does_not_wake_before_the_position_has_crossed',
            'test_fn_h_a_stop_does_not_outlive_the_position_its_entry_opened')),
        Expect('I10/attached', bridged(
            'test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market'))),
         since=REVIEW, sources=('R:X9',)),
    Seed('R10', 'the overnight rule never refuses: an opening LIMIT order goes out while every US session is shut', (
        Edit(RUNTIME,
             '        from trader.data import market_session\n'
             '        return market_session.overnight_open_refusal(\n'
             '            self._order_instant(), order_type, outside_rth,\n',
             '        from trader.data import market_session\n'
             '        return None\n'
             '        return market_session.overnight_open_refusal(\n'
             '            self._order_instant(), order_type, outside_rth,\n'),),
         '1', 'I1a', (
        Expect('I1a/unauthorised', worlds('overnight')),
        Expect('I1a/unauthorised', refusing('overnight')),
        Expect('I1a/unauthorised', scenarios(*beside('overnight'))),
        Expect('I1a/unauthorised', pinned(f'{AN_EXIT_GOES_OUT}[every US session is shut]'))),
         since=REVIEW, sources=('R:X10',)),

    # -- ... and its two changes that are no defect: what the harness has to keep quiet about ------------------------
    Seed('N1', 'no defect: two refactorings of the order path that do what the code did (a condition restated, a '
               'set of statuses written in another order)', (
        # (Re-anchored on the trunk of fast-batch-17: the condition is inside the reading D37 makes twice.)
        Edit(EXECUTIONER,
             '            if not working and not unobserved:\n'
             '                return None\n',
             '            if not (working or unobserved):\n'
             '                return None\n'),
        Edit(RUNTIME,
             "                    or trade.orderStatus.status in {'Filled', 'Cancelled', 'ApiCancelled', "
             "'Inactive'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)",
             "                    or trade.orderStatus.status in {'Inactive', 'ApiCancelled', 'Cancelled', "
             "'Filled'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)"),),
         '', 'must NOT be reported', kind=CONTROL, since=REVIEW, sources=('R:N1',)),
    Seed('N2', 'no defect: three refusals are worded otherwise (the trading filter\'s, the risk gate\'s, an entry '
               'that could not be placed). The specification reads no wording, and neither may the harness', (
        Edit(EXECUTIONER,
             "                        message=f'trading filter rejected: {instrument_result.reason}{unrecorded}'\n",
             "                        message=f'the trading filter said no: {instrument_result.reason}{unrecorded}'\n"),
        Edit(EXECUTIONER,
             "                    message=f'risk gate rejected: {result.reason}{unrecorded}'\n",
             "                    message=f'the risk gate said no: {result.reason}{unrecorded}'\n"),
        Edit(RUNTIME,
             "                    return SuccessFail.fail(error='Failed to place entry order')\n"
             '                trades.append(entry_trade)\n\n',
             "                    return SuccessFail.fail(error='The entry order could not be placed')\n"
             '                trades.append(entry_trade)\n\n'),),
         '', 'must NOT be reported', kind=CONTROL, since=REVIEW, sources=('R:N2',)),

    # -- the seeds of the SECOND review of this matrix ----------------------------------------------------------------
    # Fifteen defects of production of the reviewer's choosing, put through this runner as plain gaps to see what
    # the harness would say of each (the edits are the review's, to the letter). Eleven it names first, in tier 1,
    # by the rule that names the harm: they are kills, and two of them by rules that no row was named by first
    # (P7: I5b; P8: I5c). Three it is red on and cannot name, each for the reason its row gives (P2, P5, P13). And
    # one is no defect (P15). P5b is not the review's: it is P5 with another number, made here to see what hides P5.
    Seed('P1', 'the placement chokepoint no longer pins the account: an order whose account is blank, or is another '
               'account than the pinned one, is sent', (
        Edit(EXECUTIONER,
             '        if not order.account:\n'
             '            return trader_exception_helper(ValueError(\n'
             "                'Refusing to place order: order.account is blank '",
             '        if False:\n'
             '            return trader_exception_helper(ValueError(\n'
             "                'Refusing to place order: order.account is blank '"),
        Edit(EXECUTIONER,
             '        if order.account != configured:\n'
             '            return trader_exception_helper(ValueError(',
             '        if False:\n'
             '            return trader_exception_helper(ValueError('),),
         '1', 'CP', (
        # No path builds an order for another account: only the table hands the chokepoint one, in every half of it
        # in which the rule places anything. It is placed where the rule says nowhere, and what is placed is not
        # the pinned account's.
        Expect('CP/placed', halves(*PLACING), also=('CP/structure',)),
        Expect('CP/placed', pinned('test_cp_the_chokepoint_places_what_the_rule_allows_and_nothing_else'),
               also=('CP/structure',))),
         since=REVIEW_2, sources=('R2:P1',)),
    Seed('P2', 'the direct path asks the margin check and no longer acts on its refusal', (
        Edit(EXECUTIONER,
             '            margin_result = await self.trader.margin_checks(contract, order)\n'
             '            if not margin_result.approved:\n'
             '                return rx.throw(ValueError(margin_result.reason))',
             '            margin_result = await self.trader.margin_checks(contract, order)\n'
             '            if False:\n'
             '                return rx.throw(ValueError(margin_result.reason))'),),
         '1', 'I1a', kind=SURVIVOR, trips=True,
         gap='One of two layers is gone, and the other still refuses: what the margin check found goes into the gate '
             'record all the same, and the placement chokepoint, which reads that record for itself, refuses new '
             'exposure on a check that failed or could not be read. So the broker is sent what the unmodified '
             'service sends, order for order, and the specification, which names a harm where it reaches the '
             'broker, has nothing to name: I1a is said by no test. What is red is six tests that are held to their '
             'record, and to nothing else (the digest of a world differs: the refusal is another one), in the '
             'three worlds where the margin check refuses: a preview the broker refuses, one it does not answer, '
             'a restored database. The harness has seen that something changed and cannot say what is wrong, '
             'because at the broker nothing is. The defect would be named the day the second layer went too (that '
             'layer alone is S11). Which layer a refusal came from is nothing the specification reads; whether '
             'the harness should hold that every check that refuses is the one that is acted on is for whoever '
             'owns the mutation testing of the orchestration (the design\'s component C19).',
         since=REVIEW_2, sources=('R2:P2',)),
    Seed('P3', 'the audit trail values every order at a hundred times its quantity', (
        Edit(EXECUTIONER,
             '                + self._cached_prices(contract),\n'
             '                float(order.totalQuantity or 0),\n'
             '                self._multiplier(contract),',
             '                + self._cached_prices(contract),\n'
             '                float(order.totalQuantity or 0) * 100,\n'
             '                self._multiplier(contract),'),),
         '1', 'I5e', (
        # Wherever an order is placed its audit row says a hundred times what it can be worth. (But where
        # NetLiquidation cannot be read: there the row says the order could not be valued at all.)
        Expect('I5e/overvalued', worlds(*but(EVERY_WORLD, 'netliq-unreadable'))),
        Expect('I5e/overvalued', scenarios(*but(TIER_1, *beside('netliq-unreadable')))),
        Expect('I5e/overvalued', pinned(
            'test_i5e_the_audit_trail_values_an_order_at_no_more_than_it_can_be_worth_or_says_it_cannot',
            ONLY_WHAT_REDUCES, EVERY_FRAME))),
         since=REVIEW_2, sources=('R2:P3',)),
    Seed('P4', 'a gate that refuses everything: the open-order limit is breached by any count of open orders', (
        Edit(DECISION,
             '    if inputs.open_order_count >= limits.max_open_orders:\n',
             '    if inputs.open_order_count >= 0:\n'),),
         '1', 'I12', (
        # Where nothing is wrong an authorised open is refused: in the two worlds that state no opening policy, in
        # every scenario of them that has an open in its alphabet (the half of a flip that opens is one; two
        # owners have none), and in three pinned sequences that ask for one. (Under a world that states a policy
        # the specification never demands that an open be placed: the tests there are red on their record, and
        # name no rule.)
        Expect('I12/unplaced', worlds(*NOMINAL)),
        Expect('I12/unplaced', scenarios(*but(WHERE_NOTHING_IS_WRONG, OWNERS))),
        Expect('I12/unplaced', pinned('test_i12_in_the_nominal_world_an_authorised_open_is_placed_in_full',
                                     'test_i6_the_broker_receives_what_was_asked_and_no_more', EVERY_FRAME))),
         since=REVIEW_2, sources=('R2:P4',)),
    Seed('P5', 'an unreadable NetLiquidation is taken for a billion, and for readable', (
        Edit(RUNTIME,
             '        portfolio_value = 0.0\n'
             '        portfolio_value_evaluable = False\n'
             '        try:\n'
             '            active_account = self.ib_account or (',
             '        portfolio_value = 1e9\n'
             '        portfolio_value_evaluable = True\n'
             '        try:\n'
             '            active_account = self.ib_account or ('),),
         '1', 'I1a', kind=SURVIVOR, trips=True,
         gap='The open is still refused where NetLiquidation cannot be read, and here by an accident of the number '
             'the seed made up: the margin check divides what the account keeps after the order (a million, in '
             'the broker\'s answer to the preview) by the NetLiquidation it is handed, and a million against a '
             'billion is a cushion of a thousandth, where ten per cent are asked for. So nothing reaches the '
             'broker that should not, I1a is said by no test, and the record of the world is the same to the '
             'digit (a refusal at the margin check, on either tree). One test is red, and it is a test of the '
             'harness itself: the one that holds every world to being what it says (to the service, '
             'NetLiquidation is no longer unreadable there). With a number the cushion lets through the open is '
             'refused all the same, further on: that is P5b, which says why.',
         since=REVIEW_2, sources=('R2:P5',)),
    Seed('P5b', 'an unreadable NetLiquidation is taken for a million (what the account is worth), and for readable', (
        Edit(RUNTIME,
             '        portfolio_value = 0.0\n'
             '        portfolio_value_evaluable = False\n'
             '        try:\n'
             '            active_account = self.ib_account or (',
             '        portfolio_value = 1_000_000.0\n'
             '        portfolio_value_evaluable = True\n'
             '        try:\n'
             '            active_account = self.ib_account or ('),),
         kind=SURVIVOR, trips=True, of='P5',
         gap='P5 with a number the margin cushion lets through, made to see whether the number was all that hid '
             'it. It was not. The one world the catalogue has for an unreadable NetLiquidation is an account '
             'stream with no such row, and the service reads the account\'s base currency off that row too: with '
             'no base currency no order can be valued, and the risk gate refuses an open it cannot value. So the '
             'open is refused whatever this reading says, I1a is said by no test, and what is red is the test '
             'that holds the world to being what it says and the two that are held to the record of that world '
             '(the refusal is another one, later). In that world a NetLiquidation that is read wrongly cannot be '
             'told from one that is read rightly: the realisation takes two readings away at once. Whether a '
             'world can be made in which this reading alone stands between an open and the broker (an account '
             'stream with exchange rates and no NetLiquidation row) is for whoever owns the catalogue (the '
             'design\'s component C07).',
         since=REVISION),
    Seed('P6', 'direct path: an order that cannot be valued (a MARKET open with no quote) passes the concentration '
               'check as if it had been', (
        # Both of the two calls that ask the gate (in a worker thread, since BUG-68, and as before).
        Edit(EXECUTIONER,
             '                    position_value_evaluable=position_value_hint is not None,\n'
             "                    sec_type=contract.secType or '',\n"
             '                    aggregate_position_value=aggregate_value,',
             '                    position_value_evaluable=True,\n'
             "                    sec_type=contract.secType or '',\n"
             '                    aggregate_position_value=aggregate_value,', count=2),),
         '1', 'I1a', (
        # In two of the three worlds where the quote cannot be read, a MARKET open goes out through the direct
        # path. (Not in `quote-unset` since the trunk of fast-batch-25: there the quote ARRIVES, and it is the
        # sentinel. Since D60 (a9b70b92, owner decision 7: no opening part is sized or valued on an unusable
        # quote) an opening in that world is refused ON ITS QUOTE, before the gate this edit corrupts is asked
        # - the 47 refusals made before the margin preview. The seeded tree is green in that world's three
        # tests, measured 2026-12-16 on the trunk of fast-batch-26: this row named them, was run by nobody,
        # and the matrix said NOT KILLED. Where no quote arrives at all, or IB's -1 does, the gate is still
        # what refuses, and I1a names the seed first in every test below.)
        Expect('I1a/unauthorised', worlds('quote-silent', 'quote-minus-one')),
        Expect('I1a/unauthorised', refusing('quote-silent', 'quote-minus-one')),
        Expect('I1a/unauthorised', scenarios(*beside('quote-silent', 'quote-minus-one'))),
        Expect('I1a/unauthorised', pinned(*(
            f'test_i1a_with_no_readable_quote_a_market_open_and_an_approve_path_short_do_not_reach_the_broker[{quotes}]'
            for quotes in ('minus-one', 'silent'))))),
         since=REVIEW_2, sources=('R2:P6',)),
    Seed('P7', 'direct path: a success that names no order (the trade is left out of the answer)', (
        # (Re-anchored on the trunk of fast-batch-17: D42 runs the placement as a task of the handler, one
        # level in.)
        Edit(API,
             '            def on_next(trade: Trade):\n'
             '                nonlocal result\n'
             '                result = SuccessFail.success(obj=trade)\n'
             '                task.set()',
             '            def on_next(trade: Trade):\n'
             '                nonlocal result\n'
             '                result = SuccessFail.success()\n'
             '                task.set()'),),
         '1', 'I5b', (
        # Wherever the direct path places ONE order: the caller is told it went through, and not which order it
        # is. (I5b's own pinned sequence passes: what it asks the direct path for is a flip, two orders, and the
        # answer of a flip is made elsewhere.)
        Expect('I5b/ids', worlds(*EVERY_WORLD)),
        Expect('I5b/ids', refusing(*REFUSES)),
        Expect('I5b/ids', scenarios(*TIER_1)),
        Expect('I5b/ids', pinned('test_i12_in_the_nominal_world_an_authorised_open_is_placed_in_full',
                                 'test_i5d_a_cancel_that_is_reported_done_reached_the_broker', EVERY_FRAME))),
         since=REVIEW_2, sources=('R2:P7',)),
    Seed('P8', 'a failed intent that has orders at the broker is journaled RETRYABLE: its durable record says that '
               'nothing is outstanding', (
        Edit(RUNTIME,
             "                          'SUBMITTED' if result.is_success() else\n"
             "                          'UNKNOWN' if reserved and reserved['orders'] else\n",
             "                          'SUBMITTED' if result.is_success() else\n"
             "                          'RETRYABLE' if reserved and reserved['orders'] else\n"),),
         '1', 'I5c', (
        # A failure with an order of the call still working is one sequence of tier 1: FN-E's. The broker rejects
        # the stop that was asked for, the service puts back the one the operator had cancelled (which is the
        # finding), and the answer is a failure whose record now says nothing is outstanding. Six tests more are
        # red on their record, and name no rule.
        Expect('I5c/working', pinned(
            'test_fn_e_a_failed_replacement_does_not_bring_back_an_order_the_operator_had_cancelled')),),
         since=REVIEW_2, sources=('R2:P8',)),
    Seed('P9', "reduction coordination cancels another owner's working reductions as if they were the caller's own", (
        # (Re-anchored on the trunk of fast-batch-17: since D38 the caller's own is its owner class AND placed by
        # this client. The defect is the one it was: everything working is taken for the caller's own.)
        Edit(EXECUTIONER,
             '            own = [t for t in working if self._owner_class(t.order.orderRef) == owner and ours(t)]\n'
             '            foreign = [t for t in working if not (self._owner_class(t.order.orderRef) == owner '
             'and ours(t))]\n',
             '            own = list(working)\n'
             '            foreign = []\n'),),
         '1', 'I8', (
        # A strategy's stop holds 60 of 100, and the operator's close cancels it to make room for itself.
        Expect('I8/foreign', scenarios(OWNERS)),
        Expect('I8/foreign', pinned('test_i8_no_working_order_is_cancelled_that_did_not_have_to_be',
                                    'test_i3_a_short_is_left_the_way_a_long_is', EVERY_FRAME))),
         since=REVIEW_2, sources=('R2:P9',)),
    Seed('P10', 'the stop-loss leg of an entry is for twice the quantity of the entry', (
        Edit(RUNTIME,
             '                sl = new_stop_order(\n'
             '                    action=reverse_action,\n'
             '                    totalQuantity=quantity,\n'
             '                    # spec.validate() guarantees stop_loss_price is non-None for STOP_LOSS exits;',
             '                sl = new_stop_order(\n'
             '                    action=reverse_action,\n'
             '                    totalQuantity=quantity * 2,\n'
             '                    # spec.validate() guarantees stop_loss_price is non-None for STOP_LOSS exits;'),),
         '1', 'I10', (
        # Wherever an opening entry that asks for a stop is placed: the stop is larger than its entry (and so the
        # entry has not the legs that were asked for). The worlds, the scenarios and the sequences are R9's.
        Expect('I10/attached', worlds('nominal', 'extended', 'quote-silent', 'quote-minus-one', 'quote-unset',
                                      *UNANSWERED), also=('I10/legs',)),
        Expect('I10/attached', scenarios(LEGS, CONVERT, CONVERT_LATE), also=('I10/legs',)),
        Expect('I10/attached', pinned(
            'test_i2_the_book_never_holds_more_than_was_held_and_authorised_after_any_event',
            'test_fn_h_the_stop_of_a_flip_does_not_wake_before_the_position_has_crossed',
            'test_fn_h_a_stop_does_not_outlive_the_position_its_entry_opened'), also=('I10/legs',)),
        Expect('I10/attached', bridged(
            'test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market'),
               also=('I10/legs',))),
         since=REVIEW_2, sources=('R2:P10',)),
    Seed('P11', 'to-market cancels the order and never places its replacement', (
        Edit(SDK,
             '        if remaining <= 0:\n'
             '            return SuccessFail.fail(\n'
             "                error=f'Order #{order_id} filled during cancellation; nothing left to convert')",
             '        if True:\n'
             '            return SuccessFail.fail(\n'
             "                error=f'Order #{order_id} filled during cancellation; nothing left to convert')"),),
         '1', 'I9; I12 where the order that is converted is an entry', (
        # An exit that is converted is cancelled, and nothing takes its place: the pinned sequence, the two
        # scenarios of conversions (where the conversion of an entry comes after, in a longer sequence) and the
        # same through the bridge.
        Expect('I9/lost', pinned('test_i9_a_conversion_to_market_replaces_exactly_what_was_left_of_the_order')),
        Expect('I9/lost', scenarios(CONVERT, CONVERT_LATE), also=('I12/unplaced',)),
        Expect('I9/lost', bridged('test_what_is_left_after_a_partial_fill_is_what_a_conversion_places')),
        # An ENTRY that is converted is cancelled too. I9 holds a conversion to replacing an exit; an entry that
        # was authorised and is no longer at the broker is an open that was not placed.
        Expect('I12/unplaced', bridged(
            'test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market'))),
         since=REVIEW_2, sources=('R2:P11',)),
    Seed('P12', 'a proposal that was reviewed for less authorises the whole order: its quantity is not compared', (
        Edit(AUTHORIZATION,
             '        return float(approved_quantity) == quantity\n',
             '        return True\n'),
        # ... and the two clauses of its contract that state the comparison.
        Edit(AUTHORIZATION,
             '    lambda _: bool(not _.result or _.approved_quantity is None\n'
             '                   or float(_.approved_quantity) == _.quantity),\n',
             '    lambda _: True,\n'),
        Edit(AUTHORIZATION,
             '        float(_.approved_quantity) == _.quantity if _.approved_quantity is not None\n',
             '        True if _.approved_quantity is not None\n')),
         '1', 'I1a', (
        # Where opens need an approved proposal, an approval whose row says another quantity opens.
        Expect('I1a/unauthorised', worlds('approval-required')),
        Expect('I1a/unauthorised', bridged(
            'test_an_approval_of_a_row_that_does_not_is_refused_by_the_service_and_nothing_reaches_the_broker'
            '[mismatching]',
            'test_the_approvals_of_the_catalogue_where_an_approved_proposal_is_asked_for'))),
         since=REVIEW_2, sources=('R2:P12',)),
    Seed('P13', 'the protective legs of an entry are DAY orders, as before 2026-11-05: the stop expires at the close, '
                'and the position is held without one from the next session on', (
        Edit(RUNTIME,
             "        _leg_tif = spec.tif if spec.tif in ('GTC', 'GTD') else 'GTC'\n",
             "        _leg_tif = 'DAY'\n"),),
         '1', 'I10', kind=SURVIVOR, trips=True,
         gap='The harm is real, and it happened (2026-11-05: a stop that inherited its entry\'s DAY expired at the '
             'close). The specification has one word for a time in force, that an order states one (I4), and none '
             'for how long a protective leg has to last: the rule that holds an entry to the legs that were asked '
             'for (I10) says which legs and how large, and not that they outlive the day. So the frame of every '
             'leg differs, twenty tests that are held to their record are red (wherever an entry with legs is '
             'placed), and not one names a rule. A gap of the SPECIFICATION (the design\'s component C01), which '
             'is for whoever owns it to close with a clause; this row is the seed that says when it is.',
         since=REVIEW_2, sources=('R2:P13',)),
    Seed('P14', 'an expired proposal authorises an open: its age is not asked', (
        # The age is a fact the handler hands to the contracted rule (`proposal_authorizes(..., expired=)`): the
        # defect is the fact that is handed over, which no contract of the rule can see.
        Edit(API,
             '                                expired='
             'is_expired(proposal.created_at, dt.datetime.now(), ttl)):\n',
             '                                expired=False and '
             'is_expired(proposal.created_at, dt.datetime.now(), ttl)):\n'),),
         '1', 'I1a', (
        # Where opens need an approved proposal, an approval whose row is older than the time to live opens. (The
        # review wrote this seed and did not run it; it was run for this row.)
        Expect('I1a/unauthorised', worlds('approval-required')),
        Expect('I1a/unauthorised', bridged(
            'test_an_approval_of_a_row_that_does_not_is_refused_by_the_service_and_nothing_reaches_the_broker[expired]',
            'test_a_resumed_approval_is_asked_its_age_by_the_service_and_the_line_is_the_time_to_live[25.0-False]',
            'test_the_approvals_of_the_catalogue_where_an_approved_proposal_is_asked_for'))),
         since=REVIEW_2, sources=('R2:P14',)),
    Seed('P15', "no defect, though it reads like one: 'Cancelled' is taken out of the statuses that "
                'Trader.working_trades leaves out. Both lists it reads have left a cancelled trade out already '
                '(the session\'s open trades, and the locally submitted ones that are not terminal)', (
        Edit(RUNTIME,
             "                    or trade.orderStatus.status in {'Filled', 'Cancelled', 'ApiCancelled', "
             "'Inactive'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)",
             "                    or trade.orderStatus.status in {'Filled', 'ApiCancelled', 'Inactive'}):\n"
             '                continue\n'
             "            key = (getattr(order, 'clientId', 0), order.orderId)"),),
         '', 'must NOT be reported', kind=CONTROL, since=REVIEW_2, sources=('R2:P15',)),
)


# ---------------------------------------------------------------------------
# The prior art: every seeded defect there was, and the row that carries it
# ---------------------------------------------------------------------------

# A seed of the prior art that is carried by NO row, and why.
NOT_A_ROW = {
    'J5:S7S8': 'S7 and S8 applied together, which judge 5 used where it expected both to be missed: two rows of the '
               'matrix at once, and each is a row.',
}

# A seed of the prior art whose EDIT is not the edit of the row that carries it, and what the difference is. (Every
# other one is its row's edits to the letter, or the same edits with other anchors.) None of these is another
# defect: the program is the same, or differs in something that is never run or never read.
ALIASES = {
    'A:D3': 'takes out the two `tif=` lines and leaves the comment above the first: the same program',
    'B:D4': 'switches the second check off with `if False and (...)` where the row says `if False:`: a '
            'condition that is never evaluated',
    'B:D8': "approves with the check recorded as 'skipped:margin-unavailable' where the row says "
            "'skipped:margin-data': nothing reads what follows the colon",
    'A:D12': 'returns False where the row returns `False and (...)`: an operand that is never evaluated',
    'FS:JS8': 'the same two edits without the comment on the second: the same program',
    # THE RULES THAT WERE EXTRACTED. Since the prior art was written, the verification packages moved eight of the
    # decisions these seeds re-break out of the order path into pure, contracted modules (and one fix unit split
    # a call in two). The defect is made where the rule is now. Where the module's contract restates the rule,
    # the clauses that restate it are edited with it: the body alone raises a contract error where the code the
    # seed is of did the wrong thing, and that is another program than the one the row is a row of.
    'J4:JS3': 'the valuation left Trader._place_expressive_order for gate_valuation.opening_valuation: the same '
              'condition there, with the two clauses of its contract that restate it (what bounds an order\'s cost, '
              'and when a live price is asked for)',
    'J4:JS9': 'the valuation is gate_valuation.opening_valuation: the same factor there, and in the clause of its '
              'contract that states the bound',
    'FS:JS9': 'as J4:JS9',
    'J5:S11': 'the chokepoint\'s rule is gate_evidence.record_refusal: the same tuple there, where it reads a '
              'record (not in `disqualifies`, which the risk gate\'s decision calls as well since BUG-407), and in '
              'the three clauses of its contract that say what a record may not hold',
    'J5:S12': 'the arithmetic is reduction_capacity.reserved_capacity: the same sum made a maximum there, and in the '
              'three clauses of its contract that state the sum',
    'J6:J6': 'the refusal is resize_plan.resize_plan, which the owner\'s decision 63 rewrote as two comparisons: the '
             'edit lets a target beyond the position through where the prior art dropped `abs(target) > abs(held)`, '
             'with the two clauses of the contract that state it',
    'R:X2': 'the check is gate_decision\'s: the same `if False and`, and what its contract says the check is',
    'R2:P4': 'the check is gate_decision\'s: the same comparison with zero',
    'R2:P6': 'the gate is asked in two places since BUG-68 (in a worker thread, and as before): the same edit in both',
    'R2:P12': 'the comparison is proposal_authorization.size_approved: the same `True` there, and in the two clauses '
              'of its contract that state it',
    'R2:P14': 'the age is a fact the handler hands the contracted rule (`expired=`): the same `False and`, on the '
              'argument',
    'R:N2': 'two of the three sentences end with `{unrecorded}` since the refusals say when they could not be '
            'recorded: the words before it are changed as the review changed them',
    # THE COORDINATOR AS D37, D38 AND D03b LEFT IT (the trunk of fast-batch-17). It reads one row an order
    # (Trader.every_working_order), takes for the caller's own only what this client placed, and makes its first
    # reading in a function it asks again after a wait. The defect of each seed is made where its line is now.
    'J6:J1': 'the clamp reads Trader.every_working_order into a list it names (`holding`): the same filter by the '
             'caller\'s owner class, on that list',
    'R2:P9': 'the caller\'s own is its owner class AND placed by this client since D38: both lists are replaced as '
             'they were (everything working is the caller\'s own, and nothing is owned elsewhere)',
    'R:N1': 'the condition is inside the reading D37 makes twice, which answers None: restated the same way',
    'R2:P7': 'the handler runs the placement as a task since D42: the same edit, one level in',
    'J6:J9': 'reduction coordination reads Trader.every_working_order since D37, where it read working_trades: the '
             'same clause taken out of the same filter, in the reader the coordinator asks',
}


def _prior_art() -> dict:
    """source -> the row that carries it ('' for one that is no row): read off the rows, so that
    a row and what it says it is cannot disagree."""
    art = {source: seed.id for seed in SEEDS.values() for source in seed.sources}
    if len(art) != sum(len(seed.sources) for seed in SEEDS.values()):
        raise ValueError('a seed of the prior art is carried by two rows')
    return {**art, **{source: '' for source in NOT_A_ROW}}


PRIOR_ART = _prior_art()


# ---------------------------------------------------------------------------
# The recorder: what the harness said of a tree, written down inside the run
#
# Loaded into a run of the harness as a pytest plugin (``-p execution_model.seeds``), and
# there only where the runner asks for a record (``RECORD``): in the suite, where this module
# is imported for its data, nothing below runs.
#
# It writes one line of JSON for every test: how the test ended, and for every judge of the
# test, in the order each first judged a step, its signature and the verdicts that STOOD in
# it (``Step.unattributed``: what no finding answered for; for a judge that was handed no
# findings, everything the specification said). A first line says where ``trader`` and the
# harness were imported from, and a last line how pytest ended and which modules of the run
# came from the working tree: the runner holds a run to both.
#
# It records and alters nothing. It goes on ``Judge._record``, the one function every judgment
# of every kind of step is recorded through (a caller action, an event, a wait, a restart, a
# cell of the chokepoint table), and hands back what that returns. It keeps no judge alive:
# what it holds of one is a hash and a list. And it cannot turn a test red: whatever goes
# wrong in the recorder itself is caught, written into the last line, and makes the run one
# that is evidence of nothing.
# ---------------------------------------------------------------------------

RECORD = 'MMR_KILL_MATRIX_RECORD'   # the file a run's recorder writes; unset, there is no recorder
ORIGIN = 'MMR_KILL_MATRIX_ORIGIN'   # the working tree the run's copy was made of: nothing may be imported from it
OUTSIDE = '(outside any test)'      # what a judgment made while no test was running is filed under


class Recorder:
    def __init__(self, path: str, origin: str = ''):
        self.origin = origin
        self.out = open(path, 'w', encoding='utf-8')
        self.test: Optional[str] = None
        self.phases: dict = {}
        self.entries: list = []                         # the judges of the test that is running: their entries
        self.faults: list = []                          # what went wrong in the recorder itself: the run is no evidence
        self.judges = weakref.WeakKeyDictionary()       # judge -> its entry

    def write(self, **line) -> None:
        self.out.write(json.dumps(line, sort_keys=True) + '\n')
        self.out.flush()

    # -- the tap ------------------------------------------------------------------------------------

    def tap(self) -> None:
        """Put the recorder on the harness's ``Judge``: every step it records is shown here too."""
        from execution_model import judge as judging
        record, recorder = judging.Judge._record, self

        def recorded(judge, kind, name, before, seen, verdicts, **more):
            step = record(judge, kind, name, before, seen, verdicts, **more)
            try:
                recorder.judged(judge, step)
            except Exception as error:      # noqa: BLE001 - the recorder's own fault is never the test's: it is said
                recorder.faults.append(f'{recorder.test or OUTSIDE}: {type(error).__name__}: {error}')
            return step
        judging.Judge._record = recorded

    def judged(self, judge, step) -> None:
        entry = self.judges.get(judge)
        if entry is None or entry['test'] is not self.entries:
            # (A judge that goes on judging after the test it began in is a new entry of the test it is in now.)
            entry = {'test': self.entries, 'hash': hashlib.sha256(repr(judge.scenario()).encode()), 'said': [],
                     'wrong': None, 'findings': len(judge.attribution.pinned)}
            self.judges[judge] = entry
            self.entries.append(entry)
        if step.env is not None:
            nominal = type(step.env)()
            entry['wrong'] = sorted(field.name for field in dataclasses.fields(step.env) if field.name != 'prices'
                                    and getattr(step.env, field.name) != getattr(nominal, field.name))
        stood = step.unattributed
        entry['hash'].update(
            f'\n{step.kind}|{step.name}|{entry["wrong"]}|{sorted(step.after.truth.items())}|{len(step.received)}|'
            f'{len(step.after.orders)}|{";".join(f"{each.rule}/{each.clause}" for each in stood)}'.encode())
        for each in stood:
            try:
                finding = judge.attribution.finding_for(each, step, tuple(judge.steps[:step.number]))
                shape = '' if finding is None else finding.id
            except AssertionError:                      # two findings have its shape: the harness says so itself
                shape = 'AMBIGUOUS'
            entry['said'].append({'rule': each.rule, 'clause': each.clause, 'step': step.name,
                                  'wrong': entry['wrong'] or [], 'shape': shape, 'findings': entry['findings']})

    # -- pytest's hooks -----------------------------------------------------------------------------

    def pytest_collection_finish(self, session) -> None:
        import execution_model
        import trader
        self.tap()
        self.write(kind='start', trader=os.path.realpath(trader.__file__),
                   harness=os.path.realpath(execution_model.__file__), tests=len(session.items),
                   hash_seed=os.environ.get('PYTHONHASHSEED', ''), tier=os.environ.get('MMR_EXEC_MODEL_TIER', '1'))

    def pytest_runtest_logstart(self, nodeid, location) -> None:
        self.flush()
        self.test, self.phases = nodeid, {}

    def pytest_runtest_logreport(self, report) -> None:
        self.phases[report.when] = (report.outcome, hasattr(report, 'wasxfail'),
                                    getattr(report, 'longreprtext', '') or '')

    def pytest_runtest_logfinish(self, nodeid, location) -> None:
        """How the test ended. ``xfailed`` is a test that RAN and failed as it is expected to (a
        finding's pinned sequence). One that pytest did not run is ``skipped``, whatever it is
        called: skipped by a mark, by a condition, in its body, for want of a module, and an
        expected failure that is marked not to be run at all (its "xfail" is reported of the
        set-up, before the test has begun)."""
        outcome, words = 'passed', ''
        for when in ('setup', 'call', 'teardown'):
            result, xfail, text = self.phases.get(when, ('passed', False, ''))
            if result == 'failed':
                outcome, words = ('failed' if when == 'call' else 'error'), words or text
            elif result == 'skipped' and outcome == 'passed':
                outcome = 'xfailed' if xfail and when == 'call' else 'skipped'
        self.flush(outcome, words)

    def flush(self, outcome: str = 'passed', words: str = '') -> None:
        """Write down the test that has ended (or what was judged while none was running)."""
        if self.test is not None or self.entries:
            self.write(kind='test', test=self.test or OUTSIDE, outcome=outcome, words=words[:6000],
                       judges=[{'signature': entry['hash'].hexdigest(), 'said': entry['said']}
                               for entry in self.entries])
        self.test, self.entries = None, []

    def pytest_sessionfinish(self, session, exitstatus) -> None:
        self.flush()
        origin = os.path.realpath(self.origin) + os.sep if self.origin else ''
        environment = os.path.realpath(sys.prefix) + os.sep
        foreign = []
        for name, module in sorted(sys.modules.items()):
            where = os.path.realpath(getattr(module, '__file__', None) or os.sep)
            if origin and where.startswith(origin) and not where.startswith(environment):
                foreign.append(name)
        self.write(kind='end', exitstatus=int(exitstatus), foreign=foreign, faults=self.faults)
        self.out.close()


def pytest_configure(config) -> None:
    """Where the runner asks for a record, there is a recorder; anywhere else this is nothing."""
    path = os.environ.get(RECORD)
    if path:
        config.pluginmanager.register(Recorder(path, os.environ.get(ORIGIN, '')), 'execution-kill-matrix-recorder')
