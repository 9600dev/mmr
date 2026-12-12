"""The tally of a run of the execution model: what was run, what was judged, and what was said.

A tier of the model is some hundreds of tests in several processes, and "it was green" is a
sentence about all of them. This module is what makes that sentence checkable: what a tier
IS (which test files, given to which process), a recorder that writes down inside each
process what its tests judged, and the one function that puts the processes' parts together
and says whether the run is evidence of anything. ``scripts/run_execution_model.sh`` is the
command; this is everything it knows.

WHAT A TIER IS (``files_of``). The files of tier 1 as the default suite runs them
(``seeds.SUITE``: the pinned sequences, the single-step product, the chokepoint table, the
exploration and the SDK bridge; the same five the kill matrix runs against every seed), under
``MMR_EXEC_MODEL_TIER``; and in tier 3 the soak's file as well. (Nothing runs any tier on a
schedule: a tier runs when somebody types the command.) The harness's own tests (the
specification's, the loop's, the gateway's, the world's, the judge's, the reach ledger's,
the kill matrix's wiring, this module's) are the default suite's and are of no tier.

THE WIRING (``reads_the_tier``, ``unwired``). A test file of the model that reads the tier
and is run by no tier has to say why (``NOT_OF_A_TIER``);
``tests/test_execution_model_tally.py`` holds that against the tree, so a file that is added
and wired to nothing is found. "Reads the tier" is read off the file's syntax tree and not
off its spelling: it reaches the catalogue's ``tier``, ``events`` or ``shard`` (imported
from the catalogue under any name, or reached through the catalogue under any name it is
imported by), or it names one of the two variables a process's tier and shard are read from
(``VARIABLES``), anywhere in its code. That last is wider than reading on purpose: a file
that names a variable only to SET it for a process it starts says so, once, in
``NOT_OF_A_TIER``. (Until the review of 2026-12-13 the three texts ``catalogue.tier(``,
``catalogue.events()`` and ``catalogue.shard(`` were looked for, and a file that spelt it
``from execution_model.catalogue import tier``, ``import execution_model.catalogue as cat``
or ``os.environ['MMR_EXEC_MODEL_TIER']`` was in no tier and in no declaration, unseen.)

HOW IT IS SHARED OUT (``plan``). A file whose items the catalogue shares out
(``catalogue.shard``: it says so in its source) is given to EVERY process of a run, each
with ``MMR_EXEC_MODEL_SHARD=i/n``: between them they run every item once, and each runs the
file's other tests as well. A file that shares nothing out is given to ONE process. Nothing
here decides which item is whose: that is the catalogue's partition, made when tests are
collected.

THE RECORDER (``Counting``), loaded into a run as a pytest plugin
(``-p execution_model.tally``) and there only where the runner names a file for it (``PART``):
anywhere else this module is data and functions. It goes on ``Judge._record``, the one
function every judgment of every kind of step is recorded through, hands back what that
returns, and writes one line of JSON a test: how the test ended and, of what was judged
while it ran,

    steps      the judgments, by kind (a caller action, a broker event, a wait, a restart,
               a cell of the chokepoint table)
    orders     order frames on the wire, margin previews left out
    answered   finding id -> the verdicts that finding answered for: what the harness
               SUPPRESSED by an exact predicate, under a recorded ceiling
    over       finding id -> verdicts that have a finding's shape and are beyond its
               ceiling (the harness's own count, ``Tally.over``, read before and after
               every step: a step can add more than one). They stand
    stood      rule/clause -> the verdicts no predicate answered for, each as often as it
               was said; and ``first``, the first of them, with the step it was said in

It records and alters nothing, keeps no judge alive, and cannot turn a test red: what goes
wrong in the recorder itself is caught, written into its last line, and makes the run one
that is evidence of nothing. Its first line says where the process began: the tests it
collected, the tier and the shard it was STARTED in (its environment's), and the tier the
harness's catalogue made of that with the event table that tier is played on (the
catalogue's own answer, asked in the process).

HOW A TEST ENDED (``ended``) is the recorder's too, and it is stricter than pytest's own
word for it, because this is where "a test that cannot run must fail, not skip" is read off
a run. Green is ``passed`` (its call ran to its end and nothing around it went wrong) and
``xfailed`` (its call RAN and FAILED as a mark expects). A test that pytest did not run to
its end is ``skipped`` whatever pytest calls it: a skip of any kind, a test marked
``xfail(run=False)``, a test that calls ``pytest.xfail()`` itself, a test with no call. One
that passed where a mark that is not strict expects a failure is ``xpassed``. An error in a
setup or a teardown is ``error``, whatever the call did.

WHAT STANDS IS READ BY HOW ITS TEST ENDED, and never added up across them. A verdict that
stood in a test that FAILED is what a red run is about, and the tally names the test and the
first verdict that stood in it. One that stood in a test that XFAILED is a pinned finding,
shown as the failure it is. One that stood in a test that PASSED is one of two things, and
the second is NOT the test's own business:

  * the harness's teeth: a harm made on purpose to see it named, the positive of a finding,
    a judge that is handed no findings;
  * a finding that NO PREDICATE ANSWERS FOR, held by a record or by a green test of its own
    (``PINNED_WITH_NO_PREDICATE``): the two the single-step product pins to the count and
    the digest of its worlds, and what the chokepoint table sets aside. These are verdicts
    of the strict specification on the unmodified code. A green run carries them exactly as
    it carries what is under ``answered``, and they are most of what stands in tests that
    passed. ``stood_in`` says in which files they are.

WHEN A RUN IS EVIDENCE (``merge``). The parts are held to the run that was asked for, and a
run that fails any of these is evidence of nothing (status 2), whatever its tests did:

  * the tier was collected whole, in a process of its own with no shard, before anything ran;
  * nothing was skipped WHILE IT WAS COLLECTED (a file with a ``pytest.skip`` or an
    ``importorskip`` at its top has no test for anybody to run, or to miss), and in the whole
    of a tier every file of it comes to some test;
  * every process that was given files wrote a part, in the tier and the shard it was
    started with, and the part ends: pytest ran its tests to their end (status 0 or 1);
  * in every process the harness's catalogue made of that tier the tier that was asked for,
    and every process played it on the event table the whole collection was made on;
  * every process ran every test it collected, and the recorder had no fault;
  * the two readings of a process agree: pytest ended with 1 exactly where the recorder
    wrote down a test that failed or errored; and the PROCESS ended with the status pytest
    had when its tests were over (the runner writes that down: something that fails a run
    after its tests, as this repository's conftest does when a test reached a container
    runtime, is no test's failure and must not be lost);
  * between them the processes ran EVERY test of the whole collection and no other: a test
    of a file that one process was given, once, in that process; a test of a file every
    process was given, in every process or in exactly one (the catalogue's partition);
  * every process imported ``trader`` and the harness from the tree the run is of;
  * in the whole of a tier, some judge judged something.

A run that is evidence is RED (status 1) if any test in any process did not end green; and
where the same test ended differently in two processes, that is said. Otherwise it is GREEN
(status 0). A run of a part of a tier (``--only``, arguments handed on to pytest) says that
it is one: it is held to all of the above for what it ran, and is never the gate.

THE DIGEST is a SHA-256 over the tier, the number of processes, the files each was given and
how every test ended. Two runs of one tree have the same one, under any ``PYTHONHASHSEED``
(the runner gives every process another). The counts of judgments are beside it and not in
it: that every scenario, world and half IS its record, to the count and to the digest, is
what its own test asserts, so a green outcome says it already; and a test that measures a
cost repeats itself on a loaded machine, so the total of what was judged can move by that
much and by nothing else.

WHAT WAS SAID has a digest of its own (``said``), beside that one and no part of the verdict:
over what every finding answered for, what stood beyond a ceiling and what stood, by how its
test ended. A verdict more that stands in a test that PASSES changes no outcome, and so not
the digest of the run; it changes this one. The counts it is over were the same in every
whole run of one tree whose tally was kept; where two runs differ in it, ``answered``,
``over`` and ``stood`` of the two tallies say where.

BEFORE A PROCESS IS STARTED the runner asks whether the whole collection is one the processes
can be held to (``collected_whole``). Where it is not, no process is started: the tally of
that run is written all the same, says why first, and says once that nothing was run.

This module imports the standard library and ``seeds`` (which imports the standard library
alone). The recorder reaches for the harness's ``Judge`` and for its catalogue when a run
has been collected, and not before.
"""
from __future__ import annotations

import argparse
import ast
import dataclasses
import hashlib
import json
import os
import re
import sys
import time
import weakref
from collections import Counter
from pathlib import Path
from typing import Callable, Mapping, Optional, Sequence

if __package__:
    from .seeds import PRODUCT, SUITE, TABLE
else:                                                   # run as a file: beside ``seeds.py``
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from seeds import PRODUCT, SUITE, TABLE             # type: ignore[no-redef]

__all__ = ['Counting', 'MOST', 'NOT_OF_A_TIER', 'NOT_STARTED', 'OF_THE_PROCESS', 'PART', 'PINNED_WITH_NO_PREDICATE',
           'Part', 'Entry', 'Refused', 'SOAK', 'TIERS', 'VARIABLES', 'collected_whole', 'digest_of', 'ended',
           'files_of', 'load', 'merge', 'model_files', 'plan', 'reads_the_tier', 'render', 'said_digest',
           'shares_out', 'status_of', 'unwired']

REPOSITORY = Path(__file__).resolve().parents[2]

PART = 'MMR_EXEC_MODEL_TALLY'       # the file a process's recorder writes; unset, there is no recorder
CLOCK = time.perf_counter           # what a process's own time is read off: how long it took, and no more
OUTSIDE = '(outside any test)'      # what a judgment made while no test was running is filed under

TIERS = (1, 2, 3)
MOST = 4                            # processes of a run at a time, and no more: the machine is shared
SOAK = 'tests/test_execution_model_soak.py'
SPECIFICATION = 'tests/invariants/test_execution_spec.py'       # the one file of the model that imports none of it

# A test file of the model that reads the tier (``reads_the_tier``) and is run by no tier, and why.
NOT_OF_A_TIER = {
    'tests/test_execution_reach.py':
        'the reach ledger has a gate of its own (scripts/execution_reach.py check: tier 2 of the exploration '
        'under the instrument); this file is the default suite\'s part of it, and reads the tier only for the '
        'event table its few sequences are played on',
    'tests/test_execution_kill_matrix_wiring.py':
        'it names the two variables to SET them and to check what is scrubbed of them: for the runs of the kill '
        'matrix it starts in processes of their own, each in the tier its row names. What it runs in its own '
        'process is the same in every tier',
    'tests/test_execution_model_docs.py':
        'it names the two variables to keep them from the one child it starts (a pinned finding run as the '
        'failure it is, in tier 1 whatever this process\'s is). Nothing it runs depends on the tier',
    'tests/test_execution_model_tally.py':
        'it names the two variables to keep them from the children it starts and to hand the command stray ones '
        'that it is to ignore. Every run it starts is given its tier on the command line',
}

# The two variables the tier and the shard of a process are read from (``catalogue.tier``,
# ``catalogue.shard``), and what the catalogue answers OF THE PROCESS it is asked in.
VARIABLES = ('MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD')
OF_THE_PROCESS = ('tier', 'events', 'shard')
HARNESS, CATALOGUE = 'execution_model', 'catalogue'

# How a test can end, the worst first. Green are the last two; any other makes a run red.
OUTCOMES = ('error', 'failed', 'skipped', 'xpassed', 'xfailed', 'passed')
GREEN = ('xfailed', 'passed')
BETWEEN = 'between tests'           # how what was judged while no test was running is said to have ended


class Refused(Exception):
    """The run cannot be planned or read as it was asked for. Nothing is judged (status 2)."""


# ---------------------------------------------------------------------------
# What a tier is, and how it is shared out
# ---------------------------------------------------------------------------

def files_of(tier: int) -> tuple:
    """The test files a tier of the model is, in the order they are run."""
    if tier not in TIERS:
        raise Refused(f'a tier is one of {TIERS}, not {tier!r}')
    return tuple(SUITE) + ((SOAK,) if tier >= 3 else ())


def _source(name: str, root: Path = REPOSITORY) -> str:
    return (root / name).read_text(encoding='utf-8')


def _reaches(source: str, answers: Sequence[str], variables: Sequence[str]) -> bool:
    """Whether a test file reaches one of ``answers`` of the catalogue (``tier``, ``events``,
    ``shard``), or names one of ``variables`` in its code. Read off its syntax tree:

      * ``from execution_model.catalogue import tier`` (as anything; or ``*``);
      * an attribute ``.tier`` of the catalogue, by whatever name the file knows it:
        ``from execution_model import catalogue [as c]``, ``import execution_model.catalogue
        as c``, ``import execution_model[.anything] [as m]`` and then ``m.catalogue.tier``;
      * the exact name of a variable as a string of its code (not of a docstring, which is
        prose), or as the name of a keyword argument.

    A file that cannot be read as Python reaches everything: it is not left out quietly."""
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return True
    prose = {id(node.value) for node in ast.walk(tree)
             if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)}
    catalogues, harnesses = set(), set()        # the names the catalogue, and the harness, go by in this file
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == f'{HARNESS}.{CATALOGUE}':
            if any(alias.name in tuple(answers) + ('*',) for alias in node.names):
                return True
        elif isinstance(node, ast.ImportFrom) and node.module == HARNESS:
            catalogues.update(alias.asname or CATALOGUE for alias in node.names if alias.name in (CATALOGUE, '*'))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == f'{HARNESS}.{CATALOGUE}' and alias.asname:
                    catalogues.add(alias.asname)
                elif alias.name.split('.')[0] == HARNESS:
                    harnesses.add(alias.asname if alias.name == HARNESS and alias.asname else HARNESS)

    def is_the_catalogue(node) -> bool:
        return (isinstance(node, ast.Name) and node.id in catalogues) or (
            isinstance(node, ast.Attribute) and node.attr == CATALOGUE and isinstance(node.value, ast.Name)
            and node.value.id in harnesses)

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in answers and is_the_catalogue(node.value):
            return True
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in variables \
                and id(node) not in prose:
            return True
        if isinstance(node, ast.keyword) and node.arg in variables:
            return True
    return False


def shares_out(source: str) -> bool:
    """Whether a test file shares items out between the processes of a run: it reaches the
    catalogue's ``shard``, or names the variable a process's shard is read from. (Such a file
    is given to every process. One that is taken for sharing and shares nothing is run whole
    by each; one that shares and is not taken for it leaves tests that nobody ran, and
    ``merge`` says so.)"""
    return _reaches(source, ('shard',), VARIABLES[1:])


def reads_the_tier(source: str) -> bool:
    """Whether what a test file runs may depend on the tier (or the shard) of the PROCESS it is
    run in: it asks the catalogue which tier this is, which event table that tier runs on, or
    for its share of some items, by whatever name it knows the catalogue or the three; or it
    names one of the two variables they are read from. (A file that names a tier itself,
    ``catalogue.scenarios(2)``, runs the same thing in every process.)"""
    return _reaches(source, OF_THE_PROCESS, VARIABLES)


_IMPORTS_THE_MODEL = re.compile(r'^\s*(?:from|import)\s+execution_model\b', re.MULTILINE)


def model_files(root: Path = REPOSITORY) -> tuple:
    """Every test file of the model: the ones that import the harness, and the specification's
    own tests (which import nothing of it, on purpose)."""
    found = {SPECIFICATION}
    for path in sorted((root / 'tests').rglob('test_*.py')):
        if _IMPORTS_THE_MODEL.search(path.read_text(encoding='utf-8')):
            found.add(path.relative_to(root).as_posix())
    return tuple(sorted(found))


def unwired(root: Path = REPOSITORY) -> list:
    """The wiring: the test files of the model that read the tier, that no tier runs, and that
    say nowhere why not. There are to be none: a file that runs something else in another
    tier, and that no tier's command is given, is green for ever in the default suite and
    never run where it is deep."""
    reads = [name for name in model_files(root) if reads_the_tier(_source(name, root))]
    return sorted(set(reads) - set(files_of(max(TIERS))) - set(NOT_OF_A_TIER))


def plan(files: Sequence[str], shards: int, read: Callable[[str], str] = _source) -> list:
    """Which process runs which files: one tuple a process, the first for shard 1. A file that
    shares its items out is given to every process; one that does not, to one of them (the
    files that share nothing out are dealt round, in order). A process's own files come first:
    they are short, and what is wrong with the harness itself is then said early."""
    if not 1 <= shards <= MOST:
        raise Refused(f'a run is 1 to {MOST} processes at a time (the machine is shared), not {shards!r}')
    if len(set(files)) != len(files) or not files:
        raise Refused(f'the files of a run are some, and each once: {list(files)}')
    shared = [name for name in files if shares_out(read(name))]
    alone = [name for name in files if name not in shared]
    return [tuple(alone[index::shards]) + tuple(shared) for index in range(shards)]


def chosen(tier: int, only: Sequence[str] = (), root: Path = REPOSITORY) -> tuple:
    """The files of a run: the tier's, or the ones named (each a test file of the model)."""
    if not only:
        return files_of(tier)
    files_of(tier)                                      # (the tier is one)
    known = model_files(root)
    named = tuple(Path(name).as_posix() for name in only)
    unknown = [name for name in named if name not in known]
    if unknown:
        raise Refused(f'{unknown} are no test files of the model; they are: {list(known)}')
    return named


# ---------------------------------------------------------------------------
# The recorder: what a process judged, written down inside the run
# ---------------------------------------------------------------------------

PHASES = ('setup', 'call', 'teardown')


def ended(phases: Mapping, stopped=frozenset()) -> tuple:
    """How a test ended, from pytest's report of each of its phases: (the outcome, its words,
    the seconds it took). ``phases``: phase -> (pytest's outcome of it, whether the report is
    marked as an expected failure, its report as text, its seconds). ``stopped``: the phases
    that ended in a call of ``pytest.xfail(...)``. The words are those of its first failure;
    of a test that was not run to its end and in which nothing failed (``skipped``), what
    pytest said of the first phase that was not run: why it was skipped; of one that passed
    where a failure is expected (``xpassed``), what the mark says. Of a green test, none.

    This is where "a test that cannot run must fail, not skip" is read off a run, so it is
    said in full. A test is GREEN in two ways and in no other:

      passed    its call ran to its end, and nothing in its setup or its teardown went wrong;
      xfailed   its call RAN and FAILED, in the way a mark says it is expected to (pytest then
                reports the call as skipped, and marks the report).

    Everything else is one of the ways a run is red for, the worst of what its phases say:

      error     its setup or its teardown failed (whatever its call did);
      failed    its call failed: also a call that passed where a strict mark expects it to
                fail, which pytest reports as a failure;
      skipped   pytest did not run it to its end, whatever pytest calls that: a skip by mark,
                by condition, from a fixture or from the test itself; a test marked
                ``xfail(run=False)``, which is never run; a test that calls
                ``pytest.xfail(...)`` itself, which stops there having failed nothing; a
                test whose setup or teardown failed where a mark on the test turned THAT
                into an expected failure (what a mark expects is the call to fail); and a
                test of which pytest reported no call at all;
      xpassed   its call passed where a mark that is not strict expects it to fail.
    """
    ways, words, seconds = [], '', 0.0
    why: dict = {}                                      # of the first phase that ended each of these ways: its text
    for when in PHASES:
        if when not in phases:
            continue
        result, expected, text, took = phases[when]
        seconds += took
        if result == 'failed':
            way = 'failed' if when == 'call' else 'error'
            words = words or text
        elif result == 'skipped':
            way = 'xfailed' if expected and when == 'call' and when not in stopped else 'skipped'
        elif result == 'passed':
            way = 'xpassed' if expected else 'passed'
        else:
            way = str(result)                           # (a way nobody knows: the worst there is)
        why.setdefault(way, text)
        ways.append(way)
    if 'call' not in phases:
        ways.append('skipped')                          # (no call was reported: it was not run)
    outcome = _worst(ways)
    return outcome, words or (why.get(outcome, '') if outcome in ('skipped', 'xpassed') else ''), seconds


def _said_of(report) -> str:
    """What pytest says of one phase of a test, as text. Of a phase that failed, its report.
    Of one that pytest reports as skipped, why: the reason of the skip (pytest keeps it as
    the third of where, which line and why), or what the mark or the call that ended it as
    an expected failure says. Of one that passed where a mark expects a failure, what the
    mark says."""
    text = getattr(report, 'longreprtext', '') or ''
    expected = str(getattr(report, 'wasxfail', '') or '').strip()
    if getattr(report, 'outcome', '') == 'passed':
        return expected or text
    if getattr(report, 'outcome', '') != 'skipped':
        return text
    kept = getattr(report, 'longrepr', None)
    if isinstance(kept, tuple) and len(kept) == 3:
        text = str(kept[2])
    return expected or text


class Counting:
    def __init__(self, path: str):
        self.out = open(path, 'w', encoding='utf-8')
        self.test: Optional[str] = None
        self.phases: dict = {}
        self.stopped: set = set()                       # the phases of the test that ended in an ``xfail(...)`` call
        self.passed_over: list = []                     # what pytest skipped while it COLLECTED (a file, a class)
        self.faults: list = []                          # what went wrong in the recorder itself
        self.judges = weakref.WeakKeyDictionary()       # every judge that has judged: seen once
        self.began = CLOCK()
        self.fresh()

    def fresh(self) -> None:
        self.steps: Counter = Counter()
        self.answered: Counter = Counter()
        self.over: Counter = Counter()
        self.stood: Counter = Counter()
        self.orders = self.worlds = 0
        self.first: list = []

    def write(self, **line) -> None:
        self.out.write(json.dumps(line, sort_keys=True) + '\n')
        self.out.flush()

    # -- the tap ------------------------------------------------------------------------------------

    def tap(self) -> None:
        """Put the recorder on the harness's ``Judge``: every step it records is counted here too."""
        from execution_model import judge as judging
        record, counting = judging.Judge._record, self

        def recorded(judge, kind, name, before, seen, verdicts, **more):
            try:
                beyond = Counter(judge.tally.over)
            except Exception as error:      # noqa: BLE001 - the recorder's own fault is never the test's: it is said
                beyond = None
                counting.faults.append(f'{counting.test or OUTSIDE}: {type(error).__name__}: {error}')
            step = record(judge, kind, name, before, seen, verdicts, **more)
            try:
                counting.judged(judge, step, beyond)
            except Exception as error:      # noqa: BLE001 - as above
                counting.faults.append(f'{counting.test or OUTSIDE}: {type(error).__name__}: {error}')
            return step
        judging.Judge._record = recorded

    def judged(self, judge, step, beyond: Optional[Counter]) -> None:
        if judge not in self.judges:
            self.judges[judge] = True
            self.worlds += 1
        self.steps[step.kind] += 1
        self.orders += sum(1 for wire in step.received if not wire.what_if)
        for finding, _verdict in step.attributed:
            self.answered[finding] += 1
        if beyond is not None:
            self.over.update(Counter(judge.tally.over) - beyond)
        for verdict in step.unattributed:
            self.stood[f'{verdict.rule}/{verdict.clause}'] += 1
            if not self.first:
                self.first = [verdict.rule, verdict.clause, step.kind, step.name]

    # -- pytest's hooks -----------------------------------------------------------------------------

    def pytest_collectreport(self, report) -> None:
        """A file (or a class) that is skipped WHILE IT IS COLLECTED, by a ``pytest.skip`` or an
        ``importorskip`` at its top, has no test for anybody to run or to miss: pytest counts
        one skip and ends with 0. It is written down, and such a run is evidence of nothing."""
        if report.outcome == 'skipped':
            self.passed_over.append(str(report.nodeid))

    def pytest_collection_finish(self, session) -> None:
        import execution_model
        import trader
        self.tap()
        # The tier this process was STARTED in is what its environment says; the tier it RUNS in, and the event
        # table that tier is played on, is what the harness's catalogue makes of that. Both are written down.
        resolved = events = ''
        try:
            from execution_model import catalogue
            resolved, events = str(catalogue.tier()), str(catalogue.events())
        except Exception as error:      # noqa: BLE001 - the recorder's own fault is never a test's: it is said
            self.faults.append(f'the catalogue did not say which tier this process runs in: '
                               f'{type(error).__name__}: {error}')
        self.write(kind='start', tests=[item.nodeid for item in session.items], skipped=self.passed_over,
                   tier=os.environ.get(VARIABLES[0], '1'), shard=os.environ.get(VARIABLES[1], ''),
                   resolved=resolved, events=events,
                   hash_seed=os.environ.get('PYTHONHASHSEED', ''), python='.'.join(map(str, sys.version_info[:3])),
                   trader=os.path.realpath(trader.__file__), harness=os.path.realpath(execution_model.__file__))

    def pytest_runtest_logstart(self, nodeid, location) -> None:
        self.flush()
        self.test, self.phases, self.stopped = nodeid, {}, set()

    def pytest_runtest_makereport(self, item, call) -> None:
        """Whether a phase of the test ended in a call of ``pytest.xfail(...)``: the test's own,
        or pytest's (a test marked ``xfail(run=False)`` is ended with one before it is run, in
        its setup or, where the mark was added while the test was set up, in its call). Such a
        test did not fail as it is expected to. It was stopped. (Nothing is handed back: the
        report is pytest's to make.)"""
        import pytest
        if call.excinfo is not None and call.excinfo.errisinstance(pytest.xfail.Exception):
            self.stopped.add(call.when)

    def pytest_runtest_logreport(self, report) -> None:
        self.phases[report.when] = (report.outcome, hasattr(report, 'wasxfail'), _said_of(report),
                                    float(getattr(report, 'duration', 0.0)))

    def pytest_runtest_logfinish(self, nodeid, location) -> None:
        self.flush(*ended(self.phases, self.stopped))

    def flush(self, outcome: str = BETWEEN, words: str = '', seconds: float = 0.0) -> None:
        """Write down the test that has ended (or what was judged while none was running)."""
        if self.test is not None or self.steps:
            self.write(kind='test', test=self.test or OUTSIDE, outcome=outcome, seconds=round(seconds, 3),
                       steps=dict(sorted(self.steps.items())), orders=self.orders, worlds=self.worlds,
                       answered=dict(sorted(self.answered.items())), over=dict(sorted(self.over.items())),
                       stood=dict(sorted(self.stood.items())), first=self.first,
                       words='' if outcome in GREEN else words[:4000])
        self.test = None
        self.fresh()

    def pytest_sessionfinish(self, session, exitstatus) -> None:
        self.flush()
        spent = os.times()
        self.write(kind='end', exitstatus=int(exitstatus), faults=self.faults,
                   seconds=round(CLOCK() - self.began, 1),
                   cpu=round(spent.user + spent.system + spent.children_user + spent.children_system, 1))
        self.out.close()


def pytest_configure(config) -> None:
    """Where the runner names a file for it, there is a recorder; anywhere else this is nothing."""
    path = os.environ.get(PART)
    if path:
        config.pluginmanager.register(Counting(path), 'execution-model-tally')


# ---------------------------------------------------------------------------
# A part, read back
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Entry:
    """One test of one process, as its recorder wrote it down."""
    id: str
    outcome: str
    seconds: float = 0.0
    steps: Mapping = dataclasses.field(default_factory=dict)
    orders: int = 0
    worlds: int = 0
    answered: Mapping = dataclasses.field(default_factory=dict)
    over: Mapping = dataclasses.field(default_factory=dict)
    stood: Mapping = dataclasses.field(default_factory=dict)
    first: tuple = ()
    words: str = ''

    @property
    def file(self) -> str:
        return self.id.split('::', 1)[0]


@dataclasses.dataclass(frozen=True)
class Part:
    """What one process's recorder wrote: where it began, every test, and how it ended."""
    collected: Optional[tuple] = None       # the tests it collected; None: it never got that far
    skipped: tuple = ()                     # what pytest skipped while it collected (a file, a class): no test of it is
    tier: str = ''                          # the tier it was started in: what its environment said
    shard: str = ''
    hash_seed: str = ''
    python: str = ''
    trader: str = ''
    harness: str = ''
    tests: tuple = ()
    resolved: str = ''                      # the tier the harness's catalogue made of that, in the process
    events: str = ''                        # ... and the event table that tier is played on, as the catalogue says
    exitstatus: Optional[int] = None        # how pytest ended; None: the part has no last line
    faults: tuple = ()                      # the recorder's own
    seconds: float = 0.0
    cpu: float = 0.0
    unread: tuple = ()                      # lines that are no line of a part


def load(text: str) -> Part:
    """A part, from the text of its file. Nothing is assumed of it: a part that was cut short,
    or is of something else, is read as what it is, and ``merge`` says what is missing."""
    part, tests, unread = Part(), [], []
    for number, line in enumerate(text.splitlines(), 1):
        try:
            entry = json.loads(line)
            kind = entry['kind']
            if kind == 'start':
                part = dataclasses.replace(
                    part, collected=tuple(entry['tests']), skipped=tuple(entry.get('skipped', ())),
                    tier=str(entry['tier']), shard=str(entry['shard']),
                    resolved=str(entry.get('resolved', '')), events=str(entry.get('events', '')),
                    hash_seed=str(entry['hash_seed']), python=str(entry['python']), trader=str(entry['trader']),
                    harness=str(entry['harness']))
            elif kind == 'test':
                tests.append(Entry(entry['test'], entry['outcome'], float(entry['seconds']), dict(entry['steps']),
                                  int(entry['orders']), int(entry['worlds']), dict(entry['answered']),
                                  dict(entry['over']), dict(entry['stood']), tuple(entry['first']),
                                  str(entry['words'])))
            elif kind == 'end':
                part = dataclasses.replace(part, exitstatus=int(entry['exitstatus']), faults=tuple(entry['faults']),
                                           seconds=float(entry['seconds']), cpu=float(entry['cpu']))
            else:
                unread.append(f'line {number}: a {kind!r}')
        except (ValueError, KeyError, TypeError) as error:
            unread.append(f'line {number}: {type(error).__name__}: {error}')
    return dataclasses.replace(part, tests=tuple(tests), unread=tuple(unread))


# ---------------------------------------------------------------------------
# The tally: the parts of a run, put together and held to the run that was asked for
# ---------------------------------------------------------------------------

ABOUT = ('The tally of one run of the execution model (tests/execution_model/tally.py says what every word here '
         'means; docs/EXECUTION_MODEL.md how to read it). `green` is the verdict on the run. `faults`: why the run '
         'is evidence of nothing. `red`: the tests that did not end green, and the first verdict that stood in '
         'each. `answered` is what a pinned finding answered for by a predicate: verdicts the harness suppressed, '
         'and NOT all of them. `stood` is what no predicate answered for, by how the test it was said in ended; '
         'under `passed` are the harness\'s own teeth and ALSO the findings that are pinned by a record or by a '
         'green test of their own (`stood_in` says in which files): those are suppressed too. All three are of '
         'everything every process judged, so a test that every process runs is counted in each. `digest` is over '
         'what was run and how every test ended, and is the same for two runs of one tree. `said` is a second '
         'digest, over `answered`, `over` and `stood`: no part of the verdict, and what shows a verdict more in a '
         'test that passed. `events` is the event table every process played the tier on.')

# Findings that no predicate answers for. Their verdicts STAND, in tests that PASS: what holds them is a
# record, or a green test of their own. In a tally they are under `stood` / `passed`, in these files, and
# they are as much what a green run carries as what is under `answered`. (file -> what is held there so.
# docs/EXECUTION_MODEL.md, section 10, has the figures; tests/test_execution_model_docs.py holds them to
# the files' own records.)
PINNED_WITH_NO_PREDICATE = {
    PRODUCT: 'two findings pinned by the product\'s record, to the count and the digest: new exposure placed while '
             'the broker leaves a read unanswered, and FN-F where the refusal is final',
    TABLE: 'what the chokepoint table sets aside, each held by a green test to exactly what its finding says (FN-Y, '
           'the chokepoint\'s FN-W, FN-AA)',
}


def digest_of(tier: int, planned: Sequence[Sequence[str]], outcomes: Mapping) -> str:
    """One number for what was run and how every test ended. (``outcomes``: test -> the ways it
    ended: one, unless it ended differently in two processes.)"""
    stated = {'tier': tier, 'planned': [list(files) for files in planned],
              'outcomes': sorted((test, sorted(ended)) for test, ended in outcomes.items())}
    return hashlib.sha256(json.dumps(stated, sort_keys=True).encode()).hexdigest()


def said_digest(answered: Mapping, over: Mapping, stood: Mapping) -> str:
    """One number for what was SAID in a run: what every finding answered for, what stood
    beyond a ceiling, and what stood, by how the test it was said in ended. It is beside the
    digest of a run and is no part of its verdict: a verdict more that stands in a test that
    PASSES changes no outcome, and so not the digest, and it changes this."""
    stated = {'answered': dict(answered), 'over': dict(over),
              'stood': {kind: dict(said) for kind, said in stood.items()}}
    return hashlib.sha256(json.dumps(stated, sort_keys=True).encode()).hexdigest()


def _added(counters: Sequence[Mapping]) -> dict:
    total: Counter = Counter()
    for each in counters:
        total.update(each)
    return dict(sorted(total.items()))


def _file(test: str) -> str:
    return test.split('::', 1)[0]


def _worst(ended) -> str:
    """Of the ways a test ended, the one a run is read by. (A way nobody knows is the worst.)"""
    return min(ended, key=lambda outcome: OUTCOMES.index(outcome) if outcome in OUTCOMES else -1)


FAILED = ('failed', 'error')        # the ways of ending that make pytest itself end with 1


def _not_of_the_tree(who: str, part: Part, root: str) -> list:
    """Why a process's code is not the tree's the run is of (``root``; '': nobody asked)."""
    faults, inside = [], os.path.realpath(root) + os.sep
    for what, where, under in (('trader', part.trader, 'trader'),
                               ('the harness', part.harness, os.path.join('tests', 'execution_model'))):
        if root and not where.startswith(os.path.join(inside, under) + os.sep):
            faults.append(f'{who}: {what} was imported from {where or "nowhere"}, and not from {inside}{under}: '
                          f'the run is of other code')
    return faults


def collected_whole(tier: int, planned: Sequence[Sequence[str]], whole: Optional[Part],
                    partial: Sequence[str] = (), root: str = '') -> list:
    """Why the run, as ONE process collected it with no shard, is no collection the processes
    can be held to: every reason, and none if it is one. This is all that is known of a run
    before a process of it is started, and the runner asks it THEN: a tier in which a file was
    skipped while it was collected is evidence of nothing whatever its tests go on to do, and
    is not run for an hour first to be told so."""
    given = Counter(name for files in planned for name in files)        # file -> the processes it was given to
    if whole is None or whole.collected is None:
        return ['the run was not collected whole: there is nothing to hold the processes to']
    faults, everything = [], whole.collected
    if whole.exitstatus != 0:
        faults.append(f'collecting the run whole ended with status {whole.exitstatus}')
    if whole.tier != str(tier) or whole.shard:
        faults.append(f'the run was collected whole in tier {whole.tier!r} and shard {whole.shard!r}, and was '
                      f'asked for in tier {tier} with none')
    if whole.resolved != str(tier) or not whole.events:
        faults.append(f'collecting the run whole: the harness\'s catalogue made tier {whole.resolved!r} of it, on '
                      f'the event table {whole.events!r}; the run was asked for in tier {tier}')
    faults += [f'collecting the run whole: {fault}' for fault in whole.faults + whole.unread]
    if whole.tests:
        faults.append(f'the process that collects the run whole ran {len(whole.tests)} tests')
    if len(set(everything)) != len(everything):
        faults.append('the whole collection names a test twice')
    strangers = sorted({_file(test) for test in everything} - set(given))
    if strangers:
        faults.append(f'the whole collection has tests of {strangers}, which no process was given')
    if whole.skipped:
        faults.append(f'collecting the run whole: {sorted(whole.skipped)} were skipped while they were collected: '
                      f'their tests are in no collection, and nobody was to run them')
    barren = sorted(set(given) - {_file(test) for test in everything})
    if barren and not partial:
        faults.append(f'the whole collection has no test of {barren}: a file of a tier that comes to no test is '
                      f'not run')
    return faults + _not_of_the_tree('collecting the run whole', whole, root)


NOT_STARTED = ('no process of the run was started: collecting it whole had already shown that it is evidence of '
               'nothing, whatever its tests would have done')


def merge(tier: int, planned: Sequence[Sequence[str]], whole: Optional[Part], parts: Sequence[Optional[Part]],
          partial: Sequence[str] = (), run: Optional[Mapping] = None, root: str = '',
          statuses: Optional[Sequence[Optional[int]]] = None, started: bool = True) -> dict:
    """The tally of a run. ``planned``: the files each process was given (``plan``). ``whole``:
    the part of the process that collected the run with no shard, and ran nothing. ``parts``:
    one a process, in order; None where a process left none. ``partial``: every reason the run
    is not the whole of its tier. ``run``: what the runner knows of the run that no part does
    (handed on as it is). ``root``: the tree the run is of; given, every process is held to
    having imported ``trader`` and the harness from it. ``statuses``: the status each PROCESS
    ended with, as whoever started it saw it (None where that was not written down); given,
    every process that left a part is held to having ended as its recorder was told pytest
    did. ``started`` False: the runner started no process, because the whole collection was
    already no evidence (``collected_whole``); that is said once, and not as so many
    processes that left no part."""
    shards = len(planned)
    if len(parts) != shards:
        raise Refused(f'{shards} processes were planned and there are {len(parts)} parts')
    if statuses is not None and len(statuses) != shards:
        raise Refused(f'{shards} processes were planned and there are {len(statuses)} statuses')
    given = Counter(name for files in planned for name in files)        # file -> the processes it was given to

    # -- the run was collected whole, with no shard, before anything ran ------------------------
    faults: list = collected_whole(tier, planned, whole, partial, root)
    everything: tuple = () if whole is None or whole.collected is None else whole.collected
    if not started:
        if not faults:
            raise Refused('no process of the run was started, and nothing is wrong with its whole collection: '
                          'there is no run to put together')
        faults.append(NOT_STARTED)

    # -- every process wrote a part of the run it was started as, to its end ------------------------
    ran: dict = {}                                      # test -> [(shard, Entry), ...]
    for index, (files, part) in enumerate(zip(planned, parts), 1):
        name = f'shard {index}/{shards}'
        if not files:
            if part is not None:
                faults.append(f'{name} was given no file and left a part')
            continue
        if part is None or part.collected is None:
            if started or part is not None:
                faults.append(f'{name} left no part: it did not get as far as collecting its tests' if started else
                              f'{name} left a part, and no process of the run is said to have been started')
            continue
        if not started:
            faults.append(f'{name} left a part, and no process of the run is said to have been started')
        if part.tier != str(tier) or part.shard != (f'{index}/{shards}' if shards > 1 else ''):
            faults.append(f'{name} ran in tier {part.tier!r} as shard {part.shard!r}')
        if part.resolved != str(tier) or (whole is not None and part.events != whole.events):
            faults.append(f'{name}: the harness\'s catalogue made tier {part.resolved!r} of it, on the event table '
                          f'{part.events!r}; the run was asked for in tier {tier}' + (
                              '' if whole is None else f', and was collected whole on {whole.events!r}'))
        if part.exitstatus is None:
            faults.append(f'{name} did not end: its part has no last line')
        elif part.exitstatus not in (0, 1) and not (part.exitstatus == 5 and not part.collected):
            # (5 is pytest's "nothing was collected": of a part of a tier, a process can have nothing to run.)
            faults.append(f'{name}: pytest ended with status {part.exitstatus}: it did not run its tests to their end')
        faults += [f'{name}: the recorder: {fault}' for fault in part.faults]
        faults += [f'{name}: its part: {fault}' for fault in part.unread]
        if part.skipped:
            faults.append(f'{name}: {sorted(part.skipped)} were skipped while they were collected')
        faults += _not_of_the_tree(name, part, root)
        # The recorder is one reading of the run and pytest's own status is another. They agree, or one of
        # them is wrong and the run is no evidence: a test that failed and was written down as anything else
        # (or the other way round) cannot be silent. And what ends the PROCESS otherwise than pytest ended
        # its tests (this repository's own conftest does, when a test reached a container runtime) failed
        # the run without failing a test of it.
        failed = [each.id for each in part.tests if each.outcome in FAILED]
        if part.exitstatus == 0 and failed:
            faults.append(f'{name}: pytest ended with status 0, and its recorder wrote down {len(failed)} tests that '
                          f'failed: {failed[:3]}')
        if part.exitstatus == 1 and not failed:
            faults.append(f'{name}: pytest ended with status 1, and its recorder wrote down no test that failed')
        if statuses is not None and part.exitstatus is not None:
            status = statuses[index - 1]
            if status is None:
                faults.append(f'{name}: how its process ended was not written down')
            elif status != part.exitstatus:
                faults.append(f'{name}: its process ended with status {status}, and pytest with {part.exitstatus} '
                              f'when its tests were over: something failed the run that is no test of it (the end '
                              f'of its log says what)')
        seen = [each.id for each in part.tests if each.id != OUTSIDE]
        if len(set(seen)) != len(seen):
            faults.append(f'{name} ran a test twice')
        missed = sorted(set(part.collected) - set(seen))
        if missed:
            faults.append(f'{name} collected {len(part.collected)} tests and did not run {len(missed)} of them: '
                          f'{missed[:3]}')
        foreign = sorted({_file(test) for test in seen} - set(files))
        if foreign:
            faults.append(f'{name} ran tests of {foreign}, which it was not given')
        for each in part.tests:
            ran.setdefault(each.id, []).append((index, each))

    # -- between them they ran the whole collection, each test where the plan has it --------------
    if everything and started:
        never = sorted(set(everything) - set(ran))
        if never:
            faults.append(f'{len(never)} tests of the whole collection were run by no process: {never[:3]}')
        extra = sorted(set(ran) - set(everything) - {OUTSIDE})
        if extra:
            faults.append(f'{len(extra)} tests were run that the whole collection does not have: {extra[:3]}')
        odd = sorted(test for test, by in ran.items() if test != OUTSIDE and len(by) not in (1, given[_file(test)]))
        if odd:
            faults.append(f'{len(odd)} tests were run by some of the processes their file was given to, and neither '
                          f'by one of them nor by all: {odd[:3]}')

    # -- what was said --------------------------------------------------------------------------
    outcomes = {test: {each.outcome for _shard, each in by} for test, by in ran.items() if test != OUTSIDE}
    red = [{'test': test, 'shard': shard, 'outcome': each.outcome, 'first': list(each.first),
            'stood': dict(each.stood), 'over': dict(each.over), 'words': each.words}
           for test in sorted(outcomes) for shard, each in ran[test] if each.outcome not in GREEN]
    every = [each for by in ran.values() for _shard, each in by]
    kinds = dict.fromkeys(OUTCOMES + (BETWEEN,) + tuple(sorted({each.outcome for each in every})))
    stood = {kind: _added([each.stood for each in every if each.outcome == kind]) for kind in kinds}
    stood_in = {kind: _added([{each.file: sum(each.stood.values())} for each in every
                              if each.outcome == kind and each.stood]) for kind in kinds}
    # -- a whole tier in which the recorder saw no judge judge anything was not recorded at all -------
    if not partial and set(given) == set(files_of(tier)) and not faults and not any(each.steps for each in every):
        faults.append('nothing was judged in the whole of the tier: the recorder saw no step of any judge, so what '
                      'it wrote down is of no run of the model')
    by_file = {}
    for name in sorted(given):
        mine = [each for each in every if each.file == name]
        ended = Counter(_worst(ended) for test, ended in outcomes.items() if _file(test) == name)
        by_file[name] = {'processes': given[name], 'tests': sum(ended.values()), 'ended': dict(sorted(ended.items())),
                         'judged': sum(sum(each.steps.values()) for each in mine),
                         'orders': sum(each.orders for each in mine),
                         'answered': _added([each.answered for each in mine]),
                         'seconds': round(sum(each.seconds for each in mine), 1)}
    answered, over = _added([each.answered for each in every]), _added([each.over for each in every])
    stood = {kind: said for kind, said in stood.items() if said}
    return {
        'about': ABOUT,
        'green': not faults and not red,
        'tier': tier,
        'shards': shards,
        'whole': not partial,
        'partial': list(partial),
        'faults': faults,
        'red': red,
        'differ': sorted(test for test, ended in outcomes.items() if len(ended) > 1),
        'tests': {'collected': len(everything), 'run': len(outcomes),
                  'ended': dict(sorted(Counter(_worst(ended) for ended in outcomes.values()).items()))},
        'judged': {'worlds': sum(each.worlds for each in every), 'steps': _added([each.steps for each in every]),
                   'orders': sum(each.orders for each in every)},
        'events': '' if whole is None else whole.events,
        'answered': answered,
        'over': over,
        'stood': stood,
        'stood_in': {kind: where for kind, where in stood_in.items() if where},
        'said': said_digest(answered, over, stood),
        'files': by_file,
        'planned': [list(files) for files in planned],
        'digest': digest_of(tier, planned, outcomes),
        'processes': [None if part is None else {
            'shard': index, 'hash_seed': part.hash_seed, 'python': part.python, 'exitstatus': part.exitstatus,
            'tests': len([each for each in part.tests if each.id != OUTSIDE]), 'seconds': part.seconds,
            'cpu': part.cpu} for index, part in enumerate(parts, 1)],
        'run': dict(run or {}),
    }


def status_of(tally: Mapping) -> int:
    """0: green. 1: red (a run that is evidence, in which a test did not end green). 2: evidence
    of nothing."""
    return 2 if tally['faults'] else 0 if tally['green'] else 1


def _counts(counted: Mapping) -> str:
    return ', '.join(f'{name} {count:,}' for name, count in counted.items()) or 'none'


def _told(words: str) -> str:
    """What a failure's own report says first: the first line pytest marks as the error."""
    for line in words.splitlines():
        if line.startswith('E '):
            return line[1:].strip()[:300]
    return (words.strip().splitlines() or [''])[-1][:300]


WHOSE = {'passed': 'held by green tests: the harness\'s teeth, and the findings pinned by a record or by a test of '
                   'their own, which are suppressed too',
         'xfailed': 'pinned findings, shown as what they are',
         'failed': 'WHAT THE RUN IS RED FOR', 'error': 'WHAT THE RUN IS RED FOR'}


def render(tally: Mapping, where: str = '') -> str:
    """The tally for a person: the verdict first, then what it rests on."""
    tests, judged = tally['tests'], tally['judged']
    what = f'tier {tally["tier"]}' + ('' if tally['whole'] else f' (A PART OF IT: {"; ".join(tally["partial"])})')
    verdict = 'EVIDENCE OF NOTHING' if tally['faults'] else 'GREEN' if tally['green'] else 'RED'
    lines = [f'execution model, {what}, in {tally["shards"]} process(es): {verdict}']
    lines += [f'  no evidence: {fault}' for fault in tally['faults']]
    for each in tally['red']:
        first = each['first']
        said = f'{first[0]}/{first[1]} (in the {first[2]} "{first[3]}")' if first else \
            'no verdict of the specification stood in it'
        lines += [f'  {each["outcome"].upper()} in shard {each["shard"]}: {each["test"]}',
                  f'      says first: {said}', f'      its report: {_told(each["words"])}']
    lines += [f'  ended differently in two processes: {test}' for test in tally['differ']]
    lines.append(f'  tests: {tests["run"]:,} run of {tests["collected"]:,} collected ({_counts(tests["ended"])})')
    lines.append(f'  judged: {sum(judged["steps"].values()):,} steps in {judged["worlds"]:,} worlds '
                 f'({_counts(judged["steps"])}); {judged["orders"]:,} order frames on the wire')
    lines.append(f'  answered for by a pinned finding, by a predicate (suppressed; and not all that is: see what '
                 f'stood in tests that passed): {sum(tally["answered"].values()):,}')
    lines += [f'      {finding:<6} {count:>9,}' for finding, count in tally['answered'].items()]
    if tally['over']:
        lines.append(f'  of a finding\'s shape and beyond its ceiling (they stand): {_counts(tally["over"])}')
    for kind, said in tally['stood'].items():
        lines.append(f'  stood in tests that ended "{kind}" ({WHOSE.get(kind, "to be read")}): '
                     f'{sum(said.values()):,} ({_counts(said)})')
        if kind == 'passed':
            for name, count in tally.get('stood_in', {}).get(kind, {}).items():
                held = PINNED_WITH_NO_PREDICATE.get(name)
                lines.append(f'      {count:>9,} in {name}' + (f': among them {held}' if held else ''))
    for name, each in tally['files'].items():
        lines.append(f'  {name}: {each["tests"]:,} tests ({_counts(each["ended"])}), {each["judged"]:,} steps, '
                     f'{each["seconds"]:,.0f} s of tests, in {each["processes"]} process(es)')
    spent = [each for each in tally['processes'] if each]
    if spent:
        lines.append('  processes: ' + '; '.join(
            f'{each["shard"]}: {each["seconds"] / 60:.1f} min, {each["cpu"] / 60:.1f} min of CPU, '
            f'PYTHONHASHSEED={each["hash_seed"] or "unset"}' for each in spent))
    if tally.get('events'):
        lines.append(f'  the event table every process played the tier on, as the catalogue resolved it: '
                     f'{tally["events"]}')
    lines.append(f'  digest (what was run, and how every test ended): {tally["digest"]}')
    if tally.get('said'):
        lines.append(f'  digest of what was said (answered for, beyond a ceiling, stood; no part of the verdict): '
                     f'{tally["said"]}')
    run = tally.get('run') or {}
    if run.get('tree'):
        dirty = str(run.get('uncommitted', '0'))
        lines.append(f'  of the tree {run["tree"]} at commit {str(run.get("commit", "unknown"))[:12]}' + (
            '' if dirty == '0' else f', AS IT STOOD WITH {dirty} FILE(S) NOT COMMITTED: it is no run of that commit'))
    if where:
        lines.append(f'  the tally: {where}')
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# As a command: what scripts/run_execution_model.sh asks
# ---------------------------------------------------------------------------

def _read(path: Path) -> Optional[Part]:
    return load(path.read_text(encoding='utf-8')) if path.is_file() else None


def _status(path: Path) -> Optional[int]:
    """The status a process ended with, as the runner wrote it down when it had waited for it
    (``shard-N.status``); None if it wrote none, or no number."""
    try:
        return int(path.read_text(encoding='utf-8').strip())
    except (OSError, ValueError):
        return None


def main(arguments: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog='execution_model.tally', description=(__doc__ or '').splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    planning = commands.add_parser('plan', help='which process runs which files: one line a process')
    merging = commands.add_parser('merge', help='put the parts of a run together, write its tally, and say what '
                                                'the run is')
    collecting = commands.add_parser('collected', help='hold the whole collection of a run to what was asked '
                                                       'for, before a process of it is started: 0, or 2 and why')
    for command in (planning, merging, collecting):
        command.add_argument('--tier', type=int, required=True)
        command.add_argument('--shards', type=int, required=True)
        command.add_argument('--only', nargs='*', default=[], metavar='FILE')
    for command in (merging, collecting):
        command.add_argument('--results', required=True, help='where the parts are: whole.jsonl, shard-N.jsonl, '
                                                              'and how each process ended: shard-N.status')
        command.add_argument('--partial', action='append', default=[], help='a reason the run is not the whole tier')
        command.add_argument('--root', default='', help='the tree the run is of: every process is held to having '
                                                        'imported trader and the harness from it (a run of no tree '
                                                        'is refused)')
    merging.add_argument('--run', default='{}', help='what the runner knows of the run, as JSON')
    merging.add_argument('--not-started', action='store_true', help='no process of the run was started: its whole '
                                                                    'collection was already evidence of nothing')
    merging.add_argument('--out', required=True, help='where the tally is written, as JSON')
    showing = commands.add_parser('show', help='a tally that was written, for a person')
    saying = commands.add_parser('status', help='what a tally that was written says, as a status and nothing else: '
                                                '0 green, 1 red, 2 evidence of nothing (or no tally)')
    for command in (showing, saying):
        command.add_argument('file')
    asked = parser.parse_args(arguments)
    try:
        if asked.command in ('show', 'status'):
            try:
                tally = json.loads(Path(asked.file).read_text(encoding='utf-8'))
                shown, status = render(tally, asked.file), status_of(tally)
            except (KeyError, TypeError, AttributeError) as error:
                raise Refused(f'{asked.file} is no tally of a run ({type(error).__name__}: {error})') from None
            if asked.command == 'show':
                print(shown)
            return status
        planned = plan(chosen(asked.tier, asked.only), asked.shards)
        if asked.command == 'plan':
            for index, files in enumerate(planned, 1):
                print(f'{index}\t{" ".join(files)}')
            return 0
        if not asked.root.strip():
            raise Refused('a run is of a tree, and the tree is named (--root): unnamed, a run of any other tree\'s '
                          'code would be taken for this one\'s')
        results = Path(asked.results)
        partial = ([f'only {" ".join(asked.only)}'] if asked.only else []) + list(asked.partial)
        collected = _read(results / 'whole.jsonl')
        if asked.command == 'collected':
            faults = collected_whole(asked.tier, planned, collected, partial, asked.root)
            for fault in faults:
                print(f'no evidence: {fault}', file=sys.stderr)
            return 2 if faults else 0
        parts = [_read(results / f'shard-{index}.jsonl') for index in range(1, asked.shards + 1)]
        statuses = [_status(results / f'shard-{index}.status') for index in range(1, asked.shards + 1)]
        tally = merge(asked.tier, planned, collected, parts, partial, json.loads(asked.run), asked.root, statuses,
                      started=not asked.not_started)
        out = Path(asked.out)
        shown = render(tally, str(out))         # (before it is written: a tally that cannot be shown is not one)
        out.write_text(json.dumps(tally, indent=1, sort_keys=True) + '\n', encoding='utf-8')
    except (Refused, OSError, ValueError) as refused:
        print(f'refused: {refused}', file=sys.stderr)
        return 2
    print(shown)
    return status_of(tally)


def _as_a_program() -> int:
    """``main``, as the command runs it. 1 is what this program ends with to say that a run is
    RED, and it says that of a tally and of nothing else: where the program itself fails (an
    error nobody thought of), that is said, and is 2."""
    try:
        return main()
    except Exception:           # noqa: BLE001 - whatever it is, it is no red run
        import traceback
        traceback.print_exc()
        print('refused: the program that puts a run together failed (above): that is no verdict on any run',
              file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(_as_a_program())


