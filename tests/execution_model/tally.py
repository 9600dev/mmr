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
``MMR_EXEC_MODEL_TIER``; and in the nightly tier the soak's file as well. The harness's own
tests (the specification's, the loop's, the gateway's, the world's, the judge's, the reach
ledger's, the kill matrix's wiring, this module's) are the default suite's and are of no
tier. A test file that reads the tier and is run by no tier has to say why
(``NOT_OF_A_TIER``); ``tests/test_execution_model_tally.py`` holds that against the tree, so
a file that is added and wired to nothing is found.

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
               SUPPRESSED, each by an exact predicate and under a recorded ceiling
    over       finding id -> verdicts that have a finding's shape and are beyond its
               ceiling (the harness's own count, ``Tally.over``). They stand
    stood      rule/clause -> the verdicts nothing answered for, and the first of them

It records and alters nothing, keeps no judge alive, and cannot turn a test red: what goes
wrong in the recorder itself is caught, written into its last line, and makes the run one
that is evidence of nothing.

WHAT STANDS IS READ BY HOW ITS TEST ENDED, and never added up across them. A verdict that
stood in a test that PASSED was the test's own subject (the harness's teeth; a positive of a
finding; a judge that is handed no findings on purpose). One that stood in a test that
XFAILED is a pinned finding, shown as the failure it is. One that stood in a test that
FAILED is what a red run is about, and the tally names the test and the first thing it said.

WHEN A RUN IS EVIDENCE (``merge``). The parts are held to the run that was asked for, and a
run that fails any of these is evidence of nothing (status 2), whatever its tests did:

  * the tier was collected whole, in a process of its own with no shard, before anything ran;
  * every process that was given files wrote a part, in the tier and the shard it was
    started with, and the part ends: pytest ran its tests to their end (status 0 or 1);
  * every process ran every test it collected, and the recorder had no fault;
  * between them the processes ran EVERY test of the whole collection and no other: a test
    of a file that one process was given, once, in that process; a test of a file every
    process was given, in every process or in exactly one (the catalogue's partition).

A run that is evidence is RED (status 1) if any test in any process failed, errored, was
skipped, or passed where it is marked as an expected failure and not strict; and where the
same test ended differently in two processes, that is said. Otherwise it is GREEN (status
0). A run of a part of a tier (``--only``, arguments handed on to pytest) says that it is
one: it is held to all of the above for what it ran, and is never the gate.

THE DIGEST is a SHA-256 over the tier, the number of processes, the files each was given and
how every test ended. Two runs of one tree have the same one, under any ``PYTHONHASHSEED``
(the runner gives every process another). The counts of judgments are beside it and not in
it: that every scenario, world and half IS its record, to the count and to the digest, is
what its own test asserts, so a green outcome says it already; and a test that measures a
cost repeats itself on a loaded machine, so the total of what was judged can move by that
much and by nothing else.

This module imports the standard library and ``seeds`` (which imports the standard library
alone). The recorder reaches for the harness's ``Judge`` when a run begins, and not before.
"""
from __future__ import annotations

import argparse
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
    from .seeds import SUITE
else:                                                   # run as a file: beside ``seeds.py``
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from seeds import SUITE                             # type: ignore[no-redef]

__all__ = ['Counting', 'MOST', 'NOT_OF_A_TIER', 'PART', 'Part', 'Entry', 'Refused', 'SOAK', 'TIERS', 'digest_of',
           'files_of', 'load', 'merge', 'model_files', 'plan', 'reads_the_tier', 'render', 'shares_out', 'status_of']

REPOSITORY = Path(__file__).resolve().parents[2]

PART = 'MMR_EXEC_MODEL_TALLY'       # the file a process's recorder writes; unset, there is no recorder
CLOCK = time.perf_counter           # what a process's own time is read off: how long it took, and no more
OUTSIDE = '(outside any test)'      # what a judgment made while no test was running is filed under

TIERS = (1, 2, 3)
MOST = 4                            # processes of a run at a time, and no more: the machine is shared
SOAK = 'tests/test_execution_model_soak.py'
SPECIFICATION = 'tests/invariants/test_execution_spec.py'       # the one file of the model that imports none of it

# A test file of the model that reads the tier and is run by no tier, and why.
NOT_OF_A_TIER = {
    'tests/test_execution_reach.py':
        'the reach ledger has a gate of its own (scripts/execution_reach.py check: tier 2 of the exploration '
        'under the instrument); this file is the default suite\'s part of it, and reads the tier only for the '
        'event table its few sequences are played on',
}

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


def shares_out(source: str) -> bool:
    """Whether a test file shares items out between the processes of a run."""
    return 'catalogue.shard(' in source


def reads_the_tier(source: str) -> bool:
    """Whether what a test file runs depends on the tier (or the shard) of the PROCESS it is
    run in: it asks the catalogue which tier this is, which event table that tier runs on, or
    for its share of some items. (A file that names a tier itself, ``catalogue.scenarios(2)``,
    runs the same thing in every process.)"""
    return any(word in source for word in ('catalogue.tier(', 'catalogue.events()', 'catalogue.shard('))


_IMPORTS_THE_MODEL = re.compile(r'^\s*(?:from|import)\s+execution_model\b', re.MULTILINE)


def model_files(root: Path = REPOSITORY) -> tuple:
    """Every test file of the model: the ones that import the harness, and the specification's
    own tests (which import nothing of it, on purpose)."""
    found = {SPECIFICATION}
    for path in sorted((root / 'tests').rglob('test_*.py')):
        if _IMPORTS_THE_MODEL.search(path.read_text(encoding='utf-8')):
            found.add(path.relative_to(root).as_posix())
    return tuple(sorted(found))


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

class Counting:
    def __init__(self, path: str):
        self.out = open(path, 'w', encoding='utf-8')
        self.test: Optional[str] = None
        self.phases: dict = {}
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

    def pytest_collection_finish(self, session) -> None:
        import execution_model
        import trader
        self.tap()
        self.write(kind='start', tests=[item.nodeid for item in session.items],
                   tier=os.environ.get('MMR_EXEC_MODEL_TIER', '1'), shard=os.environ.get('MMR_EXEC_MODEL_SHARD', ''),
                   hash_seed=os.environ.get('PYTHONHASHSEED', ''), python='.'.join(map(str, sys.version_info[:3])),
                   trader=os.path.realpath(trader.__file__), harness=os.path.realpath(execution_model.__file__))

    def pytest_runtest_logstart(self, nodeid, location) -> None:
        self.flush()
        self.test, self.phases = nodeid, {}

    def pytest_runtest_logreport(self, report) -> None:
        self.phases[report.when] = (report.outcome, hasattr(report, 'wasxfail'),
                                    getattr(report, 'longreprtext', '') or '', float(getattr(report, 'duration', 0.0)))

    def pytest_runtest_logfinish(self, nodeid, location) -> None:
        """How the test ended. ``xfailed`` is a test that RAN and failed as it is expected to;
        ``xpassed`` one that is expected to fail, is not strict about it, and passed. One that
        pytest did not run is ``skipped``, whatever it is called."""
        outcome, words, seconds = 'passed', '', 0.0
        for when in ('setup', 'call', 'teardown'):
            result, xfail, text, took = self.phases.get(when, ('passed', False, '', 0.0))
            seconds += took
            if result == 'failed':
                outcome, words = ('failed' if when == 'call' else 'error'), words or text
            elif result == 'skipped' and outcome == 'passed':
                outcome = 'xfailed' if xfail and when == 'call' else 'skipped'
            elif result == 'passed' and xfail and when == 'call' and outcome == 'passed':
                outcome = 'xpassed'
        self.flush(outcome, words, seconds)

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
    tier: str = ''
    shard: str = ''
    hash_seed: str = ''
    python: str = ''
    trader: str = ''
    harness: str = ''
    tests: tuple = ()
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
                    part, collected=tuple(entry['tests']), tier=str(entry['tier']), shard=str(entry['shard']),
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
         'is evidence of nothing. `red`: the tests that did not end green, and the first thing each said. '
         '`answered` is what the pinned findings answered for (the verdicts the harness suppressed) and `stood` '
         'what nothing answered for, by how the test it was said in ended: both are of everything every process '
         'judged, so a test that every process runs is counted in each. `digest` is over what was run and how every '
         'test ended, and is the same for two runs of one tree.')


def digest_of(tier: int, planned: Sequence[Sequence[str]], outcomes: Mapping) -> str:
    """One number for what was run and how every test ended. (``outcomes``: test -> the ways it
    ended: one, unless it ended differently in two processes.)"""
    stated = {'tier': tier, 'planned': [list(files) for files in planned],
              'outcomes': sorted((test, sorted(ended)) for test, ended in outcomes.items())}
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


def merge(tier: int, planned: Sequence[Sequence[str]], whole: Optional[Part], parts: Sequence[Optional[Part]],
          partial: Sequence[str] = (), run: Optional[Mapping] = None, root: str = '') -> dict:
    """The tally of a run. ``planned``: the files each process was given (``plan``). ``whole``:
    the part of the process that collected the run with no shard, and ran nothing. ``parts``:
    one a process, in order; None where a process left none. ``partial``: every reason the run
    is not the whole of its tier. ``run``: what the runner knows of the run that no part does
    (handed on as it is). ``root``: the tree the run is of; given, every process is held to
    having imported ``trader`` and the harness from it."""
    shards = len(planned)
    if len(parts) != shards:
        raise Refused(f'{shards} processes were planned and there are {len(parts)} parts')
    given = Counter(name for files in planned for name in files)        # file -> the processes it was given to
    faults: list = []

    def of_the_tree(who: str, part: Part) -> None:
        inside = os.path.realpath(root) + os.sep
        for what, where, under in (('trader', part.trader, 'trader'),
                                   ('the harness', part.harness, os.path.join('tests', 'execution_model'))):
            if root and not where.startswith(os.path.join(inside, under) + os.sep):
                faults.append(f'{who}: {what} was imported from {where or "nowhere"}, and not from {inside}{under}: '
                              f'the run is of other code')

    # -- the run was collected whole, with no shard, before anything ran ------------------------
    everything: tuple = ()
    if whole is None or whole.collected is None:
        faults.append('the run was not collected whole: there is nothing to hold the processes to')
    else:
        everything = whole.collected
        if whole.exitstatus != 0:
            faults.append(f'collecting the run whole ended with status {whole.exitstatus}')
        if whole.tier != str(tier) or whole.shard:
            faults.append(f'the run was collected whole in tier {whole.tier!r} and shard {whole.shard!r}, and was '
                          f'asked for in tier {tier} with none')
        faults += [f'collecting the run whole: {fault}' for fault in whole.faults + whole.unread]
        if whole.tests:
            faults.append(f'the process that collects the run whole ran {len(whole.tests)} tests')
        if len(set(everything)) != len(everything):
            faults.append('the whole collection names a test twice')
        strangers = sorted({_file(test) for test in everything} - set(given))
        if strangers:
            faults.append(f'the whole collection has tests of {strangers}, which no process was given')
        of_the_tree('collecting the run whole', whole)

    # -- every process wrote a part of the run it was started as, to its end ------------------------
    ran: dict = {}                                      # test -> [(shard, Entry), ...]
    for index, (files, part) in enumerate(zip(planned, parts), 1):
        name = f'shard {index}/{shards}'
        if not files:
            if part is not None:
                faults.append(f'{name} was given no file and left a part')
            continue
        if part is None or part.collected is None:
            faults.append(f'{name} left no part: it did not get as far as collecting its tests')
            continue
        if part.tier != str(tier) or part.shard != (f'{index}/{shards}' if shards > 1 else ''):
            faults.append(f'{name} ran in tier {part.tier!r} as shard {part.shard!r}')
        if part.exitstatus is None:
            faults.append(f'{name} did not end: its part has no last line')
        elif part.exitstatus not in (0, 1) and not (part.exitstatus == 5 and not part.collected):
            # (5 is pytest's "nothing was collected": of a part of a tier, a process can have nothing to run.)
            faults.append(f'{name}: pytest ended with status {part.exitstatus}: it did not run its tests to their end')
        faults += [f'{name}: the recorder: {fault}' for fault in part.faults]
        faults += [f'{name}: its part: {fault}' for fault in part.unread]
        of_the_tree(name, part)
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
    if everything:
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
    by_file = {}
    for name in sorted(given):
        mine = [each for each in every if each.file == name]
        ended = Counter(_worst(ended) for test, ended in outcomes.items() if _file(test) == name)
        by_file[name] = {'processes': given[name], 'tests': sum(ended.values()), 'ended': dict(sorted(ended.items())),
                         'judged': sum(sum(each.steps.values()) for each in mine),
                         'orders': sum(each.orders for each in mine),
                         'answered': _added([each.answered for each in mine]),
                         'seconds': round(sum(each.seconds for each in mine), 1)}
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
        'answered': _added([each.answered for each in every]),
        'over': _added([each.over for each in every]),
        'stood': {kind: said for kind, said in stood.items() if said},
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


WHOSE = {'passed': 'each the subject of its own test', 'xfailed': 'pinned findings, shown as what they are',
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
    lines.append(f'  answered for by a pinned finding (suppressed): {sum(tally["answered"].values()):,}')
    lines += [f'      {finding:<6} {count:>9,}' for finding, count in tally['answered'].items()]
    if tally['over']:
        lines.append(f'  of a finding\'s shape and beyond its ceiling (they stand): {_counts(tally["over"])}')
    for kind, said in tally['stood'].items():
        lines.append(f'  stood in tests that ended "{kind}" ({WHOSE.get(kind, "to be read")}): '
                     f'{sum(said.values()):,} ({_counts(said)})')
    for name, each in tally['files'].items():
        lines.append(f'  {name}: {each["tests"]:,} tests ({_counts(each["ended"])}), {each["judged"]:,} steps, '
                     f'{each["seconds"]:,.0f} s of tests, in {each["processes"]} process(es)')
    spent = [each for each in tally['processes'] if each]
    if spent:
        lines.append('  processes: ' + '; '.join(
            f'{each["shard"]}: {each["seconds"] / 60:.1f} min, {each["cpu"] / 60:.1f} min of CPU, '
            f'PYTHONHASHSEED={each["hash_seed"] or "unset"}' for each in spent))
    lines.append(f'  digest (what was run, and how every test ended): {tally["digest"]}')
    if where:
        lines.append(f'  the tally: {where}')
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# As a command: what scripts/run_execution_model.sh asks
# ---------------------------------------------------------------------------

def _read(path: Path) -> Optional[Part]:
    return load(path.read_text(encoding='utf-8')) if path.is_file() else None


def main(arguments: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog='execution_model.tally', description=(__doc__ or '').splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    planning = commands.add_parser('plan', help='which process runs which files: one line a process')
    merging = commands.add_parser('merge', help='put the parts of a run together, write its tally, and say what '
                                                'the run is')
    for command in (planning, merging):
        command.add_argument('--tier', type=int, required=True)
        command.add_argument('--shards', type=int, required=True)
        command.add_argument('--only', nargs='*', default=[], metavar='FILE')
    merging.add_argument('--results', required=True, help='where the parts are: whole.jsonl, shard-N.jsonl')
    merging.add_argument('--partial', action='append', default=[], help='a reason the run is not the whole tier')
    merging.add_argument('--run', default='{}', help='what the runner knows of the run, as JSON')
    merging.add_argument('--root', default='', help='the tree the run is of')
    merging.add_argument('--out', required=True, help='where the tally is written, as JSON')
    showing = commands.add_parser('show', help='a tally that was written, for a person')
    showing.add_argument('file')
    asked = parser.parse_args(arguments)
    try:
        if asked.command == 'show':
            tally = json.loads(Path(asked.file).read_text(encoding='utf-8'))
            print(render(tally, asked.file))
            return status_of(tally)
        planned = plan(chosen(asked.tier, asked.only), asked.shards)
        if asked.command == 'plan':
            for index, files in enumerate(planned, 1):
                print(f'{index}\t{" ".join(files)}')
            return 0
        results = Path(asked.results)
        partial = ([f'only {" ".join(asked.only)}'] if asked.only else []) + list(asked.partial)
        parts = [_read(results / f'shard-{index}.jsonl') for index in range(1, asked.shards + 1)]
        tally = merge(asked.tier, planned, _read(results / 'whole.jsonl'), parts, partial, json.loads(asked.run),
                      asked.root)
    except (Refused, OSError, ValueError) as refused:
        print(f'refused: {refused}', file=sys.stderr)
        return 2
    out = Path(asked.out)
    out.write_text(json.dumps(tally, indent=1, sort_keys=True) + '\n', encoding='utf-8')
    print(render(tally, str(out)))
    return status_of(tally)


if __name__ == '__main__':
    raise SystemExit(main())


