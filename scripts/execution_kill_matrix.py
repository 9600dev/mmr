#!/usr/bin/env python3
"""THE KILL MATRIX of the execution model: every seeded defect, put back into a COPY of the
tree, and what the harness then says of it.

    uv run python scripts/execution_kill_matrix.py                    the whole matrix
    uv run python scripts/execution_kill_matrix.py D6 JS9 S5          some rows (the unmodified control always runs)
    uv run python scripts/execution_kill_matrix.py --list             the rows, and nothing is run
    uv run python scripts/execution_kill_matrix.py --from DIR         judge again what an earlier matrix recorded in DIR
                                                                      (of ANOTHER tree than the one that stands:
                                                                      status 1, unless --another-tree says it is meant)
    uv run python scripts/execution_kill_matrix.py ID --probe TEST... run only these tests against a row, and say
                                                                      what each says that is new (nothing is judged)

A harness that has never been seen to fail has shown nothing. The seeds
(``tests/execution_model/seeds.py``: the rows of the design's acceptance benchmark, every
seeded defect of the three spikes and the three judges it was chosen from, and the ones made
since to see what this matrix would miss) are defects that really happened in this code, or
that somebody made to see whether a harness would see them. Each is DATA: a file under
``trader/``, the exact text that is there, the text the defect puts in its place, and how
often. This script puts each one back, ONE AT A TIME, runs the harness against it, and holds
what the harness then says to what the row is declared to be:

    KILLED     every test the row names is red, and the FIRST thing each says that it does
               not say of the unmodified tree is the verdict the row names; the first thing
               the whole run says is of a rule that is named for the row; and what the row
               holds is NEVER said of it is said by no test. (``KILLED*``: and what the row
               is held to is not what the design's table says of it: the detail says what,
               and why.)
    SURVIVES   a row that is DECLARED a gap of the harness, with its reason, and is one:
               nothing sees it. No test is red, and no test, red or green, says anything new
               of it. It is run all the same, so that the day the harness sees it the row
               has to say so
    TRIPS      a row that is DECLARED a gap of the harness in NAMING, with its reason, and is
               one: tests are red, and no test says a rule that is named for the row. Red is
               not killed
    QUIET      a control: the unmodified tree, which is green; and a change that is no
               defect, on which no test is red and of which nothing new is said

Anything else is a row that is NOT AS DECLARED, and fails the matrix. It is printed as what
it is: NOT KILLED (a kill that survives in a test it is held in, or is red there with no
rule named, or is named there by another rule first), SEEN (a gap that is declared to be
seen by nothing, on which a test is red or of which one says something new), NAMED (a gap
in naming that a test names after all), SURVIVES (a gap in naming on which nothing is red),
REPORTED (a control of which something new is said), RED (a control on which a test is red
and names no rule), NO EVIDENCE (a run that is evidence of nothing). What "red", "says",
"new" and "first" are is defined where the seeds are.

WHAT IS RUN. For every row, THE WHOLE OF TIER 1 as the default suite runs it: the pinned
sequences, the single-step product, the chokepoint table, the exploration and the SDK bridge
(``seeds.SUITE``: five files, 532 tests when this was written). And for a row that is held
in tier 2, the scenarios of tier 2 it names, on production's own event table. (The whole of
tier 2 is an hour of CPU for one seed. A row names the scenarios it is held in: a red
scenario of a tier is a red tier.) The table says, of every row, how many tests of tier 1
are red, what each says first, and what the run says first of all, so that what a row is NOT
held to is in front of whoever reads it.

NOTHING IS APPLIED TO THE WORKING TREE, and nothing is made in it. Every run is in a copy of
the tree of its own, made for it under the temporary directory and removed after it: every
file git tracks, and every untracked one it does not ignore. The seed is applied to the copy
(every anchor is there exactly as often as the seed says, and what the edits make compiles:
else nothing is written), and the harness is run with the copy as its directory. The records
are kept outside the tree too (asked to keep them inside it, the matrix is refused). Four
things are HELD, and a run in which one of them fails is evidence of nothing:

  * THE WORKING TREE is clean before the first copy is made (``--allow-dirty`` runs on one
    that is not, as it is: for whoever is changing the harness), and it is the same tree, to
    the byte of every file, when the last run has ended. A matrix that ended writes down
    which tree that was (``run.json``, beside its records); one that did not leaves none,
    and what it recorded is not read back;
  * EVERY COPY IS THAT TREE: a digest over every file of the copy, by name and content, is
    the one that was taken of the working tree when the matrix began. (The tree is compared
    before the first run and after the last. A file that somebody edits and puts back in
    between is in the copies that were made meanwhile, and nowhere else.)
  * ``trader`` AND THE HARNESS WERE IMPORTED FROM THE COPY. The interpreter is this
    checkout's, and in it ``trader`` is an editable install: imported from anywhere but the
    copy it is the working tree's, unseeded, and every seed would "survive". The recorder
    writes down where both came from, and every module of the run that came from the working
    tree;
  * THE RUN ENDED, ran every test of the control's that it was made for, and skipped none.

WHAT THE HARNESS SAID is not read off what pytest printed. A recorder (``seeds.Recorder``,
loaded into every run as a pytest plugin) writes down, test by test, every verdict of the
specification that no finding answered for, in the order the judges said them. The records
and the log of every run are kept (``--results``), and ``--from`` judges them again: against
the rows as they are NOW, which is evidence only where a row's edits are the ones its run
was made with and its tests are among the ones that were run. WHAT A RECORD SAYS OF ITS OWN
RUN IS READ AGAIN, and not taken from what the runner wrote beside it: that the run ended,
how pytest ended, that nothing was skipped, where ``trader`` and the harness came from, what
came from the working tree. And every record is of the tree the unmodified one's is of. So
a row can be run again into the same directory (``ID --results DIR``, then ``--from DIR``),
and a directory that was run into and interrupted is not taken for one that was not.
RECORDS OF ANOTHER TREE. What is read back cannot know what changed since it was recorded.
It knows which tree the records are of (``run.json``: the tree the matrix that left them ran
on, and the rows it ran), and whether that is the tree as it stands. Where it is not, what
the records show is not shown of this tree: the rows are judged and printed all the same,
what is printed says so in its last lines, and the exit status is 1. ``--another-tree`` says
the difference is meant: it is for whoever is changing what a row is held to, and judges the
rows as they are now against what was recorded then. (It said so on standard error alone,
with status 0: a table that is pasted into a report had lost it.)

FAIL CLOSED. The exit status is 0 only if every row is what it is declared to be. It is 1 if
any row is not, if the matrix ran over its budget, or if what was read back is of another
tree than the one that stands and nobody said that is meant. And it is 2, with nothing
judged, if the matrix could not be run as it is defined: an anchor that is not in the tree
as often as its seed says (every row is checked before anything is run), a working tree that
is not clean or that changed while the matrix ran, records or copies that would be made
inside it, a harness that is not green on the unmodified tree, records that are not of a
matrix that ended.

THE BUDGET. A row is the whole of tier 1 in a process of its own: two minutes of CPU, and
two and a half to seven of wall clock on the machine this was measured on (sixteen cores,
shared, at a load average of 30 to 90). The matrix is eighty-one rows and ninety-one runs,
``--jobs`` at a time (four by default; the design sized it for eight). With fifty-two rows
and sixty-two runs it took 59, 72 and (with three jobs) 78 minutes there, and with
sixty-five rows and seventy-five runs 83: a minute and a tenth for a run, with four at a
time. ``--budget-minutes`` is what the whole of it may take (180 by default: two minutes for
a run, which is what the 150 for seventy-five runs were), and ``--timeout-minutes`` what one
run may (45): over either, the matrix fails.
The design's estimate was six to eight minutes with eight workers ("about 45 seeds x tier
1"), which is a tier 1 of a minute and a matrix of forty-five rows. Tier 1 is two minutes of
CPU now, the rows are eighty-one (every review of the matrix adds the seeds it made), and
the scenarios of tier 2 that nine rows are held in are another thirty-five minutes of runs
between them, the unmodified tree's among them. A gate of an hour and a half is no gate
before a push; where it is run (nightly, and on a change to the harness or the
specification, as the design has it) is not this script's to say.

ON A LOADED MACHINE one thing in the suite depends on the wall clock: tests of the SDK bridge
hold a conversion to REAL time (a tenth of a second, and a second; the best of twelve
attempts). With three or four suites at once at a load average of 25 to 50 they went over it
in 1 of 104 runs of tier 1, and then in 2 of 52. Such a test is red and names no rule: it
changes nothing for a row that is held to tests, it makes a declared gap SEEN and a change
that is no defect RED (status 1: neither may have a red test, and the matrix cannot know
that this one is the machine's), and under the unmodified tree it stops the matrix (status
2: nothing can be said of any seed). The log of the run says which it was. Run the row again
into the same records (``ID --results DIR``), and judge the whole (``--from DIR``).
"""
from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Optional, Sequence

ROOT = Path(__file__).resolve().parent.parent


def _seeding(root: Path = ROOT):
    """``tests/execution_model/seeds.py`` of a tree, as a module. (It imports the standard
    library and nothing else: nothing of ``trader`` is imported into this process.)"""
    tests = str(root / 'tests')
    if tests not in sys.path:
        sys.path.insert(0, tests)
    from execution_model import seeds
    return seeds


seeding = _seeding()

# What a run does not inherit: another environment's interpreter, another tier, another selection.
SCRUBBED = ('VIRTUAL_ENV', 'UV_PROJECT_ENVIRONMENT', 'UV_RUN_RECURSION_DEPTH', 'CONDA_PREFIX', 'PYTHONPATH',
            'PYTHONHOME', 'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', 'PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST',
            'PYTEST_PLUGINS', 'MMR_LOG_DIR', 'MMR_CACHE_DIR')
BUDGET_MINUTES, TIMEOUT_MINUTES, JOBS = 180.0, 45.0, 4
RUN = 'run.json'                    # in the results of a matrix that ended: the tree it ran on, left as it was
HASH_SEED = '0'
CLOCK = time.perf_counter           # what the matrix reads its own time off: how long a run took, and all of them
# What the runner writes beside the record of a run (``<label>.meta.json``): every one of these, or it is not read.
META = ('seed', 'tier', 'selection', 'edits', 'seconds', 'faults', 'copy', 'tree')


class Refused(Exception):
    """The matrix cannot be run as it is defined. Nothing is judged, and the exit status is 2."""


# ---------------------------------------------------------------------------
# The working tree: what it is, that it is clean, and that it stays what it was
# ---------------------------------------------------------------------------

def git(root: Path, *arguments: str) -> str:
    done = subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True)
    if done.returncode:
        raise Refused(f'git {" ".join(arguments)} failed in {root}: {done.stderr.strip()}')
    return done.stdout


def files_of(root: Path) -> list:
    """Every file of the tree: what git tracks, and what is untracked and not ignored (a file
    somebody is adding). Never what git ignores: the interpreter's environment, caches."""
    listed = git(root, 'ls-files', '-z', '--cached', '--others', '--exclude-standard').split('\0')
    return sorted({name for name in listed if name and (root / name).is_file()})


def dirt(root: Path) -> str:
    """What ``git status`` says is not committed: '' of a clean tree."""
    return git(root, 'status', '--porcelain').strip('\n')


def contents(root: Path, files: Sequence[str]) -> str:
    """A SHA-256 over files under ``root``, by name and by content: of the working tree, and of
    a copy of it, which has the same one or is not a copy of it."""
    digest = hashlib.sha256()
    for name in files:
        digest.update(b'\0' + name.encode() + b'\0' + hashlib.sha256((root / name).read_bytes()).digest())
    return digest.hexdigest()


def fingerprint(root: Path) -> str:
    """A SHA-256 over what is not committed and over every file of the tree, by name and by
    content: the same before and after, the tree is the same tree."""
    return hashlib.sha256(f'{dirt(root)}\0{contents(root, files_of(root))}'.encode()).hexdigest()


def copy_of(root: Path, to: Path, files: Sequence[str]) -> None:
    """The files of the tree, copied under ``to`` (which is nowhere under the tree)."""
    if root.resolve() in (to.resolve(), *to.resolve().parents):
        raise Refused(f'{to} is inside the tree it is to be a copy of')
    for name in files:
        target = to / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / name, target)


def seeded(seed, copy: Path) -> list:
    """Apply a seed to a copy: every anchor is there exactly as often as the seed says, and what
    the edits make of a Python file compiles. The files that were written. (``seeds.Mismatch``
    and ``SyntaxError`` are raised before anything is written.)"""
    made = seeding.patched(seed, lambda name: (copy / name).read_text())
    for name, text in made.items():
        if name.endswith('.py'):
            compile(text, name, 'exec')
    for name, text in made.items():
        (copy / name).write_text(text)
    return sorted(made)


def anchors(seeds: Sequence, root: Path) -> list:
    """What is wrong with the seeds as they stand against the tree: [] if every one applies."""
    wrong = []
    for seed in seeds:
        try:
            for name, text in seeding.patched(seed, lambda name: (root / name).read_text()).items():
                if name.endswith('.py'):
                    compile(text, name, 'exec')
        except (seeding.Mismatch, SyntaxError, OSError) as error:
            wrong.append(f'{seed.id}: {type(error).__name__}: {error}')
    return wrong


# ---------------------------------------------------------------------------
# One run: a seed, a tier, a copy of the tree
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Leg:
    """One run of the harness: against one seed, in one tier."""
    seed: str
    tier: int
    selection: tuple                # what pytest is asked for: the files of tier 1, or tests of tier 2

    @property
    def label(self) -> str:
        return f'{self.seed}.t{self.tier}'


@dataclasses.dataclass(frozen=True)
class Ran:
    """What a run came to: what its recorder wrote, and what the runner itself has against it."""
    leg: Leg
    run: object                     # seeds.Run
    seconds: float = 0.0
    faults: tuple = ()              # why this run is no evidence of anything; () of a run that is
    tree: str = ''                  # the tree its copy was a copy of: ``contents`` of the working tree, then


def legs_of(chosen: Sequence) -> list:
    """The runs the rows ask for: the whole of tier 1 for each, and for a row that names tests
    of tier 2, those. The unmodified control runs everything any row runs."""
    second = {seed.id: seeding.tests_of(seed, 2) for seed in chosen}
    union = tuple(sorted({test for tests in second.values() for test in tests}))
    legs = []
    for seed in chosen:
        legs.append(Leg(seed.id, 1, tuple(seeding.SUITE)))
        tests = union if seed.id == seeding.UNMODIFIED else second[seed.id]
        if tests:
            legs.append(Leg(seed.id, 2, tuple(tests)))
    return legs


def command(leg: Leg) -> list:
    return [sys.executable, '-m', 'pytest', *leg.selection, '-q', '-p', 'no:cacheprovider', '--timeout=900',
            '-p', 'execution_model.seeds', '-W', 'ignore', '--tb=short', '-rfE']


def environment(leg: Leg, copy: Path, record: Path, root: Path, hash_seed: str) -> dict:
    kept = {name: value for name, value in os.environ.items() if name not in SCRUBBED}
    return {**kept, 'PYTHONPATH': os.pathsep.join([str(copy / 'tests'), str(copy)]), 'PYTHONHASHSEED': hash_seed,
            'MMR_EXEC_MODEL_TIER': str(leg.tier), seeding.RECORD: str(record), seeding.ORIGIN: str(root),
            'MMR_LOG_DIR': str(copy / '.kill-matrix-logs'), 'PYTHONDONTWRITEBYTECODE': '1'}


def faults_of(run, copy: Path, timed_out: bool = False) -> list:
    """Why a run is no evidence of anything, read off its RECORD: it did not end, pytest did not
    run its tests to their end, a test was skipped, or ``trader`` or the harness (or anything
    else) was imported from the working tree and not from the copy. ``copy``: where the copy
    of the tree was that the run was made in (it need not be there any more)."""
    faults = []
    if timed_out:
        faults.append('it was still running at its time limit, and was killed')
    if run.exitstatus is None:
        faults.append('it did not end: its record has no last line')
    elif run.exitstatus not in (0, 1):
        faults.append(f'pytest ended with status {run.exitstatus}: it did not run its tests to their end')
    inside = str(copy.resolve()) + os.sep
    for what, where in (('trader', run.trader), ('the harness', run.harness)):
        if not where.startswith(inside):
            faults.append(f'{what} was imported from {where or "nowhere"}, and not from the copy')
    if run.foreign:
        faults.append(f'imported from the working tree: {", ".join(run.foreign[:6])}')
    if run.faults:
        faults.append(f'the recorder failed {len(run.faults)} times: {run.faults[0]}')
    skipped = [name for name, test in run.tests.items() if test.outcome == 'skipped']
    if skipped:
        faults.append(f'{len(skipped)} tests were skipped: {skipped[:3]}')
    return faults


def run(leg: Leg, seed, root: Path, files: Sequence[str], tree: str, results: Path, work: Path, hash_seed: str,
        timeout: float, keep: bool = False) -> Ran:
    """One run, in a copy of its own. ``tree``: ``contents`` of the working tree when the matrix
    began, which the copy has to have. Whatever goes wrong with it is a fault of the run."""
    began = CLOCK()
    record, meta = results / f'{leg.label}.jsonl', results / f'{leg.label}.meta.json'
    for stale in (record, meta):    # what an earlier run of this leg left is not this run's, however this one ends
        stale.unlink(missing_ok=True)
    copy, timed_out = Path(tempfile.mkdtemp(prefix='tree-', dir=work)).resolve(), False
    try:
        copy_of(root, copy, files)
        if contents(copy, files) != tree:
            raise Refused('its copy is not the tree the matrix began on: the working tree changed while it was copied')
        written = seeded(seed, copy)
        with open(results / f'{leg.label}.log', 'w') as log:
            log.write(f'# {leg.label}: {seed.what}\n# seeded: {written}\n# {" ".join(command(leg))}\n\n')
            log.flush()
            try:
                subprocess.run(command(leg), cwd=copy, env=environment(leg, copy, record, root, hash_seed),
                               stdout=log, stderr=subprocess.STDOUT, timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
        found = seeding.load(record.read_text() if record.exists() else '')
        faults = faults_of(found, copy, timed_out)
    except Exception as error:      # noqa: BLE001 - whatever it is, this run is no evidence, and says why
        found, faults = seeding.load(''), [f'{type(error).__name__}: {error}']
    finally:
        if not keep:
            shutil.rmtree(copy, ignore_errors=True)
    ran = Ran(leg, found, round(CLOCK() - began, 1), tuple(faults), tree)
    meta.write_text(json.dumps(
        {'seed': leg.seed, 'tier': leg.tier, 'selection': list(leg.selection), 'edits': seeding.identity(seed),
         'seconds': ran.seconds, 'faults': list(ran.faults), 'copy': str(copy), 'tree': tree}, indent=1))
    return ran


def recorded(leg: Leg, seed, results: Path) -> Ran:
    """A run as an earlier matrix left it in ``results``. A record is evidence of a row only if
    it was made with the EDITS the row has now, for the tests the row asks for now; and only
    if the record ITSELF says what a run has to say (``faults_of``, read again: what the
    runner wrote beside it then is not taken for it)."""
    record, meta = results / f'{leg.label}.jsonl', results / f'{leg.label}.meta.json'
    if not (record.exists() and meta.exists()):
        return Ran(leg, seeding.load(''), 0.0, (f'{results} has no record of {leg.label}',))
    try:
        kept = json.loads(meta.read_text())
        absent = [key for key in META if key not in kept]
        if absent:
            raise KeyError(f'it does not say {", ".join(absent)}')
        faults = [str(fault) for fault in kept['faults']]
        copy, selection = Path(kept['copy']), set(kept['selection'])
        seconds, tree = float(kept['seconds']), str(kept['tree'])
        found = seeding.load(record.read_text())
    except (OSError, ValueError, KeyError, TypeError) as error:
        return Ran(leg, seeding.load(''), 0.0, (f'what the runner wrote beside the record of {leg.label} cannot be '
                                                f'read: {type(error).__name__}: {error}',))
    faults += [fault for fault in faults_of(found, copy) if fault not in faults]
    if (kept['seed'], kept['tier']) != (leg.seed, leg.tier):
        faults.append(f'it is the record of another run: of {kept["seed"]}, in tier {kept["tier"]}')
    if kept['edits'] != seeding.identity(seed):
        faults.append('it was made with other edits than this row has now')
    if not set(leg.selection) <= selection:
        faults.append('it was not run for every test this row asks for now')
    return Ran(leg, found, seconds, tuple(faults), tree)


# ---------------------------------------------------------------------------
# The matrix
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Row:
    seed: object                    # seeds.Seed
    outcome: object                 # seeds.Outcome
    red: int                        # tests of tier 1 that are red on the seeded tree and are not on the unmodified one
    first: tuple                    # ((rule/clause or '', how many of them say it first), ...)
    seconds: float
    said: str = ''                  # the first thing the run of tier 1 says that is new; of tier 2: '... (2)'; or ''


def judged(chosen: Sequence, ran: dict) -> list:
    """Every row, held to what it is declared to be. ``ran``: (seed id, tier) -> Ran."""
    control = {tier: each.run for (name, tier), each in ran.items() if name == seeding.UNMODIFIED}
    trees = [each.tree for (name, tier), each in sorted(ran.items(), key=lambda item: item[0][1])
             if name == seeding.UNMODIFIED]
    rows = []
    for seed in chosen:
        mine = {tier: each for (name, tier), each in ran.items() if name == seed.id}
        faults = [f'tier {tier}: {fault}' for tier, each in sorted(mine.items()) for fault in each.faults]
        # Every run is of ONE tree: the one the unmodified tree's first run is of.
        apart = [f'tier {tier}: it was run on another tree than the unmodified one was'
                 for tier, each in sorted(mine.items()) if trees and each.tree != trees[0]]
        # Every test of the control's that the run was made for is a test the run ran. (In tier 2 the control runs
        # what every row names there, and a row its own: what a row is not run for is not missing from it.)
        absent = {tier: set(seeding.selected(control[tier], each.leg.selection)) - set(each.run.tests)
                  for tier, each in sorted(mine.items()) if tier in control and seed.id != seeding.UNMODIFIED}
        missing = [f'tier {tier}: {len(tests)} tests of the control did not run' for tier, tests in absent.items()
                   if tests]
        if faults or apart or missing:
            outcome = seeding.Outcome('NO EVIDENCE', False, tuple(faults + apart + missing))
        else:
            outcome = seeding.verdict(seed, control, {tier: each.run for tier, each in mine.items()})
        found = seeding.reds(control[1], mine[1].run) if 1 in mine and 1 in control else []
        first = Counter(each.first.kind if each.first is not None else '' for each in found)
        said = ''
        for tier in sorted(tier for tier in mine if tier in control):
            named = seeding.first_said(control[tier], mine[tier].run)
            if named is not None:
                said = named.first.kind + ('' if tier == 1 else f' ({tier})')
                break
        rows.append(Row(seed, outcome, len(found), tuple(sorted(first.items(), key=lambda item: (-item[1], item[0]))),
                        sum(each.seconds for each in mine.values()), said))
    return rows


def clip(text: str, width: int) -> str:
    return text if len(text) <= width else text[:width - 1] + '~'


def tiers_of(seed) -> str:
    """The tiers that are named for a row, in short: '1', '2', '1+2'; 'exec' (the executor's); '-' (none is).
    What a tier is asked in is said in brackets ("1 (pinned, two instruments), 2"), and is no tier."""
    named = [each.strip() for each in re.sub(r'\([^)]*\)', '', seed.tier).split(',') if each.strip()]
    if named and all(each in ('1', '2') for each in named):
        return '+'.join(named)
    return 'exec' if 'executor' in seed.tier else '-'


def held_in(seed) -> str:
    """The tiers a row is held in, in short: '1', '2', '1+2'; '-' of a row that is held to no test."""
    return '+'.join(str(tier) for tier in sorted({expect.tier for expect in seed.expect})) or '-'


def status_of(row: Row) -> str:
    """What the matrix says of a row, with its mark: ``*`` of a row that is as declared, and declared to be held
    to something else than the design's table says."""
    return row.outcome.status + ('*' if row.seed.differs and row.outcome.ok else '')


def table(rows: Sequence[Row]) -> str:
    """One line a row: the seed; the tier and the rule that are named for it (by the design's
    table, or by the row itself where the table has none); the tiers the row is held in and
    the verdicts it is held to hearing first there; how many tests of tier 1 are red on the
    seeded tree; the first thing the run says that is new (of tier 1; '(2)': of tier 2, where
    tier 1 says nothing); what the red tests of tier 1 say first, each for itself; and what
    the matrix says of the row. A row that is not what it is declared to be is marked, and so
    is one that is held to something else than the design's table says (``*``: the detail
    says what, and why)."""
    lines = [f'{"seed":<10} {"tier":<4} {"named for it":<28} {"in":<3} {"held to, first":<32} {"red":>4}  '
             f'{"says first":<21} {"what the red tests of tier 1 say first":<46} status',
             f'{"-" * 10} {"-" * 4} {"-" * 28} {"-" * 3} {"-" * 32} {"-" * 4}  {"-" * 21} {"-" * 46} {"-" * 10}']
    for row in rows:
        seed = row.seed
        held = ', '.join(dict.fromkeys(expect.first for expect in seed.expect)) or '-'
        first = ', '.join(f'{kind or "no rule"} x{count}' for kind, count in row.first) or '-'
        mark = '' if row.outcome.ok else '   <== NOT AS DECLARED'
        named = seed.rule or f'(as {seed.of})'
        lines.append(f'{seed.id:<10} {tiers_of(seed):<4} {clip(named, 28):<28} {held_in(seed):<3} '
                     f'{clip(held, 32):<32} {row.red:>4}  {clip(row.said or "-", 21):<21} {clip(first, 46):<46} '
                     f'{status_of(row)}{mark}')
    return '\n'.join(lines)


def wrapped(label: str, text: str) -> str:
    """A note of a row, for a person: within 118 columns, under its label."""
    return textwrap.fill(f'{label}: {text}', 118, initial_indent='    ', subsequent_indent='      ')


def detail(rows: Sequence[Row], every_row: bool = False) -> str:
    """What is said of each row that is not as it is declared, or that is held to something else
    than the design's table says, or that is a gap (or, with ``every_row``, of every row)."""
    blocks = []
    for row in rows:
        seed = row.seed
        if row.outcome.ok and not (every_row or seed.differs or seed.gap):
            continue
        tier = f'tier {seed.tier}' if seed.tier[:1].isdigit() else seed.tier or 'no tier'
        whose = 'named for it' if seed.since else 'the design'
        lines = [f'{seed.id}: {seed.what}',
                 wrapped(whose, f'{tier}; {seed.rule}' if seed.rule else
                         f'no row of its own: another seed of {seed.of}')]
        lines += [wrapped(label, text) for label, text in (('not a row of the design\'s table', seed.since),
                                                           ('* held to something else', seed.differs),
                                                           ('a gap of the harness', seed.gap)) if text]
        lines.append(f'    {status_of(row)}{"" if row.outcome.ok else "   <== NOT AS DECLARED"}')
        lines += [f'      {line}' for line in row.outcome.said]
        blocks.append('\n'.join(lines))
    return '\n\n'.join(blocks)


def probed(chosen: Sequence, ran: dict, tier: int) -> str:
    """What a probe found, for a person: of each row, the tests that are red on the seeded tree
    and what each says first that it does not say of the unmodified one. Nothing is judged."""
    control = ran[(seeding.UNMODIFIED, tier)]
    lines = []
    for seed in chosen:
        if seed.id == seeding.UNMODIFIED:
            continue
        each = ran[(seed.id, tier)]
        found = seeding.reds(control.run, each.run)
        lines.append(f'{seed.id}: {len(found)} of {len(each.run.tests)} tests are red'
                     + (f'  (NO EVIDENCE: {"; ".join(each.faults)})' if each.faults else ''))
        for red in found:
            then = sorted({said.kind for said in red.new[1:]} - {red.first.kind}) if red.new else []
            first = (f'{red.first.kind} (of {red.first.step}'
                     + (f'; the shape of {red.first.shape}, which has no room left' if red.first.shape else '') + ')'
                     + (f', then {", ".join(then)}' if then else '')) if red.new else 'nothing new: no rule names it'
            lines.append(f'    {red.test}\n        {first}')
    return '\n'.join(lines)


def main(arguments: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='The kill matrix of the execution model: every seeded defect, in '
                                                 'a copy of the tree, against the harness.')
    parser.add_argument('seeds', nargs='*', help='the rows to run (all of them by default); the unmodified control '
                                                 'always runs')
    parser.add_argument('--list', action='store_true', help='print the rows and run nothing')
    parser.add_argument('--jobs', type=int, default=JOBS, help=f'runs at a time (default {JOBS})')
    parser.add_argument('--results', help='where the records and the logs of the runs are kept (default: a new '
                                          'directory under the temporary one)')
    parser.add_argument('--from', dest='again', metavar='DIR', help='run nothing: judge what an earlier matrix '
                                                                    'recorded in DIR')
    parser.add_argument('--another-tree', action='store_true', help='with --from: the records are of another tree '
                        'than the one that stands, and that is meant (without it, such records fail the matrix)')
    parser.add_argument('--probe', nargs='+', metavar='TEST', help='run only these tests (files or node ids) against '
                        'the rows named, and print what each says that is new. For finding where a seed shows: '
                        'nothing is judged')
    parser.add_argument('--tier', type=int, default=1, choices=(1, 2, 3), help='the tier a probe is run in (default 1)')
    parser.add_argument('--budget-minutes', type=float, default=BUDGET_MINUTES,
                        help=f'what the whole matrix may take (default {BUDGET_MINUTES:g}): over it, the matrix fails')
    parser.add_argument('--timeout-minutes', type=float, default=TIMEOUT_MINUTES,
                        help=f'what one run may take (default {TIMEOUT_MINUTES:g}): over it, the run is no evidence')
    parser.add_argument('--hash-seed', default=HASH_SEED, help=f'PYTHONHASHSEED of every run (default {HASH_SEED})')
    parser.add_argument('--allow-dirty', action='store_true', help='run on a working tree that is not clean, as it '
                                                                   'is (it still has to be the same tree afterwards)')
    parser.add_argument('--keep', action='store_true', help='keep the copies of the tree')
    parser.add_argument('--detail', action='store_true', help='say of every row what it was held to, not only of a '
                                                              'row that is not as declared')
    asked = parser.parse_args(arguments)
    try:
        return matrix(asked)
    except Refused as refused:
        print(f'THE MATRIX WAS NOT RUN: {refused}', file=sys.stderr)
        return 2


def everything(legs: Sequence[Leg], chosen: Sequence, asked, results: Optional[Path]) -> tuple:
    """Run the legs, ``asked.jobs`` at a time, each in a copy of its own: ((seed id, tier) -> Ran,
    and where the records are: ``results``, or a new directory under the temporary one). The
    working tree is clean before (or ``--allow-dirty``), every copy is the tree as it was
    then, and it is the same tree after."""
    wrong = anchors(chosen, ROOT)
    if wrong:
        raise Refused('a seed does not apply to the tree as it is (the code it re-breaks has changed: look at the '
                      'seed again, do not loosen its anchor):\n  ' + '\n  '.join(wrong))
    dirty = dirt(ROOT)
    if dirty and not asked.allow_dirty:
        raise Refused(f'the working tree is not clean (commit, or say --allow-dirty):\n{dirty}')
    # Nothing the matrix makes is made in the tree: not its records, not its copies. (A record written into the tree
    # is a file of the tree that was not there before: the matrix would run for an hour, and refuse itself.)
    inside = [f'{what} ({where})' for what, where in (('where the records are to be kept', results),
                                                     ('the temporary directory, where the copies are made',
                                                      Path(tempfile.gettempdir())))
              if where is not None and ROOT.resolve() in (where.resolve(), *where.resolve().parents)]
    if inside:
        raise Refused(f'nothing of the matrix is made inside the working tree, and this is inside it: '
                      f'{"; ".join(inside)}')
    before, files = fingerprint(ROOT), files_of(ROOT)
    tree = contents(ROOT, files)                        # what every copy has to be
    # Nothing has been made up to here: a matrix that is refused leaves nothing behind it.
    results = Path(tempfile.mkdtemp(prefix='mmr-kill-matrix-results-')) if results is None else results
    results.mkdir(parents=True, exist_ok=True)
    (results / RUN).unlink(missing_ok=True)             # of a matrix that ENDED: this one has not
    work = Path(tempfile.mkdtemp(prefix='mmr-kill-matrix-'))
    print(f'{len(chosen)} rows, {len(legs)} runs, {asked.jobs} at a time; records and logs in {results}',
          file=sys.stderr, flush=True)
    began, ran, broken = CLOCK(), {}, threading.Event()
    by_id = {seed.id: seed for seed in chosen}

    def one(leg: Leg) -> Ran:
        if broken.is_set():
            return Ran(leg, seeding.load(''), 0.0, ('not run: the harness is not green on the unmodified tree',), tree)
        each = run(leg, by_id[leg.seed], ROOT, files, tree, results, work, asked.hash_seed,
                   asked.timeout_minutes * 60.0, asked.keep)
        if leg.seed == seeding.UNMODIFIED and (each.faults or any(test.red for test in each.run.tests.values())):
            broken.set()                                # nothing can be said of any seed: what is queued is not run
        return each
    try:
        with concurrent.futures.ThreadPoolExecutor(max(1, asked.jobs)) as pool:
            for each in pool.map(one, legs):
                ran[(each.leg.seed, each.leg.tier)] = each
                red = sum(test.red for test in each.run.tests.values())
                print(f'  {each.leg.label:<14} {each.seconds:>7.1f}s  {len(each.run.tests):>4} tests, {red:>3} red'
                      f'{"  NO EVIDENCE: " + "; ".join(each.faults) if each.faults else ""}'
                      f'  [{(CLOCK() - began) / 60.0:5.1f} min]', file=sys.stderr, flush=True)
    finally:
        if not asked.keep:
            shutil.rmtree(work, ignore_errors=True)
    if fingerprint(ROOT) != before:                     # (what is not committed is in it, and every file's every byte)
        raise Refused(f'THE WORKING TREE CHANGED while the matrix ran: nothing it found is evidence.\n{dirt(ROOT)}')
    print('the working tree is clean, and is the tree it was' if not dirty else
          'the working tree is the tree it was (it was not clean: --allow-dirty)', file=sys.stderr, flush=True)
    (results / RUN).write_text(json.dumps(
        {'tree': before, 'clean': not dirty, 'jobs': asked.jobs, 'hash_seed': asked.hash_seed,
         'minutes': round((CLOCK() - began) / 60.0, 1), 'python': sys.version.split()[0],
         'rows': [seed.id for seed in chosen], 'runs': [leg.label for leg in legs]}, indent=1))
    return ran, results


def taken(results: Path) -> tuple:
    """What is on record of the matrix the records were last run into by: (in words: the rows it
    ran, the tree it ran on, clean or not; and whether that tree is the tree as it stands).
    Records that no matrix that ENDED left are not read back: its tree is not known to have
    been left as it was."""
    try:
        kept = json.loads((results / RUN).read_text())
        # (Which rows it ran is said for a person. What a runner before this one left does not say, and is read:
        # that the matrix ended, and on which tree, is what is asked of it.)
        rows = [str(name) for name in kept['rows']] if 'rows' in kept else None
        ran = (f'of {len(rows)} rows ({" ".join(rows[:6])}{" ..." if len(rows) > 6 else ""})' if rows is not None
               else 'whose rows are not on record')
        told = (f'the records were last run into by a matrix {ran} that took {kept["minutes"]} minutes with '
                f'{kept["jobs"]} jobs, on a working tree that was {"clean" if kept["clean"] else "NOT clean"} and '
                f'was left as it was')
        tree = str(kept['tree'])
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise Refused(f'{results} has no record of a matrix that ended ({RUN}: {type(error).__name__}: {error}): '
                      f'what is in it is not known to be of a tree that was left as it was, and is not read '
                      f'back') from None
    try:
        stands = fingerprint(ROOT) == tree
        same = 'the tree as it stands' if stands else 'ANOTHER tree than the one that stands'
    except Refused:
        stands, same = False, 'a tree that cannot be compared with this one'
    return f'{told}: {same} ({tree[:16]})', stands


def green(ran: dict, results: Path) -> None:
    """The harness is green on the unmodified tree, in every tier that was run, or nothing can be
    said of any seed."""
    for (name, tier), each in sorted(ran.items(), key=lambda item: item[0][1]):
        if name != seeding.UNMODIFIED:
            continue
        red = [test for test, found in each.run.tests.items() if found.red]
        if each.faults or red or not each.run.tests:
            why = '; '.join(each.faults) or (f'{len(red)} tests are red: {red[:5]}' if red else 'it ran no test at all')
            raise Refused(f'the harness is not green on the unmodified tree in tier {tier}, so nothing can be said '
                          f'of any seed: {why} (see {results}/{each.leg.label}.log)')


def matrix(asked) -> int:
    unknown = [name for name in asked.seeds if name not in seeding.SEEDS]
    if unknown:
        raise Refused(f'no seed is called {unknown}: {" ".join(seeding.SEEDS)}')
    names = [name for name in seeding.SEEDS if not asked.seeds or name in asked.seeds or name == seeding.UNMODIFIED]
    chosen = [seeding.SEEDS[name] for name in names]
    if asked.list:
        for seed in chosen:             # the seed, its kind, what is named for it, the tiers it is held in, what it is
            named = clip(seed.rule or f'(as {seed.of})', 46)
            print(f'{seed.id:<10} {seed.kind:<8} {tiers_of(seed):<4} {named:<46} {held_in(seed):<3} {seed.what}')
        return 0
    began = CLOCK()
    # Where the records are: where the caller says, or (of a matrix that is run) a new directory under the
    # temporary one, which is made when the first run is about to be, and not before.
    results = Path(asked.again or asked.results) if asked.again or asked.results else None
    if asked.probe:
        if asked.again:
            raise Refused('a probe is run, and is not read back: --probe and --from are not asked for together')
        legs = [Leg(seed.id, asked.tier, tuple(asked.probe)) for seed in chosen]
        ran, results = everything(legs, chosen, asked, results)
        green(ran, results)
        print(probed(chosen, ran, asked.tier))
        return 0
    legs = legs_of(chosen)
    of_this_tree = True
    if asked.again:
        told, of_this_tree = taken(results)
        print(told, file=sys.stderr)
        by_id = {seed.id: seed for seed in chosen}
        ran = {(leg.seed, leg.tier): recorded(leg, by_id[leg.seed], results) for leg in legs}
    else:
        ran, results = everything(legs, chosen, asked, results)
    green(ran, results)
    rows = judged(chosen, ran)
    minutes = (CLOCK() - began) / 60.0
    over = not asked.again and minutes > asked.budget_minutes
    stale = not of_this_tree and not asked.another_tree
    wrong = [row for row in rows if not row.outcome.ok]
    tally = Counter(row.outcome.status for row in rows)
    starred = [row.seed.id for row in rows if row.outcome.ok and row.seed.differs]
    print(table(rows))
    said = detail(rows, asked.detail)
    if said:
        print('\n' + said)
    print(f'\n{len(rows)} rows: ' + ', '.join(f'{count} {status}' for status, count in sorted(tally.items()))
          + (f' ({len(starred)} of them held to something else than the design\'s table says, *: '
             f'{" ".join(starred)})' if starred else '')
          + ('' if asked.again else f'; {minutes:.1f} minutes with {asked.jobs} jobs (the budget is '
                                    f'{asked.budget_minutes:g})') + f'; records and logs in {results}')
    if over:
        print(f'OVER BUDGET: {minutes:.1f} minutes, where {asked.budget_minutes:g} is what the matrix may take')
    if wrong:
        print(f'{len(wrong)} ROWS ARE NOT AS DECLARED: {" ".join(row.seed.id for row in wrong)}')
    if not of_this_tree:                                # said where the table is, and not on standard error alone
        print('THE RECORDS ARE OF ANOTHER TREE THAN THE ONE THAT STANDS: what is shown above is shown of the tree '
              'they were made on, and not of this one'
              + (' (--another-tree: that is meant).' if asked.another_tree else
                 '. The matrix fails; say --another-tree where the difference is meant.'))
    if not asked.again:                                 # what is only read back is left as it was found
        (results / 'matrix.txt').write_text(table(rows) + '\n\n' + detail(rows, True) + '\n')
    return 1 if wrong or over or stale else 0


if __name__ == '__main__':
    sys.exit(main())
