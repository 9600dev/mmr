"""The tally of a run of the execution model, and the one command that runs a tier
(``tests/execution_model/tally.py``, ``scripts/run_execution_model.sh``, and the manual-stage
hook of ``.pre-commit-config.yaml``).

A tier of the model runs in several processes, and the sentence "it was green" is only as good
as what holds those processes to the run that was asked for. What these tests hold:

* WHAT A TIER IS. The files of a tier are the default suite's five and, in tier 3, the
  soak's; a file whose items the catalogue shares out is given to every process and any
  other to exactly one; and a test file of the model that reads the tier is either run by a
  tier or says why not. That last one is the wiring: a file that somebody adds and no command
  runs is the failure this repository keeps finding (a cron job in no schedule, a spec file in
  no mutation oracle), and it is silent.
* THE RECORDER counts what the harness counts. Loaded into a real run of real tests it writes
  down, for a scenario of the exploration, exactly the judgments, the order frames and the
  verdicts a finding answered for that are on record for that scenario; for a pinned finding,
  the verdict it is pinned to, standing; and with no file named for it, nothing at all.
* WHEN A RUN IS EVIDENCE. ``merge`` on hand-made parts: a green run is green; a test that did
  not end green makes it red, and is named with the first thing it said; and each way a run
  can be evidence of nothing (a part that is missing or cut short, a test nobody ran, a
  recorder that faulted, another tree's code) is found, one case each. The digest is of what
  was run and how it ended, and of nothing else.
* THE COMMAND, run for real on a part of tier 1 in two processes: it collects whole, shares
  out, writes the tally where it says, says it is a part, and ends 0; what it refuses, it
  refuses with status 2 and before anything is written; and its second command is the kill
  matrix's own.
* THE HOOK is there, is manual-stage only, and runs that command.

And, since the review of 2026-12-12 (each of these was a rule of the command or of the
recorder that a wrong version got past every test here):

* THE BARE COMMAND IS TIER 2: run with no tier named, the run's tally is tier 2's.
* A RUN IS OF THE TREE IT IS STARTED IN: a real run in a tree whose ``trader`` is another
  tree's ends 2, and says whose it was.
* HOW A TEST ENDED is read off a REAL run of one test of every way of ending: a skip of any
  kind, a test that is never run, a test that stops itself, a pass where a failure is
  expected, an error in a setup or a teardown. None of them is green, whatever pytest calls
  it and whatever pytest's own status is; and a verdict beyond a finding's ceiling is counted.
* THE TWO READINGS OF A PROCESS AGREE, or the run is evidence of nothing: pytest's own status
  against the tests the recorder wrote down as failed, and the status the process ended with
  against pytest's.
* THE PROCESSES OF A TIER HAVE A HOME OF THEIR OWN: nothing is made, read or written under
  the caller's.
* THE HOOK RUNS as the document tells somebody to run it, on a clean tree, and what
  pre-commit does with unstaged changes in each form of the command is what the document says.

And, since the review of 2026-12-13 (again each was something a wrong version got past):

* WHAT STOOD IN A TEST is held in its order and in its counts, on real runs in which more
  than one verdict stands: the FIRST that stood (what a red test is named by), each as often
  as it stood, and every one beyond a ceiling where ONE step says several. (Every real run
  the recorder had been held on had one verdict standing in it, once.)
* THE STATUSES OF THE COMMAND are what it says they are. 1 is a tally that says RED and
  nothing else: asked to write where it cannot, the command refuses with 2 before anything
  is started; a tally that cannot be copied where it was asked for ends a green run with 2;
  a command of its own that fails ends it with 2, whatever status the shell had in hand;
  interrupted, it stops its processes and ends with 130 in whatever it was doing (it writes
  no tally, unless it was already writing one); a pipe that is closed under it ends it with
  2 and leaves nothing running; and it ends with what the tally that was written says, not
  with what the program that wrote it ended with.
* THE WIRING is read off the syntax tree: a test file that reads the tier is known for one
  however it spells it, and one that is added and wired to nothing is found.
* A TIER THAT IS NO EVIDENCE AS IT IS COLLECTED IS NOT RUN, and a process is held to the tier
  the harness's catalogue makes of it and to the event table of the whole collection.
* A TALLY CARRIES a digest of what was SAID beside the digest of the run, and says of a test
  that was not run to its end why it was not.
"""
from __future__ import annotations

import ast
import dataclasses
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import pytest
import yaml

from execution_model import seeds, tally
from execution_model.tally import Entry, Part, Refused, merge, plan, status_of

REPOSITORY = Path(__file__).resolve().parents[1]
RUNNER = REPOSITORY / 'scripts' / 'run_execution_model.sh'
RECORD = REPOSITORY / 'tests' / 'execution_model' / 'expected_counts.json'

pytestmark = pytest.mark.timeout(300)

# What a child process of these tests does not inherit (the runner scrubs the same itself: these are for the
# children that are started here directly).
SCRUBBED = ('MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', tally.PART, 'PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST',
            'PYTHONHASHSEED', seeds.RECORD, seeds.ORIGIN)


def environment(**more) -> dict:
    kept = {name: value for name, value in os.environ.items() if name not in SCRUBBED}
    return {**kept, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]), **more}


def stopped(process: subprocess.Popen) -> None:
    """Stop a command that was started in a session of its own, and every process it started:
    a run that a test gives up on must not go on running under it."""
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def runner(*arguments, cwd: Path = REPOSITORY, **more) -> subprocess.CompletedProcess:
    """The command, as somebody types it: with this interpreter as the checkout's own. It is
    started in a session of its own, so that where a test gives up on it (it took too long)
    the processes it started are stopped with it."""
    process = subprocess.Popen([str(RUNNER), *arguments], cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True, env=environment(**{'MMR_PY': sys.executable, **more}),
                               start_new_session=True)
    try:
        out, err = process.communicate(timeout=280)
    except BaseException:
        stopped(process)
        process.communicate()
        raise
    return subprocess.CompletedProcess(process.args, process.returncode, out, err)


# ---------------------------------------------------------------------------
# What a tier is, and how it is shared out
# ---------------------------------------------------------------------------

EXPLORE, PRODUCT, TABLE, PATH, BRIDGE, SOAK = (seeds.EXPLORE, seeds.PRODUCT, seeds.TABLE, seeds.PATH, seeds.BRIDGE,
                                               tally.SOAK)


def test_a_tier_is_the_default_suites_five_files_and_tier_3_the_soaks_as_well():
    """One definition of what tier 1 is made of, and it is the kill matrix's (``seeds.SUITE``): a
    tier that the gate runs and a tier that every seed is run against are the same five files.
    (No tier is "the nightly one": nothing runs any of them on a schedule, and this module and
    the command say so.)"""
    said = (REPOSITORY / 'tests' / 'execution_model' / 'tally.py').read_text() + RUNNER.read_text()
    assert 'nightly' not in said and 'Nothing runs any tier on a schedule' in ' '.join(said.split())
    assert tally.files_of(1) == tally.files_of(2) == seeds.SUITE == (PATH, PRODUCT, TABLE, EXPLORE, BRIDGE)
    assert tally.files_of(3) == seeds.SUITE + (SOAK,)
    assert all((REPOSITORY / name).is_file() for name in tally.files_of(3))
    for not_a_tier in (0, 4, '2'):
        with pytest.raises(Refused, match='a tier is one of'):
            tally.files_of(not_a_tier)


@pytest.mark.parametrize('tier', tally.TIERS)
@pytest.mark.parametrize('shards', range(1, tally.MOST + 1))
def test_a_file_that_shares_its_items_out_is_given_to_every_process_and_any_other_to_one(tier, shards):
    files = tally.files_of(tier)
    planned = plan(files, shards)
    assert len(planned) == shards
    shared = {name for name in files if tally.shares_out((REPOSITORY / name).read_text())}
    assert shared == {PRODUCT, TABLE, EXPLORE} | ({SOAK} if tier >= 3 else set())
    for name in files:
        holders = [index for index, given in enumerate(planned) if name in given]
        assert len(holders) == (shards if name in shared else 1), (name, holders)
    assert {name for given in planned for name in given} == set(files)
    assert all(len(set(given)) == len(given) for given in planned)
    # The files a process has to itself come first, and the two that share nothing out are not one process's
    # where there are two processes to give them to.
    assert planned[0][0] == PATH and (planned[1][0] == BRIDGE if shards > 1 else planned[0][1] == BRIDGE)


def test_a_plan_is_refused_for_more_processes_than_the_machine_is_shared_for_and_for_no_files():
    for shards in (0, tally.MOST + 1, -1):
        with pytest.raises(Refused, match='1 to 4 processes'):
            plan(tally.files_of(2), shards)
    with pytest.raises(Refused, match='each once'):
        plan((), 2)
    with pytest.raises(Refused, match='each once'):
        plan((PATH, PATH), 2)
    with pytest.raises(Refused, match='no test files of the model'):
        tally.chosen(2, ['tests/test_sdk.py'])
    assert tally.chosen(2, [PATH]) == (PATH,) and tally.chosen(3) == tally.files_of(3)


def test_every_test_file_of_the_model_that_reads_the_tier_is_run_by_a_tier_or_says_why_not():
    """The wiring. A test file that runs something else in another tier, and that no tier's
    command is given, would be green for ever in the default suite and never run where it is
    deep: so it is in a tier, or it is declared with its reason. And nothing is declared that
    is not such a file."""
    model = tally.model_files()
    assert set(tally.files_of(3)) <= set(model), 'a file of a tier is a test file of the model'
    reads = {name for name in model if tally.reads_the_tier((REPOSITORY / name).read_text())}
    # The four files of a tier that depend on the tier of their process, the reach ledger's part of the default
    # suite, and three that name the variables only to set them for the processes they start (each says so).
    assert reads == {EXPLORE, PRODUCT, TABLE, SOAK, 'tests/test_execution_reach.py',
                     'tests/test_execution_kill_matrix_wiring.py', 'tests/test_execution_model_docs.py',
                     'tests/test_execution_model_tally.py'}
    unwired = tally.unwired()
    assert unwired == sorted(reads - set(tally.files_of(3)) - set(tally.NOT_OF_A_TIER))
    assert not unwired, (f'{unwired} read the tier and no tier runs them: add them to what a tier is '
                         f'(tally.files_of), or to tally.NOT_OF_A_TIER with the reason')
    assert set(tally.NOT_OF_A_TIER) <= reads - set(tally.files_of(3)), 'a declaration that is of no such file'
    assert all(len(reason) > 40 for reason in tally.NOT_OF_A_TIER.values())
    # What the model's test files are: the ones that import the harness, and the specification's own tests.
    assert tally.SPECIFICATION in model and Path(__file__).relative_to(REPOSITORY).as_posix() in model
    assert all(name.startswith('tests/') and Path(name).name.startswith('test_') for name in model)
    # The two variables are the ones the catalogue reads a process's tier and shard from, and what it answers
    # of the process are functions of it.
    catalogue = (REPOSITORY / 'tests' / 'execution_model' / 'catalogue.py').read_text()
    assert tally.VARIABLES == ('MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD')
    assert "os.environ.get('MMR_EXEC_MODEL_TIER', '1')" in catalogue
    assert "os.environ.get('MMR_EXEC_MODEL_SHARD', '')" in catalogue
    for answer in tally.OF_THE_PROCESS:
        assert f'\ndef {answer}(' in catalogue, answer


# A test of the model whose outcome depends on the tier of the process it is run in -> how its file says so.
# The first is how the files of the tiers spell it, and the only spelling that was seen until the review of
# 2026-12-13; the next three are the reviewer's.
READS_THE_TIER = {
    'through the catalogue, by its name': (
        'from execution_model import catalogue\n\n\ndef test_deep():\n    assert catalogue.tier() in (1, 2, 3)\n'),
    'the three imported from the catalogue': (
        'from execution_model.catalogue import events, tier\n\n\n'
        'def test_deep():\n    assert events() in ("memory", "duckdb") and tier() in (1, 2, 3)\n'),
    'the catalogue imported under another name': (
        'import execution_model.catalogue as cat\n\n\n'
        'def test_deep():\n    assert cat.events() in ("memory", "duckdb") and cat.tier() in (1, 2, 3)\n'),
    'the variable, read by the file itself': (
        'import os\n\nfrom execution_model import catalogue\n\n\n'
        'def test_deep():\n    assert catalogue.SYMBOLS and os.environ.get("MMR_EXEC_MODEL_TIER", "1") in "123"\n'),
    # ... and more of the same kind:
    'one of the three imported under another name': (
        'from execution_model.catalogue import shard as mine\n\n\ndef test_some():\n    assert mine([1, 2])\n'),
    'the catalogue imported from the harness under another name': (
        'from execution_model import catalogue as c\n\n\ndef test_deep():\n    assert c.events() == "duckdb"\n'),
    'the catalogue reached through the harness': (
        'import execution_model.catalogue\n\n\n'
        'def test_deep():\n    assert execution_model.catalogue.tier() == 2\n'),
    'the catalogue reached through the harness, under another name': (
        'import execution_model as model\n\n\ndef test_deep():\n    assert model.catalogue.tier() == 2\n'),
    'everything imported from the catalogue': (
        'from execution_model.catalogue import *\n\n\ndef test_deep():\n    assert tier() == 2\n'),
    'the function handed on, and not called here': (
        'from execution_model import catalogue\n\nWHICH = catalogue.tier\n\n\ndef test_deep():\n    assert WHICH() == 2\n'),
    'the variable named once, and read by that name': (
        'import os\n\nfrom execution_model import seeds\n\nTIER_NAMED = "MMR_EXEC_MODEL_TIER"\n\n\n'
        'def test_deep():\n    assert seeds.SUITE and os.environ[TIER_NAMED] == "2"\n'),
    'the shard, set for the process itself': (
        'from execution_model import seeds\n\n\ndef test_some(monkeypatch):\n'
        '    monkeypatch.setenv("MMR_EXEC_MODEL_SHARD", "1/2")\n    assert seeds.SUITE\n'),
    'the variable as the name of an argument': (
        'from execution_model import seeds\n\n\ndef test_some():\n'
        '    assert dict(MMR_EXEC_MODEL_TIER="2") and seeds.SUITE\n'),
    'a file that cannot be read as Python': 'from execution_model import catalogue\n\n\ndef test_deep(:\n',
}
DOES_NOT = {
    'it names a tier itself': (
        'from execution_model import catalogue\n\n\ndef test_same():\n    assert catalogue.scenarios(2)\n'),
    'the variable is in its prose only': (
        '"""Tier 2 (``MMR_EXEC_MODEL_TIER=2``) runs more."""\nfrom execution_model import catalogue\n\n\n'
        'def test_same():\n    """MMR_EXEC_MODEL_SHARD"""\n    # MMR_EXEC_MODEL_TIER\n    assert catalogue.SYMBOLS\n'),
    'other things are imported from the catalogue': (
        'from execution_model.catalogue import SCENARIOS, named\n\n\ndef test_same():\n    assert SCENARIOS and named\n'),
    'a tier of its own making': (
        'from execution_model import catalogue\n\n\ndef tier():\n    return 2\n\n\n'
        'def test_same():\n    assert tier() == 2 and catalogue.SYMBOLS\n'),
    'the tier of something that is not the catalogue': (
        'from execution_model import seeds\n\n\ndef test_same():\n    assert [seed.tier for seed in seeds.SEEDS.values()]\n'),
    'a variable that is another': (
        'import os\n\nfrom execution_model import seeds\n\n\n'
        'def test_same():\n    assert seeds.SUITE and not os.environ.get("MMR_EXEC_MODEL_TIERS")\n'),
}


@pytest.mark.parametrize('how', sorted(READS_THE_TIER))
def test_a_file_that_reads_the_tier_is_known_for_one_however_it_spells_it(how, tmp_path):
    """THE REVIEW'S FINDING: "reads the tier" was three texts (``catalogue.tier(``,
    ``catalogue.events()``, ``catalogue.shard(``). A new test file that depends on the tier
    and spells it otherwise was in no tier and in no declaration, and the wiring test passed.
    It is read off the syntax tree now. Each spelling is known for what it is; and added to a
    tree of its own as a test file of the model, wired to nothing, it is FOUND (``unwired``),
    which is what the wiring test asks of this tree."""
    source = READS_THE_TIER[how]
    assert tally.reads_the_tier(source)
    (tmp_path / 'tests' / 'invariants').mkdir(parents=True)
    (tmp_path / tally.SPECIFICATION).write_text('def test_a_rule_has_teeth():\n    pass\n')
    assert tally.unwired(tmp_path) == []
    (tmp_path / 'tests' / 'test_execution_model_extra.py').write_text(source)
    assert tally.model_files(tmp_path) == (tally.SPECIFICATION, 'tests/test_execution_model_extra.py')
    assert tally.unwired(tmp_path) == ['tests/test_execution_model_extra.py']


@pytest.mark.parametrize('how', sorted(DOES_NOT))
def test_a_file_that_runs_the_same_in_every_tier_is_not_taken_for_one_that_reads_it(how, tmp_path):
    """The other side: a file that names a tier itself, speaks of the variable in its prose,
    imports other things from the catalogue, or has a ``tier`` of its own, runs the same in
    every process, and has nothing to declare."""
    source = DOES_NOT[how]
    compile(source, 'test_execution_model_extra.py', 'exec')
    assert not tally.reads_the_tier(source)
    (tmp_path / 'tests' / 'invariants').mkdir(parents=True)
    (tmp_path / tally.SPECIFICATION).write_text('def test_a_rule_has_teeth():\n    pass\n')
    (tmp_path / 'tests' / 'test_execution_model_extra.py').write_text(source)
    assert tally.unwired(tmp_path) == []


def test_a_file_shares_its_items_out_however_it_spells_that():
    """``shares_out`` is read the same way: a file that reaches the catalogue's ``shard`` under
    any name, or names the variable a shard is read from, is given to every process. (Taken
    for one that shares nothing, it would be given to one process, which would run its share
    of the items and leave the rest to nobody: ``merge`` says so, an hour later.)"""
    for how in ('one of the three imported under another name', 'the shard, set for the process itself'):
        assert tally.shares_out(READS_THE_TIER[how]), how
    assert tally.shares_out('from execution_model import catalogue as c\n\nITEMS = c.shard([1, 2, 3])\n')
    for how in ('through the catalogue, by its name', 'the variable, read by the file itself'):
        assert not tally.shares_out(READS_THE_TIER[how]), how
    assert not any(tally.shares_out(source) for source in DOES_NOT.values())


# ---------------------------------------------------------------------------
# The recorder, in a real run of real tests
# ---------------------------------------------------------------------------

# (A scenario in which a finding answers: FN-W, where the broker leaves the positions request unanswered. And a
# pin that shows: FN-K's, through the approve path. Until they were closed these were FN-J's, both.)
SMALL = 'beside-an-exit/positions-unanswered/long-100/prompt/d1'
EXPLORED = f'{EXPLORE}::test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record[{SMALL}]'
PINNED = (f'{PATH}::test_fn_k_a_cancel_that_is_not_confirmed_in_time_is_named_in_the_failure_of_the_approve_path'
          f'_too')
CLEAN = f'{PATH}::test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'


@pytest.fixture(scope='module')
def own_home(tmp_path_factory) -> Path:
    """A HOME for the processes these tests start themselves: a child that imports ``trader``
    makes ``~/.config/mmr`` and reads ``logging.yaml`` there, and that is not to be the
    operator's. (The command gives the processes of a tier one of their own: see below.)"""
    return tmp_path_factory.mktemp('home')


def recording(part: Path, home: Path, *tests: str, **more) -> subprocess.CompletedProcess:
    """A real run of real tests of the model with the recorder on, as a process of a tier is run."""
    return subprocess.run(
        [sys.executable, '-m', 'pytest', *tests, '-q', '-p', 'no:cacheprovider', '-p', 'execution_model.tally'],
        cwd=REPOSITORY, capture_output=True, text=True, timeout=240,
        env=environment(**{tally.PART: str(part), 'HOME': str(home), **more}))


def collected_as(tests, **stated) -> tally.Part:
    """The part of a process that collected some tests whole, made by hand: in tier 1, where the
    catalogue makes tier 1 of it on the event table that is kept in memory, and it ran nothing."""
    return tally.Part(**{'collected': tuple(tests), 'tier': '1', 'resolved': '1', 'events': 'memory',
                         'exitstatus': 0, **stated})


@pytest.fixture(scope='module')
def recorded(tmp_path_factory, own_home) -> tally.Part:
    """One real run of three real tests with the recorder on: a scenario of the exploration, a
    pinned finding, and a green sequence."""
    part = tmp_path_factory.mktemp('recorder') / 'part.jsonl'
    done = recording(part, own_home, EXPLORED, PINNED, CLEAN, PYTHONHASHSEED='11', MMR_EXEC_MODEL_SHARD='1/1')
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    return tally.load(part.read_text())


def test_the_recorder_counts_for_a_scenario_exactly_what_is_on_record_for_it(recorded):
    """The exploration counts its own judgments, frames and answered verdicts, and they are
    pinned (``expected_counts.json``). The recorder counts the same run from outside, at the
    one function every judgment passes through, and comes to the same numbers: so what a tally
    adds up is what the harness says it judged, and not an estimate of it."""
    record = json.loads(RECORD.read_text())['scenarios'][SMALL]
    (entry,) = [each for each in recorded.tests if each.id == EXPLORED]
    assert entry.outcome == 'passed' and entry.first == () and entry.stood == {} and entry.over == {}
    assert sum(entry.steps.values()) == record['judged'] == 41
    assert entry.orders == record['orders'] == 13 and entry.worlds == record['sequences'] == 7
    assert entry.answered == record['attributed'] == {'FN-W': 8}
    assert entry.steps == {'call': 13, 'event': 1, 'wait': 27}


def test_the_recorder_writes_a_pinned_finding_down_as_the_verdict_that_stands_in_it(recorded):
    """A finding's own sequence is judged with nothing answering for anything: its verdict
    stands, the test is an expected failure that ran, and the first thing it said is the rule
    it is pinned to. A green sequence says nothing."""
    by = {each.id: each for each in recorded.tests}
    pinned, clean = by[PINNED], by[CLEAN]
    assert pinned.outcome == 'xfailed' and pinned.first[:2] == ('I5f', 'undisclosed') and pinned.first[2] == 'call'
    assert pinned.stood == {'I5f/undisclosed': 1} and pinned.answered == {} and pinned.worlds == 1
    assert clean.outcome == 'passed' and clean.stood == {} and clean.first == () and sum(clean.steps.values()) > 0
    assert clean.words == pinned.words == ''                    # (the words of a failure are kept of a red test only)


def test_a_part_says_where_it_began_and_how_it_ended(recorded):
    assert recorded.collected == (EXPLORED, PINNED, CLEAN) and [each.id for each in recorded.tests] == [
        EXPLORED, PINNED, CLEAN]
    assert (recorded.tier, recorded.shard, recorded.hash_seed) == ('1', '1/1', '11')
    # The tier it was started in is its environment's; the tier it RAN in, and on which event table, is what
    # the harness's catalogue made of that, asked in the process: tier 1 is played on the table kept in memory.
    assert (recorded.resolved, recorded.events) == ('1', 'memory')
    assert recorded.exitstatus == 0 and recorded.faults == () and recorded.unread == ()
    assert recorded.python == '.'.join(map(str, sys.version_info[:3])) and recorded.cpu > 0
    # ``trader`` and the harness are this tree's: a run of another tree's code is no evidence about this one.
    assert recorded.trader == str(REPOSITORY / 'trader' / '__init__.py')
    assert recorded.harness == str(REPOSITORY / 'tests' / 'execution_model' / '__init__.py')


def test_with_no_file_named_for_it_the_recorder_is_not_there(tmp_path, own_home):
    """The plugin is loaded into a run by name. Where the runner names no file for it, it is
    nothing: no recorder is registered with pytest, so nothing is put on the judge and nothing
    is written. (Where one is named, the recorder is there by its name, and the file is.)"""
    def plugins(**named) -> str:
        done = subprocess.run(
            [sys.executable, '-m', 'pytest', CLEAN, '--collect-only', '-q', '-p', 'no:cacheprovider', '-p',
             'execution_model.tally', '--trace-config'], cwd=REPOSITORY, capture_output=True, text=True, timeout=120,
            env=environment(HOME=str(own_home), **named))
        assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
        return done.stdout
    recorder = '<execution_model.tally.Counting object'
    assert recorder not in plugins() and list(tmp_path.iterdir()) == []
    assert recorder in plugins(**{tally.PART: str(tmp_path / 'part.jsonl')})
    collected = tally.load((tmp_path / 'part.jsonl').read_text())
    assert collected.collected == (CLEAN,) and collected.tests == () and collected.exitstatus == 0


BEYOND = f'{EXPLORE}::test_a_verdict_that_is_new_stands_in_the_sequence_it_is_new_in_and_in_no_other'


def test_the_recorder_counts_a_verdict_that_is_beyond_a_findings_ceiling(tmp_path, own_home):
    """``over``, in a real run. A test of the exploration plays a scenario with ONE verdict more
    than is on record for a finding in it: the harness counts that one as beyond the ceiling
    (``Tally.over``) and lets it stand. The recorder writes down both: one verdict of the
    finding's shape over its ceiling, and the same verdict standing, beside the ones the
    finding answered for. (Until the review this count was taken in no test: a recorder that
    never counted it passed them all.)"""
    done = recording(tmp_path / 'part.jsonl', own_home, BEYOND)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    (entry,) = tally.load((tmp_path / 'part.jsonl').read_text()).tests
    assert entry.outcome == 'passed' and entry.over == {'FN-K': 1}
    assert entry.stood == {'I5f/undisclosed': 1} and entry.first[:2] == ('I5f', 'undisclosed')
    assert entry.answered == {'FN-K': 3}
    made = merge(1, [(EXPLORE,)], collected_as([BEYOND]), [
        tally.load((tmp_path / 'part.jsonl').read_text())], partial=['one test'])
    assert made['green'] and made['over'] == {'FN-K': 1} and made['stood'] == {'passed': {'I5f/undisclosed': 1}}
    assert 'of a finding\'s shape and beyond its ceiling (they stand): FN-K 1' in tally.render(made)


# Two pinned findings whose sequence says SEVERAL verdicts, and a test of the exploration that plays one scenario
# five times under other ceilings. (The review of 2026-12-13: every real run the recorder was held on had exactly
# one verdict standing in it, once, and at most one beyond a ceiling. A recorder that kept the LAST verdict that
# stood for the first, one that counted a clause once however often it stood, and one that counted what is beyond
# a ceiling once a finding, each passed every test here.)
OPENED_UNANSWERED = (f'{PATH}::test_fn_w_nothing_opens_on_a_synced_process_while_the_broker_is_not_answering_for_'
                     f'the_positions')
STOP_OF_A_FLIP = f'{PATH}::test_fn_h_the_stop_of_a_flip_does_not_wake_before_the_position_has_crossed'
CEILINGS = f'{EXPLORE}::test_a_finding_answers_for_no_more_than_is_on_record_for_it_in_that_sequence'


def pinned_to(test: str) -> list:
    """What a pinned finding's test is held to, in the order the judge says it: the rule and the
    clause of every statement of its ``says(judge, ...)``, read off its source. (Its numbers
    are the pinned sequence's own business; that the recorder comes to the same VERDICTS, in
    the same order and as often, is this file's.)"""
    file, name = test.split('::')
    (function,) = [node for node in ast.parse((REPOSITORY / file).read_text()).body
                   if isinstance(node, ast.FunctionDef) and node.name == name]
    (said,) = [node for node in ast.walk(function)
               if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'says']
    return [ast.literal_eval(statement).split()[0] for statement in said.args[1:]]


@pytest.fixture(scope='module')
def several(tmp_path_factory, own_home) -> tally.Part:
    """One real run, with the recorder on, of three real tests in which more than one verdict
    stands."""
    part = tmp_path_factory.mktemp('several') / 'part.jsonl'
    done = recording(part, own_home, OPENED_UNANSWERED, STOP_OF_A_FLIP, CEILINGS)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    return tally.load(part.read_text())


def test_the_recorder_writes_down_the_first_verdict_that_stood_and_counts_every_one_as_often_as_it_stood(several):
    """What stands in a test is what a red run is read by: the tally says of each red test the
    FIRST verdict that stood in it ("says first": a defect is named by its first verdict),
    and what it adds up under ``stood`` is every verdict, as often as it was said. Held here
    on two pinned findings whose sequences say several: the recorder's reading is what each
    test is itself held to (its ``says(judge, ...)``), verdict for verdict.

    The two are chosen for what they tell apart. FN-W's sequence says I1a first and I2 last:
    a recorder that kept the last would name another rule. FN-H's says the same clause first
    and last, the first in the call and the last in a broker event: there the step tells. And
    a clause stands twice in one and three times in the other."""
    by = {each.id: each for each in several.tests}
    held_to = {test: pinned_to(test) for test in (OPENED_UNANSWERED, STOP_OF_A_FLIP)}
    for test, verdicts in held_to.items():
        entry = by[test]
        assert entry.outcome == 'xfailed' and entry.answered == {} and entry.over == {} and entry.worlds == 1
        assert entry.stood == dict(Counter(verdicts)), test
        assert entry.first[:3] == (*verdicts[0].split('/'), 'call'), test
    short, flip = held_to[OPENED_UNANSWERED], held_to[STOP_OF_A_FLIP]
    assert short[0] != short[-1] and Counter(short)[short[-1]] == 2, 'FN-W no longer says two rules: pick another'
    assert flip[0] == flip[-1] and Counter(flip)[flip[0]] == 3, 'FN-H no longer says one clause thrice: pick another'
    assert by[OPENED_UNANSWERED].first == ('I1a', 'unauthorised', 'call', 'simple')
    assert by[STOP_OF_A_FLIP].first == ('I2', 'entry-fills', 'call', 'expressive')
    assert by[STOP_OF_A_FLIP].steps == {'call': 1, 'event': 2, 'wait': 2}   # (its last verdict is said in an event)


def test_the_recorder_adds_up_what_several_judges_of_one_test_said(several):
    """One test, several worlds. The exploration's test of its ceilings plays one scenario (two
    sequences: one close, and two) five times: as it is on record (the finding answers for 2),
    held to that record (2), held to one verdict fewer (1 answered, 1 stands, 1 beyond its
    ceiling), with no ceiling at all (2 stand, 2 beyond), and with no finding to answer for
    anything (2 stand, and none is beyond anything: no finding has their shape). The recorder
    comes to the sums: 5 answered for, 5 standing, 3 beyond a ceiling; and the first that
    stood."""
    (entry,) = [each for each in several.tests if each.id == CEILINGS]
    assert entry.outcome == 'passed' and entry.worlds == 10
    assert entry.answered == {'FN-K': 2 + 2 + 1} and entry.stood == {'I5f/undisclosed': 1 + 2 + 2}
    assert entry.over == {'FN-K': 1 + 2} and entry.first[:3] == ('I5f', 'undisclosed', 'call')
    made = merge(1, [(PATH, EXPLORE)], collected_as(several.collected), [several], partial=['three tests'])
    assert made['green'] and made['over'] == {'FN-K': 3} and made['answered'] == {'FN-K': 5}
    assert made['stood'] == {'passed': {'I5f/undisclosed': 5},
                             'xfailed': {'I1a/unauthorised': 1, 'I2/entry-fills': 3, 'I2/now': 3}}
    assert made['stood_in'] == {'passed': {EXPLORE: 5}, 'xfailed': {PATH: 7}}


# A sequence of ONE caller action, in a world where the broker leaves positions requests unanswered, played
# with no ceiling at all: the open is placed as where nothing is wrong, and the judge says several verdicts of
# one finding's shape IN ONE STEP. The harness's own account of every step is written beside the recorder's.
ONE_CALL = ('beside-an-exit/positions-unanswered/long-100/prompt/d1', 'simple.buy-100-mkt')
PLAYED_WITH_NO_CEILING = '''
import json

from execution_model import catalogue, explore

SCENARIO, SYMBOL, OUT = {scenario!r}, {symbol!r}, {out!r}


def test_one_sequence_is_played_with_no_ceiling_and_every_step_of_it_is_written_down():
    steps = []
    played = explore.play(catalogue.SCENARIOS[SCENARIO], [SYMBOL], ceilings={{}}, steps=steps)
    said = [dict(kind=step.kind, name=step.name,
                 stood=[f'{{verdict.rule}}/{{verdict.clause}}' for verdict in step.unattributed],
                 answered=[finding for finding, _verdict in step.attributed]) for step in steps]
    with open(OUT, 'w') as out:
        json.dump(dict(steps=said, stands=list(played.stands), shaped=list(played.shaped)), out)
'''


def test_the_recorder_counts_every_verdict_beyond_a_ceiling_that_one_step_says(tmp_path, own_home):
    """``over``, where ONE step says more than one. The recorder reads what is beyond a ceiling
    off the harness's own count before and after every step; in every real run it had been
    held on, a step added one to it or nothing, and a recorder that counted one a finding a
    step passed. Here one caller action is played for real, with no ceiling, in a world where
    the judge says three verdicts of one finding's shape of the call and two more of the wait
    after it. What the recorder wrote down is held to the harness's own account of that run,
    step by step: every verdict that stood, as often as it stood; the first, with the step it
    was said in; and every one that has a finding's shape as one beyond its ceiling."""
    where = tmp_path / 'one-call'
    where.mkdir()
    (where / 'test_one_call.py').write_text(PLAYED_WITH_NO_CEILING.format(
        scenario=ONE_CALL[0], symbol=ONE_CALL[1], out=str(where / 'said.json')))
    done = subprocess.run(
        [sys.executable, '-m', 'pytest', 'test_one_call.py', '-q', '-p', 'no:cacheprovider', '-p',
         'execution_model.tally', '--rootdir', str(where)], cwd=where, capture_output=True, text=True, timeout=240,
        env=environment(**{tally.PART: str(where / 'part.jsonl'), 'HOME': str(own_home)}))
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    (entry,) = tally.load((where / 'part.jsonl').read_text()).tests
    said = json.loads((where / 'said.json').read_text())
    stood = [(verdict, step['kind'], step['name']) for step in said['steps'] for verdict in step['stood']]
    assert [verdict for verdict, _kind, _name in stood] == said['stands'] and len(said['shaped']) == len(stood)
    assert entry.outcome == 'passed' and entry.answered == {} == dict(Counter(
        finding for step in said['steps'] for finding in step['answered']))
    assert entry.stood == dict(Counter(said['stands']))
    assert entry.first == (*stood[0][0].split('/'), stood[0][1], stood[0][2])
    assert entry.over == dict(Counter(finding for finding in said['shaped'] if finding))
    # What makes this the case it is meant to be: one step says more than one verdict of one finding's shape;
    # the first verdict is not the last, nor said in the step the last is said in; and a clause stands twice.
    shaped, in_a_step = iter(said['shaped']), []
    for step in said['steps']:
        in_a_step.append(Counter(finding for finding in (next(shaped) for _verdict in step['stood']) if finding))
    assert max(max(counted.values(), default=0) for counted in in_a_step) >= 2, in_a_step
    assert stood[0][0] != stood[-1][0] and stood[0][1:] != stood[-1][1:] and max(entry.stood.values()) >= 2
    assert entry.over == {'FN-W': 5} and entry.first == ('I1a', 'unauthorised', 'call', ONE_CALL[1])


# One test of every way a test can end, and how the tally reads each. The recorder is run over them FOR
# REAL: what pytest reports of each is pytest's own.
KINDS = '''
import pytest


def test_passes():
    pass


def test_fails():
    assert False, 'it fails'


@pytest.mark.skip(reason='marked skip')
def test_skipped_by_a_mark():
    pass


@pytest.mark.skipif(True, reason='a condition')
def test_skipped_by_a_condition():
    pass


def test_skips_itself_in_its_call():
    pytest.skip('cannot run here')


@pytest.fixture
def unavailable():
    pytest.skip('the fixture cannot be had')


def test_skipped_in_its_setup(unavailable):
    pass


def test_skipped_for_a_module_nobody_has():
    pytest.importorskip('a_module_nobody_has')


@pytest.fixture
def skips_when_it_is_done():
    yield
    pytest.skip('the teardown cannot run')


def test_skipped_in_its_teardown(skips_when_it_is_done):
    pass


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_fails_as_a_strict_mark_expects():
    assert False


@pytest.mark.xfail(reason='pinned, and not strict about it')
def test_fails_as_a_mark_that_is_not_strict_expects():
    assert False


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_passes_where_a_strict_mark_expects_a_failure():
    pass


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_fails_otherwise_than_its_mark_expects():
    raise RuntimeError('not what is pinned')


@pytest.mark.xfail(reason='not strict')
def test_passes_where_a_mark_that_is_not_strict_expects_a_failure():
    pass


@pytest.mark.xfail(run=False, reason='never run')
def test_marked_as_an_expected_failure_and_never_run():
    assert False


@pytest.fixture
def never_run(request):
    request.node.add_marker(pytest.mark.xfail(run=False, reason='never run, and marked so in its setup'))


def test_marked_never_to_be_run_while_it_is_set_up(never_run):
    assert False


def test_calls_xfail_itself_and_stops():
    pytest.xfail('stopped: nothing has failed')
    assert False


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_calls_xfail_itself_under_a_strict_mark():
    pytest.xfail('stopped: nothing has failed')


@pytest.fixture
def broken_setup():
    raise RuntimeError('the setup broke')


def test_whose_setup_breaks(broken_setup):
    pass


@pytest.fixture
def broken_teardown():
    yield
    raise RuntimeError('the teardown broke')


def test_whose_teardown_breaks(broken_teardown):
    pass


def test_fails_and_its_teardown_breaks(broken_teardown):
    assert False, 'it fails'


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_fails_as_expected_and_its_teardown_breaks(broken_teardown):
    assert False


@pytest.fixture
def setup_that_fails_as_the_test_is_expected_to():
    raise AssertionError('the setup failed, in the way the mark expects of the test')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_whose_setup_fails_in_the_way_its_mark_expects_of_the_test(setup_that_fails_as_the_test_is_expected_to):
    pass


@pytest.fixture
def teardown_that_fails_as_the_test_is_expected_to():
    yield
    raise AssertionError('the teardown failed, in the way the mark expects of the test')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason='pinned')
def test_fails_as_expected_and_its_teardown_fails_the_same_way(teardown_that_fails_as_the_test_is_expected_to):
    assert False
'''
# how the tally reads each (and with it: which of them pytest itself counts as a failure)
READ_AS = {
    'test_passes': 'passed',
    'test_fails_as_a_strict_mark_expects': 'xfailed',
    'test_fails_as_a_mark_that_is_not_strict_expects': 'xfailed',
    'test_fails': 'failed',
    'test_passes_where_a_strict_mark_expects_a_failure': 'failed',
    'test_fails_otherwise_than_its_mark_expects': 'failed',
    'test_skipped_by_a_mark': 'skipped',
    'test_skipped_by_a_condition': 'skipped',
    'test_skips_itself_in_its_call': 'skipped',
    'test_skipped_in_its_setup': 'skipped',
    'test_skipped_for_a_module_nobody_has': 'skipped',
    'test_skipped_in_its_teardown': 'skipped',
    'test_marked_as_an_expected_failure_and_never_run': 'skipped',
    'test_marked_never_to_be_run_while_it_is_set_up': 'skipped',
    'test_calls_xfail_itself_and_stops': 'skipped',
    'test_calls_xfail_itself_under_a_strict_mark': 'skipped',
    # (pytest calls these two expected failures as well: the mark is on the test, and what failed as it
    # expects was the setup, which is a test that was not run, and the teardown)
    'test_whose_setup_fails_in_the_way_its_mark_expects_of_the_test': 'skipped',
    'test_fails_as_expected_and_its_teardown_fails_the_same_way': 'skipped',
    'test_passes_where_a_mark_that_is_not_strict_expects_a_failure': 'xpassed',
    'test_whose_setup_breaks': 'error',
    'test_whose_teardown_breaks': 'error',
    'test_fails_and_its_teardown_breaks': 'error',
    'test_fails_as_expected_and_its_teardown_breaks': 'error',
}
# The ones pytest does not count as a failure: a run of these alone ends with pytest's own status 0.
QUIETLY = sorted(name for name, read in READ_AS.items() if read in ('passed', 'xfailed', 'skipped', 'xpassed'))


def ending(where: Path, home: Path, *selected: str) -> tuple:
    """Run the tests of every way of ending (or the ones selected) for real, with the recorder
    on: (pytest's own status, the part its recorder wrote)."""
    where.mkdir()
    (where / 'test_kinds.py').write_text(KINDS)
    chosen = [f'test_kinds.py::{name}' for name in selected] or ['test_kinds.py']
    done = subprocess.run(
        [sys.executable, '-m', 'pytest', *chosen, '-q', '-p', 'no:cacheprovider', '-p', 'execution_model.tally',
         '--rootdir', str(where)], cwd=where, capture_output=True, text=True, timeout=240,
        env=environment(**{tally.PART: str(where / 'part.jsonl'), 'HOME': str(home)}))
    assert 'INTERNALERROR' not in done.stdout + done.stderr, done.stdout[-3000:] + done.stderr[-3000:]
    return done.returncode, tally.load((where / 'part.jsonl').read_text())


@pytest.fixture(scope='module')
def kinds(tmp_path_factory, own_home) -> tuple:
    where = tmp_path_factory.mktemp('kinds')
    return ending(where / 'all', own_home), ending(where / 'quietly', own_home, *QUIETLY)


def as_read(part: tally.Part) -> dict:
    return {each.id.split('::')[1]: each.outcome for each in part.tests}


def test_how_a_test_ended_is_read_off_a_real_run_of_every_way_of_ending(kinds):
    """The recorder, for real, over one test of each way of ending. Two are green: a test that
    passes, and one whose call ran and failed as a mark expects it to. Every other is one of
    the ways a run is red for. In particular a test that pytest did not run to its end is
    ``skipped`` whatever pytest calls it (a skip by mark, by condition, from a fixture, from
    the test, from a teardown; a test marked never to be run; a test that calls
    ``pytest.xfail`` itself; a test whose setup or teardown failed where the mark on the test
    made that an expected failure: pytest counts the last five as expected failures), a pass
    where a mark that is not strict expects a failure is ``xpassed``, and an error in a setup
    or a teardown is ``error`` whatever the call did."""
    (status, part), _quietly = kinds
    assert as_read(part) == READ_AS and len(part.tests) == len(part.collected) == len(READ_AS) == 23
    assert status == part.exitstatus == 1 and part.faults == ()
    # The words of a failure are kept, of the first phase that failed; of a green test, none.
    by = {each.id.split('::')[1]: each for each in part.tests}
    assert 'it fails' in by['test_fails'].words and 'the setup broke' in by['test_whose_setup_breaks'].words
    assert 'it fails' in by['test_fails_and_its_teardown_breaks'].words
    assert 'XPASS(strict)' in by['test_passes_where_a_strict_mark_expects_a_failure'].words
    assert by['test_passes'].words == by['test_fails_as_a_strict_mark_expects'].words == ''
    # Of a test that was not run to its end, the words are WHY (a red run names it, and "its report" was empty):
    # the reason of a skip, what the mark says of a test that is never run, what a test that stopped itself said;
    # and of a pass where a failure is expected, what the mark says.
    why = {name: each.words for name, each in by.items() if READ_AS[name] in ('skipped', 'xpassed')}
    assert why.pop('test_skipped_for_a_module_nobody_has').startswith(
        "Skipped: could not import 'a_module_nobody_has'")
    assert why == {
        'test_skipped_by_a_mark': 'Skipped: marked skip',
        'test_skipped_by_a_condition': 'Skipped: a condition',
        'test_skips_itself_in_its_call': 'Skipped: cannot run here',
        'test_skipped_in_its_setup': 'Skipped: the fixture cannot be had',
        'test_skipped_in_its_teardown': 'Skipped: the teardown cannot run',
        'test_marked_as_an_expected_failure_and_never_run': '[NOTRUN] never run',
        'test_marked_never_to_be_run_while_it_is_set_up': '[NOTRUN] never run, and marked so in its setup',
        'test_calls_xfail_itself_and_stops': 'stopped: nothing has failed',
        'test_calls_xfail_itself_under_a_strict_mark': 'stopped: nothing has failed',
        'test_whose_setup_fails_in_the_way_its_mark_expects_of_the_test': 'pinned',
        'test_fails_as_expected_and_its_teardown_fails_the_same_way': 'pinned',
        'test_passes_where_a_mark_that_is_not_strict_expects_a_failure': 'not strict'}
    assert all(each.words for each in part.tests if each.outcome not in tally.GREEN)


def test_a_run_that_pytest_itself_calls_passed_is_red_when_a_test_of_it_was_not_run(kinds):
    """The rule "a test that cannot run must fail, not skip", where it is enforced for the
    gate. pytest ends with status 0 when its tests passed, were skipped, were marked as
    expected failures and never run, or passed where a failure was expected and the mark is
    not strict. The tally of that same run is RED, names every one of them, and is evidence:
    what pytest's status says and what the recorder wrote down do not contradict each other."""
    _all, (status, part) = kinds
    assert status == part.exitstatus == 0 and as_read(part) == {name: READ_AS[name] for name in QUIETLY}
    files = sorted({each.file for each in part.tests})
    made = merge(1, [tuple(files)], collected_as(part.collected), [part], partial=['a file of its own'],
                 statuses=[status])
    assert made['faults'] == [] and not made['green'] and status_of(made) == 1
    assert made['tests']['ended'] == {'passed': 1, 'skipped': 12, 'xfailed': 2, 'xpassed': 1}
    assert sorted(each['test'].split('::')[1] for each in made['red']) == sorted(
        name for name in QUIETLY if READ_AS[name] not in tally.GREEN)
    said = tally.render(made).splitlines()
    assert said[0].endswith(': RED')
    # ... and of each it says why it was not run, where a person reads it: under the test, as its report.
    at = said.index('  SKIPPED in shard 1: test_kinds.py::test_skipped_by_a_mark')
    assert said[at + 1:at + 3] == ['      says first: no verdict of the specification stood in it',
                                   '      its report: Skipped: marked skip']
    at = said.index('  XPASSED in shard 1: test_kinds.py::test_passes_where_a_mark_that_is_not_strict_expects_a_failure')
    assert said[at + 2] == '      its report: not strict'
    assert '      its report: ' not in said


def test_a_file_that_is_skipped_while_it_is_collected_is_written_down_and_is_no_green_run(tmp_path, own_home):
    """The skip no test of a run can show: a file with a ``pytest.skip`` or an ``importorskip``
    at its top is skipped WHILE IT IS COLLECTED. It has no test, so no process is given one to
    run and none is missed; pytest counts a skip and ends with 0. Run for real: the recorder
    writes down what was passed over, and a run in which anything was is evidence of nothing,
    in the whole collection and in a process. And where a whole tier is run, a file of it that
    comes to no test at all is said too."""
    where = tmp_path / 'collected'
    where.mkdir()
    (where / 'test_runs.py').write_text('def test_it():\n    pass\n')
    (where / 'test_is_skipped_whole.py').write_text(
        'import pytest\n\npytest.skip("cannot run here", allow_module_level=True)\n\n\n'
        'def test_never_collected():\n    assert False\n')
    (where / 'test_needs_a_module.py').write_text(
        'import pytest\n\nnobody_has = pytest.importorskip("a_module_nobody_has")\n\n\n'
        'def test_never_collected():\n    assert False\n')
    files = ('test_is_skipped_whole.py', 'test_needs_a_module.py', 'test_runs.py')
    done = subprocess.run(
        [sys.executable, '-m', 'pytest', *files, '-q', '-p', 'no:cacheprovider', '-p', 'execution_model.tally',
         '--rootdir', str(where)], cwd=where, capture_output=True, text=True, timeout=240,
        env=environment(**{tally.PART: str(where / 'part.jsonl'), 'HOME': str(own_home)}))
    assert done.returncode == 0 and '1 passed, 2 skipped' in done.stdout, done.stdout[-2000:] + done.stderr[-2000:]
    ran = tally.load((where / 'part.jsonl').read_text())
    assert ran.collected == ('test_runs.py::test_it',) and [each.outcome for each in ran.tests] == ['passed']
    assert sorted(ran.skipped) == ['test_is_skipped_whole.py', 'test_needs_a_module.py']
    collected = collected_as(ran.collected, skipped=ran.skipped)
    made = merge(1, [files], collected, [ran], partial=['a directory of its own'], statuses=[0])
    assert status_of(made) == 2 and made['red'] == [] and made['faults'] == [
        "collecting the run whole: ['test_is_skipped_whole.py', 'test_needs_a_module.py'] were skipped while they "
        "were collected: their tests are in no collection, and nobody was to run them",
        "shard 1/1: ['test_is_skipped_whole.py', 'test_needs_a_module.py'] were skipped while they were collected"]
    # A run in which nothing was passed over, of the same tests, is green.
    assert merge(1, [files], dataclasses.replace(collected, skipped=()), [dataclasses.replace(ran, skipped=())],
                 partial=['a directory of its own'], statuses=[0])['green']
    # ... and as the whole of what was asked for, the files that came to no test are named.
    whole_of_it = merge(1, [files], dataclasses.replace(collected, skipped=()), [dataclasses.replace(ran, skipped=())])
    assert whole_of_it['faults'] == [
        "the whole collection has no test of ['test_is_skipped_whole.py', 'test_needs_a_module.py']: a file of a "
        "tier that comes to no test is not run"]


ENDED = {
    'it passed': ({'setup': 'passed', 'call': 'passed', 'teardown': 'passed'}, set(), 'passed'),
    'its call failed as a mark expects': (
        {'setup': 'passed', 'call': 'skipped*', 'teardown': 'passed'}, set(), 'xfailed'),
    'its call ended in a call of xfail': (
        {'setup': 'passed', 'call': 'skipped*', 'teardown': 'passed'}, {'call'}, 'skipped'),
    'its setup ended in a call of xfail': ({'setup': 'skipped*', 'teardown': 'passed'}, {'setup'}, 'skipped'),
    'its setup failed in the way a mark expects of the test': (
        {'setup': 'skipped*', 'teardown': 'passed'}, set(), 'skipped'),
    'its call was skipped': ({'setup': 'passed', 'call': 'skipped', 'teardown': 'passed'}, set(), 'skipped'),
    'its teardown was skipped': ({'setup': 'passed', 'call': 'passed', 'teardown': 'skipped'}, set(), 'skipped'),
    'its call failed as expected and its teardown was skipped': (
        {'setup': 'passed', 'call': 'skipped*', 'teardown': 'skipped'}, set(), 'skipped'),
    'its call failed as expected and its teardown failed in the way the mark expects of the test': (
        {'setup': 'passed', 'call': 'skipped*', 'teardown': 'skipped*'}, set(), 'skipped'),
    'its call passed and its teardown failed in the way a mark expects of the test': (
        {'setup': 'passed', 'call': 'passed', 'teardown': 'skipped*'}, set(), 'skipped'),
    'its call passed where a failure is expected': (
        {'setup': 'passed', 'call': 'passed*', 'teardown': 'passed'}, set(), 'xpassed'),
    'its call failed': ({'setup': 'passed', 'call': 'failed', 'teardown': 'passed'}, set(), 'failed'),
    'its setup failed': ({'setup': 'failed', 'teardown': 'passed'}, set(), 'error'),
    'its teardown failed': ({'setup': 'passed', 'call': 'passed', 'teardown': 'failed'}, set(), 'error'),
    'its call failed as expected and its teardown failed': (
        {'setup': 'passed', 'call': 'skipped*', 'teardown': 'failed'}, set(), 'error'),
    'its call failed and its teardown failed': (
        {'setup': 'passed', 'call': 'failed', 'teardown': 'failed'}, set(), 'error'),
    'no call was reported of it': ({'setup': 'passed', 'teardown': 'passed'}, set(), 'skipped'),
    'nothing was reported of it': ({}, set(), 'skipped'),
    'a phase ended in a way nobody knows': (
        {'setup': 'passed', 'call': 'rerun', 'teardown': 'passed'}, set(), 'rerun'),
}


@pytest.mark.parametrize('how', sorted(ENDED))
def test_how_a_test_ended_is_the_worst_of_what_its_phases_say_and_green_only_in_two_ways(how):
    """``ended``, as a table: what pytest reports of each phase (a ``*`` is a report marked as
    an expected failure), the phases that ended in a call of ``pytest.xfail``, and the
    outcome. The seconds are the phases' own, added up; the words are the first failure's."""
    reported, stopped, outcome = ENDED[how]
    phases = {when: (said.rstrip('*'), said.endswith('*'), f'the {when} said so', 0.25)
              for when, said in reported.items()}
    read, words, seconds = tally.ended(phases, stopped)
    assert read == outcome and seconds == 0.25 * len(reported)
    failed = [when for when in tally.PHASES if reported.get(when) == 'failed']
    # Of a test that was not run to its end and in which nothing failed, the words are what was said of the
    # first phase that was not run: why it was skipped. (A call that RAN and failed as expected is no such phase.)
    not_run = [when for when in tally.PHASES if reported.get(when, '').startswith('skipped')
               and not (reported[when] == 'skipped*' and when == 'call' and when not in stopped)]
    # ... and of a pass where a failure is expected, what was said of the phase that passed: what the mark says.
    xpassed = [when for when in tally.PHASES if reported.get(when) == 'passed*']
    assert words == (f'the {failed[0]} said so' if failed else
                     f'the {not_run[0]} said so' if outcome == 'skipped' and not_run else
                     f'the {xpassed[0]} said so' if outcome == 'xpassed' else '')
    assert (words == '') is (read in tally.GREEN or how in ('no call was reported of it', 'nothing was reported of it',
                                                             'a phase ended in a way nobody knows'))
    assert (read in tally.GREEN) is (outcome in ('passed', 'xfailed'))
    assert tally._worst([read, 'passed']) == read


# ---------------------------------------------------------------------------
# When a run is evidence: merge, on parts made by hand
# ---------------------------------------------------------------------------

SHARED, ALONE = 'tests/shared.py', 'tests/alone.py'
COMMON, ITEM_1, ITEM_2, ONCE = (f'{SHARED}::test_common', f'{SHARED}::test_item[1]', f'{SHARED}::test_item[2]',
                                f'{ALONE}::test_once')
PLANNED = [(ALONE, SHARED), (SHARED,)]
TREE = '/tree'


def entry(test: str, outcome: str = 'passed', **counted) -> Entry:
    return Entry(test, outcome, **counted)


def part(shard: str, *tests: Entry, **stated) -> Part:
    stated = {'collected': tuple(each.id for each in tests), 'tier': '2', 'shard': shard, 'hash_seed': shard[:1],
              'resolved': '2', 'events': 'duckdb', 'python': '3.12.0', 'trader': f'{TREE}/trader/__init__.py',
              'harness': f'{TREE}/tests/execution_model/__init__.py', 'tests': tests, 'exitstatus': 0, **stated}
    return Part(**stated)


def whole(*tests: str, **stated) -> Part:
    """The part of the process that collects a run whole: no shard, and it ran nothing."""
    stated = {'collected': tests or (ONCE, COMMON, ITEM_1, ITEM_2), 'hash_seed': '', 'shard': '', **stated}
    return part(stated.pop('shard'), **stated)


def green_parts() -> list:
    return [part('1/2', entry(ONCE, steps={'call': 2, 'wait': 2}, orders=1, worlds=1),
                 entry(COMMON, steps={'cell': 5}, worlds=1),
                 entry(ITEM_1, steps={'call': 10, 'event': 3}, orders=4, worlds=2, answered={'FN-J': 2})),
            part('2/2', entry(COMMON, steps={'cell': 5}, worlds=1),
                 entry(ITEM_2, 'xfailed', steps={'call': 1}, worlds=1, stood={'I3/unplaced': 1},
                       first=('I3', 'unplaced', 'call', 'simple')))]


def test_a_run_whose_every_process_ran_its_share_and_every_test_ended_green_is_green():
    made = merge(2, PLANNED, whole(), green_parts(), root=TREE)
    assert made['green'] and made['faults'] == [] and made['red'] == [] and status_of(made) == 0
    assert made['whole'] and made['partial'] == [] and (made['tier'], made['shards']) == (2, 2)
    assert made['tests'] == {'collected': 4, 'run': 4, 'ended': {'passed': 3, 'xfailed': 1}}
    # Everything every process judged: the test both processes ran is counted in each.
    assert made['judged'] == {'worlds': 6, 'steps': {'call': 13, 'cell': 10, 'event': 3, 'wait': 2}, 'orders': 5}
    assert made['answered'] == {'FN-J': 2} and made['over'] == {}
    assert made['stood'] == {'xfailed': {'I3/unplaced': 1}}
    assert made['files'][SHARED] == {'processes': 2, 'tests': 3, 'ended': {'passed': 2, 'xfailed': 1}, 'judged': 24,
                                     'orders': 4, 'answered': {'FN-J': 2}, 'seconds': 0.0}
    assert made['files'][ALONE]['processes'] == 1 and made['files'][ALONE]['tests'] == 1
    assert [each['hash_seed'] for each in made['processes']] == ['1', '2'] and made['differ'] == []
    said = tally.render(made, '/somewhere/tally.json').splitlines()
    assert said[0] == 'execution model, tier 2, in 2 process(es): GREEN' and said[-1].endswith('/somewhere/tally.json')


def test_a_tally_says_which_tree_it_is_of_and_when_that_tree_was_not_a_commit():
    """A run is of the tree as it stood, and a gate that was green on uncommitted files is no
    gate of the commit that is pushed. The command hands the commit and how many files were
    not committed to the tally, and the tally says both, loudly where it matters."""
    clean = merge(2, PLANNED, whole(), green_parts(), root=TREE,
                  run={'tree': TREE, 'commit': 'abcdef0123456789abcdef', 'uncommitted': '0'})
    assert f'  of the tree {TREE} at commit abcdef012345' in tally.render(clean).splitlines()
    dirty = merge(2, PLANNED, whole(), green_parts(), root=TREE,
                  run={'tree': TREE, 'commit': 'abcdef0123456789abcdef', 'uncommitted': '3'})
    assert (f'  of the tree {TREE} at commit abcdef012345, AS IT STOOD WITH 3 FILE(S) NOT COMMITTED: it is no run of '
            f'that commit') in tally.render(dirty).splitlines()
    assert 'of the tree' not in tally.render(merge(2, PLANNED, whole(), green_parts(), root=TREE))


def test_the_digest_is_of_what_was_run_and_how_every_test_ended_and_of_nothing_else():
    """Two runs of one tree have the same digest whatever each process was seeded with, however
    long it took and whatever a test that repeats a measurement judged the second time. It is
    another one when a test ended otherwise, when a test more was run, in another tier, or
    shared out otherwise."""
    first = merge(2, PLANNED, whole(), green_parts(), root=TREE)
    slower = [dataclasses.replace(each, hash_seed='77', seconds=999.0, cpu=5.0, tests=tuple(
        dataclasses.replace(test, seconds=3.0, steps={'call': 99}, orders=7) for test in each.tests))
        for each in green_parts()]
    again = merge(2, PLANNED, whole(), slower, run={'began': 'another day'}, root=TREE)
    assert again['digest'] == first['digest'] and again['judged'] != first['judged'] and len(first['digest']) == 64

    ended = green_parts()
    ended[1] = part('2/2', entry(COMMON), entry(ITEM_2))                    # the finding's test passes outright
    assert merge(2, PLANNED, whole(), ended, root=TREE)['digest'] != first['digest']
    assert merge(3, PLANNED, whole(tier='3'), [dataclasses.replace(each, tier='3') for each in green_parts()],
                 root=TREE)['digest'] != first['digest']
    one = [part('', *(test for each in green_parts() for test in each.tests if test.id != COMMON), entry(COMMON))]
    alone = merge(2, [(ALONE, SHARED)], whole(), one, root=TREE)
    assert alone['green'] and alone['digest'] != first['digest']             # (the same tests, in one process)


def said_more(**more) -> list:
    """The parts of the green run, with something more said in a test of the first process that PASSES."""
    parts = green_parts()
    spoken = dataclasses.replace(parts[0].tests[2], **more)
    parts[0] = dataclasses.replace(parts[0], tests=parts[0].tests[:2] + (spoken,))
    return parts


def test_what_was_said_has_a_digest_of_its_own_and_a_verdict_more_in_a_test_that_passed_changes_it():
    """A verdict more that STANDS in a test that passes changes no outcome, so the digest of the
    run is the one it was: two tallies that are compared by it alone look the same. What was
    SAID has a digest of its own beside it: over what every finding answered for, what stood
    beyond a ceiling, and what stood by how its test ended. One verdict more of any of the
    three changes it; how long a run took, under which seeds, and what a test that repeats a
    measurement JUDGED the second time do not. It is no part of the verdict on the run."""
    first = merge(2, PLANNED, whole(), green_parts(), root=TREE)
    assert first['said'] == tally.said_digest(first['answered'], first['over'], first['stood']) and len(
        first['said']) == 64 and first['said'] != first['digest']
    for more in ({'stood': {'I2/now': 1}, 'first': ('I2', 'now', 'event', 'fill')},      # one more stands
                 {'answered': {'FN-J': 3}},                                              # one more is answered for
                 {'over': {'FN-J': 1}}):                                                 # one is beyond a ceiling
        again = merge(2, PLANNED, whole(), said_more(**more), root=TREE)
        assert again['green'] and status_of(again) == 0, more
        assert again['digest'] == first['digest'] and again['said'] != first['said'], more
    # The same verdict, standing in a test that ended otherwise, is another thing said.
    passed = merge(2, PLANNED, whole(), said_more(stood={'I3/unplaced': 1}), root=TREE)
    assert passed['stood'] == {'passed': {'I3/unplaced': 1}, 'xfailed': {'I3/unplaced': 1}}
    assert passed['said'] != first['said']
    slower = [dataclasses.replace(each, hash_seed='77', seconds=999.0, cpu=5.0, tests=tuple(
        dataclasses.replace(test, seconds=3.0, steps={'call': 99}, orders=7, worlds=3) for test in each.tests))
        for each in green_parts()]
    assert merge(2, PLANNED, whole(), slower, root=TREE)['said'] == first['said']
    # Where a person reads them: the event table of the tier, the digest of the run, and under it the other.
    said = tally.render(first).splitlines()
    at = said.index(f'  digest (what was run, and how every test ended): {first["digest"]}')
    assert said[at + 1] == (f'  digest of what was said (answered for, beyond a ceiling, stood; no part of the '
                            f'verdict): {first["said"]}')
    assert first['events'] == 'duckdb' and said[at - 1] == (
        '  the event table every process played the tier on, as the catalogue resolved it: duckdb')


@pytest.mark.parametrize('outcome', ['failed', 'error', 'skipped', 'xpassed', tally.BETWEEN, 'something new'])
def test_a_test_that_did_not_end_green_makes_the_run_red_and_is_named_with_what_it_said_first(outcome):
    """Failed and errored, and also: skipped (a test that cannot run has to fail, not skip),
    passed where it is expected to fail and is not strict about it (a finding that is fixed
    and still pinned), a test that began and never ended, and any way of ending nobody knows."""
    parts = green_parts()
    bad = entry(ITEM_1, outcome, steps={'call': 4}, stood={'I2/now': 2, 'I3/final': 1},
                first=('I2', 'now', 'event', 'fill'), over={'FN-A': 1}, words='E   AssertionError: it stands\nmore')
    # (pytest itself ends with 1 where a test failed or errored, and with 0 where one was skipped or passed
    # against a mark that is not strict: the part says what pytest would.)
    parts[0] = dataclasses.replace(parts[0], tests=parts[0].tests[:2] + (bad,),
                                   exitstatus=1 if outcome in tally.FAILED else 0)
    made = merge(2, PLANNED, whole(), parts, root=TREE, statuses=[parts[0].exitstatus, 0])
    assert not made['green'] and made['faults'] == [] and status_of(made) == 1
    assert made['red'] == [{'test': ITEM_1, 'shard': 1, 'outcome': outcome, 'first': ['I2', 'now', 'event', 'fill'],
                            'stood': {'I2/now': 2, 'I3/final': 1}, 'over': {'FN-A': 1},
                            'words': 'E   AssertionError: it stands\nmore'}]
    assert made['tests']['ended'][outcome] == 1 and made['over'] == {'FN-A': 1}
    assert made['stood'][outcome] == {'I2/now': 2, 'I3/final': 1}
    said = tally.render(made)
    assert said.splitlines()[0].endswith(': RED') and f'{outcome.upper()} in shard 1: {ITEM_1}' in said
    assert 'says first: I2/now (in the event "fill")' in said and 'its report: AssertionError: it stands' in said


def test_a_test_that_ended_differently_in_two_processes_is_said_and_is_read_by_the_worse():
    parts = green_parts()
    parts[1] = dataclasses.replace(parts[1], exitstatus=1, tests=(entry(COMMON, 'failed', words='boom'),
                                                                 parts[1].tests[1]))
    made = merge(2, PLANNED, whole(), parts, root=TREE)
    assert made['differ'] == [COMMON] and status_of(made) == 1 and [each['shard'] for each in made['red']] == [2]
    assert made['tests']['ended'] == {'failed': 1, 'passed': 2, 'xfailed': 1}
    assert f'ended differently in two processes: {COMMON}' in tally.render(made)
    assert 'no verdict of the specification stood in it' in tally.render(made)


def cut_short(parts):
    parts[1] = dataclasses.replace(parts[1], exitstatus=None)


def not_run(parts):
    parts[0] = dataclasses.replace(parts[0], tests=parts[0].tests[:2])


def run_by_nobody(parts):
    parts[1] = part('2/2', entry(COMMON))


def of_another_tree(parts):
    parts[1] = dataclasses.replace(parts[1], trader='/elsewhere/trader/__init__.py')


def harness_of_another_tree(parts):
    parts[0] = dataclasses.replace(parts[0], harness='/elsewhere/tests/execution_model/__init__.py')


def a_test_too_many(parts):
    parts[1] = dataclasses.replace(parts[1], collected=parts[1].collected + (f'{SHARED}::test_new',),
                                   tests=parts[1].tests + (entry(f'{SHARED}::test_new'),))


def not_its_file(parts):
    parts[1] = dataclasses.replace(parts[1], collected=parts[1].collected + (ONCE,),
                                   tests=parts[1].tests + (entry(ONCE),))


def twice(parts):
    parts[1] = dataclasses.replace(parts[1], tests=parts[1].tests + (entry(COMMON),))


NO_EVIDENCE = {
    'a process left no part': (lambda parts: parts.__setitem__(1, None), 'shard 2/2 left no part'),
    'a process did not get as far as collecting': (
        lambda parts: parts.__setitem__(1, Part()), 'shard 2/2 left no part'),
    'a part is cut short': (cut_short, 'shard 2/2 did not end: its part has no last line'),
    'pytest was interrupted': (lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], exitstatus=2)),
                               'shard 1/2: pytest ended with status 2'),
    'pytest collected nothing where it had tests': (
        lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], exitstatus=5)),
        'shard 1/2: pytest ended with status 5'),
    'the recorder had a fault': (
        lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], faults=('t::x: KeyError: 1',))),
        'shard 1/2: the recorder: t::x: KeyError: 1'),
    'a line of a part is no line of one': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], unread=('line 3: ValueError: x',))),
        'shard 2/2: its part: line 3: ValueError: x'),
    'a test that was collected was not run': (not_run, 'shard 1/2 collected 3 tests and did not run 1 of them'),
    'a test of the whole collection was run by nobody': (
        run_by_nobody, '1 tests of the whole collection were run by no process'),
    'a test was run that the whole collection does not have': (
        a_test_too_many, '1 tests were run that the whole collection does not have'),
    'a process ran a test of a file it was not given': (not_its_file, "shard 2/2 ran tests of ['tests/alone.py']"),
    'a process ran a test twice': (twice, 'shard 2/2 ran a test twice'),
    'a process ran in another tier': (lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], tier='1')),
                                      "shard 1/2 ran in tier '1' as shard '1/2'"),
    'a process ran as another shard': (lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], shard='1/2')),
                                       "shard 2/2 ran in tier '2' as shard '1/2'"),
    'a process ran with no shard': (lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], shard='')),
                                    "shard 2/2 ran in tier '2' as shard ''"),
    'trader was another tree\'s': (of_another_tree, 'shard 2/2: trader was imported from /elsewhere/trader'),
    'the harness was another tree\'s': (harness_of_another_tree, 'shard 1/2: the harness was imported from'),
    'a file was skipped while a process collected it': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], skipped=('tests/shared.py',))),
        "shard 2/2: ['tests/shared.py'] were skipped while they were collected"),
    'the catalogue made another tier of a process than it was started in': (
        lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], resolved='1')),
        "shard 1/2: the harness's catalogue made tier '1' of it, on the event table 'duckdb'; the run was asked "
        "for in tier 2, and was collected whole on 'duckdb'"),
    'a process did not say which tier the catalogue made of it': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], resolved='', events='')),
        "shard 2/2: the harness's catalogue made tier '' of it, on the event table ''"),
    'a process played the tier on another event table than it was collected on': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], events='memory')),
        "shard 2/2: the harness's catalogue made tier '2' of it, on the event table 'memory'; the run was asked "
        "for in tier 2, and was collected whole on 'duckdb'"),
}


@pytest.mark.parametrize('how', sorted(NO_EVIDENCE))
def test_a_run_that_cannot_be_held_to_what_was_asked_for_is_evidence_of_nothing(how):
    """Each of these is a run in which every test that DID run ended green. None of them is a
    green run: the status is 2, the tally says why first, and it is not called red either."""
    spoil, expected = NO_EVIDENCE[how]
    parts = green_parts()
    spoil(parts)
    made = merge(2, PLANNED, whole(), parts, root=TREE)
    assert not made['green'] and status_of(made) == 2 and made['red'] == []
    assert any(fault.startswith(expected) for fault in made['faults']), made['faults']
    assert tally.render(made).splitlines()[0].endswith(': EVIDENCE OF NOTHING')


def failed_in(shard: int):
    """A part in which one test failed, as pytest ends then: with 1."""
    def spoil(parts):
        tests = parts[shard].tests
        parts[shard] = dataclasses.replace(parts[shard], exitstatus=1, tests=tests[:-1] + (
            dataclasses.replace(tests[-1], outcome='failed', words='E   boom'),))
    return spoil


# Two readings of one process that do not agree -> (what is made of the parts, how each process ended as the
# runner saw it, why the run is evidence of nothing)
READINGS = {
    'pytest ended with 0 and the recorder wrote down a test that failed': (
        lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], tests=parts[0].tests[:2] + (
            dataclasses.replace(parts[0].tests[2], outcome='failed'),))), [0, 0],
        f"shard 1/2: pytest ended with status 0, and its recorder wrote down 1 tests that failed: ['{ITEM_1}']"),
    'pytest ended with 0 and the recorder wrote down an error': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], tests=(
            dataclasses.replace(parts[1].tests[0], outcome='error'), parts[1].tests[1]))), [0, 0],
        f"shard 2/2: pytest ended with status 0, and its recorder wrote down 1 tests that failed: ['{COMMON}']"),
    'pytest ended with 1 and the recorder wrote down no test that failed': (
        lambda parts: parts.__setitem__(1, dataclasses.replace(parts[1], exitstatus=1)), [0, 1],
        'shard 2/2: pytest ended with status 1, and its recorder wrote down no test that failed'),
    'pytest ended with 1 and the recorder wrote down a test that was only skipped': (
        lambda parts: parts.__setitem__(0, dataclasses.replace(parts[0], exitstatus=1, tests=parts[0].tests[:2] + (
            dataclasses.replace(parts[0].tests[2], outcome='skipped'),))), [1, 0],
        'shard 1/2: pytest ended with status 1, and its recorder wrote down no test that failed'),
    'the process ended with 1 where pytest had ended its tests with 0': (
        lambda parts: None, [0, 1],
        'shard 2/2: its process ended with status 1, and pytest with 0 when its tests were over: something failed '
        'the run that is no test of it'),
    'the process ended with 0 where pytest had ended its tests with 1': (
        failed_in(0), [0, 0],
        'shard 1/2: its process ended with status 0, and pytest with 1 when its tests were over'),
    'the process was killed after pytest had ended its tests': (
        lambda parts: None, [137, 0], 'shard 1/2: its process ended with status 137, and pytest with 0'),
    'how a process ended was not written down': (
        lambda parts: None, [0, None], 'shard 2/2: how its process ended was not written down'),
}


@pytest.mark.parametrize('how', sorted(READINGS))
def test_the_two_readings_of_a_process_agree_or_the_run_is_evidence_of_nothing(how):
    """The recorder is one reading of a process and pytest's own status another; the status
    the PROCESS ended with, which the runner writes down, is a third. A test that failed and
    was written down as anything else (or the other way round) is a recorder that misread,
    and cannot be silent. And a process that ended otherwise than pytest ended its tests was
    failed by something that is no test of it: this repository's own conftest does that when
    a test reached a container runtime, and the tally of such a run must not be green."""
    spoil, statuses, expected = READINGS[how]
    parts = green_parts()
    spoil(parts)
    made = merge(2, PLANNED, whole(), parts, root=TREE, statuses=statuses)
    assert not made['green'] and status_of(made) == 2
    assert [fault for fault in made['faults'] if fault.startswith(expected)], made['faults']
    assert tally.render(made).splitlines()[0].endswith(': EVIDENCE OF NOTHING')


def test_the_readings_of_a_run_that_agree_are_no_fault_of_it():
    """The controls: a green run with every process ending 0; a red one in which the process
    that had a failure ended 1, as pytest did; and a run nobody wrote the statuses of (parts
    put together by hand) is held to what its recorders say alone."""
    assert merge(2, PLANNED, whole(), green_parts(), root=TREE, statuses=[0, 0])['green']
    parts = green_parts()
    failed_in(1)(parts)
    red = merge(2, PLANNED, whole(), parts, root=TREE, statuses=[0, 1])
    assert red['faults'] == [] and status_of(red) == 1 and [each['shard'] for each in red['red']] == [2]
    assert merge(2, PLANNED, whole(), parts, root=TREE)['faults'] == []
    with pytest.raises(Refused, match='2 processes were planned and there are 1 statuses'):
        merge(2, PLANNED, whole(), green_parts(), root=TREE, statuses=[0])
    # A process that was given no file has no status to be held to.
    alone = merge(2, [(ALONE,), ()], whole(ONCE), [part('1/2', entry(ONCE, steps={'call': 1})), None],
                  partial=['only tests/alone.py'], root=TREE, statuses=[0, None])
    assert alone['green']


def test_what_stood_in_tests_that_passed_is_said_by_file_and_is_not_all_the_tests_own_business():
    """A verdict that stood in a test that passed is the harness's teeth, or it is a finding
    that no predicate answers for: one that a record or a green test of its own holds. The
    second kind is suppressed exactly as what is under ``answered`` is, so the tally says in
    which files such verdicts are, names the two files that hold findings so, and does not
    call them the tests' own subject."""
    product, table = seeds.PRODUCT, seeds.TABLE
    assert set(tally.PINNED_WITH_NO_PREDICATE) == {product, table} <= set(tally.files_of(1))
    planned = [(product, table, ALONE)]
    ran = [entry(f'{product}::test_world[positions-unanswered]', steps={'call': 5},
                 stood={'I1a/unauthorised': 59, 'I2/now': 59}),
           entry(f'{product}::test_world[nominal]', steps={'call': 5}, answered={'FN-D': 3}),
           entry(f'{table}::test_aside[no-conid]', steps={'cell': 50}, stood={'CP/structure': 42}),
           entry(f'{table}::test_finding[no-conid]', 'xfailed', steps={'cell': 1}, stood={'CP/structure': 1}),
           entry(ONCE, steps={'call': 1}, stood={'I5f/undisclosed': 1})]
    made = merge(2, planned, whole(*(each.id for each in ran)), [part('', *ran)], root=TREE)
    assert made['green'] and made['answered'] == {'FN-D': 3}
    assert made['stood']['passed'] == {'CP/structure': 42, 'I1a/unauthorised': 59, 'I2/now': 59, 'I5f/undisclosed': 1}
    assert made['stood_in'] == {'passed': {ALONE: 1, table: 42, product: 118}, 'xfailed': {table: 1}}
    said = tally.render(made).splitlines()
    (passed,) = [line for line in said if line.startswith('  stood in tests that ended "passed"')]
    assert 'each the subject of its own test' not in '\n'.join(said)
    assert 'the findings pinned by a record or by a test of their own, which are suppressed too' in passed
    at = said.index(passed)
    assert [line.split() for line in said[at + 1:at + 4]] == [
        f'1 in {ALONE}'.split(),
        f'42 in {table}: among them {tally.PINNED_WITH_NO_PREDICATE[table]}'.split(),
        f'118 in {product}: among them {tally.PINNED_WITH_NO_PREDICATE[product]}'.split()]
    # (under "xfailed" the files are in the tally and are not listed again: a pinned finding is where it is pinned)
    assert not [line for line in said[at + 4:] if ' in tests/' in line and 'among them' in line]
    (answered,) = [line for line in said if line.startswith('  answered for by a pinned finding')]
    assert 'and not all that is' in answered and answered.endswith(': 3')
    assert 'NOT all of them' in made['about'] and '`stood_in`' in made['about']


def test_a_whole_tier_in_which_nothing_was_judged_was_not_recorded():
    """A whole tier is thousands of judgments. A tally of one in which the recorder saw NONE
    is of a recorder that was not on the judge, whatever its tests did: evidence of nothing. A
    part of a tier may be of tests that judge nothing, and says so by its counts."""
    files = tally.files_of(2)
    planned = plan(files, 2)
    tests = {name: f'{name}::test_it' for name in files}

    def parts_of(**counted):
        return [part(f'{index}/2', *(entry(tests[name], **counted) for name in given))
                for index, given in enumerate(planned, 1)]

    collected = whole(*tests.values())
    silent = merge(2, planned, collected, parts_of(), root=TREE)
    assert status_of(silent) == 2 and silent['faults'] == [
        'nothing was judged in the whole of the tier: the recorder saw no step of any judge, so what it wrote down '
        'is of no run of the model']
    assert merge(2, planned, collected, parts_of(steps={'call': 1}), root=TREE)['green']
    assert merge(2, planned, collected, parts_of(), partial=['pytest was handed: -k nothing'], root=TREE)['green']


WHOLE_NOT = {
    'it was not collected at all': (None, 'the run was not collected whole'),
    'collecting it did not get as far as a list': (Part(), 'the run was not collected whole'),
    'collecting it failed': (whole(exitstatus=2), 'collecting the run whole ended with status 2'),
    'it was collected in another tier': (whole(tier='1'), "the run was collected whole in tier '1'"),
    'it was collected as a shard': (whole(shard='1/2'), "the run was collected whole in tier '2' and shard '1/2'"),
    'the process that collects ran tests': (
        whole(tests=(entry(ONCE),)), 'the process that collects the run whole ran 1 tests'),
    'it names a test twice': (whole(ONCE, COMMON, ITEM_1, ITEM_2, ITEM_2), 'the whole collection names a test twice'),
    'it has a test of a file nobody was given': (
        whole(ONCE, COMMON, ITEM_1, ITEM_2, 'tests/other.py::test_x'),
        "the whole collection has tests of ['tests/other.py']"),
    'it was of another tree': (whole(trader='/elsewhere/trader/__init__.py'),
                               'collecting the run whole: trader was imported from /elsewhere'),
    'a file of it was skipped while it was collected': (
        whole(skipped=('tests/gone.py',)),
        "collecting the run whole: ['tests/gone.py'] were skipped while they were collected: their tests are in no "
        "collection"),
    'a file of the tier comes to no test': (
        whole(COMMON, ITEM_1, ITEM_2), "the whole collection has no test of ['tests/alone.py']: a file of a tier "
                                       "that comes to no test is not run"),
    'the catalogue made another tier of it': (
        whole(resolved='3'), "collecting the run whole: the harness's catalogue made tier '3' of it, on the event "
                             "table 'duckdb'; the run was asked for in tier 2"),
    'it does not say which event table the tier is played on': (
        whole(events=''), "collecting the run whole: the harness's catalogue made tier '2' of it, on the event "
                          "table ''"),
}


@pytest.mark.parametrize('how', sorted(WHOLE_NOT))
def test_a_run_that_was_not_collected_whole_first_is_evidence_of_nothing(how):
    """What the shards are held to is the tier as ONE process collects it, with no shard. With
    nothing to hold them to, four green shards could be four quarters of anything."""
    collected, expected = WHOLE_NOT[how]
    made = merge(2, PLANNED, collected, green_parts(), root=TREE)
    assert status_of(made) == 2 and any(fault.startswith(expected) for fault in made['faults']), made['faults']


def test_a_test_run_by_some_of_the_processes_its_file_was_given_to_is_neither_shared_out_nor_common():
    planned = [(SHARED,), (SHARED,), (SHARED,)]
    parts = [part('1/3', entry(COMMON), entry(ITEM_1)), part('2/3', entry(COMMON), entry(ITEM_2)),
             part('3/3', entry(COMMON))]
    assert merge(2, planned, whole(COMMON, ITEM_1, ITEM_2), parts, root=TREE)['green']
    parts[2] = part('3/3', entry(COMMON), entry(ITEM_2))                 # two processes ran one item
    made = merge(2, planned, whole(COMMON, ITEM_1, ITEM_2), parts, root=TREE)
    assert status_of(made) == 2 and made['faults'] == [
        f'1 tests were run by some of the processes their file was given to, and neither by one of them nor by '
        f"all: ['{ITEM_2}']"]


def test_a_part_of_a_tier_says_that_it_is_one_and_a_process_with_nothing_to_run_is_no_fault_of_it():
    """``--only`` and what is handed on to pytest make a run a part of its tier. It is held to
    everything a whole one is, and says what it is in the first line. A process that was given
    no file leaves no part; one whose every test was deselected ends with pytest's "nothing
    collected", and has run all it had."""
    planned = [(ALONE,), ()]
    made = merge(2, planned, whole(ONCE), [part('1/2', entry(ONCE)), None], partial=['only tests/alone.py'], root=TREE)
    assert made['green'] and not made['whole'] and made['partial'] == ['only tests/alone.py']
    assert tally.render(made).splitlines()[0] == (
        'execution model, tier 2 (A PART OF IT: only tests/alone.py), in 2 process(es): GREEN')
    assert made['processes'][1] is None
    left = merge(2, planned, whole(ONCE), [part('1/2', entry(ONCE)), part('2/2')], root=TREE)
    assert status_of(left) == 2 and left['faults'] == ['shard 2/2 was given no file and left a part']

    nothing = part('2/2', exitstatus=5)
    quiet = merge(2, PLANNED, whole(ONCE, COMMON), [part('1/2', entry(ONCE), entry(COMMON)),
                                                   dataclasses.replace(nothing, collected=(COMMON,),
                                                                       tests=(entry(COMMON),), exitstatus=0)],
                  partial=['pytest was handed: -k common'], root=TREE)
    assert quiet['green']
    empty = merge(2, PLANNED, whole(ONCE), [part('1/2', entry(ONCE)), nothing],
                  partial=['pytest was handed: -k once'], root=TREE)
    assert empty['green'] and empty['processes'][1]['exitstatus'] == 5 and empty['processes'][1]['tests'] == 0
    with pytest.raises(Refused, match='2 processes were planned and there are 1 parts'):
        merge(2, PLANNED, whole(), green_parts()[:1])


def test_what_is_judged_while_no_test_is_running_is_counted_and_is_nobodys_test():
    parts = green_parts()
    outside = Entry(tally.OUTSIDE, tally.BETWEEN, steps={'wait': 3}, worlds=1, stood={'I2/now': 1})
    parts[0] = dataclasses.replace(parts[0], tests=parts[0].tests + (outside,))
    made = merge(2, PLANNED, whole(), parts, root=TREE)
    assert made['green'] and made['tests']['run'] == 4 and made['judged']['steps']['wait'] == 5
    assert made['stood'][tally.BETWEEN] == {'I2/now': 1}
    assert made['digest'] == merge(2, PLANNED, whole(), green_parts(), root=TREE)['digest']


def test_a_part_is_read_back_as_what_it_is_and_one_that_was_cut_short_is_not_taken_for_one_that_ended(tmp_path):
    lines = [
        {'kind': 'start', 'tests': [ONCE, COMMON], 'tier': '2', 'shard': '1/2', 'hash_seed': '1', 'python': '3.12.0',
         'trader': '/tree/trader/__init__.py', 'harness': '/tree/tests/execution_model/__init__.py'},
        {'kind': 'test', 'test': ONCE, 'outcome': 'passed', 'seconds': 0.5, 'steps': {'call': 1}, 'orders': 1,
         'worlds': 1, 'answered': {'FN-J': 1}, 'over': {}, 'stood': {}, 'first': [], 'words': ''},
        {'kind': 'test', 'test': COMMON, 'outcome': 'failed', 'seconds': 0.1, 'steps': {}, 'orders': 0, 'worlds': 0,
         'answered': {}, 'over': {'FN-A': 1}, 'stood': {'I2/now': 1}, 'first': ['I2', 'now', 'wait', 'arrive'],
         'words': 'E   boom'},
        {'kind': 'end', 'exitstatus': 1, 'faults': [], 'seconds': 12.5, 'cpu': 9.0}]
    text = '\n'.join(json.dumps(line) for line in lines)
    read = tally.load(text)
    assert read.collected == (ONCE, COMMON) and (read.tier, read.shard, read.exitstatus) == ('2', '1/2', 1)
    assert read.tests[0] == Entry(ONCE, 'passed', 0.5, {'call': 1}, 1, 1, {'FN-J': 1}, {}, {}, (), '')
    assert read.tests[1].first == ('I2', 'now', 'wait', 'arrive') and read.tests[1].file == SHARED
    assert (read.seconds, read.cpu, read.unread) == (12.5, 9.0, ())

    short = tally.load('\n'.join(text.splitlines()[:3]))
    assert short.exitstatus is None and len(short.tests) == 2
    assert tally.load('').collected is None and tally.load('').exitstatus is None
    odd = tally.load(text + '\nnot json\n{"kind": "other"}\n{"kind": "test"}')
    assert [line.split(':')[0] for line in odd.unread] == ['line 5', 'line 6', 'line 7'] and odd.exitstatus == 1


# ---------------------------------------------------------------------------
# The command
# ---------------------------------------------------------------------------

NEXT = 'beside-an-exit/open-orders-unanswered/long-100/prompt/d1'       # the scenario after SMALL: the other process's
READ = 'test_the_record_is_of_every_scenario_and_of_no_other_and_nothing_stands_in_it'      # (it runs nothing)
SELECTION = f'{SMALL} or {NEXT} or {READ}'
TOLD = 'log-as-told.yaml'                                       # a logging configuration in the caller's HOME


@pytest.fixture(scope='module')
def a_run(tmp_path_factory):
    """One real run of the command: a part of tier 1 (two small scenarios of the exploration and
    one test that every process runs), in two processes."""
    where = tmp_path_factory.mktemp('run')
    # The HOME the command is run under holds one file: a logging configuration that says to log beside it,
    # which the caller's environment names where production looks for one (LOG_CFG).
    home = where / 'the-callers-home'
    home.mkdir()
    (home / TOLD).write_text(yaml.safe_dump({
        'version': 1, 'disable_existing_loggers': False,
        'handlers': {'told': {'class': 'logging.FileHandler', 'filename': str(home / 'logged-as-told.log')}},
        'root': {'level': 'DEBUG', 'handlers': ['told']}}))
    done = runner('tier1', '--shards', '2', '--hash-seed', '20', '--results', str(where / 'results'), '--tally',
                  str(where / 'kept' / 'tally.json'), '--only', EXPLORE, '--', '-k', SELECTION,
                  HOME=str(home), LOG_CFG=str(home / TOLD))
    return where, done


def test_the_command_runs_a_part_of_a_tier_in_two_processes_and_writes_its_tally(a_run):
    where, done = a_run
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    results = where / 'results'
    assert sorted(path.name for path in results.iterdir()) == [
        'home', 'logs', 'plan.tsv', 'shard-1.jsonl', 'shard-1.log', 'shard-1.status', 'shard-2.jsonl', 'shard-2.log',
        'shard-2.status', 'tally.json', 'whole.jsonl', 'whole.log']
    made = json.loads((results / 'tally.json').read_text())
    assert made == json.loads((where / 'kept' / 'tally.json').read_text())
    assert made['green'] and made['faults'] == [] and made['red'] == [] and (made['tier'], made['shards']) == (1, 2)
    assert not made['whole'] and made['partial'] == [f'only {EXPLORE}', f'pytest was handed: -k {SELECTION}']
    assert made['planned'] == [[EXPLORE], [EXPLORE]]
    # The whole collection is three tests. Each process ran one scenario and the test both of them have.
    assert made['tests'] == {'collected': 3, 'run': 3, 'ended': {'passed': 3}}
    assert [each['tests'] for each in made['processes']] == [2, 2]
    assert [each['hash_seed'] for each in made['processes']] == ['21', '22']        # a seed of its own each
    assert [each['exitstatus'] for each in made['processes']] == [0, 0]
    record = json.loads(RECORD.read_text())['scenarios']
    assert sum(made['judged']['steps'].values()) == record[SMALL]['judged'] + record[NEXT]['judged']
    assert made['judged']['orders'] == record[SMALL]['orders'] + record[NEXT]['orders']
    assert made['answered'] == {'FN-W': record[SMALL]['attributed']['FN-W'] + record[NEXT]['attributed']['FN-W']}
    assert made['stood'] == {} and made['over'] == {}
    assert made['run']['tree'] == str(REPOSITORY) and made['run']['results'] == str(results.resolve())
    # What it says to whoever ran it: that it is a part, where it wrote, and the verdict.
    said = done.stdout.splitlines()
    assert said[0] == (f'execution model: A PART of tier 1 in 2 process(es); the run is written to '
                       f'{results.resolve()}')
    assert f'execution model, tier 1 (A PART OF IT: only {EXPLORE}; pytest was handed: -k {SELECTION}), in 2 ' \
           f'process(es): GREEN' in said
    assert said[-1] == f'  the tally, as well: {(where / "kept" / "tally.json").resolve()}'
    # ... and which tree: this one, at its commit, and whether it stood as that commit when it was run.
    (tree,) = [line for line in said if line.startswith('  of the tree ')]
    assert tree.startswith(f'  of the tree {REPOSITORY} at commit {made["run"]["commit"][:12]}')
    assert ('NOT COMMITTED' in tree) is (made['run']['uncommitted'] != '0')


def test_the_processes_of_a_run_are_the_catalogues_shards_and_the_whole_collection_has_none(a_run):
    where, _done = a_run
    results = where / 'results'
    collected = tally.load((results / 'whole.jsonl').read_text())
    first, second = (tally.load((results / f'shard-{index}.jsonl').read_text()) for index in (1, 2))
    assert (collected.shard, first.shard, second.shard) == ('', '1/2', '2/2') and collected.tests == ()
    assert (collected.tier, first.tier, second.tier) == ('1', '1', '1')
    ids = {name: next(test for test in collected.collected if name in test) for name in (SMALL, NEXT, READ)}
    assert set(first.collected) == {ids[SMALL], ids[READ]} and set(second.collected) == {ids[NEXT], ids[READ]}
    # Nothing of the run is logged where the operator's services log, and nothing is written in the tree.
    assert sorted(path.name for path in (results / 'logs').iterdir()) == ['shard-1', 'shard-2', 'whole']
    # How each process ended is written down beside its part, and is what its recorder was told pytest ended with.
    assert [(results / f'shard-{index}.status').read_text() for index in (1, 2)] == ['0\n', '0\n']
    assert (first.exitstatus, second.exitstatus) == (0, 0)


def test_the_processes_of_a_tier_have_a_home_of_their_own_and_nothing_is_made_under_the_callers(a_run):
    """Importing ``trader`` makes its configuration directory, copies the bundled defaults into
    it where they are missing, and reads ``logging.yaml`` there: production's own import, in
    every process that runs a test. The command was run under a HOME that held one file, a
    logging configuration that says to log beside it, named where production looks for one
    (``LOG_CFG``). The HOME still holds that file and nothing else: nothing was made in it, and
    nothing logged as that file says. The three processes of the run were given a HOME of
    their own, in the results; their logs are in the results too. So a run of a tier reads
    and writes nothing under the caller's ``~/.config/mmr`` or ``~/.local/share/mmr``, which
    is what the command and the document say.

    (Until BUG-452 the configuration directory was ``~/.config/mmr`` in every process, and
    the HOME of their own is where the processes of a tier made it. A test run now names a
    scratch directory for it, ``MMR_CONFIG_DIR``, which production honours under
    ``MMR_PYTEST=1`` and nowhere else (``tests/config_dir_guard.py``): nothing is made
    under the processes' HOME either, and the HOME of their own is the second of two
    things between a run and the operator's directory.)"""
    where, done = a_run
    assert done.returncode == 0
    assert sorted(path.name for path in (where / 'the-callers-home').iterdir()) == [TOLD]
    home = where / 'results' / 'home'
    assert home.is_dir() and sorted(path.relative_to(home).as_posix() for path in home.rglob('*')) == []
    # ... and no process of the run was given the caller's configuration directory: each made the suite's own.
    guard = (REPOSITORY / 'tests' / 'config_dir_guard.py').read_text()
    assert "CONFIG_DIR_ENV = 'MMR_CONFIG_DIR'" in guard and "tempfile.mkdtemp(prefix='mmr-pytest-config-')" in guard
    # What the command says of it, where somebody reads it first.
    head = ' '.join(RUNNER.read_text().split('set -euo pipefail')[0].replace('#', ' ').split())
    assert 'The processes of a TIER are therefore given a HOME of their own (home/ in the results)' in head
    assert 'neither reads nor writes anything under the caller\'s ~/.config/mmr or ~/.local/share/mmr' in head
    assert 'its runs import `trader` under the caller\'s HOME' in head              # (the kill matrix: said, too)


def test_the_bare_command_is_tier_2_and_a_run_is_of_the_tree_the_command_is_in(tmp_path):
    """The command with no tier named is the gate, and the gate is tier 2. Run so on one small
    test, from another directory: the run says it is of tier 2, its process ran in tier 2 (on
    production's own event table), and its tally is tier 2's. (``--plan`` cannot tell: tiers 1
    and 2 are the same five files. Until the review no test ran the bare command, and one that
    ran tier 1 in its place passed them all.) And the tree a run is held to is the one the
    command is in, wherever it is called from."""
    done = runner('--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-k',
                  'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire', cwd=tmp_path)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    assert done.stdout.splitlines()[0].startswith('execution model: A PART of tier 2 in 1 process(es)')
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert made['green'] and made['tier'] == 2 and made['tests'] == {'collected': 1, 'run': 1, 'ended': {'passed': 1}}
    assert made['run']['tree'] == str(REPOSITORY)
    ran = tally.load((tmp_path / 'results' / 'shard-1.jsonl').read_text())
    collected = tally.load((tmp_path / 'results' / 'whole.jsonl').read_text())
    assert ran.tier == '2' and collected.tier == '2'
    # "In tier 2" is not only the variable the process was started with: the harness's catalogue, asked in the
    # process, made tier 2 of it, and plays tier 2 on production's own event table. The tally says which.
    assert (ran.resolved, ran.events) == (collected.resolved, collected.events) == ('2', 'duckdb')
    assert made['events'] == 'duckdb'
    assert '  the event table every process played the tier on, as the catalogue resolved it: duckdb' in (
        done.stdout.splitlines())
    assert ran.trader == str(REPOSITORY / 'trader' / '__init__.py')
    # ... and the hook, the document and the command's own head call that same bare command the gate.
    assert RUNNER.read_text().splitlines()[3].startswith('#   scripts/run_execution_model.sh [tier2] [OPTIONS]')


def interpreter_that(tmp_path: Path, *lines: str) -> Path:
    """An interpreter to name with MMR_PY: this one, with something done before it is handed
    the arguments (a line of shell each)."""
    wrapped = tmp_path / 'python-for-the-run'
    wrapped.write_text('\n'.join(['#!/bin/sh', *lines, f'exec "{sys.executable}" "$@"']) + '\n')
    wrapped.chmod(0o755)
    return wrapped


def test_a_run_in_a_tree_whose_trader_is_another_trees_is_evidence_of_nothing(tmp_path):
    """A run is evidence about the tree it is run in. Here the command is run in a copy of this
    tree that has the harness, the tests and the command, and no ``trader`` of its own: what is
    imported under that name is THIS tree's (as a checkout's editable install supplies it to a
    copy). Its one test would pass. The run ends 2, and says whose ``trader`` it was and whose
    it should have been. (The merge is told the tree by the command; a command that did not
    tell it got past every test until the review.)"""
    copy = tmp_path / 'copy'
    shutil.copytree(REPOSITORY / 'tests', copy / 'tests', ignore=shutil.ignore_patterns('__pycache__', '.hypothesis'))
    (copy / 'scripts').mkdir()
    shutil.copy2(RUNNER, copy / 'scripts' / RUNNER.name)
    shutil.copy2(REPOSITORY / 'pyproject.toml', copy / 'pyproject.toml')
    elsewhere = interpreter_that(tmp_path, f'PYTHONPATH="$PYTHONPATH:{REPOSITORY}"', 'export PYTHONPATH')
    done = subprocess.run(
        [str(copy / 'scripts' / RUNNER.name), 'tier1', '--shards', '1', '--results', str(tmp_path / 'results'),
         '--only', PATH, '--', '-k', 'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'],
        cwd=copy, capture_output=True, text=True, env=environment(MMR_PY=str(elsewhere)), timeout=280)
    assert done.returncode == 2, done.stdout[-3000:] + done.stderr[-3000:]
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    theirs, ours = REPOSITORY / 'trader' / '__init__.py', copy.resolve() / 'trader'
    # (Since the review of 2026-12-13 that is known when the run is collected, and no process is started to be
    # told it again: what a process that ran other code is held to is in the table of ``merge`` above.)
    assert made['faults'] == [
        f'collecting the run whole: trader was imported from {theirs}, and not from {ours}: the run is of other code',
        tally.NOT_STARTED]
    assert made['tests'] == {'collected': 1, 'run': 0, 'ended': {}} and made['red'] == [] and not made['green']
    assert [line for line in done.stdout.splitlines() if line.endswith(': EVIDENCE OF NOTHING')]
    assert made['run']['tree'] == str(copy.resolve())
    assert 'no process of it is started' in done.stderr and not (tmp_path / 'results' / 'shard-1.jsonl').exists()
    # (The harness is the copy's own: of the two things a run is held to, only ``trader`` is another tree's.)
    assert tally.load((tmp_path / 'results' / 'whole.jsonl').read_text()).harness == str(
        copy.resolve() / 'tests' / 'execution_model' / '__init__.py')


def test_the_parts_of_a_run_are_not_put_together_for_no_tree(tmp_path, capsys):
    """What holds the command to telling the merge which tree the run is of: asked with no
    tree, or with an empty one, the merge refuses, writes no tally and ends with 2. (Unnamed,
    every process's ``trader`` would be taken for the right one, whose ever it was.)"""
    for root in ([], ['--root', ''], ['--root', '  ']):
        asked = ['merge', '--tier', '1', '--shards', '1', '--only', PATH, '--results', str(tmp_path), '--out',
                 str(tmp_path / 'tally.json'), *root]
        assert tally.main(asked) == 2 and not (tmp_path / 'tally.json').exists()
        assert 'refused: a run is of a tree, and the tree is named (--root)' in capsys.readouterr().err
    # Named, the same parts (there are none) are put together, and the tally says what is missing.
    assert tally.main(['merge', '--tier', '1', '--shards', '1', '--only', PATH, '--results', str(tmp_path), '--out',
                       str(tmp_path / 'tally.json'), '--root', str(REPOSITORY)]) == 2
    made = json.loads((tmp_path / 'tally.json').read_text())
    assert made['faults'][0] == 'the run was not collected whole: there is nothing to hold the processes to'


def test_a_run_whose_process_ends_otherwise_than_pytest_ended_its_tests_is_evidence_of_nothing(tmp_path):
    """Something can fail a run after its tests are over: this repository's conftest turns
    pytest's status to 1 when a test reached a container runtime, and a plugin can do the
    same. No test failed, the recorder wrote down none, and was told pytest ended with 0. A
    tally that looked at the recorder alone called such a run GREEN. The command writes down
    how each PROCESS ended, and the tally holds it to what the recorder was told: here a
    plugin that ends the session with 1 is loaded into the run, every test passes, and the
    run is evidence of nothing."""
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    (plugins / 'ends_with_1.py').write_text(
        'import pytest\n\n\n@pytest.hookimpl(trylast=True)\ndef pytest_sessionfinish(session, exitstatus):\n'
        '    if not session.config.option.collectonly:      # (a run that ran tests: not the whole collection)\n'
        '        session.exitstatus = 1\n')
    with_it = interpreter_that(tmp_path, f'PYTHONPATH="$PYTHONPATH:{plugins}"', 'export PYTHONPATH')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-p',
                  'ends_with_1', '-k', 'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire',
                  MMR_PY=str(with_it))
    assert done.returncode == 2, done.stdout[-3000:] + done.stderr[-3000:]
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert (tmp_path / 'results' / 'shard-1.status').read_text() == '1\n'
    assert made['processes'][0]['exitstatus'] == 0 and made['tests']['ended'] == {'passed': 1}
    assert [fault for fault in made['faults'] if fault.startswith('shard 1/1')] == [
        'shard 1/1: its process ended with status 1, and pytest with 0 when its tests were over: something failed '
        'the run that is no test of it (the end of its log says what)']


def test_a_run_whose_parts_cannot_be_put_together_ends_with_2_and_is_never_red(tmp_path):
    """Putting the parts together can itself fail (it is a program). Whatever it ends with
    then, there is no tally, and a run with no tally is evidence of nothing: the command ends
    with 2 and says so. It ended with whatever the merge did, and 1 is what a RED run ends
    with."""
    breaks = interpreter_that(
        tmp_path, 'case "$*" in *"execution_model.tally merge"*) echo "Traceback: it broke" >&2; exit 1 ;; esac')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--tally', str(tmp_path / 't.json'),
                  '--only', PATH, '--', '-k', 'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire',
                  MMR_PY=str(breaks))
    assert done.returncode == 2, (done.returncode, done.stdout[-2000:], done.stderr[-2000:])
    assert 'no tally was written (putting the parts together ended with status 1): the run is evidence of nothing' in (
        done.stderr)
    assert not (tmp_path / 'results' / 'tally.json').exists() and not (tmp_path / 't.json').exists()
    assert (tmp_path / 'results' / 'shard-1.status').read_text() == '0\n'        # (its one process was green)


def test_a_tally_that_was_written_is_shown_again_and_the_same_run_is_not_written_over(a_run):
    where, done = a_run
    shown = runner('show', str(where / 'kept' / 'tally.json'))
    assert shown.returncode == 0 and shown.stdout.splitlines()[0] in done.stdout
    assert shown.stdout.splitlines()[-1] == f'  the tally: {where / "kept" / "tally.json"}'
    # (asked for one test that runs nothing: were it not refused, it would not be the exploration that ran)
    again = runner('tier1', '--results', str(where / 'results'), '--only', EXPLORE, '--', '-k', READ)
    assert again.returncode == 2 and 'holds an earlier run' in again.stderr and again.stdout == ''


def test_a_red_run_ends_with_1_and_the_tally_names_the_test(tmp_path):
    """The pinned findings of the product, run as the failures they are (``--runxfail``): the
    tests fail, the run is evidence, and it is red."""
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--',
                  '--runxfail', '-k', 'test_fn_k_a_cancel_that_is_not_confirmed_in_time_is_named_in_the_failure')
    assert done.returncode == 1, done.stdout[-3000:] + done.stderr[-3000:]
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert not made['green'] and made['faults'] == [] and len(made['red']) == 1
    (red,) = made['red']
    assert red['outcome'] == 'failed' and red['first'][:2] == ['I5f', 'undisclosed'] and red['shard'] == 1
    assert 'Pinned: FN-K' in red['words'] and made['stood'] == {'failed': {'I5f/undisclosed': 1}}
    assert ': RED' in done.stdout and 'FAILED in shard 1' in done.stdout
    assert 'says first: I5f/undisclosed' in done.stdout
    assert made['processes'][0]['hash_seed'] == '1' and made['processes'][0]['exitstatus'] == 1


def test_a_run_that_cannot_be_collected_is_evidence_of_nothing_and_still_writes_its_tally(tmp_path):
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--',
                  '--no-such-option-of-pytest')
    assert done.returncode == 2 and 'could not be collected whole' in done.stderr
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert not made['green'] and made['faults'] == [
        'the run was not collected whole: there is nothing to hold the processes to', tally.NOT_STARTED]
    assert not (tmp_path / 'results' / 'shard-1.jsonl').exists()            # no process was started


ONE_TEST = 'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'       # one small green test
SKIPS_A_FILE = '''
import pytest


@pytest.hookimpl(hookwrapper=True)
def pytest_make_collect_report(collector):
    """What pytest reports of a file with a ``pytest.skip`` or an ``importorskip`` at its top: the
    file is skipped while it is collected, and comes to no test."""
    outcome = yield
    report = outcome.get_result()
    if report.nodeid == {file!r}:
        report.outcome, report.result = 'skipped', []
        report.longrepr = (str(collector.path), 1, 'Skipped: a module this file needs is not there')
'''


def test_a_tier_that_is_evidence_of_nothing_as_it_is_collected_is_not_run_to_be_told_so(tmp_path):
    """A file that is skipped while it is collected makes a run evidence of nothing, whatever
    its tests do; that was said after the processes had run them, which for the gate is an
    hour. The whole collection is read BEFORE a process is started. Here the pinned sequences
    are skipped whole while they are collected (as an ``importorskip`` at the top of their
    file does it) beside the SDK bridge, which collects: pytest ends the collection with 0.
    The command starts no process, writes the tally of that run all the same, says why first
    and once that nothing was run, and ends with 2."""
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    (plugins / 'skips_a_file.py').write_text(SKIPS_A_FILE.format(file=PATH))
    with_it = interpreter_that(tmp_path, f'PYTHONPATH="$PYTHONPATH:{plugins}"', 'export PYTHONPATH')
    results = tmp_path / 'results'
    done = runner('tier1', '--shards', '2', '--results', str(results), '--only', PATH, BRIDGE, '--', '-p',
                  'skips_a_file', MMR_PY=str(with_it))
    assert done.returncode == 2, done.stdout[-3000:] + done.stderr[-3000:]
    collected = tally.load((results / 'whole.jsonl').read_text())
    assert collected.exitstatus == 0 and collected.skipped == (PATH,) and len(collected.collected) > 50
    assert {test.split('::')[0] for test in collected.collected} == {BRIDGE}
    # No process was started: there is no part, no log and no status of one.
    assert sorted(path.name for path in results.iterdir()) == ['home', 'logs', 'plan.tsv', 'tally.json', 'whole.jsonl',
                                                               'whole.log']
    assert sorted(path.name for path in (results / 'logs').iterdir()) == ['whole']
    skipped = (f"collecting the run whole: ['{PATH}'] were skipped while they were collected: their tests are in no "
               f"collection, and nobody was to run them")
    made = json.loads((results / 'tally.json').read_text())
    assert made['faults'] == [skipped, tally.NOT_STARTED]
    assert made['tests'] == {'collected': len(collected.collected), 'run': 0, 'ended': {}} and made['red'] == []
    assert f'no evidence: {skipped}' in done.stderr and 'no process of it is started' in done.stderr
    said = done.stdout.splitlines()
    assert said[1].endswith(': EVIDENCE OF NOTHING') and said[2:4] == [
        f'  no evidence: {skipped}', f'  no evidence: {tally.NOT_STARTED}']
    assert not [line for line in said if line.startswith('  shard ')]


def test_the_whole_collection_is_held_to_the_run_before_a_process_is_started_and_a_tally_says_what_it_says(
        tmp_path, capsys):
    """The two things the command asks of this module beside planning and putting together.
    ``collected``: the whole collection, held to what was asked for, before a process is
    started (0, or 2 with every reason). ``status``: what a tally that was written says, read
    back off the file, which is what the command ends with. And putting together a run of
    which no process was started is refused where nothing is wrong with its collection."""
    asked = ['--tier', '1', '--shards', '1', '--only', PATH, '--results', str(tmp_path), '--root', str(REPOSITORY)]
    assert tally.main(['collected', *asked]) == 2
    assert 'no evidence: the run was not collected whole' in capsys.readouterr().err
    start = {'kind': 'start', 'tests': [f'{PATH}::test_it'], 'tier': '1', 'shard': '', 'resolved': '1',
             'events': 'memory', 'hash_seed': '', 'python': '3.12.0',
             'trader': str(REPOSITORY / 'trader' / '__init__.py'),
             'harness': str(REPOSITORY / 'tests' / 'execution_model' / '__init__.py')}
    end = {'kind': 'end', 'exitstatus': 0, 'faults': [], 'seconds': 1.0, 'cpu': 1.0}
    (tmp_path / 'whole.jsonl').write_text(json.dumps(start) + '\n' + json.dumps(end) + '\n')
    assert tally.main(['collected', *asked]) == 0 and capsys.readouterr().err == ''
    for spoilt, expected in (({'skipped': [PATH]}, 'were skipped while they were collected'),
                             ({'resolved': '2', 'events': 'duckdb'}, "the harness's catalogue made tier '2' of it"),
                             ({'trader': '/elsewhere/trader/__init__.py'}, 'trader was imported from /elsewhere'),
                             ({'shard': '1/2'}, "was collected whole in tier '1' and shard '1/2'")):
        (tmp_path / 'whole.jsonl').write_text(json.dumps({**start, **spoilt}) + '\n' + json.dumps(end) + '\n')
        assert tally.main(['collected', *asked]) == 2
        assert expected in capsys.readouterr().err, spoilt
    assert tally.main(['collected', '--tier', '1', '--shards', '1', '--only', PATH, '--results', str(tmp_path)]) == 2
    assert 'refused: a run is of a tree' in capsys.readouterr().err
    # A run of which nothing was started is one whose collection said why: with nothing wrong, there is no run.
    (tmp_path / 'whole.jsonl').write_text(json.dumps(start) + '\n' + json.dumps(end) + '\n')
    assert tally.main(['merge', *asked, '--not-started', '--out', str(tmp_path / 'tally.json')]) == 2
    assert 'no process of the run was started, and nothing is wrong with its whole collection' in (
        capsys.readouterr().err) and not (tmp_path / 'tally.json').exists()
    # What a tally says, as a status: 0, 1, 2; and 2 for what is no tally, or is not there.
    green = merge(2, PLANNED, whole(), green_parts(), root=TREE)
    parts = green_parts()
    failed_in(1)(parts)
    red = merge(2, PLANNED, whole(), parts, root=TREE, statuses=[0, 1])
    nothing = merge(2, PLANNED, whole(), green_parts()[:1] + [None], root=TREE)
    for name, made, status in (('green', green, 0), ('red', red, 1), ('nothing', nothing, 2)):
        (tmp_path / f'{name}.json').write_text(json.dumps(made))
        assert tally.main(['status', str(tmp_path / f'{name}.json')]) == status == status_of(made)
        assert capsys.readouterr().out == ''                    # (a status, and nothing else)
    (tmp_path / 'other.json').write_text('{"a": 1}')
    assert tally.main(['status', str(tmp_path / 'other.json')]) == 2
    assert 'is no tally of a run' in capsys.readouterr().err
    assert tally.main(['status', str(tmp_path / 'none.json')]) == 2 and tally.main(['show', str(tmp_path)]) == 2
    capsys.readouterr()
    # ... and where the program itself fails, that is no red run either: it is said, and is 2.
    def broken(arguments=None):
        raise RuntimeError('an error nobody thought of')
    original, tally.main = tally.main, broken
    try:
        assert tally._as_a_program() == 2
    finally:
        tally.main = original
    assert 'an error nobody thought of' in capsys.readouterr().err


def test_showing_a_tally_ends_as_the_tally_says_and_with_2_where_there_is_none(tmp_path):
    """``show``, through the command: 0 for a green tally, 1 for a red one, 2 for one that is
    evidence of nothing; and 2 where what is named is no tally or is not there. (1 is never
    the status of anything but a tally that says red.)"""
    parts = green_parts()
    failed_in(1)(parts)
    for name, made, status, verdict in (
            ('green', merge(2, PLANNED, whole(), green_parts(), root=TREE), 0, 'GREEN'),
            ('red', merge(2, PLANNED, whole(), parts, root=TREE, statuses=[0, 1]), 1, 'RED'),
            ('nothing', merge(2, PLANNED, whole(), green_parts()[:1] + [None], root=TREE), 2, 'EVIDENCE OF NOTHING')):
        (tmp_path / f'{name}.json').write_text(json.dumps(made))
        shown = runner('show', str(tmp_path / f'{name}.json'))
        assert shown.returncode == status and shown.stdout.splitlines()[0].endswith(f': {verdict}'), shown.stderr
    (tmp_path / 'other.json').write_text('{"a": 1}')
    for name in ('other.json', 'none.json'):
        shown = runner('show', str(tmp_path / name))
        assert shown.returncode == 2 and shown.stdout == '' and 'refused: ' in shown.stderr, (name, shown.stderr)


def test_a_path_is_meant_from_where_the_command_is_called_and_not_from_the_tree(tmp_path):
    """The command runs in the tree whatever directory it is called from, and a path it is
    given is meant where it was called: the results and the tally of a run named by a relative
    path are written there, and a tally is shown from there. (Read from the tree, the same
    words would name a place inside it, which is refused; every other test here names its
    paths in full.)"""
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    done = runner('tier1', '--shards', '1', '--results', 'results', '--tally', 'kept/tally.json', '--only', PATH,
                  '--', '-k', ONE_TEST, cwd=elsewhere)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    assert (elsewhere / 'results' / 'tally.json').read_text() == (elsewhere / 'kept' / 'tally.json').read_text()
    assert not (REPOSITORY / 'results').exists() and not (REPOSITORY / 'kept').exists()
    shown = runner('show', 'kept/tally.json', cwd=elsewhere)
    assert shown.returncode == 0 and shown.stdout.splitlines()[0].endswith(': GREEN'), shown.stderr
    assert runner('show', 'kept/tally.json').returncode == 2                # (from the tree there is no such file)


def test_a_run_that_cannot_be_written_where_it_is_asked_for_is_refused_with_2_before_anything_is_started(tmp_path):
    """THE REVIEW'S FINDING: asked to write its results where a FILE is, the command ended with
    1 (``mkdir: File exists``); and asked to write its tally under a file, it ran, printed
    GREEN, and then ended with 1. 1 is the status of a run that is evidence and is red. Where
    a run cannot be written down as it is asked for, that is known before anything is started:
    it is refused with 2, it says what cannot be written, and nothing is made."""
    afile, adir, locked = tmp_path / 'afile', tmp_path / 'adir', tmp_path / 'locked'
    afile.write_text('')
    adir.mkdir()
    locked.mkdir()
    locked.chmod(0o555)
    results = str(tmp_path / 'results')
    try:
        for arguments, expected in (
                (['--results', str(afile)], 'the run cannot be written to'),
                (['--results', str(afile / 'under')], 'the run cannot be written to'),
                (['--results', str(locked / 'results')], 'the run cannot be written to'),
                (['--results', results, '--tally', str(afile / 'kept' / 'tally.json')],
                 'the tally cannot be written to'),
                (['--results', results, '--tally', str(adir)], 'the tally cannot be written to'),
                (['--results', results, '--tally', str(locked / 'tally.json')], 'the tally cannot be written to')):
            done = runner('tier1', '--shards', '1', *arguments, '--only', PATH, '--', '-k', ONE_TEST)
            assert done.returncode == 2, (arguments, done.returncode, done.stdout, done.stderr)
            assert f'run_execution_model: refused: {expected}' in done.stderr and done.stdout == '', arguments
            assert sorted(path.name for path in tmp_path.iterdir()) == ['adir', 'afile', 'locked'], arguments
            assert afile.read_text() == '' and list(adir.iterdir()) == [] and list(locked.iterdir()) == []
    finally:
        locked.chmod(0o755)


def test_a_tally_that_cannot_be_written_where_it_was_asked_for_ends_a_green_run_with_2(tmp_path):
    """... and where it turns out only at the END that the tally cannot be written where it was
    asked for (here a file is put in the place of its directory while the run is on), the run
    is what its own tally in the results says, GREEN; the command says that it was not written
    down where it was asked for, and ends with 2. It ended with 1 after printing GREEN."""
    kept = tmp_path / 'kept'
    in_the_way = interpreter_that(tmp_path, f'case "$*" in *"execution_model.tally merge"*) : > "{kept}" ;; esac')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--tally',
                  str(kept / 'tally.json'), '--only', PATH, '--', '-k', ONE_TEST, MMR_PY=str(in_the_way))
    assert done.returncode == 2, (done.returncode, done.stdout[-2000:], done.stderr[-2000:])
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert made['green'] and [line for line in done.stdout.splitlines() if line.endswith(': GREEN')]
    assert kept.is_file() and 'the tally, as well' not in done.stdout
    told = ' '.join(done.stderr.split())
    assert 'run_execution_model: the tally could not be written to' in told and 'which says status 0' in told
    assert 'the run was not written down where it was asked for' in told


def test_a_command_of_the_scripts_own_that_fails_ends_it_with_2_and_never_with_the_status_of_a_red_run(tmp_path):
    """What holds all of it: the script ends as it MEANS to (0, 1, 2, 130) or it ends with 2.
    Under ``set -e`` a command of its own that failed ended it with that command's status,
    which for nearly every program is 1. Here ``mkdir`` fails for the HOME the processes of
    the run are given (a ``mkdir`` put first on the path, which is the real one for anything
    else): nothing was collected and nothing ran, the command says that a command of its own
    failed, and ends with 2."""
    stubs = tmp_path / 'bin'
    stubs.mkdir()
    real = shutil.which('mkdir')
    (stubs / 'mkdir').write_text(
        f'#!/bin/sh\ncase "$*" in */results/home) echo "mkdir: it cannot be made" >&2; exit 1 ;; esac\n'
        f'exec "{real}" "$@"\n')
    (stubs / 'mkdir').chmod(0o755)
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-k',
                  ONE_TEST, PATH=f'{stubs}{os.pathsep}{os.environ["PATH"]}')
    assert done.returncode == 2, (done.returncode, done.stdout[-2000:], done.stderr[-2000:])
    assert 'mkdir: it cannot be made' in done.stderr
    assert 'run_execution_model: a command of its own failed' in done.stderr
    assert sorted(path.name for path in (tmp_path / 'results').iterdir()) == ['plan.tsv']
    # The command says so of itself, where its statuses are said.
    head = ' '.join(RUNNER.read_text().split('set -euo pipefail')[0].replace('#', ' ').split())
    assert '1 is the status of a run that IS evidence and is red, and of nothing else' in head
    assert 'or a command of this script\'s own failed' in head and '130 interrupted (SIGINT, SIGTERM, SIGHUP)' in head


MEANS_TO = "trap 'unmeant $?' EXIT\n"       # the last line of how the command ends: what follows it is the command
# what the script then does -> the status it ends with
ENDS = {
    'ends 0': 0, 'ends 1': 1, 'ends 2': 2, 'ends 130': 130,             # as it means to
    'refused "it cannot be done"': 2,
    'false': 2,                                                         # a command of its own fails
    'mkdir /dev/null/cannot': 2,
    'a_command_nobody_has': 2,
    'f() { false; }; f': 2,                                             # ... inside a function
    'made=$(false); echo "$made"': 2,                                   # ... inside a substitution
    'echo "$A_VARIABLE_NOBODY_HAS_SET"': 2,                             # a variable that is not set
    'exit 0': 2, 'exit 1': 2,                                           # an end it did not mean
    'true': 2,                                                          # the end of the file
}


@pytest.mark.parametrize('shell', ['bash', '/bin/bash'])
def test_the_script_ends_as_it_means_to_or_with_2_whatever_the_shell_had_in_hand(shell, tmp_path):
    """How the command ends, held on the head of the command itself (everything up to where it
    says how it ends, with one line after it): it ends with 0, 1, 2 or 130 where it means to,
    and with 2 wherever anything else ends it. Under both shells it is run by: /bin/bash on a
    Mac is 3.2, which ends on a variable that is not set WITH A STATUS OF 0 IN HAND, so that
    "anything that did not end with 0 was unmeant" let that end as a green run does."""
    source = RUNNER.read_text()
    assert source.count(MEANS_TO) == 1
    head = source.split(MEANS_TO)[0] + MEANS_TO + 'refused() { echo "refused: $*" >&2; ends 2; }\n'
    (tmp_path / 'scripts').mkdir()
    script = tmp_path / 'scripts' / 'the-head-of-the-command.sh'
    ended = {}
    for line in ENDS:
        script.write_text(head + line + '\n')
        done = subprocess.run([shell, str(script)], capture_output=True, text=True, timeout=60, cwd=tmp_path,
                              env=environment())
        ended[line] = done.returncode
        meant = line.startswith(('ends ', 'refused '))
        assert ('a command of its own failed' in done.stderr) is not meant, (line, done.stderr)
    assert ended == ENDS


def test_the_command_ends_with_what_the_tally_says_and_not_with_what_writing_it_ended_with(tmp_path):
    """The status of a run is its tally's, read back off the file that was written. Here the
    program that puts the parts together writes the tally of a green run and then ends with 1
    (as it does when the pipe it prints to is closed under its last line): the command says
    that the two differ, and ends with 0, as the tally says. Ending with whatever that program
    ended with made such a run RED."""
    after = interpreter_that(
        tmp_path, f'case "$*" in *"execution_model.tally merge"*) "{sys.executable}" "$@"; exit 1 ;; esac')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-k',
                  ONE_TEST, MMR_PY=str(after))
    assert done.returncode == 0, (done.returncode, done.stdout[-2000:], done.stderr[-2000:])
    assert json.loads((tmp_path / 'results' / 'tally.json').read_text())['green']
    assert ('putting the parts together ended with status 1, and the tally it wrote says 0' in
            ' '.join(done.stderr.split()))


CLAIMS_ANOTHER_TIER = '''
from execution_model import catalogue

catalogue.tier = lambda: 3
catalogue.events = lambda of_tier=None: 'duckdb'
'''


def test_a_run_is_held_to_the_tier_the_catalogue_makes_of_it_and_not_to_the_variable_alone(tmp_path):
    """The tier a process is STARTED in is a variable of its environment, and the tally used to
    hold a process to that variable and to nothing else. What a process RUNS is what the
    harness's catalogue makes of it, asked in the process. Here a plugin makes the catalogue
    answer tier 3, on production's event table, in a run that is started in tier 1: the
    variable says 1 in every process. The run is evidence of nothing, and says what the
    catalogue made of it; and it is not started to be told so."""
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    (plugins / 'claims_another_tier.py').write_text(CLAIMS_ANOTHER_TIER)
    with_it = interpreter_that(tmp_path, f'PYTHONPATH="$PYTHONPATH:{plugins}"', 'export PYTHONPATH')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-p',
                  'claims_another_tier', '-k', ONE_TEST, MMR_PY=str(with_it))
    assert done.returncode == 2, done.stdout[-3000:] + done.stderr[-3000:]
    collected = tally.load((tmp_path / 'results' / 'whole.jsonl').read_text())
    assert (collected.tier, collected.resolved, collected.events) == ('1', '3', 'duckdb')
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert made['faults'] == [
        "collecting the run whole: the harness's catalogue made tier '3' of it, on the event table 'duckdb'; the "
        "run was asked for in tier 1", tally.NOT_STARTED]
    assert made['events'] == 'duckdb' and not (tmp_path / 'results' / 'shard-1.jsonl').exists()


def of_the_run(token: str) -> list:
    """The pytest processes that are running with ``token`` among their arguments."""
    listed = subprocess.run(['ps', '-Ao', 'pid=,command='], capture_output=True, text=True, check=True).stdout
    return [line.strip() for line in listed.splitlines() if token in line and ' -m pytest ' in line]


@pytest.mark.parametrize('sent', [signal.SIGTERM, signal.SIGINT, signal.SIGHUP], ids=['SIGTERM', 'SIGINT', 'SIGHUP'])
def test_a_run_that_is_interrupted_ends_with_130_stops_its_processes_and_writes_no_tally(tmp_path, sent):
    """A signal while the processes of a run are running (SIGTERM, as a supervisor sends it;
    SIGINT, as a terminal does; SIGHUP, as a terminal that is closed does): the command stops
    them, says that there is no verdict, writes no tally, and ends with 130, which is neither
    green, red, nor evidence of nothing. (With ``exit 130`` made ``exit 0`` in the command,
    every test here passed: an interrupted gate that ended as a green one.)

    The command is started with the signal as a process is given it by a terminal: a shell
    cannot catch a signal that was being ignored when it was started, and these tests may
    themselves be run where one is (SIGINT in the background of a script, SIGHUP under
    ``nohup``).

    The run that is interrupted is every scenario of the exploration in tier 1, in two
    processes: minutes of work each, and interrupted as soon as they have begun. So "it stops
    its processes" is held to processes that are gone AT ONCE and whose parts have no last
    line. (It was first held to a run of a few seconds and to a wait of a minute: a command
    that left its processes running passed, because they had ended by themselves.)"""
    token = f'interrupted_{os.getpid()}_{time.monotonic_ns()}'
    results = tmp_path / 'results'
    process = subprocess.Popen(
        [str(RUNNER), 'tier1', '--shards', '2', '--results', str(results), '--only', EXPLORE, '--', '-k',
         f'test_every_sequence_of_a_scenario or {token}'], cwd=REPOSITORY, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, env=environment(MMR_PY=sys.executable), start_new_session=True,
        preexec_fn=lambda: signal.signal(sent, signal.SIG_DFL))
    try:
        # Both processes have collected their tests (the first line of each part is written then) and are
        # running them: that is when it is interrupted.
        deadline = time.monotonic() + 240
        while not all((results / f'shard-{index}.jsonl').is_file() and (results / f'shard-{index}.jsonl').stat().st_size
                      for index in (1, 2)):
            assert process.poll() is None, 'the run ended before it could be interrupted'
            assert time.monotonic() < deadline, 'the processes of the run did not get as far as collecting'
            time.sleep(0.2)
        assert len(of_the_run(token)) == 2 and process.poll() is None
        process.send_signal(sent)                               # (to the command alone, as a supervisor does)
        _out, err = process.communicate(timeout=120)
        assert process.returncode == 130, (process.returncode, err)
        assert 'run_execution_model: interrupted: the processes of the run were stopped. There is no verdict' in err
        assert not (results / 'tally.json').exists() and not list(results.glob('shard-*.status'))
        deadline = time.monotonic() + 10
        while of_the_run(token):
            assert time.monotonic() < deadline, f'processes of the run are still running: {of_the_run(token)}'
            time.sleep(0.2)
        for index in (1, 2):                                    # (stopped: neither was left to end by itself)
            assert tally.load((results / f'shard-{index}.jsonl').read_text()).exitstatus is None
    finally:
        stopped(process)                                        # (whatever this test found: nothing is left running)
        process.communicate()


def test_a_pipe_that_is_closed_under_the_command_ends_it_with_2_and_leaves_no_process_of_the_run_running(tmp_path):
    """``scripts/run_execution_model.sh | head``: whoever reads what the command says goes away
    while the run is on. The next line the command prints is a write that fails. It is a
    command of its own that failed: it says so (to whoever reads its errors), stops the
    processes of the run, writes no tally and ends with 2. Left to the signal a closed pipe
    sends, the shell ended where it stood, with that signal's status, and the processes of
    the run went on for as long as they had to run with nobody to put their parts together.
    (Here the first process has one small test and the second the whole of the SDK bridge:
    the line that fails is the one that says the first has ended.)"""
    token = f'closed_pipe_{os.getpid()}_{time.monotonic_ns()}'
    results = tmp_path / 'results'
    process = subprocess.Popen(
        [str(RUNNER), 'tier1', '--shards', '2', '--results', str(results), '--only', PATH, BRIDGE, '--', '-k',
         f'{ONE_TEST} or test_execution_model_bridge or {token}'], cwd=REPOSITORY, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, env=environment(MMR_PY=sys.executable), start_new_session=True)
    try:
        assert process.stdout.readline().startswith('execution model: A PART of tier 1 in 2 process(es)')
        process.stdout.close()                                  # (nobody reads what it says from here on)
        err = process.stderr.read()                             # ... until it has ended
        assert process.wait(timeout=240) == 2, (process.returncode, err)
        assert 'Broken pipe' in err and 'run_execution_model: a command of its own failed' in err, err
        assert not (results / 'tally.json').exists()
        # The first process had ended (that is the line that could not be said) and the second, with the whole
        # of the bridge's tests to run, was stopped: its part has no last line, and it is not running.
        assert (results / 'shard-1.jsonl').is_file() and tally.load((results / 'shard-1.jsonl').read_text()).exitstatus == 0
        deadline = time.monotonic() + 10
        while of_the_run(token):
            assert time.monotonic() < deadline, f'processes of the run are still running: {of_the_run(token)}'
            time.sleep(0.2)
        assert tally.load((results / 'shard-2.jsonl').read_text()).exitstatus is None
    finally:
        stopped(process)
        process.wait()


def test_a_run_that_is_interrupted_before_its_processes_are_started_or_after_they_have_ended_ends_with_130_too(
        tmp_path):
    """130 is what the command ends with whenever it is interrupted, and not only while its
    processes run. WHILE THE RUN IS COLLECTED (the signal is sent as soon as the collection
    has begun): the shell waits for the collection, starts no process, and ends with 130.
    WHILE THE TALLY IS WRITTEN (the program that puts the parts together sends the signal to
    the command before it does anything): the tally is written, the command says that it
    was interrupted and that the tally, if it is there, is the run's, and ends with 130. Left
    to what the shell does with a signal nobody catches, each ended as a command of its own
    that failed, or as a process that was killed."""
    results = tmp_path / 'collecting'
    process = subprocess.Popen(
        [str(RUNNER), 'tier1', '--shards', '1', '--results', str(results), '--only', PATH, '--', '-k', ONE_TEST],
        cwd=REPOSITORY, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        env=environment(MMR_PY=sys.executable), start_new_session=True)
    try:
        deadline = time.monotonic() + 120
        while not (results / 'whole.log').exists():
            assert process.poll() is None and time.monotonic() < deadline, 'the run did not get as far as collecting'
            time.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        _out, err = process.communicate(timeout=120)
        assert process.returncode == 130, (process.returncode, err)
        assert 'run_execution_model: interrupted: the processes of the run were stopped. There is no verdict' in err
        assert not (results / 'tally.json').exists() and not list(results.glob('shard-*'))
    finally:
        stopped(process)
        process.communicate()
    at_the_end = interpreter_that(tmp_path, 'case "$*" in *"execution_model.tally merge"*) kill -TERM $PPID ;; esac')
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'finishing'), '--only', PATH, '--', '-k',
                  ONE_TEST, MMR_PY=str(at_the_end))
    assert done.returncode == 130, (done.returncode, done.stdout[-2000:], done.stderr[-2000:])
    assert json.loads((tmp_path / 'finishing' / 'tally.json').read_text())['green']
    assert 'run_execution_model: interrupted while the tally of the run was being written' in done.stderr
    assert 'There is no verdict' not in done.stderr


# What every one of these asks for beside what is refused: a PLAN and nothing run, or one small test. The
# command they are refused by is the gate: asked with nothing else, a refusal that no longer refuses would
# start the whole of tier 2 from inside this test (a wrong version of the command did, while these tests were
# being written: `--shards 02` ran, and its processes outlived the test that started them).
NOTHING_RUN, ONE_SMALL_TEST = ['--plan'], ['--only', PATH, '--', '-k', ONE_TEST]
REFUSED = {
    'a command that is none': (['tier4', *NOTHING_RUN], "there is no command 'tier4'"),
    'an option that is none': (['tier2', '--fast', *NOTHING_RUN], "there is no option '--fast'"),
    'more processes than the machine is shared for': (['--shards', '5', *NOTHING_RUN], '1 to 4 processes at a time'),
    'a number of processes that is no number': (
        ['--shards', 'many', *NOTHING_RUN], "--shards takes a number, not 'many'"),
    'a seed that is no number': (['--hash-seed', 'x', *NOTHING_RUN], "--hash-seed takes a number, not 'x'"),
    # (a number is written as one: `02` shards ran everything and was then evidence of nothing, `08` is no
    # number to the shell's arithmetic, and `010` is eight)
    'a number of processes with a zero before it': (
        ['--shards', '02', *NOTHING_RUN], "--shards takes a number, not '02'"),
    'a seed with a zero before it': (['--hash-seed', '08', *NOTHING_RUN], "--hash-seed takes a number, not '08'"),
    'a seed that the shell would read as another number': (
        ['--hash-seed', '010', *NOTHING_RUN], "--hash-seed takes a number, not '010'"),
    'a file that is not the model\'s': (
        ['--only', 'tests/test_sdk.py', *NOTHING_RUN], 'are no test files of the model'),
    'results inside the tree': (['--results', 'tests/results', *ONE_SMALL_TEST], 'is inside the tree'),
    'a tally inside the tree': (['--tally', str(REPOSITORY / 'tally.json'), *ONE_SMALL_TEST], 'is inside the tree'),
    'results where something that is no directory is': (
        ['--results', os.devnull, *ONE_SMALL_TEST], 'the run cannot be written to'),
    'a tally under something that is no directory': (
        ['--tally', f'{os.devnull}/kept/tally.json', *ONE_SMALL_TEST], 'the tally cannot be written to'),
    'show with no tally': (['show'], 'show takes one tally'),
}


@pytest.mark.parametrize('what', sorted(REFUSED))
def test_what_the_command_cannot_run_as_asked_it_refuses_with_2_before_anything_is_written(what, tmp_path):
    arguments, expected = REFUSED[what]
    done = runner(*arguments, TMPDIR=str(tmp_path))
    assert done.returncode == 2 and expected in done.stderr, (done.returncode, done.stdout, done.stderr)
    # Nothing was made: not where it was asked to write, and not where a run is written by default.
    assert not (REPOSITORY / 'tests' / 'results').exists() and not (REPOSITORY / 'tally.json').exists()
    assert list(tmp_path.iterdir()) == [], 'a run that was refused made something where runs are written'


def test_the_plan_is_said_and_nothing_is_run(tmp_path):
    done = runner('--plan', TMPDIR=str(tmp_path))                           # no command: tier 2
    assert done.returncode == 0 and list(tmp_path.iterdir()) == []
    assert done.stdout.splitlines() == [
        f'shard {index}/4: {" ".join(files)}' for index, files in enumerate(plan(tally.files_of(2), 4), 1)]
    deepest = runner('tier3', '--shards', '2', '--plan', cwd=tmp_path)      # (from anywhere)
    assert deepest.stdout.splitlines() == [
        f'shard {index}/2: {" ".join(files)}' for index, files in enumerate(plan(tally.files_of(3), 2), 1)]
    alone = runner('tier1', '--only', PATH, '--plan')
    assert alone.stdout.splitlines() == [f'shard 1/4: {PATH}'] + [f'shard {index}/4: (nothing)' for index in (2, 3, 4)]


def test_the_second_command_is_the_kill_matrix_as_it_is():
    """``kill`` hands whatever follows to ``scripts/execution_kill_matrix.py``: its rows, its
    options and its exit status are the matrix's own. (``--list`` runs nothing.)"""
    listed = runner('kill', '--list')
    assert listed.returncode == 0, listed.stderr
    rows = [line.split()[0] for line in listed.stdout.splitlines() if line.strip()]
    assert rows == [seeds.UNMODIFIED] + [name for name in seeds.SEEDS if name != seeds.UNMODIFIED]
    unknown = runner('kill', 'NO-SUCH-ROW', '--list')
    assert unknown.returncode != 0 and 'NO-SUCH-ROW' in unknown.stderr + unknown.stdout


def test_the_command_is_a_script_that_can_be_run_and_says_what_it_takes():
    assert RUNNER.stat().st_mode & stat.S_IXUSR and RUNNER.read_text().startswith('#!/usr/bin/env bash\n')
    for shell in ('bash', '/bin/bash'):                                     # (the second is 3.2 on a Mac)
        assert subprocess.run([shell, '-n', str(RUNNER)], capture_output=True).returncode == 0
    said = runner('--help')
    assert said.returncode == 0 and said.stdout.splitlines()[0].startswith('The execution model, from one command')
    for word in ('tier1|tier3', 'show TALLY.json', 'kill [ROW ...]', '--shards N', '--results DIR', '--tally FILE',
                 '--hash-seed N', '--only FILE ...', '--plan', '-- ARG ...'):
        assert word in said.stdout, word
    assert said.stdout.splitlines()[-1].startswith('  -- ARG ...')         # (the usage ends where the options do)
    missing = runner('--plan', MMR_PY='/no/such/python')
    assert missing.returncode == 2 and 'no interpreter at /no/such/python' in missing.stderr
    # ... and an interpreter is a file that can be run: a directory can be "executed" by the shell's own test.
    for command in (['--plan'], ['show', 'tally.json'], ['kill', '--list']):
        no_file = runner(*command, MMR_PY=str(REPOSITORY / 'scripts'))
        assert no_file.returncode == 2 and f'no interpreter at {REPOSITORY / "scripts"}' in no_file.stderr, command


def test_the_runner_runs_under_its_own_tier_and_selection_whatever_it_inherits(tmp_path):
    """A tier, a shard, a selection or a recorder's file in the caller's environment is not the
    run's: the run is the one that was asked for on the command line."""
    done = runner('tier1', '--shards', '1', '--results', str(tmp_path / 'results'), '--only', PATH, '--', '-k',
                  'test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire',
                  MMR_EXEC_MODEL_TIER='3', MMR_EXEC_MODEL_SHARD='2/7', PYTEST_ADDOPTS='-k nothing_at_all',
                  PYTHONHASHSEED='99', **{tally.PART: str(tmp_path / 'stray.jsonl')})
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
    made = json.loads((tmp_path / 'results' / 'tally.json').read_text())
    assert made['green'] and made['tests'] == {'collected': 1, 'run': 1, 'ended': {'passed': 1}}
    assert made['processes'][0]['hash_seed'] == '1' and not (tmp_path / 'stray.jsonl').exists()
    part_of_it = tally.load((tmp_path / 'results' / 'shard-1.jsonl').read_text())
    assert (part_of_it.tier, part_of_it.shard) == ('1', '')


# ---------------------------------------------------------------------------
# The hook
# ---------------------------------------------------------------------------

def test_tier_2_is_a_manual_stage_hook_that_runs_the_command_and_is_in_no_other_stage():
    """Tier 2 is most of two hours of CPU: it is no hook of a commit. And the push hook this
    repository installs is its own (``scripts/install_git_hooks.py``: the credential guard), not
    pre-commit's dispatcher, so a hook of pre-commit's ``pre-push`` stage would be wired to
    nothing and would look as if it ran. So: manual stage, like the symbolic check beside it,
    run by name; and held here so that it stays the command it says it is."""
    config = yaml.safe_load((REPOSITORY / '.pre-commit-config.yaml').read_text())
    hooks = {hook['id']: hook for repository in config['repos'] for hook in repository['hooks']}
    hook = hooks['execution-model-tier2']
    assert hook['stages'] == ['manual'] and hook['language'] == 'system' and hook['pass_filenames'] is False
    assert hook['entry'] == 'scripts/run_execution_model.sh tier2'
    assert hook['always_run'] is True           # (or it is skipped wherever no file is staged: see below)
    assert 'pre-push' not in config['default_install_hook_types']
    assert not [name for name, each in hooks.items() if 'pre-push' in each.get('stages', [])]
    # What was there is as it was: the guards of a commit, and the other manual-stage gate.
    # (Two guards joined on the trunk: real account ids in what is staged, and in a commit message.)
    assert list(hooks) == ['env-credentials-guard', 'private-values-guard', 'private-values-message',
                           'invariants-guard', 'invariants-revision-evidence', 'ty-gate', 'crosshair-check',
                           'execution-model-tier2']
    assert hooks['crosshair-check']['stages'] == ['manual']
    assert hooks['invariants-revision-evidence']['stages'] == ['commit-msg']


def test_pre_commit_runs_the_hook_by_name_in_the_manual_stage_and_in_no_other(tmp_path):
    """The configuration as pre-commit itself reads it, in a repository of its own: this
    repository's ``.pre-commit-config.yaml`` to the byte, and in the place of the command a
    stand-in that writes down what it was run with. Run by name in the manual stage, the hook
    runs the command once, from the root, with ``tier2`` and no file names. In the stage of a
    commit and in the stage of a push there is no such hook, so neither runs it."""
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('GIT_', 'PRE_COMMIT_')) and key != 'SKIP'}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull, PRE_COMMIT_HOME=str(tmp_path / 'hook-cache'))
    root = tmp_path / 'work'
    (root / 'scripts').mkdir(parents=True)

    def git(*arguments):
        subprocess.run(['git', *arguments], cwd=root, env=env, capture_output=True, text=True, check=True)

    def pre_commit(*arguments) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, '-m', 'pre_commit', 'run', *arguments, '--all-files'], cwd=root,
                              env=env, capture_output=True, text=True, timeout=120)

    git('init', '--quiet')
    git('config', 'user.name', 'Hook Test')
    git('config', 'user.email', 'hook-test@example.invalid')
    (root / '.pre-commit-config.yaml').write_bytes((REPOSITORY / '.pre-commit-config.yaml').read_bytes())
    stand_in = root / 'scripts' / 'run_execution_model.sh'
    stand_in.write_text('#!/bin/sh\nprintf "%s|%s\\n" "$PWD" "$*" >> ran.txt\n')
    stand_in.chmod(0o755)
    git('add', '.')
    ran = root / 'ran.txt'

    by_name = pre_commit('execution-model-tier2', '--hook-stage', 'manual')
    assert by_name.returncode == 0, by_name.stdout + by_name.stderr
    assert ran.read_text() == f'{root.resolve()}|tier2\n'
    ran.unlink()

    at_a_commit = pre_commit('execution-model-tier2')                  # the stage of a commit
    assert at_a_commit.returncode != 0 and not ran.exists()
    assert 'No hook with id `execution-model-tier2` in stage `pre-commit`' in at_a_commit.stdout + at_a_commit.stderr
    at_a_push = pre_commit('execution-model-tier2', '--hook-stage', 'pre-push')
    assert at_a_push.returncode != 0 and not ran.exists()
    assert 'No hook with id `execution-model-tier2` in stage `pre-push`' in at_a_push.stdout + at_a_push.stderr


DOCUMENT = REPOSITORY / 'docs' / 'EXECUTION_MODEL.md'
THROUGH_PRE_COMMIT = re.compile(r'uv run pre-commit run execution-model-tier2[^`\n]*')


def the_command_as_it_is_written() -> list:
    """The way to run the gate through pre-commit, read out of where it is written: the
    document's table of commands and the comment above the hook. They say the same thing, once
    each; what is handed back is its arguments, after ``uv run pre-commit``."""
    in_the_document = THROUGH_PRE_COMMIT.findall(DOCUMENT.read_text())
    above_the_hook = THROUGH_PRE_COMMIT.findall((REPOSITORY / '.pre-commit-config.yaml').read_text())
    assert len(in_the_document) == 1 and [each.strip() for each in above_the_hook] == [in_the_document[0].strip()], (
        in_the_document, above_the_hook)
    words = in_the_document[0].split()
    assert words[:3] == ['uv', 'run', 'pre-commit']
    return words[3:]


class Hooked:
    """A repository of its own with this repository's ``.pre-commit-config.yaml`` to the byte, a
    tracked file that stands for the order path, and in the place of the command a stand-in
    that writes down what it was run with and what the order path held while it ran."""

    def __init__(self, tmp_path: Path):
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(('GIT_', 'PRE_COMMIT_')) and key != 'SKIP'}
        self.env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                        PRE_COMMIT_HOME=str(tmp_path / 'hook-cache'))
        self.root = tmp_path / 'work'
        (self.root / 'scripts').mkdir(parents=True)
        (self.root / 'trader').mkdir()
        self.git('init', '--quiet')
        self.git('config', 'user.name', 'Hook Test')
        self.git('config', 'user.email', 'hook-test@example.invalid')
        (self.root / '.pre-commit-config.yaml').write_bytes((REPOSITORY / '.pre-commit-config.yaml').read_bytes())
        stand_in = self.root / 'scripts' / 'run_execution_model.sh'
        stand_in.write_text('#!/bin/sh\nprintf "%s|%s|%s\\n" "$PWD" "$*" "$(cat trader/order_path.py)" >> ran.txt\n')
        stand_in.chmod(0o755)
        self.order_path = self.root / 'trader' / 'order_path.py'
        self.order_path.write_text('COMMITTED\n')
        (self.root / '.gitignore').write_text('ran.txt\n')
        self.git('add', '.')
        self.git('commit', '--quiet', '-m', 'the tree')         # (a repository of its own: no hook is installed in it)

    def git(self, *arguments) -> str:
        return subprocess.run(['git', *arguments], cwd=self.root, env=self.env, capture_output=True, text=True,
                              check=True).stdout

    def run(self, *arguments) -> tuple:
        """``pre-commit run ARGUMENTS``: (its status, what it said, what the stand-in wrote down:
        None if it was not run)."""
        ran = self.root / 'ran.txt'
        ran.unlink(missing_ok=True)
        done = subprocess.run([sys.executable, '-m', 'pre_commit', 'run', *arguments], cwd=self.root, env=self.env,
                              capture_output=True, text=True, timeout=120)
        return done.returncode, done.stdout + done.stderr, ran.read_text() if ran.exists() else None


def test_the_gate_runs_as_the_document_says_to_run_it_on_a_tree_with_nothing_staged(tmp_path):
    """THE REVIEW'S FINDING: the command the document, the hook's comment and CLAUDE.md gave
    for the gate printed ``(no files to check)Skipped`` and ended with 0 on a clean tree, which
    is the state before a push; the command was never called, and the test of the hook did not
    see it, because it added ``--all-files`` to every call and the document did not. So the
    command is read out of the document and run as it stands there, in a repository with
    everything committed: the stand-in runs, once, from the root, with ``tier2``."""
    written = the_command_as_it_is_written()
    assert written[:2] == ['run', 'execution-model-tier2'] and '--hook-stage' in written and '--all-files' in written
    hooked = Hooked(tmp_path)
    assert hooked.git('status', '--porcelain') == ''
    status, said, ran = hooked.run(*written[1:])
    assert status == 0 and ran == f'{hooked.root.resolve()}|tier2|COMMITTED\n', said
    assert 'Skipped' not in said and 'no files to check' not in said and 'Passed' in said
    # A gate that fails, fails the command: its status is the stand-in's.
    (hooked.root / 'scripts' / 'run_execution_model.sh').write_text('#!/bin/sh\necho RED; exit 1\n')
    status, said, _ran = hooked.run(*written[1:])
    assert status == 1 and 'Failed' in said and 'RED' in said


def test_the_hook_is_run_whether_or_not_a_file_is_staged_and_whatever_form_the_command_is_typed_in(tmp_path):
    """``always_run`` is what the hook has for it. Without ``--all-files`` pre-commit runs a
    hook on the files that are staged, and with none staged it skips every hook that does not
    say it is always to be run. Typed without ``--all-files`` (as it was documented until the
    review), on a clean tree, the gate runs all the same."""
    hooked = Hooked(tmp_path)
    status, said, ran = hooked.run('execution-model-tier2', '--hook-stage', 'manual', '--verbose')
    assert status == 0 and ran == f'{hooked.root.resolve()}|tier2|COMMITTED\n', said
    assert 'Skipped' not in said
    # ... and with that one line taken out of the configuration, it is what it was until then: skipped, and green.
    config = hooked.root / '.pre-commit-config.yaml'
    line = '        pass_filenames: false\n        always_run: true\n        stages: [manual]\n'
    # (Of the gate's own hook: the trunk's manual-stage CrossHair hook says the same three lines since BUG-451,
    # commit 6b2c2179.)
    text = config.read_text()
    gate = text.index('      - id: execution-model-tier2\n')
    assert text.count(line, gate) == 1 and text.count(line) == 2
    config.write_text(text[:gate] + text[gate:].replace(line, line.replace('        always_run: true\n', '')))
    hooked.git('commit', '--quiet', '-am', 'the hook as it was')
    status, said, ran = hooked.run('execution-model-tier2', '--hook-stage', 'manual', '--verbose')
    assert status == 0 and ran is None and '(no files to check)Skipped' in said, said


def test_what_pre_commit_does_with_unstaged_changes_is_what_the_document_says_of_each_form(tmp_path):
    """Why ``--all-files`` is part of the command. With an edit to a tracked file that is not
    staged: the command as it is written runs the gate on the tree AS IT STANDS (the stand-in
    reads the edit) and sets nothing aside. Without ``--all-files`` pre-commit first sets the
    edit aside, runs the gate on what is committed and staged (the stand-in reads the
    committed file), and puts the edit back when the hook has ended: for the length of the
    run, an hour for the real gate, the tree on disk is not the one that
    was being edited."""
    written = the_command_as_it_is_written()
    hooked = Hooked(tmp_path)
    hooked.order_path.write_text('EDITED, AND NOT STAGED\n')
    status, said, ran = hooked.run(*written[1:])
    assert status == 0 and ran == f'{hooked.root.resolve()}|tier2|EDITED, AND NOT STAGED\n', said
    assert 'Stashing' not in said and 'Unstaged files detected' not in said

    without = [word for word in written[1:] if word != '--all-files']
    status, said, ran = hooked.run(*without)
    assert status == 0 and ran == f'{hooked.root.resolve()}|tier2|COMMITTED\n', said
    assert 'Unstaged files detected' in said and 'Stashing unstaged files to' in said
    assert 'Restored changes from' in said
    assert hooked.order_path.read_text() == 'EDITED, AND NOT STAGED\n'
    # The document says so, where the command is, and the comment above the hook does.
    for text in (DOCUMENT.read_text(), (REPOSITORY / '.pre-commit-config.yaml').read_text()):
        told = ' '.join(text.replace('#', ' ').split())
        assert '`--all-files` is part of the command' in told
        assert 'sets aside every unstaged change to a tracked file' in told
