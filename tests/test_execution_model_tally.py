"""The tally of a run of the execution model, and the one command that runs a tier
(``tests/execution_model/tally.py``, ``scripts/run_execution_model.sh``, and the manual-stage
hook of ``.pre-commit-config.yaml``).

A tier of the model runs in several processes, and the sentence "it was green" is only as good
as what holds those processes to the run that was asked for. What these tests hold:

* WHAT A TIER IS. The files of a tier are the default suite's five and, in the nightly tier,
  the soak's; a file whose items the catalogue shares out is given to every process and any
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
"""
from __future__ import annotations

import dataclasses
import json
import os
import stat
import subprocess
import sys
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


def runner(*arguments, cwd: Path = REPOSITORY, **more) -> subprocess.CompletedProcess:
    """The command, as somebody types it: with this interpreter as the checkout's own."""
    return subprocess.run([str(RUNNER), *arguments], cwd=cwd, capture_output=True, text=True,
                          env=environment(**{'MMR_PY': sys.executable, **more}), timeout=280)


# ---------------------------------------------------------------------------
# What a tier is, and how it is shared out
# ---------------------------------------------------------------------------

EXPLORE, PRODUCT, TABLE, PATH, BRIDGE, SOAK = (seeds.EXPLORE, seeds.PRODUCT, seeds.TABLE, seeds.PATH, seeds.BRIDGE,
                                               tally.SOAK)


def test_a_tier_is_the_default_suites_five_files_and_the_nightly_one_the_soaks_as_well():
    """One definition of what tier 1 is made of, and it is the kill matrix's (``seeds.SUITE``): a
    tier that the gate runs and a tier that every seed is run against are the same five files."""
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
    assert reads == {EXPLORE, PRODUCT, TABLE, SOAK, 'tests/test_execution_reach.py'}
    unwired = reads - set(tally.files_of(3)) - set(tally.NOT_OF_A_TIER)
    assert not unwired, (f'{sorted(unwired)} read the tier and no tier runs them: add them to what a tier is '
                         f'(tally.files_of), or to tally.NOT_OF_A_TIER with the reason')
    assert set(tally.NOT_OF_A_TIER) <= reads - set(tally.files_of(3)), 'a declaration that is of no such file'
    assert all(len(reason) > 40 for reason in tally.NOT_OF_A_TIER.values())
    # What the model's test files are: the ones that import the harness, and the specification's own tests.
    assert tally.SPECIFICATION in model and Path(__file__).relative_to(REPOSITORY).as_posix() in model
    assert all(name.startswith('tests/') and Path(name).name.startswith('test_') for name in model)


# ---------------------------------------------------------------------------
# The recorder, in a real run of real tests
# ---------------------------------------------------------------------------

SMALL = 'beside-an-exit/no-gate/long-100/prompt/d1'
EXPLORED = f'{EXPLORE}::test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record[{SMALL}]'
PINNED = f'{PATH}::test_fn_j_a_close_through_the_approve_path_names_the_stop_it_cancelled'
CLEAN = f'{PATH}::test_i1a_a_protective_order_that_would_open_puts_nothing_on_the_wire'


@pytest.fixture(scope='module')
def recorded(tmp_path_factory) -> tally.Part:
    """One real run of three real tests with the recorder on: a scenario of the exploration, a
    pinned finding, and a green sequence."""
    part = tmp_path_factory.mktemp('recorder') / 'part.jsonl'
    done = subprocess.run(
        [sys.executable, '-m', 'pytest', EXPLORED, PINNED, CLEAN, '-q', '-p', 'no:cacheprovider', '-p',
         'execution_model.tally'], cwd=REPOSITORY, capture_output=True, text=True, timeout=240,
        env=environment(**{tally.PART: str(part), 'PYTHONHASHSEED': '11', 'MMR_EXEC_MODEL_SHARD': '1/1'}))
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
    assert entry.orders == record['orders'] == 11 and entry.worlds == record['sequences'] == 7
    assert entry.answered == record['attributed'] == {'FN-J': 2}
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
    assert recorded.exitstatus == 0 and recorded.faults == () and recorded.unread == ()
    assert recorded.python == '.'.join(map(str, sys.version_info[:3])) and recorded.cpu > 0
    # ``trader`` and the harness are this tree's: a run of another tree's code is no evidence about this one.
    assert recorded.trader == str(REPOSITORY / 'trader' / '__init__.py')
    assert recorded.harness == str(REPOSITORY / 'tests' / 'execution_model' / '__init__.py')


def test_with_no_file_named_for_it_the_recorder_is_not_there(tmp_path):
    """The plugin is loaded into a run by name. Where the runner names no file for it, it is
    nothing: no recorder is registered with pytest, so nothing is put on the judge and nothing
    is written. (Where one is named, the recorder is there by its name, and the file is.)"""
    def plugins(**named) -> str:
        done = subprocess.run(
            [sys.executable, '-m', 'pytest', CLEAN, '--collect-only', '-q', '-p', 'no:cacheprovider', '-p',
             'execution_model.tally', '--trace-config'], cwd=REPOSITORY, capture_output=True, text=True, timeout=120,
            env=environment(**named))
        assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
        return done.stdout
    recorder = '<execution_model.tally.Counting object'
    assert recorder not in plugins() and list(tmp_path.iterdir()) == []
    assert recorder in plugins(**{tally.PART: str(tmp_path / 'part.jsonl')})
    collected = tally.load((tmp_path / 'part.jsonl').read_text())
    assert collected.collected == (CLEAN,) and collected.tests == () and collected.exitstatus == 0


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
              'python': '3.12.0', 'trader': f'{TREE}/trader/__init__.py',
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


@pytest.mark.parametrize('outcome', ['failed', 'error', 'skipped', 'xpassed', tally.BETWEEN, 'something new'])
def test_a_test_that_did_not_end_green_makes_the_run_red_and_is_named_with_what_it_said_first(outcome):
    """Failed and errored, and also: skipped (a test that cannot run has to fail, not skip),
    passed where it is expected to fail and is not strict about it (a finding that is fixed
    and still pinned), a test that began and never ended, and any way of ending nobody knows."""
    parts = green_parts()
    bad = entry(ITEM_1, outcome, steps={'call': 4}, stood={'I2/now': 2, 'I3/final': 1},
                first=('I2', 'now', 'event', 'fill'), over={'FN-A': 1}, words='E   AssertionError: it stands\nmore')
    parts[0] = dataclasses.replace(parts[0], tests=parts[0].tests[:2] + (bad,), exitstatus=1)
    made = merge(2, PLANNED, whole(), parts, root=TREE)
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

NEXT = 'beside-an-exit/daily-loss/long-100/prompt/d1'           # the scenario after SMALL: the other process's
READ = 'test_the_record_is_of_every_scenario_and_of_no_other_and_nothing_stands_in_it'      # (it runs nothing)
SELECTION = f'{SMALL} or {NEXT} or {READ}'


@pytest.fixture(scope='module')
def a_run(tmp_path_factory):
    """One real run of the command: a part of tier 1 (two small scenarios of the exploration and
    one test that every process runs), in two processes."""
    where = tmp_path_factory.mktemp('run')
    done = runner('tier1', '--shards', '2', '--hash-seed', '20', '--results', str(where / 'results'), '--tally',
                  str(where / 'kept' / 'tally.json'), '--only', EXPLORE, '--', '-k', SELECTION)
    return where, done


def test_the_command_runs_a_part_of_a_tier_in_two_processes_and_writes_its_tally(a_run):
    where, done = a_run
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    results = where / 'results'
    assert sorted(path.name for path in results.iterdir()) == [
        'logs', 'plan.tsv', 'shard-1.jsonl', 'shard-1.log', 'shard-2.jsonl', 'shard-2.log', 'tally.json',
        'whole.jsonl', 'whole.log']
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
    assert made['answered'] == {'FN-J': record[SMALL]['attributed']['FN-J'] + record[NEXT]['attributed']['FN-J']}
    assert made['stood'] == {} and made['over'] == {}
    assert made['run']['tree'] == str(REPOSITORY) and made['run']['results'] == str(results.resolve())
    # What it says to whoever ran it: that it is a part, where it wrote, and the verdict.
    said = done.stdout.splitlines()
    assert said[0] == (f'execution model: A PART of tier 1 in 2 process(es); the run is written to '
                       f'{results.resolve()}')
    assert f'execution model, tier 1 (A PART OF IT: only {EXPLORE}; pytest was handed: -k {SELECTION}), in 2 ' \
           f'process(es): GREEN' in said
    assert said[-1] == f'  the tally, as well: {(where / "kept" / "tally.json").resolve()}'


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


def test_a_tally_that_was_written_is_shown_again_and_the_same_run_is_not_written_over(a_run):
    where, done = a_run
    shown = runner('show', str(where / 'kept' / 'tally.json'))
    assert shown.returncode == 0 and shown.stdout.splitlines()[0] in done.stdout
    assert shown.stdout.splitlines()[-1] == f'  the tally: {where / "kept" / "tally.json"}'
    again = runner('tier1', '--results', str(where / 'results'), '--only', EXPLORE)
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
    assert not made['green'] and made['faults'][0] == (
        'the run was not collected whole: there is nothing to hold the processes to')
    assert not (tmp_path / 'results' / 'shard-1.jsonl').exists()            # no process was started


REFUSED = {
    'a command that is none': (['tier4'], "there is no command 'tier4'"),
    'an option that is none': (['tier2', '--fast'], "there is no option '--fast'"),
    'more processes than the machine is shared for': (['--shards', '5', '--plan'], '1 to 4 processes at a time'),
    'a number of processes that is no number': (['--shards', 'many'], "--shards takes a number, not 'many'"),
    'a seed that is no number': (['--hash-seed', 'x'], "--hash-seed takes a number, not 'x'"),
    'a file that is not the model\'s': (['--only', 'tests/test_sdk.py'], 'are no test files of the model'),
    'results inside the tree': (['--results', 'tests/results'], 'is inside the tree'),
    'a tally inside the tree': (['--tally', str(REPOSITORY / 'tally.json')], 'is inside the tree'),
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
    nightly = runner('tier3', '--shards', '2', '--plan', cwd=tmp_path)      # (from anywhere)
    assert nightly.stdout.splitlines() == [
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
    assert 'pre-push' not in config['default_install_hook_types']
    assert not [name for name, each in hooks.items() if 'pre-push' in each.get('stages', [])]
    # What was there is as it was: the guards of a commit, and the other manual-stage gate.
    assert list(hooks) == ['env-credentials-guard', 'invariants-guard', 'invariants-revision-evidence', 'ty-gate',
                           'crosshair-check', 'execution-model-tier2']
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
