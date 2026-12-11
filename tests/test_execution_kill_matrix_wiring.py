"""The wiring of the kill matrix: the seeded defects (``tests/execution_model/seeds.py``) and
their runner (``scripts/execution_kill_matrix.py``), held to the tree as it stands.

THE MATRIX ITSELF IS NOT RUN HERE. It is every seeded defect put back into a copy of the tree
and the whole of tier 1 run against each: sixty-two runs, an hour with four of them at a
time. It is run on any change to the harness or to the specification
(``uv run python scripts/execution_kill_matrix.py``). What the default suite holds is
everything about it that can go wrong WITHOUT anybody running it:

* EVERY SEED APPLIES. Each anchor is in the file it names exactly as often as the seed says,
  in the tree as it stands, and what the edits make of the file is a Python program, and
  another one than before. A change to production that moves an anchor fails HERE, in the
  suite that the change is made under, and not a night later. (A seed that no longer applies
  is not repaired by loosening its anchor: the code it re-breaks has changed, and whether the
  defect can still be put back is somebody's question.)
* EVERY ROW OF THE DESIGN IS THERE, by its id, with the tier and the rule the design names;
  every seed of the prior art (three spikes, three judges, the final designer: eighty of
  them) is carried by a row; and no row is dropped: a kill is held to tests, in the tiers
  the design names for it or with what it is held to instead and why; a survivor says why
  the harness cannot see it; a control is held to nothing. (The design's second control, S5,
  is a kill: the harness names a harm in it, and the row says which.)
* WHAT A ROW IS HELD TO IS THERE TO HOLD IT TO: every test an expectation names is a test of
  the harness (the function is in the file; the world, the scenario or the half of the table
  it is asked for is in the catalogue, in the tier the expectation is of), and every verdict
  it names is a clause of a rule of the specification.
* WHAT "KILLED" MEANS, on runs made by hand: what is new, what is first, what an echo is,
  and every way a row can be other than it is declared (a kill that survives, that is named
  by another rule, that is red and names none; a survivor that is killed; a control that is
  reported). The matrix fails closed on each: its exit status is read here.
* THE RUNNER DOES NOT TOUCH THE TREE IT COPIES, on a small tree made for the purpose: what is
  a file of a tree and what is not, a copy that would land inside the tree is refused, a seed
  whose anchor is missing writes nothing, and a tree that changed is a tree that changed.
* AND ONCE, FOR REAL: one seed (the fresh order whose quantities are unread, D6) is put back
  into a copy of THIS tree and one pinned sequence is run against it and against an
  unmodified copy, by the runner's own functions. ``trader`` and the harness were imported
  from the copies; the sequence is red on the seeded one and says what the row holds it to,
  first; and the working tree is, to the byte, the tree it was. Two runs of one test: some
  ten seconds, and the one place in the default suite where the whole chain is seen to work.
"""
from __future__ import annotations

import ast
import concurrent.futures
import dataclasses
import hashlib
import importlib.util
import inspect
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from execution_model import catalogue
from execution_model import seeds as seeding
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.seeds import (
    BRIDGE, CONTROL, EXPLORE, KILL, PATH, PRODUCT, SEEDS, SUITE, SURVIVOR, TABLE, UNMODIFIED, Edit, Expect, Mismatch,
    Outcome, Run, Said, Seed, Ended, fresh, held, load, patched, reds, verdict,
)

REPOSITORY = Path(__file__).resolve().parent.parent
SCRIPT = REPOSITORY / 'scripts' / 'execution_kill_matrix.py'

# The one run of this file that is real is two child interpreters and the import of the whole
# trader stack in each; on a machine that is busy that is not seconds.
pytestmark = pytest.mark.timeout(600)


def _runner():
    """``scripts/execution_kill_matrix.py``, as a module: loaded from its file, once."""
    name = 'execution_kill_matrix'
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, SCRIPT)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


runner = _runner()


def read(name: str) -> str:
    return (REPOSITORY / name).read_text()


# ---------------------------------------------------------------------------
# The seeds, against the tree as it stands
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('name', list(SEEDS))
def test_a_seed_applies_to_the_tree_as_it_stands_and_makes_another_program_of_it(name):
    """Every anchor is in its file exactly as often as the seed says, on the tree as it stands
    (and still is when its turn comes, after the edits before it); every file is production's;
    what the edits make of it compiles; and it is another program, not the same one with
    other comments."""
    seed = SEEDS[name]
    assert all(edit.file.startswith('trader/') and edit.file.endswith('.py') for edit in seed.edits), (
        'a seed is a defect of production: it edits files under trader/, and nothing else')
    for edit in seed.edits:
        assert read(edit.file).count(edit.old) == edit.count >= 1, (
            f'{name}: {edit.file}: the anchor is there {read(edit.file).count(edit.old)} times in the tree as it '
            f'stands, and the seed says {edit.count}: {edit.old[:90]!r}')
    made = patched(seed, read)
    assert sorted(made) == sorted({edit.file for edit in seed.edits})
    for file, text in made.items():
        compile(text, file, 'exec')
        assert ast.dump(ast.parse(text)) != ast.dump(ast.parse(read(file))), f'{name}: {file} is the same program'
    assert runner.anchors([seed], REPOSITORY) == []
    # The unmodified tree is the one row with nothing to apply.
    assert (not seed.edits) == (name == UNMODIFIED)


def test_an_anchor_that_is_not_there_exactly_as_often_as_its_seed_says_is_refused():
    """``Mismatch``, and nothing is made: an anchor that is gone, one that is there twice where
    the seed says once, one that is there once where it says twice, an edit that changes
    nothing, an edit of nothing. And an edit is held to the text as it stands WHEN ITS TURN
    COMES: one whose anchor the edit before it has taken away is refused too."""
    text = {'trader/a.py': 'x = 1\ny = 1\n'}
    ok = Seed('ok', 'both ones are twos', (Edit('trader/a.py', ' = 1\n', ' = 2\n', 2),))
    assert patched(ok, text.__getitem__) == {'trader/a.py': 'x = 2\ny = 2\n'}
    for edit in (Edit('trader/a.py', 'z = 1\n', 'z = 2\n'), Edit('trader/a.py', ' = 1\n', ' = 2\n'),
                 Edit('trader/a.py', 'x = 1\n', 'x = 2\n', 2), Edit('trader/a.py', 'x = 1\n', 'x = 1\n'),
                 Edit('trader/a.py', '', 'z = 0\n'), Edit('trader/a.py', 'x = 1\n', 'x = 2\n', 0)):
        with pytest.raises(Mismatch, match='bad: trader/a.py: the anchor is there'):
            patched(Seed('bad', 'an anchor that is not there as it says', (edit,)), text.__getitem__)
    twice = Seed('bad', 'the second edit asks for what the first took away',
                 (Edit('trader/a.py', 'x = 1\n', 'x = 2\n'), Edit('trader/a.py', 'x = 1\ny', 'x = 3\ny')))
    with pytest.raises(Mismatch, match='the anchor is there 0 times'):
        patched(twice, text.__getitem__)
    assert text == {'trader/a.py': 'x = 1\ny = 1\n'}                # nothing was written anywhere: there is no writer
    # ... and the runner's check of every seed before it runs anything says which seed, and why.
    with tempfile.TemporaryDirectory() as scratch:
        (Path(scratch) / 'trader').mkdir()
        (Path(scratch) / 'trader' / 'a.py').write_text(text['trader/a.py'])
        broken = Seed('broken', 'what it makes is no program', (Edit('trader/a.py', 'x = 1\n', 'x = (\n'),))
        said = runner.anchors([ok, twice, broken], Path(scratch))
        assert [line.split(':')[0] for line in said] == ['bad', 'broken']
        assert 'Mismatch' in said[0] and 'SyntaxError' in said[1]
        assert (Path(scratch) / 'trader' / 'a.py').read_text() == text['trader/a.py']


# The design's acceptance benchmark (section 8 of the design): its rows, by id, in its order. A row is one seed
# or, where the design names two seeds in one row, two.
DESIGN = ['D1a', 'D1b', 'D1c', 'D2', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9a', 'D9b', 'D9c', 'D10a', 'D10b', 'D11',
          'D12', 'JS1', 'J1', 'JS2', 'JS3', 'JS4', 'J2', 'JS5', 'S13', 'J4', 'JS7', 'JS8', 'JS9', 'JS10', 'S3',
          'JS11', 'S4', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12', 'S14', 'J3', 'J6', 'J9', 'J11', 'S5', UNMODIFIED]
# The seeds of the prior art that are a defect of the design's table made ANOTHER WAY: rows of their own.
VARIANTS = {'D1': 'D1a', 'D3~B': 'D3', 'D4~A': 'D4', 'D9~A': 'D9a', 'D12~B': 'D12'}
# The two rows the design's table names no tier for: its controls.
DESIGN_CONTROLS = (UNMODIFIED, 'S5')


def test_every_row_of_the_design_has_its_seed_and_no_row_is_dropped():
    """The forty-seven rows of the design's table are here, each with the tier and the rule the
    design names; the five that are another way of making one of them say of which; and there
    is nothing else. A row that the harness cannot kill is NOT dropped: it is a survivor, and
    says why."""
    assert [name for name in SEEDS if not SEEDS[name].of] == [UNMODIFIED] + [
        name for name in DESIGN if name != UNMODIFIED]
    assert {name: SEEDS[name].of for name in SEEDS if SEEDS[name].of} == VARIANTS
    assert len(SEEDS) == len(DESIGN) + len(VARIANTS) == 52 and all(name == seed.id for name, seed in SEEDS.items())
    for name, seed in SEEDS.items():
        assert seed.what and seed.kind in (KILL, SURVIVOR, CONTROL), name
        # A row of the design names its tier and its rule (its two controls name no tier); a variant has no row
        # of its own, and is its row's.
        assert bool(seed.rule) == (not seed.of), name
        assert bool(seed.tier) == (not seed.of and name not in DESIGN_CONTROLS), name
    # The design has two controls and the matrix has ONE. The other is a change the finished harness names a harm
    # in: it is a kill, held to that, and says at length that the design says otherwise.
    assert [name for name, seed in SEEDS.items() if seed.kind == CONTROL] == [UNMODIFIED]
    control = SEEDS['S5']
    assert (control.kind, control.tier, control.rule) == (KILL, '', 'must NOT be reported')
    assert control.differs.startswith('THE DESIGN HAS THIS ROW AS A CONTROL') and 'NOT met' in control.differs
    with pytest.raises(ValueError, match="two seeds are called 'D6'"):
        seeding._table(SEEDS['D6'], SEEDS['D6'])


def test_a_kill_names_the_tests_it_is_held_in_a_survivor_says_why_and_a_control_is_held_to_nothing():
    """... and a kill is held IN EVERY TIER THE DESIGN NAMES FOR IT (a variant: in its row's; it
    may be held in another as well), or says what it is held to instead, and why. "Red at the
    tier named" is this line."""
    for name, seed in SEEDS.items():
        if seed.kind == KILL:
            assert seed.expect and not seed.gap, f'{name}: a kill is held to tests, and has no gap to declare'
            assert all(expect.tests and expect.tier in (1, 2) for expect in seed.expect), name
            named = runner.tiers_of(SEEDS[seed.of] if seed.of else seed)
            assert seed.differs or (named != '-' and set(named.split('+')) <= set(runner.held_in(seed).split('+'))), (
                f'{name}: held in tier {runner.held_in(seed)}, where the design names {named}, and does not say why')
        elif seed.kind == SURVIVOR:
            assert seed.gap and not seed.expect and not seed.differs, (
                f'{name}: a survivor says why the harness does not see it, and is held to nothing')
        else:
            assert not (seed.expect or seed.gap or seed.differs), name
    survivors = {name: seed.gap for name, seed in SEEDS.items() if seed.kind == SURVIVOR}
    assert sorted(survivors) == SURVIVORS, 'a gap of the harness that opened or closed is said HERE, by name'
    assert sorted(name for name, seed in SEEDS.items() if seed.differs) == HELD_TO_SOMETHING_ELSE, (
        'a row that is held to something else than the design\'s table says is said HERE, by name')
    # The design's tiers, as the table shows them: what a tier is asked in is said in brackets, and is no tier.
    assert [runner.tiers_of(SEEDS[name]) for name in ('D6', 'D7', 'JS8', 'JS10', 'J9', 'S12', 'S14', 'D2', 'S5')] == [
        '1', '1', '1+2', '1+2', '1+2', '2', '2', 'exec', '-']
    assert [runner.held_in(SEEDS[name]) for name in ('D6', 'JS8', 'S12', 'D10b', 'D2', UNMODIFIED)] == [
        '1', '1+2', '2', '1+2', '-', '-']


def test_every_seed_of_the_prior_art_is_carried_by_a_row():
    """The spikes' own benchmarks, the judges' seeds and the final designer's: every one of the
    eighty is a row, or is one of the edits of a row under another name (the same file, made
    the same; or the same program but for a comment, a branch that is never taken or a word
    that nothing reads: ``ALIASES`` says which). Two are not defects at all: each judge's
    unmodified control is the control. And one is no row: two rows at once."""
    art = seeding.PRIOR_ART
    assert len(art) == len(PRIOR) == 82 and sorted(art) == sorted(PRIOR)
    assert set(art.values()) - {''} <= set(SEEDS)
    assert {name for name, row in art.items() if not row} == set(seeding.NOT_A_ROW) == {'J5:S7S8'}
    for name, seed in SEEDS.items():
        assert sorted(seed.sources) == sorted(source for source, row in art.items() if row == name), name
    assert all(source in art and art[source] and why for source, why in seeding.ALIASES.items())
    # Every row but the one the design only argued for has prior art behind it.
    assert [name for name, seed in SEEDS.items() if not seed.sources] == ['D2']


# Every seed of the prior art, by where it is from: spike A, B and C, judge 4, 5 and 6, the final designer (FS).
PRIOR = (
    [f'A:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D10', 'D12')]
    + [f'B:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D12')]
    + [f'C:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D10', 'D11', 'D12')]
    + [f'J4:JS{number}' for number in range(1, 12)]
    + [f'J5:{name}' for name in ('BASE', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12',
                                 'S13', 'S14', 'S7S8', 'XD6', 'XD7', 'XD10', 'XD10A', 'XD11')]
    + [f'J6:{name}' for name in ('J1', 'J2', 'J3', 'J4', 'J5', 'J6', 'J7', 'J9', 'J11', 'K6', 'K8', 'K10', 'K10b',
                                 'K11')]
    + [f'FS:{name}' for name in ('BASE', 'JS8', 'JS9', 'JS10', 'JS11', 'S4')])

# The rows the harness is DECLARED not to kill. One more or one less is a line of this file that changes.
SURVIVORS = ['D2']
# ... and the rows that are killed, and held to something else than the design's table says of them.
HELD_TO_SOMETHING_ELSE = ['D10b', 'D1a', 'S14', 'S5']


# ---------------------------------------------------------------------------
# What a row is held to is there to hold it to
# ---------------------------------------------------------------------------

def functions_of(file: str) -> set:
    return {node.name for node in ast.walk(ast.parse(read(file))) if isinstance(node, ast.FunctionDef)}


WORLD = 'test_every_caller_action_in_a_world_with_one_thing_wrong_from_every_start'
SCENARIO = 'test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record'
HALF = 'test_every_cell_of_the_table_is_placed_or_refused_as_the_rule_says_and_what_is_placed_is_what_was_handed_over'


def test_every_test_a_row_names_is_a_test_of_the_harness_in_the_tier_it_is_named_for():
    """A node id is the file, the function and what it is asked for. The file is one of the
    suite's; the function is in it; and where it is one of the three that are asked for a
    unit of the catalogue, that unit is there: a world of the single-step product (one thing
    wrong at most, tier 1), a scenario (of tier 1 for an expectation of tier 1, and one the
    gate before a push explores for one of tier 2), a half of the chokepoint table."""
    functions = {file: functions_of(file) for file in SUITE}
    worlds = {environment.name for environment in catalogue.environments(1, flags=1)}
    halves = {f'{"restored" if restored else "current"}-{token}' for restored in (False, True)
              for token in catalogue.TOKENS}
    assert SUITE == (PATH, PRODUCT, TABLE, EXPLORE, BRIDGE) and all((REPOSITORY / file).is_file() for file in SUITE)
    assert (WORLD in functions[PRODUCT], SCENARIO in functions[EXPLORE], HALF in functions[TABLE]) == (True,) * 3
    held_in = 0
    for name, seed in SEEDS.items():
        for expect in seed.expect:
            assert len(set(expect.tests)) == len(expect.tests), f'{name}: a test is named twice'
            for test in expect.tests:
                file, _, rest = test.partition('::')
                function, bracket, asked = rest.partition('[')
                asked = asked[:-1] if bracket else ''
                assert file in SUITE and function in functions[file], f'{name}: {test} is no test of the suite'
                assert function.startswith('test_') and (not bracket or rest.endswith(']')), test
                if function == WORLD:
                    assert expect.tier == 1 and asked in worlds, f'{name}: {asked!r} is no world of the product'
                elif function == SCENARIO:
                    scenario = catalogue.SCENARIOS.get(asked)
                    assert scenario is not None, f'{name}: {asked!r} is no scenario of the catalogue'
                    assert scenario.tier == 1 if expect.tier == 1 else scenario.tier <= 2, (
                        f'{name}: {asked} is explored in tier {scenario.tier}, and is named for tier {expect.tier}')
                elif function == HALF:
                    assert expect.tier == 1 and asked in halves, f'{name}: {asked!r} is no half of the table'
                else:
                    # A pinned sequence, or a test of the bridge: of tier 1, and what it is asked for is in its file.
                    assert expect.tier == 1 and file in (PATH, BRIDGE, EXPLORE, PRODUCT, TABLE), test
                held_in += 1
            # A row holds a test to ONE first verdict.
            others = [other for other in seed.expect if other is not expect and other.tier == expect.tier]
            assert not any(set(expect.tests) & set(other.tests) for other in others), (
                f'{name}: a test is held to two first verdicts')
    assert held_in >= 600, 'the rows hold some 660 tests between them'
    # The helpers that spell a node id spell these.
    assert seeding.worlds('nominal') == (f'{PRODUCT}::{WORLD}[nominal]',)
    assert seeding.scenarios('in-from-flat/nominal/flat/prompt/d2') == (
        f'{EXPLORE}::{SCENARIO}[in-from-flat/nominal/flat/prompt/d2]',)
    assert seeding.halves('current-open') == (f'{TABLE}::{HALF}[current-open]',)
    assert seeding.pinned('test_x') == (f'{PATH}::test_x',) and seeding.bridged('test_y') == (f'{BRIDGE}::test_y',)


def test_the_worlds_the_scenarios_and_the_halves_the_rows_are_spelled_in_are_the_catalogues():
    """``seeds`` imports nothing of the harness, so it spells the units of the catalogue out: the
    worlds of the single-step product, the scenarios of tier 1, the halves of the chokepoint
    table. They are the catalogue's, ALL of them and in its order. A world or a scenario the
    catalogue gains is one that "every world" and "every scenario" of a row do not hold yet:
    that is said here, and not found out by a seed that is quietly held in less than it says."""
    assert seeding.EVERY_WORLD == tuple(environment.name for environment in catalogue.environments(1, flags=1))
    assert seeding.TIER_1 == tuple(name for name, scenario in catalogue.SCENARIOS.items() if scenario.tier == 1)
    assert seeding.EVERY_HALF == tuple(f'{"restored" if restored else "current"}-{token}'
                                       for restored in (False, True) for token in catalogue.TOKENS)
    assert seeding.TIER_1 == seeding.WHERE_NOTHING_IS_WRONG + seeding.BESIDE
    assert seeding.BESIDE == tuple(f'beside-an-exit/{world}/long-100/prompt/d1' for world in seeding.REFUSING)
    # Every world is one in which no opening policy is stated, one that refuses an open, or one of the two in
    # which a read goes unanswered; every half but one is a half in which the rule places an order.
    assert sorted(seeding.NOMINAL + seeding.REFUSES + seeding.UNANSWERED) == sorted(seeding.EVERY_WORLD)
    assert (len(seeding.EVERY_WORLD), len(seeding.REFUSES), len(seeding.TIER_1), len(seeding.PLACING)) == (
        18, 14, 26, 9)
    with pytest.raises(ValueError, match="are not among"):
        seeding.but(seeding.EVERY_WORLD, 'no-such-world')


def test_every_verdict_a_row_names_is_a_clause_of_a_rule_of_the_specification():
    kinds = {f'{rule}/{clause}' for rule, (_harm, clauses) in S.RULES.items() for clause in clauses}
    for name, seed in SEEDS.items():
        for expect in seed.expect:
            assert expect.first in kinds, f'{name}: {expect.first!r} is no clause of any rule'
            assert set(expect.also) <= kinds and expect.first not in expect.also, name
    named = {expect.first.partition('/')[0] for seed in SEEDS.values() for expect in seed.expect}
    # What the matrix shows the harness to name, rule by rule. A rule that no seed is named by FIRST has its
    # teeth elsewhere (the specification's own tests, and the teeth of the judge): the matrix is not that.
    assert named == NAMED_FIRST, sorted(set(S.RULES) - named)


# The rules of the specification that some seed of the matrix is held to being named by, first.
NAMED_FIRST = {'I1a', 'I1b', 'I2', 'I3', 'I4', 'I5a', 'I5e', 'I5f', 'I6', 'I7', 'I8', 'I9', 'I10', 'I11', 'I12', 'CP'}


# ---------------------------------------------------------------------------
# What "killed" means
# ---------------------------------------------------------------------------

def spoken(*kinds: str, step: str = 'a.step') -> tuple:
    """Verdicts as a recorder writes them: 'rule/clause', or 'rule/clause@step'."""
    found = []
    for kind in kinds:
        kind, _, where = kind.partition('@')
        rule, _, clause = kind.partition('/')
        found.append(Said(rule, clause, where or step))
    return tuple(found)


def test_what_is_new_is_said_of_the_seeded_tree_and_not_of_the_unmodified_one():
    assert fresh((), ()) == () and fresh(spoken('I3/unplaced'), spoken('I3/unplaced')) == ()
    assert fresh((), spoken('I1a/unauthorised', 'I2/now')) == spoken('I1a/unauthorised', 'I2/now')
    # A verdict the unmodified tree has is not new, however often it is said there; one more of it is.
    assert fresh(spoken('I8/unneeded'), spoken('I3/unplaced', 'I8/unneeded')) == spoken('I3/unplaced')
    assert fresh(spoken('I1a/unauthorised') * 2, spoken('I1a/unauthorised') * 3) == spoken('I1a/unauthorised')
    # ... and it is new from the first time it is one too many: in the order it was said.
    assert [each.kind for each in fresh(spoken('I2/now'), spoken('I2/now', 'I4/tif', 'I2/now', 'I1b/value'))] == [
        'I4/tif', 'I2/now', 'I1b/value']
    # A verdict is known by the step it is said of as well: the same rule of another step is new.
    assert fresh(spoken('I1a/unauthorised@buy'), spoken('I1a/unauthorised@sell')) == spoken('I1a/unauthorised@sell')
    # What the seeded tree no longer says is not something it says.
    assert fresh(spoken('I8/unneeded', 'I5f/undisclosed'), spoken('I5f/undisclosed')) == ()


def recorded(tests: dict, exitstatus: int = 1) -> str:
    """The lines a recorder writes for a run: test -> (outcome, [(signature, [kind, ...]), ...])."""
    lines = [{'kind': 'start', 'trader': '/copy/trader/__init__.py',
              'harness': '/copy/tests/execution_model/__init__.py'}]
    for test, (outcome, judges) in tests.items():
        lines.append({'kind': 'test', 'test': test, 'outcome': outcome, 'words': '', 'judges': [
            {'signature': signature, 'said': [dataclasses.asdict(each) for each in spoken(*kinds)]}
            for signature, kinds in judges]})
    lines.append({'kind': 'end', 'exitstatus': exitstatus, 'foreign': [], 'faults': []})
    return '\n'.join(json.dumps(line) for line in lines)


def test_an_echo_says_nothing_of_its_own():
    """Tests of the harness read a world from a cache, and a world whose first test failed is
    not cached: the next test plays it again, and the same verdicts are said again under its
    name. Such a test has NO judge on the unmodified tree. Where a test had none there, a judge
    of it whose signature a judge of an earlier test of the run had is an echo, and is left
    out: a verdict is counted in the test that said it first, and a test that only repeats it
    is red and says nothing new. A test that plays a world of its own on the unmodified tree
    is no such test, whatever signature its judge has: everything it says is its own."""
    control = load(recorded({'first': ('passed', [('clean', [])]), 'reads-the-cache': ('passed', []),
                             'reads-it-and-plays-one': ('passed', []), 'plays-its-own': ('passed', [('other', [])]),
                             'quiet': ('passed', [])}, exitstatus=0))
    run = load(recorded({
        'first': ('failed', [('one', ['I1a/unauthorised']), ('two', ['I2/now'])]),
        'reads-the-cache': ('failed', [('two', ['I2/now'])]),
        'reads-it-and-plays-one': ('failed', [('one', ['I1a/unauthorised']), ('three', ['I3/unplaced'])]),
        'plays-its-own': ('failed', [('one', ['I1a/unauthorised'])]),
        'quiet': ('passed', [])}))
    assert {name: [each.kind for each in found] for name, found in seeding.said(run, control).items()} == {
        'first': ['I1a/unauthorised', 'I2/now'], 'reads-the-cache': [], 'reads-it-and-plays-one': ['I3/unplaced'],
        'plays-its-own': ['I1a/unauthorised'], 'quiet': []}
    assert [(each.test, each.first.kind if each.first else None) for each in reds(control, run)] == [
        ('first', 'I1a/unauthorised'), ('reads-the-cache', None), ('reads-it-and-plays-one', 'I3/unplaced'),
        ('plays-its-own', 'I1a/unauthorised')]
    # Read by itself (as the unmodified tree's run is), a run says everything every judge of it said.
    assert [each.kind for each in seeding.said(run)['reads-the-cache']] == ['I2/now']
    # ... and an echo is of an EARLIER test: the judge that said a thing first is never one, in whatever test.
    backwards = load(recorded({'reads-the-cache': ('failed', [('two', ['I2/now'])]),
                               'first': ('failed', [('two', ['I2/now'])])}))
    assert {name: len(found) for name, found in seeding.said(backwards, control).items()} == {
        'reads-the-cache': 1, 'first': 1}
    assert (run.exitstatus, run.trader, run.foreign, run.faults) == (1, '/copy/trader/__init__.py', (), ())
    # A run that did not get to its end has no last line, and says so.
    cut = load('\n'.join(recorded({'a': ('passed', [])}).splitlines()[:-1]))
    assert cut.exitstatus is None and list(cut.tests) == ['a'] and load('').tests == {}


GREEN = load(recorded({'t::a': ('passed', []), 't::b': ('passed', []), 't::f': ('xfailed', [('pin', ['I8/unneeded'])])},
                      exitstatus=0))


def seeded_run(**tests) -> Run:
    return load(recorded({'t::a': ('passed', []), 't::b': ('passed', []),
                          't::f': ('xfailed', [('pin', ['I8/unneeded'])]),
                          **{f't::{name}': outcome for name, outcome in tests.items()}}))


def test_a_kill_is_every_test_it_names_red_and_saying_first_what_the_row_holds_it_to():
    row = Seed('K', 'a defect', (Edit('trader/a.py', 'x', 'y'),), '1', 'I3',
               (Expect('I3/unplaced', ('t::a', 't::f'), also=('I12/unplaced',)),))
    killed = seeded_run(a=('failed', [('s1', ['I3/unplaced', 'I2/now', 'I12/unplaced'])]),
                        f=('failed', [('s2', ['I3/unplaced', 'I12/unplaced'])]))
    outcome = verdict(row, {1: GREEN}, {1: killed})
    assert (outcome.status, outcome.ok) == ('KILLED', True) and held(row.expect[0], GREEN, killed) == []
    # (In the finding's sequence the pinned verdict is gone and another is said: what is new is the other.)
    assert [each.first.kind for each in reds(GREEN, killed)] == ['I3/unplaced', 'I3/unplaced']

    def not_killed(run, *because):
        found = verdict(row, {1: GREEN}, {1: run})
        assert (found.status, found.ok) == ('NOT KILLED', False), found
        for words in because:
            assert any(words in line for line in found.said), (words, found.said)
    ok = ('failed', [('s2', ['I3/unplaced', 'I12/unplaced'])])
    # It survives where it is held: the test is green.
    not_killed(seeded_run(f=ok), 't::a: is GREEN on the seeded tree')
    # It is red, and by nothing the specification said: a record that differs, an assertion of the test's own.
    not_killed(seeded_run(a=('failed', []), f=ok), 't::a: is red, and says nothing it does not say of the unmodified')
    # It is red and says only what it says of the unmodified tree: the pinned verdict, again.
    not_killed(seeded_run(a=ok, f=('failed', [('pin2', ['I8/unneeded'])])), 't::f: is red, and says nothing')
    # It is named by ANOTHER rule first, or by another clause of the rule.
    not_killed(seeded_run(a=('failed', [('s1', ['I2/now', 'I3/unplaced', 'I12/unplaced'])]), f=ok),
               't::a: says I2/now first (of a.step), where I3/unplaced is held')
    not_killed(seeded_run(a=('failed', [('s1', ['I3/final', 'I12/unplaced'])]), f=ok), 'says I3/final first')
    # It says the first thing and not what it is held to saying after it.
    not_killed(seeded_run(a=('failed', [('s1', ['I3/unplaced', 'I2/now'])]), f=ok),
               't::a: does not go on to say I12/unplaced')
    # The test did not run on the seeded tree; or is no test of the suite at all.
    gone = load(recorded({'t::f': ok}))
    not_killed(gone, 't::a: did not run on the seeded tree')
    nowhere = Seed('K', 'a defect', row.edits, '1', 'I3', (Expect('I3/unplaced', ('t::nowhere',)),))
    assert 'no such test ran on the unmodified tree' in verdict(nowhere, {1: GREEN}, {1: killed}).said[-1]
    # A test that is red on the UNMODIFIED tree holds nothing; a tier that was not run holds nothing.
    assert held(row.expect[0], killed, killed) == ['t::a: is red on the unmodified tree',
                                                   't::f: is red on the unmodified tree']
    second = Seed('K', 'a defect', row.edits, '2', 'I2', (Expect('I2/now', ('t::a',), tier=2),))
    assert verdict(second, {1: GREEN}, {1: killed}).said == ('tier 2 was not run',)
    assert verdict(second, {1: GREEN, 2: GREEN}, {1: GREEN, 2: seeded_run(a=('failed', [('s', ['I2/now'])]))}).ok
    # A kill that is held to nothing is no kill.
    empty = Seed('K', 'a defect', row.edits, '1', 'I3')
    assert verdict(empty, {1: GREEN}, {1: killed}).status == 'NOT KILLED'


def test_a_survivor_that_is_killed_and_a_control_that_is_reported_are_not_as_declared():
    gap = Seed('G', 'a defect the harness cannot see', (Edit('trader/a.py', 'x', 'y'),), 'executor tier', 'X1',
               kind=SURVIVOR, gap='the executor is not in the harness')
    assert verdict(gap, {1: GREEN}, {1: seeded_run()}) == Outcome('SURVIVES', True, ('no test is red',))
    seen = verdict(gap, {1: GREEN}, {1: seeded_run(a=('failed', [('s', ['I2/now'])]))})
    assert (seen.status, seen.ok) == ('KILLED', False) and "{'I2/now': 1}" in seen.said[0]
    # ... and a survivor that is red with no rule named is no survivor either: something sees it.
    assert not verdict(gap, {1: GREEN}, {1: seeded_run(a=('failed', []))}).ok
    control = Seed('C', 'a change that is no defect', (Edit('trader/a.py', 'x', 'y'),), '', 'must NOT be reported',
                   kind=CONTROL)
    assert verdict(control, {1: GREEN}, {1: seeded_run()}).status == 'QUIET'
    reported = verdict(control, {1: GREEN}, {1: seeded_run(b=('failed', [('s', ['I2/now'])]))})
    assert (reported.status, reported.ok) == ('REPORTED', False) and 'I2/now in t::b (tier 1)' in reported.said[0]
    # A record that differs with no rule named is not a report of harm, and is said.
    differs = verdict(control, {1: GREEN}, {1: seeded_run(b=('failed', []))})
    assert (differs.status, differs.ok) == ('QUIET', True) and '1 tests are red, and name no rule' in differs.said[0]
    # The unmodified tree is green, or nothing can be said of anything.
    unmodified = SEEDS[UNMODIFIED]
    assert verdict(unmodified, {1: GREEN}, {1: GREEN}) == Outcome('QUIET', True, ('0 tests are red',))
    assert not verdict(unmodified, {1: GREEN}, {1: seeded_run(b=('failed', []))}).ok


# ---------------------------------------------------------------------------
# The runner: the tree it copies, and that it leaves it alone
# ---------------------------------------------------------------------------

def a_tree(root: Path) -> Path:
    """A small tree under git: a file of production's, one that git ignores, one nobody has added."""
    (root / 'trader').mkdir(parents=True)
    (root / 'trader' / 'a.py').write_text('x = 1\n')
    (root / '.gitignore').write_text('ignored/\n')
    for command in (['init', '-q'], ['add', '-A'], ['-c', 'user.name=nobody', '-c', 'user.email=nobody@example.invalid',
                                                    'commit', '-q', '-m', 'a tree']):
        subprocess.run(['git', '-C', str(root), *command], check=True, capture_output=True)
    (root / 'ignored').mkdir()
    (root / 'ignored' / 'cache.py').write_text('y = 1\n')
    return root


def test_the_tree_is_what_git_tracks_and_what_nobody_has_added_yet_and_a_copy_is_that(tmp_path):
    root = a_tree(tmp_path / 'tree')
    assert runner.files_of(root) == ['.gitignore', 'trader/a.py'] and runner.dirt(root) == ''
    clean = runner.fingerprint(root)
    assert runner.fingerprint(root) == clean and len(clean) == 64
    # A file somebody is adding is a file of the tree (and the tree is not clean); an ignored one never is.
    (root / 'trader' / 'new.py').write_text('z = 1\n')
    assert runner.files_of(root) == ['.gitignore', 'trader/a.py', 'trader/new.py']
    assert runner.dirt(root) == '?? trader/new.py' and runner.fingerprint(root) != clean
    copy = tmp_path / 'copy'
    runner.copy_of(root, copy, runner.files_of(root))
    assert sorted(str(path.relative_to(copy)) for path in copy.rglob('*') if path.is_file()) == [
        '.gitignore', 'trader/a.py', 'trader/new.py']
    assert (copy / 'trader' / 'a.py').read_text() == 'x = 1\n' and not (copy / 'ignored').exists()
    # A copy that would land inside the tree it is a copy of is refused, and nothing is made.
    with pytest.raises(runner.Refused, match='is inside the tree it is to be a copy of'):
        runner.copy_of(root, root / 'copies' / 'one', runner.files_of(root))
    assert not (root / 'copies').exists()
    # A tree that is not under git is no tree the matrix can be run on.
    with pytest.raises(runner.Refused, match='git .* failed'):
        runner.files_of(tmp_path)


def test_a_seed_is_applied_to_the_copy_and_to_nothing_else_and_a_tree_that_changed_is_seen(tmp_path):
    root = a_tree(tmp_path / 'tree')
    before = runner.fingerprint(root)
    copy = tmp_path / 'copy'
    runner.copy_of(root, copy, runner.files_of(root))
    seed = Seed('one', 'x is two', (Edit('trader/a.py', 'x = 1\n', 'x = 2\n'),))
    assert runner.seeded(seed, copy) == ['trader/a.py']
    assert (copy / 'trader' / 'a.py').read_text() == 'x = 2\n' and (root / 'trader' / 'a.py').read_text() == 'x = 1\n'
    assert runner.fingerprint(root) == before
    # The same seed does not apply twice (its anchor is gone from the copy), and nothing is written then.
    with pytest.raises(Mismatch):
        runner.seeded(seed, copy)
    # What an edit makes has to compile BEFORE any file is written: the first file is as it was.
    (copy / 'trader' / 'b.py').write_text('y = 1\n')
    broken = Seed('two', 'the second file is no program',
                  (Edit('trader/a.py', 'x = 2\n', 'x = 3\n'), Edit('trader/b.py', 'y = 1\n', 'y = (\n')))
    with pytest.raises(SyntaxError):
        runner.seeded(broken, copy)
    assert (copy / 'trader' / 'a.py').read_text() == 'x = 2\n' and (copy / 'trader' / 'b.py').read_text() == 'y = 1\n'
    # The working tree, to the byte: one byte of one file, and it is another tree.
    (root / 'trader' / 'a.py').write_text('x = 2\n')
    assert runner.fingerprint(root) != before and runner.dirt(root) == ' M trader/a.py'


def test_the_runs_a_row_asks_for_are_the_whole_of_tier_1_and_the_tests_of_tier_2_it_names():
    assert runner.SCRUBBED and {'PYTHONPATH', 'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', 'PYTEST_ADDOPTS',
                                'VIRTUAL_ENV'} <= set(runner.SCRUBBED)
    chosen = [SEEDS[UNMODIFIED], SEEDS['D6'], SEEDS['S12']]
    legs = runner.legs_of(chosen)
    assert [(leg.seed, leg.tier) for leg in legs] == [(UNMODIFIED, 1), (UNMODIFIED, 2), ('D6', 1), ('S12', 1),
                                                      ('S12', 2)]
    assert all(leg.selection == SUITE for leg in legs if leg.tier == 1)
    # The control runs, in tier 2, every test any row of the matrix is held in there.
    second = seeding.tests_of(SEEDS['S12'], 2)
    assert second and legs[1].selection == legs[4].selection == second and seeding.tests_of(SEEDS['D6'], 2) == ()
    everything = runner.legs_of(list(SEEDS.values()))
    control = next(leg for leg in everything if (leg.seed, leg.tier) == (UNMODIFIED, 2))
    assert set(control.selection) == {test for seed in SEEDS.values() for test in seeding.tests_of(seed, 2)}
    # Every run loads the recorder, runs nothing from a cache, and is told its tier and where to write.
    command = runner.command(legs[4])
    assert command[:3] == [sys.executable, '-m', 'pytest'] and '-p' in command and 'execution_model.seeds' in command
    assert 'no:cacheprovider' in command and set(second) <= set(command)
    environment = runner.environment(legs[4], Path('/copy'), Path('/results/S12.t2.jsonl'), REPOSITORY, '7')
    assert environment['MMR_EXEC_MODEL_TIER'] == '2' and environment['PYTHONHASHSEED'] == '7'
    assert environment['PYTHONPATH'].split(os.pathsep) == ['/copy/tests', '/copy']
    assert environment[seeding.RECORD] == '/results/S12.t2.jsonl' and environment[seeding.ORIGIN] == str(REPOSITORY)
    assert not {'VIRTUAL_ENV', 'MMR_EXEC_MODEL_SHARD', 'PYTEST_ADDOPTS'} & set(environment)


def test_a_run_that_is_no_evidence_says_why():
    """A run is evidence of what the harness says of a tree only if it ended, skipped nothing, and
    imported ``trader`` and the harness from its copy and nothing from the working tree."""
    copy, root = Path('/copy'), Path('/tree')
    good = Run({'t::a': Ended('passed')}, 0, '/copy/trader/__init__.py', '/copy/tests/execution_model/__init__.py')
    assert runner.faults_of(good, copy, root, False) == []

    def fault(run, timed_out=False) -> str:
        (only,) = runner.faults_of(run, copy, root, timed_out)
        return only
    assert 'trader was imported from /tree/trader/__init__.py, and not from the copy' == fault(
        dataclasses.replace(good, trader='/tree/trader/__init__.py'))
    assert 'the harness was imported from' in fault(dataclasses.replace(good, harness='/tree/tests/execution_model'))
    assert 'trader was imported from /copy-of-another/trader' in fault(
        dataclasses.replace(good, trader='/copy-of-another/trader/__init__.py'))
    assert 'imported from the working tree: trader.sdk' == fault(dataclasses.replace(good, foreign=('trader.sdk',)))
    assert 'it did not end' in fault(dataclasses.replace(good, exitstatus=None))
    assert 'pytest ended with status 2' in fault(dataclasses.replace(good, exitstatus=2))
    assert '1 tests were skipped' in fault(dataclasses.replace(good, tests={'t::a': Ended('skipped')}))
    assert 'was killed' in runner.faults_of(good, copy, root, True)[0]
    # A red run is evidence: that is what a seeded run is.
    assert runner.faults_of(dataclasses.replace(good, exitstatus=1, tests={'t::a': Ended('failed')}), copy, root,
                            False) == []


# ---------------------------------------------------------------------------
# The matrix fails closed
# ---------------------------------------------------------------------------

def results_of(tmp_path, runs: dict, edits: dict = None) -> Path:
    """A results directory as a matrix leaves one: (seed, tier) -> the lines of its recorder.
    ``edits``: seed -> the identity of the edits its run is on record as made with (by default:
    the ones the row has)."""
    results = tmp_path / 'results'
    results.mkdir(parents=True)
    for (name, tier), text in runs.items():
        leg = next(leg for leg in runner.legs_of(list(SEEDS.values())) if (leg.seed, leg.tier) == (name, tier))
        (results / f'{leg.label}.jsonl').write_text(text)
        (results / f'{leg.label}.meta.json').write_text(json.dumps(
            {'seed': name, 'tier': tier, 'selection': list(leg.selection), 'seconds': 1.0, 'faults': [],
             'edits': (edits or {}).get(name, seeding.identity(SEEDS[name]))}))
    return results


def suite_run(red: dict = None, exitstatus: int = 0) -> str:
    """A run of the whole of tier 1 in which every test passes but the ones named: test -> [kind, ...]."""
    tests = {test: ('passed', []) for seed in SEEDS.values() for test in seeding.tests_of(seed, 1)}
    for number, (test, kinds) in enumerate((red or {}).items()):
        tests[test] = ('failed', [(f'judge-{number}', kinds)])
    return recorded(tests, exitstatus=exitstatus)


def test_the_matrix_exits_0_only_if_every_row_is_what_it_is_declared_to_be(tmp_path, capsys):
    """Judged again from records (``--from``: nothing is run). D4 is held to I1a first in a
    pinned sequence, in every world of the product and in a scenario: with exactly that on
    record it is KILLED and the exit status is 0; green in ONE of them, or named there by
    another rule, it is NOT KILLED and the status is 1; with no record of its run there is
    no evidence, which is 1 too. And a control that is not green is 2: nothing was judged."""
    row = SEEDS['D4']
    assert row.kind == KILL and all(expect.tier == 1 and expect.first == 'I1a/unauthorised' for expect in row.expect)
    tests = seeding.tests_of(row, 1)
    killed = {test: ['I1a/unauthorised', 'I2/now', 'I2/entry-fills'] for test in tests}

    def matrix(seeded, control=None, edits=None) -> tuple:
        results = results_of(tmp_path / str(len(list(tmp_path.iterdir()))), {
            (UNMODIFIED, 1): suite_run() if control is None else control, **({('D4', 1): seeded} if seeded else {})},
            edits)
        status = runner.main(['D4', '--from', str(results)])
        return status, capsys.readouterr()
    status, printed = matrix(suite_run(killed, exitstatus=1))
    assert status == 0 and 'KILLED' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert printed.out.startswith('seed ') and '2 rows: 1 KILLED, 1 QUIET' in printed.out
    # (What is only read back is left as it was found: nothing is written beside the records.)
    assert sorted(path.name for path in (tmp_path / '0' / 'results').iterdir()) == [
        'D4.t1.jsonl', 'D4.t1.meta.json', 'unmodified.t1.jsonl', 'unmodified.t1.meta.json']
    assert 'has no record of a run that ended' in printed.err       # (these records are made by hand: no run left them)
    # The same records, of a run that was made with OTHER EDITS than the row has now, are evidence of nothing.
    status, printed = matrix(suite_run(killed, exitstatus=1), edits={'D4': seeding.identity(SEEDS['D6'])})
    assert status == 1 and 'NO EVIDENCE' in printed.out and 'made with other edits than this row has now' in printed.out
    # It survives in one test it is held in.
    status, printed = matrix(suite_run({test: kinds for test, kinds in list(killed.items())[1:]}, exitstatus=1))
    assert status == 1 and 'NOT KILLED   <== NOT AS DECLARED' in printed.out
    assert 'is GREEN on the seeded tree' in printed.out
    assert '1 ROWS ARE NOT AS DECLARED: D4' in printed.out
    # It is named by another rule first, in one test.
    other = dict(killed)
    other[tests[0]] = ['I2/now', 'I1a/unauthorised']
    status, printed = matrix(suite_run(other, exitstatus=1))
    assert status == 1 and 'says I2/now first' in printed.out
    # Its run left no record.
    status, printed = matrix(None)
    assert status == 1 and 'NO EVIDENCE' in printed.out and 'has no record of D4.t1' in printed.out
    # The harness is not green on the unmodified tree: nothing can be said of any seed.
    status, printed = matrix(suite_run(killed, exitstatus=1), control=suite_run({tests[0]: []}, exitstatus=1))
    assert status == 2 and 'the harness is not green on the unmodified tree' in printed.err and printed.out == ''


def test_a_seed_that_does_not_apply_or_a_tree_that_is_not_clean_stops_the_matrix_before_anything_is_run(
        monkeypatch, capsys, tmp_path):
    """Status 2, and no copy was made and no test was run: an anchor that is not in the tree as
    its seed says, for any row that was asked for (the check is of every row, before the
    first run); a seed nobody declared; a working tree that is not clean. And a matrix that is
    refused leaves NOTHING behind it: not a directory for the records it will not have."""
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))         # where anything it made would be
    ran = []
    monkeypatch.setattr(runner, 'run', lambda *args, **kwargs: ran.append(args))
    monkeypatch.setattr(runner, 'copy_of', lambda *args, **kwargs: ran.append(args))
    stale = Seed('STALE', 'a seed of code that has changed', (Edit('trader/sdk.py', 'this text is not in it', 'x'),),
                 '1', 'I1a', (Expect('I1a/unauthorised', seeding.worlds('nominal')),))
    monkeypatch.setitem(seeding.SEEDS, 'STALE', stale)
    assert runner.main(['STALE']) == 2
    printed = capsys.readouterr()
    assert 'THE MATRIX WAS NOT RUN: a seed does not apply to the tree as it is' in printed.err
    assert 'STALE: Mismatch' in printed.err and printed.out == ''
    assert runner.main(['NO-SUCH-SEED']) == 2 and "no seed is called ['NO-SUCH-SEED']" in capsys.readouterr().err
    monkeypatch.setattr(runner, 'dirt', lambda root: ' M trader/sdk.py')
    assert runner.main(['D6']) == 2 and 'the working tree is not clean' in capsys.readouterr().err
    assert ran == []
    # --list names the rows and runs nothing.
    assert runner.main(['--list']) == 0
    listed = capsys.readouterr().out.splitlines()
    assert [line.split()[0] for line in listed] == list(SEEDS) and ran == []
    assert list(tmp_path.iterdir()) == [], 'a matrix that was not run made something under the temporary directory'


# ---------------------------------------------------------------------------
# The recorder, and the whole chain once
# ---------------------------------------------------------------------------

def test_the_recorder_goes_on_the_one_function_every_judgment_is_recorded_through():
    """``Judge._record`` is what a caller action, an event, a wait, a restart and a cell are each
    recorded through, and what the recorder wraps. Its parameters are the ones the recorder
    hands on; a judge can say what it was built with and what a verdict has the shape of; and
    a step holds what the recorder writes down of it."""
    assert list(inspect.signature(Judge._record).parameters) == ['self', 'kind', 'name', 'before', 'seen', 'verdicts',
                                                                 'more']
    source = inspect.getsource(Judge)
    assert source.count('self._record(') == 3 and 'def scenario(self)' in source
    for method in ('act', 'event', 'wait', 'restart', 'cell', 'scenario'):
        assert callable(getattr(Judge, method))
    fields = {field.name for field in dataclasses.fields(sys.modules[Judge.__module__].Step)}
    assert {'kind', 'name', 'env', 'verdicts', 'attributed', 'number', 'after', 'received'} <= fields
    # Where nobody asks for a record there is no recorder: loaded as a plugin by mistake, it registers nothing.
    assert seeding.RECORD not in os.environ

    class Plugins:
        registered = []

        def register(self, plugin, name):
            self.registered.append(name)

    class Config:
        pluginmanager = Plugins()
    seeding.pytest_configure(Config)
    assert Plugins.registered == []


def digest_of_the_seeds() -> str:
    """A SHA-256 over every row as it is declared: what is put back, and what it is held to."""
    return hashlib.sha256(json.dumps([dataclasses.asdict(seed) for seed in SEEDS.values()],
                                     sort_keys=True).encode()).hexdigest()


def test_the_seeds_are_the_same_data_in_every_process():
    """The rows, their edits and what each is held to, read in two more interpreters under two
    other values of ``PYTHONHASHSEED``: the same digest, and the runs they ask for are the
    same runs in the same order."""
    script = ('import dataclasses, hashlib, json, sys\n'
              'from execution_model import seeds\n'
              'print(hashlib.sha256(json.dumps([dataclasses.asdict(seed) for seed in seeds.SEEDS.values()], '
              'sort_keys=True).encode()).hexdigest())\n'
              'print(sorted(name for name in sys.modules if name.split(".")[0] in ("trader", "ib_async", "pytest")))\n')
    environment = {**os.environ, 'PYTHONPATH': str(REPOSITORY / 'tests')}
    found = [subprocess.run([sys.executable, '-c', script], env={**environment, 'PYTHONHASHSEED': seed},
                            capture_output=True, text=True, check=True).stdout.splitlines()
             for seed in ('1', '20261212')]
    # (... and reading them imports nothing of the code they are seeds of, nor of the broker library.)
    assert found[0] == found[1] == [digest_of_the_seeds(), '[]']
    print(f'the seeds: {len(SEEDS)} rows, digest {digest_of_the_seeds()}')


SMOKE = f'{PATH}::test_fn_b_an_exit_that_fits_beside_an_unacknowledged_exit_leaves_it_alone'


def test_one_seed_in_a_copy_of_this_tree_is_named_by_its_rule_and_the_tree_is_left_as_it_was(tmp_path):
    """THE WHOLE CHAIN, ONCE. D6 (a fresh order's unreported quantities read as unreadable: the
    exit beside it is refused) is put back into a copy of this tree, and FN-B's pinned sequence,
    two exits that fit beside each other while the broker holds its acknowledgements back, is
    run against it and against an unmodified copy, by the runner's own functions.

    On the unmodified tree the sequence is its finding (a strict xfail: the second exit
    cancels the first, I8). On the seeded one it is RED, and what it says that it does not say
    of the unmodified tree is, first and alone, that the exit was not placed: I3, which is
    what the row holds that test to. Both runs are evidence: they ended, and ``trader`` and
    the harness were imported from the copies and nothing from this tree. And this tree is,
    to the byte of every file, the tree it was."""
    row = SEEDS['D6']
    expect = next(expect for expect in row.expect if SMOKE in expect.tests)
    assert expect.first == 'I3/unplaced' and expect.tier == 1
    before, files = runner.fingerprint(REPOSITORY), runner.files_of(REPOSITORY)
    results, work = tmp_path / 'results', tmp_path / 'copies'
    results.mkdir()
    work.mkdir()
    legs = [runner.Leg(name, 1, (SMOKE,)) for name in (UNMODIFIED, 'D6')]
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        control, seeded = pool.map(
            lambda leg: runner.run(leg, SEEDS[leg.seed], REPOSITORY, files, results, work, '0', 540.0), legs)
    assert runner.fingerprint(REPOSITORY) == before, 'THE WORKING TREE CHANGED'
    assert list(work.iterdir()) == [], 'a copy of the tree was left behind'
    for ran in (control, seeded):
        assert ran.faults == (), (ran.faults, (results / f'{ran.leg.label}.log').read_text()[-3000:])
        assert list(ran.run.tests) == [SMOKE] and ran.run.foreign == ()
        # (The copies are gone; where each run imported from is on its record: under the copies' directory.)
        assert ran.run.trader.startswith(str(work.resolve()) + os.sep) and ran.run.trader.endswith(
            os.path.join('trader', '__init__.py'))
        assert not ran.run.trader.startswith(str(REPOSITORY.resolve()) + os.sep)
    assert control.run.trader != seeded.run.trader                 # a copy of its own for each
    assert (control.run.exitstatus, control.run.tests[SMOKE].outcome) == (0, 'xfailed')
    assert [each.kind for each in seeding.said(control.run)[SMOKE]] == ['I8/unneeded']
    assert (seeded.run.exitstatus, seeded.run.tests[SMOKE].outcome) == (1, 'failed')
    (red,) = reds(control.run, seeded.run)
    assert red.test == SMOKE and [each.kind for each in red.new] == ['I3/unplaced']
    assert held(Expect('I3/unplaced', (SMOKE,)), control.run, seeded.run) == []
    # NOT VACUOUS: held to the verdict the unmodified tree says there, the same run is refused.
    assert held(Expect('I8/unneeded', (SMOKE,)), control.run, seeded.run) == [
        f'{SMOKE}: says I3/unplaced first (of simple), where I8/unneeded is held']
    # What the records hold is what a later matrix reads back (``--from``).
    again = runner.recorded(legs[1], row, results)
    assert again.run == seeded.run and again.faults == ()
    # ... and only as evidence of the row whose edits they were made with.
    assert runner.recorded(legs[1], SEEDS['D7'], results).faults == (
        'it was made with other edits than this row has now',)
