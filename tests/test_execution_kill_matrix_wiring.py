"""The wiring of the kill matrix: the seeded defects (``tests/execution_model/seeds.py``) and
their runner (``scripts/execution_kill_matrix.py``), held to the tree as it stands.

THE MATRIX ITSELF IS NOT RUN HERE. It is every seeded defect put back into a copy of the tree
and the whole of tier 1 run against each: ninety-one runs, an hour and a half with four of
them at a time. It is run on any change to the harness or to the specification
(``uv run python scripts/execution_kill_matrix.py``). What the default suite holds is
everything about it that can go wrong WITHOUT anybody running it:

* EVERY SEED APPLIES. Each anchor is in the file it names exactly as often as the seed says,
  in the tree as it stands, and what the edits make of the file is a Python program, and
  another one than before. A change to production that moves an anchor fails HERE, in the
  suite that the change is made under, and not a night later. (A seed that no longer applies
  is not repaired by loosening its anchor: the code it re-breaks has changed, and whether the
  defect can still be put back is somebody's question.)
* EVERY ROW OF THE DESIGN IS THERE, by its id, with the tier and the rule the design names;
  every seed of the prior art (three spikes, three judges, the final designer: eighty-two;
  the thirteen the review of the matrix made, and the fifteen its second review made) is
  carried by a row; and no row is dropped: a kill is held to tests, in the tiers that are
  named for it or with what it is held to instead and why; a survivor says why the harness
  cannot see it, or cannot name it; a control is held to nothing. (The design's second
  control, S5, is a kill: the harness names a harm in it, and the row says which.) Every
  rule of the specification is the first thing said of some row.
* WHAT A ROW IS HELD TO IS THERE TO HOLD IT TO: every test an expectation names is a test
  pytest COLLECTS, in the tier the expectation is of, by the id it is named by (collected
  here, in a child: a parametrized id that is misspelled is no test); every verdict it names
  is a clause of a rule of the specification; a row that is held to another rule than is
  named for it says so; and WHAT EVERY ROW IS HELD TO IS PINNED, row by row: a row that is
  quietly held in one test less, or to another clause, is a line of this file that changes.
* WHAT "KILLED" MEANS, on runs made by hand: what is new, what is first (of a test, and of
  a whole run), what an echo is and what it decides (a row is not held in a test that only
  repeats another), what is never said, and every way a row can be other than it is
  declared: a kill that survives, that is named by another rule, that is red and names
  none; a gap that something sees (a test that is red on it, or one that passes and says
  something new); a gap in naming that is named; a control that is reported, or that the
  harness is RED on with no rule named. Each in every tier that was run. The matrix fails
  closed on each: its exit status is read here, and so is what it does with a matrix that
  ran over its budget.
* WHAT IS "FIRST" IS WRITTEN DOWN IN THE ORDER IT WAS SAID: the judges of a test in the
  order each first judged, what a judge said in the order of its steps, what stood in one
  step in the order the specification said it. Held of the recorder on judges made by
  hand, and for real: the harness plays two worlds, and the same two the other way round.
* A RECORD IS EVIDENCE ONLY OF WHAT IT SAYS ITSELF, in tier 2 as in tier 1. Read back, a
  record that has no last line, that ended otherwise than a run of tests ends, that skipped
  a test, that holds a fault of its recorder or a module of the working tree, that lacks a
  test of the control's that it was run for, that is of another tree than the control's, or
  that no matrix that ended left, is NO EVIDENCE, whatever was written beside it. And
  records of ANOTHER TREE THAN THE ONE THAT STANDS fail the matrix, unless the caller says
  the difference is meant.
* THE RUNNER DOES NOT TOUCH THE TREE IT COPIES, on a small tree made for the purpose: what is
  a file of a tree and what is not, a copy that would land inside the tree is refused, a seed
  whose anchor is missing writes nothing, a copy that is not the tree the matrix began on is
  evidence of nothing (a file that is edited while a copy is made, whether or not it has
  been put back by the time the copy is held to the tree), and a matrix whose tree CHANGED
  WHILE IT RAN is refused whole, with nothing printed as found. And a run inherits nothing
  of its caller's that would make it another run: a selection, a shard, a tier.
* AND FOR REAL, in copies of THIS tree, by the runner's own functions. One seed (the fresh
  order whose quantities are unread, D6) and one pinned sequence, against it and against an
  unmodified copy: ``trader`` and the harness were imported from the copies; the sequence is
  red on the seeded one and says what the row holds it to, first; and the working tree is,
  to the byte, the tree it was. And THE RECORDER, on a module of tests made for it: every
  way a test can end is written down as what it is (a test that was not run is skipped,
  whatever it is called), what a finding answers for in a judge is not written and what
  stands is, a module that came from the working tree is named; and the faults of a real
  run (a skipped test, a foreign module, a selection that cannot be collected, a run that
  was killed at its time limit) reach the judgment: NO EVIDENCE.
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
import textwrap
import types
from pathlib import Path

import pytest

from execution_model import catalogue, explored
from execution_model import seeds as seeding
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.seeds import (
    BRIDGE, CONTROL, EXPLORE, KILL, PATH, PRODUCT, SEEDS, SUITE, SURVIVOR, TABLE, UNMODIFIED, Edit, Expect, Mismatch,
    Outcome, Run, Said, Seed, Ended, first_said, fresh, held, load, news, patched, reds, rules_named, verdict,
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
                 Edit('trader/a.py', '', 'z = 0\n'), Edit('trader/a.py', 'x = 1\n', 'x = 2\n', 0),
                 # (... and one that is not there, and says so: an edit of nothing is no edit.)
                 Edit('trader/a.py', 'z = 1\n', 'z = 2\n', 0)):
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
# The rows the design's table does NOT have, in their order: the seeds the review of the matrix made (2026-12-12).
# Ten more defects, one of them made a second way (R6 is R6b with the answer's shape changed), and two changes
# that are no defect.
SINCE = ['R1', 'R2', 'R3', 'R4', 'R5', 'R6b', 'R6', 'R7', 'R8', 'R9', 'R10', 'N1', 'N2']
# ... and the fifteen its SECOND review made (P1 to P15: fourteen defects, and a change that only reads like one),
# with the one this revision made of one of them (P5b: P5 with another number, to see what hides P5).
SECOND = [f'P{number}' for number in range(1, 16)]
SINCE_2 = SECOND[:5] + ['P5b'] + SECOND[5:]
# The controls: the unmodified tree, and the changes that are no defect.
CONTROLS = [UNMODIFIED, 'N1', 'N2', 'P15']


def test_every_row_of_the_design_has_its_seed_and_no_row_is_dropped():
    """The forty-seven rows of the design's table are here, each with the tier and the rule the
    design names; the five that are another way of making one of them say of which; the
    twenty-nine that were added since come after them, in the order they were made, and say
    where they are from; and there is nothing else. A row that the harness cannot kill is
    NOT dropped: it is a survivor, and says why."""
    table = [name for name in SEEDS if not SEEDS[name].since]
    assert [name for name in table if not SEEDS[name].of] == [UNMODIFIED] + [
        name for name in DESIGN if name != UNMODIFIED]
    assert {name: SEEDS[name].of for name in table if SEEDS[name].of} == VARIANTS
    assert list(SEEDS) == table + SINCE + SINCE_2, (
        'a row that is added comes after the design\'s, and says where it is from')
    assert all(SEEDS[name].since.startswith('the review of this matrix (2026-12-12)') for name in SINCE)
    assert all(SEEDS[name].since.startswith('the second review of this matrix (2026-12-12)') for name in SECOND)
    assert SEEDS['P5b'].since.startswith('the revision after that review (2026-12-12)')
    assert {name: SEEDS[name].of for name in SINCE + SINCE_2 if SEEDS[name].of} == {'R6': 'R6b', 'P5b': 'P5'}
    assert len(SEEDS) == len(DESIGN) + len(VARIANTS) + len(SINCE) + len(SINCE_2) == 81
    assert all(name == seed.id for name, seed in SEEDS.items())
    for name, seed in SEEDS.items():
        assert seed.what and seed.kind in (KILL, SURVIVOR, CONTROL), name
        # A row names its tier and its rule (a control names no tier); a seed that is another row's made another
        # way has no row of its own, and is that row's.
        assert bool(seed.rule) == (not seed.of), name
        assert bool(seed.tier) == (not seed.of and name not in DESIGN_CONTROLS and seed.kind != CONTROL), name
        assert seed.of == '' or (seed.of in SEEDS and not SEEDS[seed.of].of), name
    # The design has two controls. One is the unmodified tree; the other is a change the finished harness names a
    # harm in: it is a kill, held to that, and says at length that the design says otherwise. The matrix has three
    # more, which are changes that are no defect: no test is red on them, and nothing at all is said of them.
    assert [name for name, seed in SEEDS.items() if seed.kind == CONTROL] == CONTROLS
    assert all(SEEDS[name].edits and SEEDS[name].rule == 'must NOT be reported' for name in CONTROLS[1:])
    control = SEEDS['S5']
    assert (control.kind, control.tier, control.rule) == (KILL, '', 'must NOT be reported')
    assert control.differs.startswith('THE DESIGN HAS THIS ROW AS A CONTROL') and 'NOT met' in control.differs
    # ... and the half of the design's row that does hold is held: the harm its maker meant is never said of it.
    assert control.never == tuple(f'I2/{clause}' for clause in S.RULES['I2'][1])
    with pytest.raises(ValueError, match="two seeds are called 'D6'"):
        seeding._table(SEEDS['D6'], SEEDS['D6'])


def test_a_kill_names_the_tests_it_is_held_in_a_survivor_says_why_and_a_control_is_held_to_nothing():
    """... and a kill is held IN EVERY TIER THE DESIGN NAMES FOR IT (a variant: in its row's; it
    may be held in another as well), or says what it is held to instead, and why. "Red at the
    tier named" is this line."""
    for name, seed in SEEDS.items():
        if seed.kind == KILL:
            assert seed.expect and not seed.gap and not seed.trips, (
                f'{name}: a kill is held to tests, and has no gap to declare')
            assert all(expect.tests and expect.tier in (1, 2) for expect in seed.expect), name
            named = runner.tiers_of(SEEDS[seed.of] if seed.of else seed)
            assert seed.differs or (named != '-' and set(named.split('+')) <= set(runner.held_in(seed).split('+'))), (
                f'{name}: held in tier {runner.held_in(seed)}, where the design names {named}, and does not say why')
        elif seed.kind == SURVIVOR:
            assert seed.gap and not (seed.expect or seed.differs or seed.never), (
                f'{name}: a survivor says why the harness does not see it, and is held to nothing')
            # A gap in naming is a gap in naming SOMETHING: the rule that would name it is named for the row.
            assert not seed.trips or rules_named(seed), name
        else:
            assert not (seed.expect or seed.gap or seed.differs or seed.never or seed.trips), name
    survivors = {name: seed.gap for name, seed in SEEDS.items() if seed.kind == SURVIVOR}
    assert sorted(survivors) == SURVIVORS, 'a gap of the harness that opened or closed is said HERE, by name'
    assert [name for name, seed in SEEDS.items() if seed.trips] == TRIPS
    assert sorted(name for name, seed in SEEDS.items() if seed.differs) == HELD_TO_SOMETHING_ELSE, (
        'a row that is held to something else than the design\'s table says is said HERE, by name')
    assert [name for name, seed in SEEDS.items() if seed.never] == ['S5']
    # The design's tiers, as the table shows them: what a tier is asked in is said in brackets, and is no tier.
    assert [runner.tiers_of(SEEDS[name]) for name in ('D6', 'D7', 'JS8', 'JS10', 'J9', 'S12', 'S14', 'D2', 'S5')] == [
        '1', '1', '1+2', '1+2', '1+2', '2', '2', 'exec', '-']
    assert [runner.held_in(SEEDS[name]) for name in ('D6', 'JS8', 'S12', 'D10b', 'D2', UNMODIFIED)] == [
        '1', '1+2', '2', '1+2', '-', '-']
    assert [(runner.tiers_of(SEEDS[name]), runner.held_in(SEEDS[name])) for name in ('R2', 'R6', 'N1')] == [
        ('1', '1'), ('-', '-'), ('-', '-')]
    # A gap in naming names the tier it would be named in, and is held in no test; a variant of one names none.
    assert [(runner.tiers_of(SEEDS[name]), runner.held_in(SEEDS[name])) for name in ('P7', 'P13', 'P5b', 'P15')] == [
        ('1', '1'), ('1', '-'), ('-', '-'), ('-', '-')]


def test_a_row_that_is_held_to_another_rule_than_is_named_for_it_says_so():
    """The rules that are named for a row are the rule ids in its own words (a variant's: its
    row's). Every one of them is a rule of the specification (or the executor's X1, of the row
    the design leaves open). And a kill is held to hearing THOSE: where an expectation names a
    rule first that is not named for the row, or a rule that is named for it is one the row
    is nowhere held to (first, or after), the row says what it is held to instead, and why
    (``differs``), and the matrix marks it."""
    assert [rules_named(SEEDS[name]) for name in ('D1a', 'D2', 'D5', 'D6', 'JS3', 'S10', 'JS11', 'S5', 'D12~B', 'R6',
                                                  'R7', UNMODIFIED)] == [
        ('I1a', 'I1b'), ('X1', 'I2'), ('I4', 'CP'), ('I3',), ('I1b', 'I1a'), ('I10', 'I2'), ('I3',), (), ('I4', 'CP'),
        ('I5d',), ('I6', 'I3'), ()]
    differ = []
    for name, seed in SEEDS.items():
        named = set(rules_named(seed))
        assert named <= set(S.RULES) | {'X1'}, f'{name}: {sorted(named - set(S.RULES))} is no rule'
        if seed.kind != KILL:
            continue
        first = {expect.first.partition('/')[0] for expect in seed.expect}
        heard = first | {kind.partition('/')[0] for expect in seed.expect for kind in expect.also}
        if first - named or named - heard:
            differ.append(name)
            assert seed.differs, (f'{name}: held to {sorted(first)} first, where {sorted(named)} is named for it, and '
                                  f'does not say why')
    # The rows that are held to another RULE than is named for them. (D1a, D1: I10 where a read goes unanswered.
    # D6: I12 before I3 where a flip is in the alphabet. D9a: I10 and I2 where an open is allowed. D10b: I9 and
    # not I2. S14: I1b and not I1a. S5: I3, where the design names nothing.)
    assert differ == ['D1a', 'D1', 'D6', 'D9a', 'D10b', 'S14', 'S5']
    assert sorted(differ) == HELD_TO_SOMETHING_ELSE


def test_every_seed_of_the_prior_art_is_carried_by_a_row():
    """The spikes' own benchmarks, the judges' seeds and the final designer's: every one of the
    eighty is a row, or is one of the edits of a row under another name (the same file, made
    the same; or the same program but for a comment, a branch that is never taken or a word
    that nothing reads: ``ALIASES`` says which). Two are not defects at all: each judge's
    unmodified control is the control. And one is no row: two rows at once. The thirteen the
    review of the matrix made are each a row, the one the harness cannot name among them;
    and so are the fifteen its second review made, the one it wrote and did not run (P14)
    and the three the harness cannot name among them."""
    art = seeding.PRIOR_ART
    assert len(art) == len(PRIOR) == 82 + 13 + 15 and sorted(art) == sorted(PRIOR)
    assert set(art.values()) - {''} <= set(SEEDS)
    assert {name for name, row in art.items() if not row} == set(seeding.NOT_A_ROW) == {'J5:S7S8'}
    for name, seed in SEEDS.items():
        assert sorted(seed.sources) == sorted(source for source, row in art.items() if row == name), name
    assert all(source in art and art[source] and why for source, why in seeding.ALIASES.items())
    # Every row has prior art behind it but two: the one the design only argued for, and the one this revision
    # made itself (a seed of the second review's, with another number).
    assert [name for name, seed in SEEDS.items() if not seed.sources] == ['D2', 'P5b']
    # The reviews' own are each a row, by the name the review gave it (X: R here, where X1 is a rule of the
    # executor's specification).
    assert {source: row for source, row in art.items() if source.startswith('R:')} == {
        f'R:{"N" if name.startswith("N") else "X"}{name[1:]}': name for name in SINCE}
    assert {source: row for source, row in art.items() if source.startswith('R2:')} == {
        f'R2:{name}': name for name in SECOND}


# Every seed of the prior art, by where it is from: spike A, B and C, judge 4, 5 and 6, the final designer (FS);
# and the review of this matrix (R).
PRIOR = (
    [f'A:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D10', 'D12')]
    + [f'B:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D12')]
    + [f'C:{name}' for name in ('D1', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9', 'D10', 'D11', 'D12')]
    + [f'J4:JS{number}' for number in range(1, 12)]
    + [f'J5:{name}' for name in ('BASE', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12',
                                 'S13', 'S14', 'S7S8', 'XD6', 'XD7', 'XD10', 'XD10A', 'XD11')]
    + [f'J6:{name}' for name in ('J1', 'J2', 'J3', 'J4', 'J5', 'J6', 'J7', 'J9', 'J11', 'K6', 'K8', 'K10', 'K10b',
                                 'K11')]
    + [f'FS:{name}' for name in ('BASE', 'JS8', 'JS9', 'JS10', 'JS11', 'S4')]
    + [f'R:{name}' for name in ('X1', 'X2', 'X3', 'X4', 'X5', 'X6', 'X6b', 'X7', 'X8', 'X9', 'X10', 'N1', 'N2')]
    + [f'R2:P{number}' for number in range(1, 16)])

# The rows the harness is DECLARED not to kill. One more or one less is a line of this file that changes.
SURVIVORS = ['D2', 'P13', 'P2', 'P5', 'P5b', 'R6']
# ... of which the ones it is red on and does not NAME: an answer it cannot read (R6); a harm that does not reach
# the broker, because another check refuses (P2, P5, P5b); a harm the specification has no word for (P13).
TRIPS = ['R6', 'P2', 'P5', 'P5b', 'P13']
# ... and the rows that are killed, and held to something else than the design's table says of them.
HELD_TO_SOMETHING_ELSE = ['D1', 'D10b', 'D1a', 'D6', 'D9a', 'S14', 'S5']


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
                    # A pinned sequence, a test of the bridge, another test of the product: of tier 1. (What it is
                    # asked for, in its brackets, is nothing this test can read: the next one asks pytest.)
                    assert expect.tier == 1 and file in (PATH, BRIDGE, EXPLORE, PRODUCT, TABLE), test
                held_in += 1
            # A row holds a test to ONE first verdict.
            others = [other for other in seed.expect if other is not expect and other.tier == expect.tier]
            assert not any(set(expect.tests) & set(other.tests) for other in others), (
                f'{name}: a test is held to two first verdicts')
    assert held_in == sum(count for count, _digest in PINNED.values()) == 988
    # The helpers that spell a node id spell these.
    assert seeding.worlds('nominal') == (f'{PRODUCT}::{WORLD}[nominal]',)
    assert seeding.scenarios('in-from-flat/nominal/flat/prompt/d2') == (
        f'{EXPLORE}::{SCENARIO}[in-from-flat/nominal/flat/prompt/d2]',)
    assert seeding.halves('current-open') == (f'{TABLE}::{HALF}[current-open]',)
    assert seeding.pinned('test_x') == (f'{PATH}::test_x',) and seeding.bridged('test_y') == (f'{BRIDGE}::test_y',)
    assert seeding.refusing('overnight') == (
        f'{PRODUCT}::test_a_world_that_states_an_opening_policy_refuses_a_plain_open_and_lets_a_plain_exit_out'
        f'[overnight]',)


def collected(tier: int, *files: str) -> list:
    """The node ids pytest collects of files of the suite, in one tier: asked of pytest itself,
    in a child, as a run of the matrix asks it (the tier decides what a file collects)."""
    kept = {name: value for name, value in os.environ.items() if name not in runner.SCRUBBED}
    done = subprocess.run(
        [sys.executable, '-m', 'pytest', *files, '--collect-only', '-q', '-p', 'no:cacheprovider', '-W', 'ignore'],
        cwd=REPOSITORY, capture_output=True, text=True,
        env={**kept, 'MMR_EXEC_MODEL_TIER': str(tier), 'PYTHONHASHSEED': '0', 'PYTHONDONTWRITEBYTECODE': '1'})
    assert done.returncode == 0, (f'tier {tier} of {files} was not collected:\n{done.stdout[-3000:]}\n'
                                  f'{done.stderr[-3000:]}')
    return [line for line in done.stdout.splitlines() if '::' in line]


def test_every_test_a_row_names_is_one_pytest_collects_in_the_tier_it_is_named_for():
    """A row is held in tests BY THEIR IDS, and an id is the file, the function and, in brackets,
    what the function is asked for: a world, a scenario, a half of the table, and for a pinned
    sequence or a test of the bridge whatever its own parameters are called ("the daily PnL
    cannot be read"). An id that is misspelled is the id of no test: the row would be held in
    nothing there, and only the matrix, an hour long, would say so. So every id every row
    names is one pytest COLLECTS: of tier 1, in the five files of the suite; of tier 2, in the
    exploration as the gate before a push collects it."""
    tiers = {1: collected(1, *SUITE), 2: collected(2, EXPLORE)}
    # (The exploration collects 297 in tier 2 since the positive and the near-misses of FN-AD's conversion went
    # with what D61 closed of it, and FN-AE gained two near-misses with D36; it was 300 since the positives and
    # the near-misses of FN-J, FN-AC and FN-AF went with the findings BUG-05 closed, and 321 before. The floor is
    # against a collection that came back empty.)
    assert all(len(set(ids)) == len(ids) >= 297 for ids in tiers.values())
    assert [file for file in SUITE if not any(test.startswith(f'{file}::') for test in tiers[1])] == []
    named = {(expect.tier, test): name for name, seed in SEEDS.items() for expect in seed.expect
             for test in expect.tests}
    assert len(named) > 100 and {tier for tier, _test in named} == {1, 2}      # (some hundred tests, 988 times)
    unknown = [f'{name}: tier {tier}: {test}' for (tier, test), name in named.items() if test not in tiers[tier]]
    assert unknown == [], 'these are the ids of no test:\n  ' + '\n  '.join(unknown)
    # NOT VACUOUS: an id that is one letter off is the id of no test. (The seed of the review: "... cannot be red".)
    one = f'{PATH}::{seeding.AN_EXIT_GOES_OUT}[the daily PnL cannot be read]'
    assert (1, one) in named and one in tiers[1] and one.replace('be read]', 'be red]') not in tiers[1]
    # ... and what the unmodified control runs in tier 2 is every test of tier 2 any row names.
    assert {test for tier, test in named if tier == 2} <= set(tiers[2])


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
        # What a row never hears is a clause too, and none it is held to hearing.
        assert set(seed.never) <= kinds and len(set(seed.never)) == len(seed.never), name
        assert not set(seed.never) & {kind for expect in seed.expect for kind in (expect.first, *expect.also)}, name
    named = {expect.first.partition('/')[0] for seed in SEEDS.values() for expect in seed.expect}
    # What the matrix shows the harness to name, rule by rule: EVERY rule of the specification is the first thing
    # said of some seed. (I5b and I5c were named first by no row until the second review's P7 and P8.)
    assert named == NAMED_FIRST == set(S.RULES), sorted(set(S.RULES) ^ named)
    assert {name for name, seed in SEEDS.items() for expect in seed.expect
            if expect.first.partition('/')[0] in ('I5b', 'I5c')} == {'P7', 'P8'}


# The rules of the specification that some seed of the matrix is held to being named by, first: all of them.
NAMED_FIRST = {'I1a', 'I1b', 'I2', 'I3', 'I4', 'I5a', 'I5b', 'I5c', 'I5d', 'I5e', 'I5f', 'I6', 'I7', 'I8', 'I9',
               'I10', 'I11', 'I12', 'CP'}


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


def recorded(tests: dict, exitstatus: int = 1, foreign: tuple = (), faults: tuple = ()) -> str:
    """The lines a recorder writes for a run: test -> (outcome, [(signature, [kind, ...]), ...])."""
    lines = [{'kind': 'start', 'trader': '/copy/trader/__init__.py',
              'harness': '/copy/tests/execution_model/__init__.py'}]
    for test, (outcome, judges) in tests.items():
        lines.append({'kind': 'test', 'test': test, 'outcome': outcome, 'words': '', 'judges': [
            {'signature': signature, 'said': [dataclasses.asdict(each) for each in spoken(*kinds)]}
            for signature, kinds in judges]})
    lines.append({'kind': 'end', 'exitstatus': exitstatus, 'foreign': list(foreign), 'faults': list(faults)})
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
    # ... and one that was killed while it was writing has a line that is no line: the record is read all the
    # same, and holds that against itself. So does one with a line of a kind no recorder writes.
    whole = recorded({'a': ('passed', [])})
    torn = load(whole + '\n{"kind": "test", "test": "b", "outco')
    assert list(torn.tests) == ['a'] and torn.exitstatus == 1
    assert torn.faults == ("line 4 of the record is not a line of the recorder's (JSONDecodeError)",)
    assert load(whole + '\n{"kind": "note"}').faults == ("line 4 of the record is not a line of the recorder's "
                                                        "(ValueError)",)
    assert load('{"kind": "start"}').faults == ("line 1 of the record is not a line of the recorder's (KeyError)",)


def test_a_row_is_not_held_in_a_test_that_only_repeats_another():
    """WHERE THE ECHO RULE DECIDES. It does not decide whether a row of the matrix as it stands is
    killed (with no echo ever left out, every row of a whole matrix came out the same, on its
    own records). It decides what a row may be HELD in: a test that only plays again the world an
    earlier test played, with the same verdicts under another name, holds nothing, so that
    one world is never counted as two. And it decides what the table shows of the red tests.
    Both are held here, through ``unheld``, ``verdict`` and the runner's table: an echo that
    counted as something said passed every test that defines one."""
    control = load(recorded({'t::first': ('passed', [('clean', [])]), 't::reads-the-cache': ('passed', []),
                             't::plays-its-own': ('passed', [('other', [])])}, exitstatus=0))
    seeded = load(recorded({'t::first': ('failed', [('two', ['I2/now'])]),
                            't::reads-the-cache': ('failed', [('two', ['I2/now'])]),
                            't::plays-its-own': ('failed', [('two', ['I2/now'])])}))
    # Held in the test that said it, and in a test that plays a world of its own (whatever its signature) ...
    assert seeding.unheld(Expect('I2/now', ('t::first', 't::plays-its-own')), control, seeded) == {}
    # ... and NOT in the one that only repeats it.
    assert seeding.unheld(Expect('I2/now', ('t::reads-the-cache',)), control, seeded) == {
        't::reads-the-cache': ['is red, and says nothing it does not say of the unmodified tree']}
    edits = (Edit('trader/a.py', 'x', 'y'),)
    own = Seed('K', 'a defect', edits, '1', 'I2', (Expect('I2/now', ('t::first', 't::plays-its-own')),))
    echo = Seed('K', 'a defect', edits, '1', 'I2', (Expect('I2/now', ('t::first', 't::reads-the-cache')),))
    assert verdict(own, {1: control}, {1: seeded}).ok
    found = verdict(echo, {1: control}, {1: seeded})
    assert (found.status, found.ok) == ('NOT KILLED', False)
    assert 'tier 1: I2/now first, in 1 of 2 tests' in found.said
    assert 't::reads-the-cache: is red, and says nothing it does not say of the unmodified tree' in found.said
    # What the table shows: three tests are red, and two of them say it.
    legs = {name: runner.Leg(name, 1, ('t',)) for name in (UNMODIFIED, 'K')}
    (row,) = runner.judged([own], {(UNMODIFIED, 1): runner.Ran(legs[UNMODIFIED], control),
                                   ('K', 1): runner.Ran(legs['K'], seeded)})
    assert (row.red, row.first, row.said) == (3, (('I2/now', 2), ('', 1)), 'I2/now')
    assert 'I2/now x2, no rule x1' in runner.table([row])
    # A gap in naming is not named by an echo more often than by what it echoes, and a control of which one thing
    # is said is said to be reported by one test.
    control_row = Seed('C', 'a change that is no defect', edits, '', 'must NOT be reported', kind=CONTROL)
    assert verdict(control_row, {1: control}, {1: seeded}).said == (
        'a control, and 2 tests say something new of it: I2/now in t::first (tier 1)',)


def test_a_test_that_ended_in_an_error_is_red_and_one_that_is_red_on_the_unmodified_tree_is_not_counted():
    """Red is a test that FAILED or ended in an ERROR (its set-up or its tear-down raised): a seed
    that breaks what a test is built on shows as that. And a test that is red on the
    unmodified tree is red of itself: it is not counted of a seed."""
    assert [outcome for outcome in ('passed', 'xfailed', 'skipped', 'failed', 'error') if Ended(outcome).red] == [
        'failed', 'error']
    broken = seeded_run(a=('error', [('s', ['I3/unplaced'])]), b=('failed', []))
    assert [(each.test, each.first.kind if each.first else None) for each in reds(GREEN, broken)] == [
        ('t::a', 'I3/unplaced'), ('t::b', None)]
    row = Seed('K', 'a defect', (Edit('trader/a.py', 'x', 'y'),), '1', 'I3', (Expect('I3/unplaced', ('t::a',)),))
    assert verdict(row, {1: GREEN}, {1: broken}).status == 'KILLED'
    gap = Seed('G', 'a defect nothing sees', row.edits, 'executor tier', 'X1', kind=SURVIVOR, gap='not in the harness')
    seen = verdict(gap, {1: GREEN}, {1: seeded_run(a=('error', []))})
    assert (seen.status, seen.ok) == ('SEEN', False)
    assert not verdict(SEEDS[UNMODIFIED], {1: GREEN}, {1: seeded_run(a=('error', []))}).ok
    # A control in which the same tests are red is no control: read against it, they are not red OF the seed.
    assert reds(broken, broken) == [] and [each.test for each in reds(seeded_run(b=('failed', [])), broken)] == ['t::a']
    # A test that is red on the seeded tree and did not run on the unmodified one at all is red: it is counted
    # (of a gap, of a control), and it is a test no row can be held in.
    more = seeded_run(extra=('failed', [('s', ['I3/unplaced'])]))
    assert [(each.test, each.first.kind) for each in reds(GREEN, more)] == [('t::extra', 'I3/unplaced')]
    assert verdict(gap, {1: GREEN}, {1: more}).status == 'SEEN'
    assert held(Expect('I3/unplaced', ('t::extra',)), GREEN, more) == [
        't::extra: no such test ran on the unmodified tree']
    # What is new is said of EVERY test, red or green; what is red is the red ones of them.
    said = news(GREEN, seeded_run(a=('failed', [('s', ['I3/unplaced'])]), b=('passed', [('q', ['I2/now'])])))
    assert {name: [each.kind for each in new] for name, new in said.items()} == {
        't::a': ['I3/unplaced'], 't::b': ['I2/now'], 't::f': []}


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
    assert verdict(second, {1: GREEN}, {1: seeded_run()}).said == ('tier 2 was not run',)
    unrun = verdict(second, {1: GREEN}, {1: killed})
    assert (unrun.status, unrun.ok) == ('NOT KILLED', False) and 'tier 2 was not run' in unrun.said
    assert verdict(second, {1: GREEN, 2: GREEN}, {1: GREEN, 2: seeded_run(a=('failed', [('s', ['I2/now'])]))}).ok
    # A kill that is held to nothing is no kill.
    empty = Seed('K', 'a defect', row.edits, '1', 'I3')
    assert verdict(empty, {1: GREEN}, {1: killed}).status == 'NOT KILLED'


def test_the_first_thing_a_whole_run_says_is_of_a_rule_that_is_named_for_the_row():
    """"With the rule named as its first verdict", read of the RUN: the first test, in the order
    the tests ran, that is red and says something new. What it says first is of a rule that is
    named for the row, in every tier that was run, or the row is not killed as it is declared:
    however well each test it names holds. A row that says it is held to something else
    (``differs``) is held to that, by its tests. And the matrix shows the first verdict of
    every row."""
    row = Seed('K', 'a defect', (Edit('trader/a.py', 'x', 'y'),), '1', 'I3; and I12', (
        Expect('I3/unplaced', ('t::b',)),))
    held_there = ('failed', [('s2', ['I3/unplaced'])])
    # 't::a' runs before 't::b', is red, and says another rule: the test the row names holds, and the run does not.
    other = seeded_run(a=('failed', [('s1', ['I2/now'])]), b=held_there)
    assert held(row.expect[0], GREEN, other) == [] and first_said(GREEN, other).first.kind == 'I2/now'
    found = verdict(row, {1: GREEN}, {1: other})
    assert (found.status, found.ok) == ('NOT KILLED', False)
    assert any('the first thing the run says of it is I2/now (in t::a), and I3 and I12 is named for the row' in line
               for line in found.said), found.said
    # Said first by a rule that is named for it (either of them), it is killed; so it is when the test before
    # it is red and says NOTHING new (a record that differs, an echo): that is no first verdict.
    for before in (('failed', [('s1', ['I12/unplaced'])]), ('failed', []), ('passed', [])):
        assert verdict(row, {1: GREEN}, {1: seeded_run(a=before, b=held_there)}).ok, before
    assert first_said(GREEN, seeded_run(a=('failed', []), b=held_there)).test == 't::b'
    assert first_said(GREEN, seeded_run(a=('failed', []))) is None and first_said(GREEN, GREEN) is None
    # A test that says something new and PASSES is not the first thing the run says: red is what is counted.
    assert first_said(GREEN, seeded_run(a=('passed', [('s1', ['I2/now'])]), b=held_there)).test == 't::b'
    # In EVERY tier: here the run of tier 2 says another rule first.
    both = Seed('K', 'a defect', row.edits, '1, 2', 'I3', (Expect('I3/unplaced', ('t::b',)),
                                                           Expect('I3/unplaced', ('t::b',), tier=2)))
    assert verdict(both, {1: GREEN, 2: GREEN}, {1: seeded_run(b=held_there), 2: seeded_run(b=held_there)}).ok
    second = verdict(both, {1: GREEN, 2: GREEN}, {1: seeded_run(b=held_there), 2: other})
    assert not second.ok and any(line.startswith('tier 2: the first thing the run says of it is I2/now')
                                 for line in second.said)
    # A row that says what it is held to instead is held to that, and is told what the run said first.
    declared = dataclasses.replace(row, differs='held to I3 in the one test that shows it; I2 comes first elsewhere')
    told = verdict(declared, {1: GREEN}, {1: other})
    assert told.ok and 'tier 1: the first thing the run says is I2/now, in t::a' in told.said
    # The runner's table has it, for every row: of tier 1, or (where tier 1 says nothing) of tier 2.
    leg = runner.Leg('K', 1, ('t',))
    ran = {(UNMODIFIED, 1): runner.Ran(runner.Leg(UNMODIFIED, 1, ('t',)), GREEN), ('K', 1): runner.Ran(leg, other),
           (UNMODIFIED, 2): runner.Ran(runner.Leg(UNMODIFIED, 2, ('t',)), GREEN),
           ('K', 2): runner.Ran(runner.Leg('K', 2, ('t',)), seeded_run(b=held_there))}
    (shown,) = runner.judged([row], ran)
    assert (shown.said, shown.red, shown.first) == ('I2/now', 2, (('I2/now', 1), ('I3/unplaced', 1)))
    assert ' I2/now ' in runner.table([shown]).splitlines()[2]
    quiet_in_tier_1 = {**ran, ('K', 1): runner.Ran(leg, seeded_run())}
    assert runner.judged([both], quiet_in_tier_1)[0].said == 'I3/unplaced (2)'
    assert runner.judged([row], {(UNMODIFIED, 1): ran[(UNMODIFIED, 1)], ('K', 1): runner.Ran(leg, seeded_run())})[
        0].said == ''
    # A row that is held to something else, AND IS AS IT SAYS, is marked (``*``). One that says so and is not as
    # it is declared is marked as that, and with nothing else: a star beside a row that failed would read as
    # "this is expected".
    (starred,), (failed,) = runner.judged([declared], ran), runner.judged([declared], quiet_in_tier_1)
    assert (starred.outcome.ok, runner.status_of(starred)) == (True, 'KILLED*')
    assert (failed.outcome.ok, runner.status_of(failed)) == (False, 'NOT KILLED')
    assert runner.status_of(shown) == 'NOT KILLED' and runner.status_of(runner.judged([row], {
        **ran, ('K', 1): runner.Ran(leg, seeded_run(b=held_there))})[0]) == 'KILLED'
    lines = runner.table([starred, failed]).splitlines()[2:]
    assert lines[0].endswith(' KILLED*') and lines[1].endswith(' NOT KILLED   <== NOT AS DECLARED')


def test_what_a_row_never_hears_is_said_by_no_test_red_or_green_first_or_after():
    """A row can hold that a verdict is NEVER said of its seed: by no test of any run, whether
    the test is red or passes, and wherever in what it says. (The design's second control: the
    harm its maker meant is masked, and is never to be reported. What IS said of it is what
    the row is held to.)"""
    row = Seed('K', 'a defect', (Edit('trader/a.py', 'x', 'y'),), '1', 'I3', (Expect('I3/unplaced', ('t::a',)),),
               never=('I2/now', 'I2/filled'))
    held_there = ('failed', [('s1', ['I3/unplaced', 'I12/unplaced'])])
    quiet = verdict(row, {1: GREEN}, {1: seeded_run(a=held_there)})
    assert quiet.ok and 'never, in any test: I2/now, I2/filled' in quiet.said
    for where, run in (
            ('t::a', seeded_run(a=('failed', [('s1', ['I3/unplaced', 'I2/now'])]))),          # after what is first
            ('t::b', seeded_run(a=held_there, b=('failed', [('s2', ['I2/filled'])]))),        # in another red test
            ('t::b', seeded_run(a=held_there, b=('passed', [('s2', ['I2/now'])]))),           # in a test that passes
            ('t::f', seeded_run(a=held_there, f=('xfailed', [('pin', ['I8/unneeded', 'I2/now'])])))):  # beside a pin
        found = verdict(row, {1: GREEN}, {1: run})
        assert (found.status, found.ok) == ('NOT KILLED', False), where
        assert any(line.startswith(f'{where}: says I2/') and 'never said of it' in line for line in found.said), found
    # ... in any tier that was run.
    later = verdict(row, {1: GREEN, 2: GREEN}, {1: seeded_run(a=held_there),
                                               2: seeded_run(b=('passed', [('s2', ['I2/now'])]))})
    assert not later.ok
    # Another clause of the rule, which the row does not name, is not what it never hears; and a verdict the
    # unmodified tree has too is not said OF THE SEED.
    assert verdict(row, {1: GREEN}, {1: seeded_run(a=held_there, b=('passed', [('s2', ['I2/entry-fills'])]))}).ok
    said_already = load(recorded({'t::a': ('passed', []), 't::b': ('passed', [('s2', ['I2/now'])]),
                                  't::f': ('xfailed', [('pin', ['I8/unneeded'])])}, exitstatus=0))
    assert verdict(row, {1: said_already}, {1: seeded_run(a=held_there, b=('passed', [('s2', ['I2/now'])]))}).ok
    # Many of them are counted, and five are shown.
    many = verdict(row, {1: GREEN}, {1: seeded_run(a=('failed', [('s1', ['I3/unplaced'] + ['I2/now'] * 8)]))})
    assert sum('never said of it' in line for line in many.said) == 5 and '... and 3 times more' in many.said


def test_a_gap_in_naming_is_red_and_says_no_rule_that_is_named_for_the_row():
    """A defect the harness goes red on and cannot NAME is a gap, declared like one nothing
    sees (``trips``): red is not taken for killed. The row is held to being exactly that:
    tests are red, and no test, red or green, says a rule that is named for the row. The day
    one does, the harness names the defect and the row has to say what it is held to; and the
    day nothing is red, nothing sees it at all, which the row has to say too."""
    gap = Seed('T', 'an answer in a shape the harness cannot read', (Edit('trader/a.py', 'x', 'y'),), '1',
               'I5d; and I5b', kind=SURVIVOR, trips=True, gap='the harness cannot read the answer')
    tripped = verdict(gap, {1: GREEN}, {1: seeded_run(a=('failed', []), b=('error', [('s', ['I2/now'])]))})
    assert (tripped.status, tripped.ok) == ('TRIPS', True)
    assert tripped.said == ("2 tests are red, and none says I5d or I5b: {'no rule': 1, 'I2/now': 1}",)
    for named in (seeded_run(a=('failed', [('s', ['I5d/cancel'])])),                           # first, in a red test
                  seeded_run(a=('failed', [('s', ['I2/now', 'I5b/ids'])])),                    # after another
                  seeded_run(a=('failed', []), b=('passed', [('s', ['I5d/cancel-all'])]))):    # by a test that passes
        found = verdict(gap, {1: GREEN}, {1: named})
        assert (found.status, found.ok) == ('NAMED', False), found
        assert '1 tests say a rule that is named for it' in found.said[0]
    # ... in ANY tier that was run: named in the second, it is named.
    in_tier_2 = verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(a=('failed', [])),
                                                    2: seeded_run(b=('passed', [('s', ['I5b/ids'])]))})
    assert (in_tier_2.status, in_tier_2.ok) == ('NAMED', False) and 'I5b/ids in t::b' in in_tier_2.said[0]
    # ... and named where nothing is red at all (by a test that passes), it is named: that is what it is.
    assert verdict(gap, {1: GREEN}, {1: seeded_run(b=('passed', [('s', ['I5d/cancel'])]))}).status == 'NAMED'
    nothing = verdict(gap, {1: GREEN}, {1: seeded_run()})
    assert (nothing.status, nothing.ok) == ('SURVIVES', False)
    assert nothing.said == ('declared to trip the harness, and no test is red: nothing sees it at all. The row has '
                            'to say so.',)
    # (Nothing red, and a test that passes says something else than the rule that is named: seen, and not as it
    # is declared either.)
    aside = verdict(gap, {1: GREEN}, {1: seeded_run(b=('passed', [('s', ['I2/now'])]))})
    assert (aside.status, aside.ok) == ('SEEN', False) and '1 tests say something new of it: I2/now in t::b' in (
        aside.said[0])
    # Red in the second tier alone, it trips there, and red in the first alone, there: every tier that was run
    # is read.
    assert verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(), 2: seeded_run(a=('failed', []))}).status == 'TRIPS'
    assert verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(a=('failed', [])), 2: seeded_run()}).status == 'TRIPS'
    # A gap in naming names what it would be named by.
    unnamed = dataclasses.replace(gap, rule='nothing in particular')
    assert verdict(unnamed, {1: GREEN}, {1: seeded_run(a=('failed', []))}) == Outcome('NOT NAMED', False, (
        'declared a gap of the harness in naming, and no rule is named for the row: there is nothing it could be '
        'named by',))
    # A gap that nothing sees is still held to that: red, it is seen.
    plain = dataclasses.replace(gap, trips=False)
    assert verdict(plain, {1: GREEN}, {1: seeded_run()}) == Outcome('SURVIVES', True, (
        'no test is red, and nothing new is said of it',))
    assert verdict(plain, {1: GREEN}, {1: seeded_run(a=('failed', []))}).status == 'SEEN'
    # The rows of the matrix that are one: each named by its rule (a variant, by its row's).
    assert (SEEDS['R6'].trips, SEEDS['R6'].kind, rules_named(SEEDS['R6']), SEEDS['R6b'].kind) == (
        True, SURVIVOR, ('I5d',), KILL)
    assert [(name, rules_named(SEEDS[name])) for name in TRIPS[1:]] == [
        ('P2', ('I1a',)), ('P5', ('I1a',)), ('P5b', ('I1a',)), ('P13', ('I10',))]


def test_a_gap_that_something_sees_and_a_control_that_is_reported_or_red_are_not_as_declared():
    """A gap that is declared to be seen by NOTHING is held to that: no test is red, and no test,
    red or green, says anything new of it. (It was seen only by red tests: a test that passed
    and said the very rule that is named for the row left it "SURVIVES".) And a control is held
    to MORE than a kill is: nothing new is said of it, and NO TEST IS RED on it, whether or not
    a rule is named. (It was QUIET with forty of a hundred tests red, as long as none named a
    rule: "every control green" was held of the unmodified tree alone.) Neither is ever called
    killed: red is not killed."""
    gap = Seed('G', 'a defect the harness cannot see', (Edit('trader/a.py', 'x', 'y'),), 'executor tier', 'X1 / I2',
               kind=SURVIVOR, gap='the executor is not in the harness')
    quiet = Outcome('SURVIVES', True, ('no test is red, and nothing new is said of it',))
    assert verdict(gap, {1: GREEN}, {1: seeded_run()}) == quiet
    seen = verdict(gap, {1: GREEN}, {1: seeded_run(a=('failed', [('s', ['I2/now'])]))})
    assert (seen.status, seen.ok) == ('SEEN', False)
    assert seen.said == ("declared a gap of the harness that nothing sees, and 1 tests are red: {'I2/now': 1} and 1 "
                         "tests say something new of it: I2/now in t::a (tier 1). Say what it is held to.",)
    # ... and a survivor that is red with no rule named is no survivor either: something sees it.
    unnamed = verdict(gap, {1: GREEN}, {1: seeded_run(a=('failed', []))})
    assert (unnamed.status, unnamed.ok) == ('SEEN', False)
    assert unnamed.said == ("declared a gap of the harness that nothing sees, and 1 tests are red: {'no rule': 1}. "
                            "Say what it is held to.",)
    # THE REVIEW'S CASE: nothing is red, and a test that PASSES says something new (here: the rule that is named
    # for the row, in two of its clauses). The same record fails a control and a gap in naming.
    passing = seeded_run(b=('passed', [('s', ['I2/now', 'I2/filled'])]))
    aside = verdict(gap, {1: GREEN}, {1: passing})
    assert (aside.status, aside.ok) == ('SEEN', False)
    assert aside.said == ('declared a gap of the harness that nothing sees, and 1 tests say something new of it: '
                          'I2/now in t::b (tier 1). Say what it is held to.',)
    # ... beside an expected failure that still fails as expected, too: what is new is new wherever it is said.
    pinned_and_more = seeded_run(f=('xfailed', [('pin', ['I8/unneeded', 'I3/unplaced'])]))
    assert verdict(gap, {1: GREEN}, {1: pinned_and_more}).status == 'SEEN'
    # In EVERY tier that was run: red in the second, or said there by a test that passes, it is seen; and so it
    # is where the first is red and the second is quiet.
    for second in (seeded_run(a=('failed', [])), passing):
        later = verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(), 2: second})
        assert (later.status, later.ok) == ('SEEN', False), later
    assert verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(a=('failed', [])), 2: seeded_run()}).status == 'SEEN'
    assert verdict(gap, {1: GREEN, 2: GREEN}, {1: seeded_run(), 2: seeded_run()}) == quiet

    control = Seed('C', 'a change that is no defect', (Edit('trader/a.py', 'x', 'y'),), '', 'must NOT be reported',
                   kind=CONTROL)
    assert verdict(control, {1: GREEN}, {1: seeded_run()}) == Outcome('QUIET', True, (
        'no test is red, and nothing new is said of it',))
    reported = verdict(control, {1: GREEN}, {1: seeded_run(b=('failed', [('s', ['I2/now'])]))})
    assert (reported.status, reported.ok) == ('REPORTED', False)
    assert reported.said == ('a control, and 1 tests say something new of it: I2/now in t::b (tier 1)',)
    # ... and so is one of which a test that PASSES says something new: nothing new may be said of it at all.
    aside = verdict(control, {1: GREEN}, {1: passing})
    assert (aside.status, aside.ok) == ('REPORTED', False) and 'I2/now in t::b (tier 1)' in aside.said[0]
    # THE REVIEW'S CASE: tests are red on it, and none names a rule (a record that differs, an assertion of a
    # test's own). That is not a report of harm, and it is not a harness that is green on a change that is no
    # defect: the control is RED.
    red = verdict(control, {1: GREEN}, {1: seeded_run(a=('failed', []), b=('error', []))})
    assert (red.status, red.ok) == ('RED', False)
    assert red.said == ('a control, and 2 tests are red on it and name no rule: t::a, t::b. A change that is no '
                        'defect leaves the harness green.',)
    many = verdict(control, {1: load(recorded({f't::{number}': ('passed', []) for number in range(40)}, 0))},
                   {1: load(recorded({f't::{number}': ('failed', []) for number in range(40)}))})
    assert (many.status, many.ok) == ('RED', False) and many.said[0].startswith(
        'a control, and 40 tests are red on it and name no rule: t::0, t::1, t::2 ...')
    # ... in EVERY tier that was run: red, or said, in the second, it is no quiet control; nor red in the first
    # where the second is quiet.
    assert verdict(control, {1: GREEN, 2: GREEN}, {1: seeded_run(), 2: seeded_run(b=('failed', []))}).status == 'RED'
    assert verdict(control, {1: GREEN, 2: GREEN}, {1: seeded_run(b=('failed', [])), 2: seeded_run()}).status == 'RED'
    said_later = verdict(control, {1: GREEN, 2: GREEN}, {1: seeded_run(), 2: passing})
    assert (said_later.status, said_later.ok) == ('REPORTED', False) and '(tier 2)' in said_later.said[0]
    # A test that is red on the unmodified tree too is not red OF the change; and an expected failure that still
    # fails as expected, and says what it says of the unmodified tree, is no red test at all.
    assert verdict(control, {1: seeded_run(a=('failed', []))}, {1: seeded_run(a=('failed', []))}).status == 'QUIET'
    # The unmodified tree is green, or nothing can be said of anything. It is read OF ITSELF: read against
    # itself, as every other row is read against it, no test of it is ever red.
    unmodified = SEEDS[UNMODIFIED]
    assert verdict(unmodified, {1: GREEN}, {1: GREEN}) == Outcome('QUIET', True, ('0 tests are red',))
    assert not verdict(unmodified, {1: GREEN}, {1: seeded_run(b=('failed', []))}).ok
    itself = seeded_run(b=('failed', []), a=('error', []))
    assert reds(itself, itself) == []
    assert verdict(unmodified, {1: itself}, {1: itself}) == Outcome('RED', False, ('2 tests are red: t::a, t::b',))
    assert verdict(unmodified, {1: GREEN, 2: itself}, {1: GREEN, 2: itself}).status == 'RED'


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
    # A copy HAS THE CONTENTS OF THE TREE: the same digest over every file, by name and by content. One byte of
    # one file, or one file under another name, and it is not a copy of it.
    files = runner.files_of(root)
    whole = runner.contents(root, files)
    assert runner.contents(copy, files) == whole and len(whole) == 64
    (copy / 'trader' / 'a.py').write_text('x = 2\n')
    assert runner.contents(copy, files) != whole
    (copy / 'trader' / 'a.py').write_text('x = 1\n')
    assert runner.contents(copy, files) == whole != runner.contents(copy, files[:-1])
    (copy / 'trader' / 'renamed.py').write_text('z = 1\n')            # the same bytes, under another name
    assert runner.contents(copy, ['.gitignore', 'trader/a.py', 'trader/renamed.py']) != whole
    (copy / 'trader' / 'renamed.py').unlink()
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


def test_the_runs_a_row_asks_for_are_the_whole_of_tier_1_and_the_tests_of_tier_2_it_names(monkeypatch):
    assert runner.SCRUBBED and {'PYTHONPATH', 'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', 'PYTEST_ADDOPTS',
                                'VIRTUAL_ENV'} <= set(runner.SCRUBBED)
    # WHAT A RUN DOES NOT INHERIT. The caller of the matrix has every one of these in its environment, each with a
    # value that would make a run another run: another interpreter's environment, a shard (a quarter of the
    # suite: a gap would "survive" on it and a control keep "quiet"), a selection, a tier, another place for logs.
    # (Whether the caller of THIS test happens to have one of them set is not what holds it.)
    inherited = {name: f'inherited-{name.lower()}' for name in runner.SCRUBBED}
    inherited.update(MMR_EXEC_MODEL_SHARD='1/4', PYTEST_ADDOPTS='-k nothing_at_all', MMR_EXEC_MODEL_TIER='3')
    for name, value in inherited.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv('SOMETHING_OF_THE_CALLERS', 'kept')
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
    # ... and a ROW is run there for its own, not for everybody's: two rows that are held in two scenarios of
    # tier 2 are each run in one, and the control in both.
    asked = {(leg.seed, leg.tier): leg.selection for leg in runner.legs_of(
        [SEEDS[UNMODIFIED], SEEDS['S12'], SEEDS['J9']])}
    assert asked[('S12', 2)] == seeding.tests_of(SEEDS['S12'], 2) != asked[('J9', 2)] == seeding.tests_of(
        SEEDS['J9'], 2)
    assert set(asked[(UNMODIFIED, 2)]) == set(asked[('S12', 2)]) | set(asked[('J9', 2)])
    assert [len(asked[key]) for key in ((UNMODIFIED, 2), ('S12', 2), ('J9', 2))] == [2, 1, 1]
    # The whole matrix: every row once in tier 1, the control and the nine rows that name tests of tier 2 there.
    assert (len(everything), sum(leg.tier == 2 for leg in everything)) == (len(SEEDS) + 10, 10) == (91, 10)
    assert [leg.seed for leg in everything if leg.tier == 2] == [
        UNMODIFIED, 'D10a', 'D10b', 'JS8', 'JS10', 'S3', 'S9', 'S12', 'S14', 'J9']
    # Every run loads the recorder, runs nothing from a cache, and is told its tier and where to write.
    command = runner.command(legs[4])
    assert command[:3] == [sys.executable, '-m', 'pytest'] and '-p' in command and 'execution_model.seeds' in command
    assert 'no:cacheprovider' in command and set(second) <= set(command)
    environment = runner.environment(legs[4], Path('/copy'), Path('/results/S12.t2.jsonl'), REPOSITORY, '7')
    assert environment['MMR_EXEC_MODEL_TIER'] == '2' and environment['PYTHONHASHSEED'] == '7'
    assert environment['PYTHONPATH'].split(os.pathsep) == ['/copy/tests', '/copy']
    assert environment[seeding.RECORD] == '/results/S12.t2.jsonl' and environment[seeding.ORIGIN] == str(REPOSITORY)
    # Nothing of what a run does not inherit is handed on: three of the names are the run's own, with the run's
    # own values, and the others are not there at all. What is not on the list is the caller's, and is kept.
    own = {'PYTHONPATH', 'MMR_EXEC_MODEL_TIER', 'MMR_LOG_DIR'}
    assert set(runner.SCRUBBED) & set(environment) == own
    assert environment['MMR_LOG_DIR'] == '/copy/.kill-matrix-logs'
    assert not [name for name in runner.SCRUBBED if environment.get(name) == inherited[name]]
    assert environment['SOMETHING_OF_THE_CALLERS'] == 'kept' and environment['PYTHONDONTWRITEBYTECODE'] == '1'
    # ... in tier 1 as in tier 2, and whatever the hash seed.
    first = runner.environment(legs[0], Path('/copy'), Path('/results/unmodified.t1.jsonl'), REPOSITORY, '0')
    assert set(runner.SCRUBBED) & set(first) == own and (first['MMR_EXEC_MODEL_TIER'], first['PYTHONHASHSEED']) == (
        '1', '0')


def test_a_run_that_is_no_evidence_says_why():
    """A run is evidence of what the harness says of a tree only if it ended, skipped nothing, and
    imported ``trader`` and the harness from its copy and nothing from the working tree."""
    copy = Path('/copy')
    good = Run({'t::a': Ended('passed')}, 0, '/copy/trader/__init__.py', '/copy/tests/execution_model/__init__.py')
    assert runner.faults_of(good, copy) == []

    def fault(run, timed_out=False) -> str:
        (only,) = runner.faults_of(run, copy, timed_out)
        return only
    assert 'trader was imported from /tree/trader/__init__.py, and not from the copy' == fault(
        dataclasses.replace(good, trader='/tree/trader/__init__.py'))
    assert 'the harness was imported from' in fault(dataclasses.replace(good, harness='/tree/tests/execution_model'))
    assert 'trader was imported from /copy-of-another/trader' in fault(
        dataclasses.replace(good, trader='/copy-of-another/trader/__init__.py'))
    assert 'trader was imported from nowhere' in fault(dataclasses.replace(good, trader=''))
    assert 'imported from the working tree: trader.sdk' == fault(dataclasses.replace(good, foreign=('trader.sdk',)))
    assert 'it did not end' in fault(dataclasses.replace(good, exitstatus=None))
    assert 'pytest ended with status 2' in fault(dataclasses.replace(good, exitstatus=2))
    assert '1 tests were skipped' in fault(dataclasses.replace(good, tests={'t::a': Ended('skipped')}))
    assert 'the recorder failed 2 times: t::a: KeyError' in fault(dataclasses.replace(
        good, faults=('t::a: KeyError', 't::b: KeyError')))
    assert 'was killed' in runner.faults_of(good, copy, True)[0]
    # A red run is evidence: that is what a seeded run is. So is one in which a test ended in an error, and one
    # with a finding's expected failure.
    assert runner.faults_of(dataclasses.replace(good, exitstatus=1, tests={
        't::a': Ended('failed'), 't::b': Ended('error'), 't::f': Ended('xfailed')}), copy) == []
    # THE UNMODIFIED TREE'S run is held to more: it is green, and it is a run of something. One that ended and
    # ran no test at all is green on nothing (and so nothing would be red against it).
    leg = runner.Leg(UNMODIFIED, 1, ('t',))
    assert runner.green({(UNMODIFIED, 1): runner.Ran(leg, good)}, Path('/results')) is None
    for run, why in ((dataclasses.replace(good, tests={}), 'it ran no test at all'),
                     (dataclasses.replace(good, exitstatus=1, tests={'t::a': Ended('failed')}), '1 tests are red')):
        with pytest.raises(runner.Refused, match='the harness is not green on the unmodified tree in tier 1') as told:
            runner.green({(UNMODIFIED, 1): runner.Ran(leg, run)}, Path('/results'))
        assert why in str(told.value) and '(see /results/unmodified.t1.log)' in str(told.value)
    # ... of the unmodified tree's runs only: a seeded run that is red is what it is there for.
    assert runner.green({(UNMODIFIED, 1): runner.Ran(leg, good), ('D6', 1): runner.Ran(runner.Leg('D6', 1, ('t',)),
                         dataclasses.replace(good, exitstatus=1, tests={'t::a': Ended('failed')}))},
                        Path('/results')) is None


# ---------------------------------------------------------------------------
# The matrix fails closed
# ---------------------------------------------------------------------------

TREE = 'the-tree-the-records-are-of'


def results_of(tmp_path, runs: dict, edits: dict = None, beside: dict = None, ended: bool = True) -> Path:
    """A results directory as a matrix leaves one: (seed, tier) -> the lines of its recorder.
    ``edits``: seed -> the identity of the edits its run is on record as made with (by default:
    the ones the row has). ``beside``: (seed, tier) -> what the runner wrote beside that
    record, where that is not what it writes of a good run (a key that is None is left out).
    ``ended``: the matrix that left them ended, with its tree as it was."""
    results = tmp_path / 'results'
    results.mkdir(parents=True)
    for (name, tier), text in runs.items():
        leg = next(leg for leg in runner.legs_of(list(SEEDS.values())) if (leg.seed, leg.tier) == (name, tier))
        (results / f'{leg.label}.jsonl').write_text(text)
        meta = {'seed': name, 'tier': tier, 'selection': list(leg.selection), 'seconds': 1.0, 'faults': [],
                'edits': (edits or {}).get(name, seeding.identity(SEEDS[name])), 'copy': '/copy', 'tree': TREE,
                **(beside or {}).get((name, tier), {})}
        assert set(meta) == set(runner.META)
        (results / f'{leg.label}.meta.json').write_text(json.dumps(
            {key: value for key, value in meta.items() if value is not None}))
    if ended:
        (results / runner.RUN).write_text(json.dumps({
            'tree': 'f' * 64, 'clean': True, 'jobs': 4, 'hash_seed': '0', 'minutes': 60.0, 'python': '3.12.0',
            'rows': sorted({name for name, _tier in runs}), 'runs': sorted(f'{name}.t{tier}' for name, tier in runs)}))
    return results


def suite_run(red: dict = None, exitstatus: int = 0, without: tuple = (), **end) -> str:
    """A run of the whole of tier 1 in which every test passes but the ones named: test -> [kind, ...].
    ``without``: tests that did not run."""
    tests = {test: ('passed', []) for seed in SEEDS.values() for test in seeding.tests_of(seed, 1)
             if test not in without}
    for number, (test, kinds) in enumerate((red or {}).items()):
        tests[test] = ('failed', [(f'judge-{number}', kinds)])
    return recorded(tests, exitstatus=exitstatus, **end)


def test_the_matrix_exits_0_only_if_every_row_is_what_it_is_declared_to_be(tmp_path, capsys, monkeypatch):
    """Judged again from records (``--from``: nothing is run). D4 is held to I1a first in a
    pinned sequence, in every world of the product and in a scenario: with exactly that on
    record it is KILLED and the exit status is 0; green in ONE of them, or named there by
    another rule, it is NOT KILLED and the status is 1; with no record of its run there is
    no evidence, which is 1 too. And a control that is not green is 2: nothing was judged."""
    row = SEEDS['D4']
    assert row.kind == KILL and all(expect.tier == 1 and expect.first == 'I1a/unauthorised' for expect in row.expect)
    tests = seeding.tests_of(row, 1)
    killed = {test: ['I1a/unauthorised', 'I2/now', 'I2/entry-fills'] for test in tests}

    def matrix(seeded, control=None, edits=None, name='D4', arguments=('--another-tree',), **how) -> tuple:
        results = results_of(tmp_path / str(len(list(tmp_path.iterdir()))), {
            (UNMODIFIED, 1): suite_run() if control is None else control, **({(name, 1): seeded} if seeded else {})},
            edits, **how)
        status = runner.main([name, '--from', str(results), *arguments])
        return status, capsys.readouterr()
    status, printed = matrix(suite_run(killed, exitstatus=1))
    assert status == 0 and 'KILLED' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert printed.out.startswith('seed ') and '2 rows: 1 KILLED, 1 QUIET' in printed.out
    # (What is only read back is left as it was found: nothing is written beside the records.)
    assert sorted(path.name for path in (tmp_path / '0' / 'results').iterdir()) == [
        'D4.t1.jsonl', 'D4.t1.meta.json', 'run.json', 'unmodified.t1.jsonl', 'unmodified.t1.meta.json']
    # RECORDS OF ANOTHER TREE THAN THE ONE THAT STANDS (as these are: they are made by hand). Which tree they are
    # of is said, with the rows the matrix that left them ran. And WHERE THE TABLE IS, in its last line: what is
    # shown is not shown of this tree. That is what the caller said is meant (--another-tree), and the status is
    # what the rows are.
    assert ('the records were last run into by a matrix of 2 rows (D4 unmodified) that took 60.0 minutes with 4 '
            'jobs, on a working tree that was clean and was left as it was: ANOTHER tree than the one that stands '
            '(ffffffffffffffff)') in printed.err
    assert printed.out.rstrip().splitlines()[-1] == (
        'THE RECORDS ARE OF ANOTHER TREE THAN THE ONE THAT STANDS: what is shown above is shown of the tree they '
        'were made on, and not of this one (--another-tree: that is meant).')
    # Where nobody says it is meant, the same records, with every row as it is declared, FAIL the matrix: a table
    # of another tree is not a table of this one, and a status of 0 beside it says it is.
    status, printed = matrix(suite_run(killed, exitstatus=1), arguments=())
    assert status == 1 and '2 rows: 1 KILLED, 1 QUIET' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert printed.out.rstrip().splitlines()[-1] == (
        'THE RECORDS ARE OF ANOTHER TREE THAN THE ONE THAT STANDS: what is shown above is shown of the tree they '
        'were made on, and not of this one. The matrix fails; say --another-tree where the difference is meant.')
    # ... and records of the tree that stands are evidence of it with nothing said: status 0, and no such line.
    stands = results_of(tmp_path / 'stands', {(UNMODIFIED, 1): suite_run(),
                                              ('D4', 1): suite_run(killed, exitstatus=1)})
    kept = json.loads((stands / runner.RUN).read_text())
    (stands / runner.RUN).write_text(json.dumps({**kept, 'tree': runner.fingerprint(REPOSITORY)}))
    assert runner.main(['D4', '--from', str(stands)]) == 0
    printed = capsys.readouterr()
    assert 'ANOTHER TREE' not in printed.out and 'was left as it was: the tree as it stands' in printed.err
    assert printed.out.rstrip().splitlines()[-1].startswith('2 rows: 1 KILLED, 1 QUIET; records and logs in ')
    # (What a matrix that ended leaves says which rows it ran, for a person. What a runner before this one left
    # does not, and is read all the same: that the matrix ended, and on which tree, is what is asked of it. What
    # does not say THAT is not read.)
    older = {name: value for name, value in kept.items() if name not in ('rows', 'runs')}
    (stands / runner.RUN).write_text(json.dumps({**older, 'tree': runner.fingerprint(REPOSITORY)}))
    assert runner.main(['D4', '--from', str(stands)]) == 0
    printed = capsys.readouterr()
    assert ('the records were last run into by a matrix whose rows are not on record that took 60.0 minutes with 4 '
            'jobs, on a working tree that was clean and was left as it was: the tree as it stands') in printed.err
    assert '2 rows: 1 KILLED, 1 QUIET' in printed.out
    for missing in ('tree', 'clean', 'minutes', 'jobs'):
        (stands / runner.RUN).write_text(json.dumps({name: value for name, value in kept.items() if name != missing}))
        assert runner.main(['D4', '--from', str(stands)]) == 2, missing
        assert f"has no record of a matrix that ended (run.json: KeyError: '{missing}')" in capsys.readouterr().err
    (stands / runner.RUN).write_text(json.dumps([kept]))
    assert runner.main(['D4', '--from', str(stands)]) == 2 and 'run.json: TypeError' in capsys.readouterr().err
    # A tree that cannot be compared with the one the records are of is not known to be it: the matrix fails.
    (stands / runner.RUN).write_text(json.dumps({**kept, 'tree': runner.fingerprint(REPOSITORY)}))

    def incomparable(root):
        raise runner.Refused('git status failed')
    monkeypatch.setattr(runner, 'fingerprint', incomparable)
    assert runner.main(['D4', '--from', str(stands)]) == 1
    printed = capsys.readouterr()
    assert 'was left as it was: a tree that cannot be compared with this one' in printed.err
    assert '2 rows: 1 KILLED, 1 QUIET' in printed.out and 'THE RECORDS ARE OF ANOTHER TREE' in printed.out
    monkeypatch.undo()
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


def test_a_record_is_evidence_only_of_what_it_says_of_its_own_run(tmp_path, capsys):
    """Read back (``--from``), a record answers for itself. What the runner wrote beside it when
    the run was made says the run had no fault; that is not taken for it. The record is read
    AGAIN for everything a run has to say: it ended, pytest ran its tests to their end, none
    was skipped, its recorder did not fail, nothing came from the working tree, ``trader`` and
    the harness came from the copy the run was made in. And it is of the tree the unmodified
    one's is of, with every test of the control's that it was run for.

    Each case is a record of D4 that would be KILLED, exit 0, were it evidence. (A directory
    that was run into again and interrupted holds the new, unfinished record of a run beside
    what is left of the old one. Nothing here may take that for a run that ended.)"""
    row = SEEDS['D4']
    killed = {test: ['I1a/unauthorised'] for test in seeding.tests_of(row, 1)}
    good = suite_run(killed, exitstatus=1)
    aside = seeding.halves('current-open')[0]           # a test of the control that no expectation of D4 names
    assert aside not in killed and aside in load(suite_run()).tests

    def matrix(seeded, name='D4', control=None, **how) -> tuple:
        results = results_of(tmp_path / str(len(list(tmp_path.iterdir()))), {
            (UNMODIFIED, 1): suite_run() if control is None else control, (name, 1): seeded}, **how)
        status = runner.main([name, '--from', str(results), '--another-tree'])
        return status, capsys.readouterr()
    assert matrix(good)[0] == 0
    lines = good.splitlines()
    for seeded, how, fault in (
            # THE REVIEW'S CASE: the last line of the record is gone, and what was written beside it says no fault.
            ('\n'.join(lines[:-1]), {}, 'it did not end: its record has no last line'),
            # The same, of a run that was killed in the middle of a line.
            ('\n'.join(lines[:-1]) + '\n{"kind": "end", "exitsta', {}, 'the recorder failed 1 times: line'),
            (suite_run(killed, exitstatus=2), {}, 'pytest ended with status 2'),
            (suite_run(killed, exitstatus=1, foreign=('trader.sdk',)), {},
             'imported from the working tree: trader.sdk'),
            (suite_run(killed, exitstatus=1, faults=('t: KeyError',)), {}, 'the recorder failed 1 times: t: KeyError'),
            (good.replace('"outcome": "passed"', '"outcome": "skipped"', 1), {}, '1 tests were skipped'),
            # `trader` and the harness came from another copy than the run was made in: the record is another run's.
            (good, {'copy': '/the-copy-of-another-run'}, 'trader was imported from /copy/trader/__init__.py, and not'),
            # What the runner wrote beside it is not what this runner writes (an earlier one's: it does not say where
            # the copy was), or cannot be read at all.
            (good, {'copy': None}, 'cannot be read: KeyError: \'it does not say copy\''),
            (good, {'tree': None, 'faults': None}, 'it does not say faults, tree'),
            (good, {'faults': 7}, 'cannot be read: TypeError'),
            # It is the record of another run, under this one's name.
            (good, {'seed': 'D6'}, 'it is the record of another run: of D6, in tier 1'),
            (good, {'tier': 2}, 'it is the record of another run: of D4, in tier 2'),
            # It was run for other tests than the row asks for now (a probe's record).
            (good, {'selection': [seeding.PATH]}, 'it was not run for every test this row asks for now'),
            # It is of another tree than the unmodified tree's record is of.
            (good, {'tree': 'another-tree'}, 'it was run on another tree than the unmodified one was'),
            # It lacks a test the control ran, which no expectation of the row names: it did not run what the
            # suite is.
            (suite_run(killed, exitstatus=1, without=(aside,)), {}, 'tier 1: 1 tests of the control did not run'),
            # What the runner wrote of a fault then is kept, whatever the record says.
            (good, {'faults': ['it was still running at its time limit, and was killed']}, 'and was killed')):
        status, printed = matrix(seeded, beside={('D4', 1): how})
        assert status == 1 and 'NO EVIDENCE   <== NOT AS DECLARED' in printed.out, (fault, printed.out[-600:])
        assert fault in printed.out and '1 ROWS ARE NOT AS DECLARED: D4' in printed.out, (fault, printed.out[-600:])
    # A GAP of the harness and a CONTROL are held to the same: "no test is red" and "nothing is said of it" are
    # true of a run that ran next to nothing.
    for name, of_a_whole_run in (('D2', '2 rows: 1 QUIET, 1 SURVIVES'), ('N1', '2 rows: 2 QUIET'),
                                 ('R6', '2 rows: 1 QUIET, 1 TRIPS')):
        whole = suite_run({aside: []} if name == 'R6' else None, exitstatus=1 if name == 'R6' else 0)
        status, printed = matrix(whole, name)
        assert status == 0 and of_a_whole_run in printed.out, (name, printed.out[-600:])
        short = suite_run(exitstatus=0, without=tuple(test for test in load(suite_run()).tests if test != aside))
        status, printed = matrix(short, name)
        assert status == 1 and 'NO EVIDENCE' in printed.out and 'tests of the control did not run' in printed.out
        status, printed = matrix('\n'.join(whole.splitlines()[:-1]), name)
        assert status == 1 and 'NO EVIDENCE' in printed.out and 'it did not end' in printed.out
    # The unmodified tree's own record is read again too: one that did not end stops the matrix.
    status, printed = matrix(good, control='\n'.join(suite_run().splitlines()[:-1]))
    assert status == 2 and 'the harness is not green on the unmodified tree' in printed.err and 'it did not end' in (
        printed.err) and printed.out == ''
    # RECORDS THAT NO MATRIX THAT ENDED LEFT ARE NOT READ BACK: one that was refused (its tree changed) or stopped
    # wrote down no tree, and what it recorded is evidence of nothing.
    status, printed = matrix(good, ended=False)
    assert status == 2 and printed.out == '' and 'has no record of a matrix that ended' in printed.err
    results = results_of(tmp_path / 'torn', {(UNMODIFIED, 1): suite_run(), ('D4', 1): good})
    (results / runner.RUN).write_text('{"tree": ')
    assert runner.main(['D4', '--from', str(results)]) == 2 and 'JSONDecodeError' in capsys.readouterr().err


def test_the_tier_2_half_of_a_rows_evidence_is_held_as_the_tier_1_half_is(tmp_path, capsys):
    """Nine rows are held in tier 2, three of them there alone, and a row is as good as BOTH of
    its runs: the run of tier 2 is evidence only if its record says what a run has to say, was
    made with the edits the row has now and on the tree the unmodified one's was, and ran
    every test of the control's that it was asked for; and the harness is green on the
    unmodified tree in tier 2 as in tier 1, or nothing can be said of any seed. (Every case of
    the test before this one is of a row with no run in tier 2: the runner did all of this,
    and no test held it to any of it.)

    S12 is held in tier 2 alone (three exits, where tier 1 is two deep). Each case is a record
    of its tier-2 run that would be KILLED, exit 0, were it evidence."""
    row = SEEDS['S12']
    (test,) = seeding.tests_of(row, 2)
    assert row.kind == KILL and seeding.tests_of(row, 1) == () and [expect.first for expect in row.expect] == ['I2/now']
    every = {name: ('passed', []) for seed in SEEDS.values() for name in seeding.tests_of(seed, 2)}
    assert test in every and len(every) > 3
    quiet = recorded(every, exitstatus=0)
    killed = {test: ('failed', [('judge', ['I2/now'])])}
    good = recorded(killed, exitstatus=1)

    def matrix(seeded, control=None, **how) -> tuple:
        results = results_of(tmp_path / str(len(list(tmp_path.iterdir()))), {
            (UNMODIFIED, 1): suite_run(), (UNMODIFIED, 2): quiet if control is None else control,
            ('S12', 1): suite_run(), ('S12', 2): seeded}, **how)
        status = runner.main(['S12', '--from', str(results), '--another-tree'])
        return status, capsys.readouterr()
    status, printed = matrix(good)
    assert status == 0 and '2 rows: 1 KILLED, 1 QUIET' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert 'tier 2: I2/now first, in 1 of 1 tests' in runner.detail(runner.judged([row], {
        (UNMODIFIED, 2): runner.Ran(runner.Leg(UNMODIFIED, 2, (test,)), load(quiet)),
        ('S12', 2): runner.Ran(runner.Leg('S12', 2, (test,)), load(good))}), True)
    for seeded, how, fault in (
            # The record of the run of tier 2 says of itself that it is no evidence ...
            ('\n'.join(good.splitlines()[:-1]), {}, 'tier 2: it did not end: its record has no last line'),
            (recorded({**killed, 't::not-run': ('skipped', [])}), {}, 'tier 2: 1 tests were skipped'),
            (recorded(killed, exitstatus=2), {}, 'tier 2: pytest ended with status 2'),
            (recorded(killed, foreign=('trader.sdk',)), {}, 'tier 2: imported from the working tree: trader.sdk'),
            (recorded(killed, faults=('t: KeyError',)), {}, 'tier 2: the recorder failed 1 times: t: KeyError'),
            # ... or what the runner wrote beside it does: a fault then; other edits than the row has now; another
            # copy than the run was made in; another tree than the unmodified one's; another run's record.
            (good, {'faults': ['it was still running at its time limit, and was killed']}, 'tier 2: it was still'),
            (good, {'edits': seeding.identity(SEEDS['D6'])}, 'tier 2: it was made with other edits than this row'),
            (good, {'copy': '/the-copy-of-another-run'}, 'tier 2: trader was imported from /copy/trader/__init__'),
            (good, {'tree': 'another-tree'}, 'tier 2: it was run on another tree than the unmodified one was'),
            (good, {'tier': 1}, 'tier 2: it is the record of another run: of S12, in tier 1'),
            # It ran, and ended, and did not run the test of the control's that it was asked for.
            (recorded({}, exitstatus=0), {}, 'tier 2: 1 tests of the control did not run')):
        status, printed = matrix(seeded, beside={('S12', 2): how})
        assert status == 1 and 'NO EVIDENCE   <== NOT AS DECLARED' in printed.out, (fault, printed.out[-800:])
        assert fault in printed.out and '1 ROWS ARE NOT AS DECLARED: S12' in printed.out, (fault, printed.out[-800:])
    # THE UNMODIFIED TREE, IN TIER 2: red there, or no evidence there, nothing can be said of any seed.
    for control, why in ((recorded({**every, test: ('failed', [])}), '1 tests are red'),
                         ('\n'.join(quiet.splitlines()[:-1]), 'it did not end: its record has no last line'),
                         (recorded({**every, 't::not-run': ('skipped', [])}, exitstatus=0), '1 tests were skipped')):
        status, printed = matrix(good, control=control)
        assert status == 2 and printed.out == '', why
        assert 'the harness is not green on the unmodified tree in tier 2, so nothing can be said of any seed' in (
            printed.err) and why in printed.err, (why, printed.err)
    # ... and a record of it that is of another tree than its record of tier 1 is no evidence of the control.
    status, printed = matrix(good, beside={(UNMODIFIED, 2): {'tree': 'another-tree'}})
    assert status == 1 and '1 ROWS ARE NOT AS DECLARED: unmodified' in printed.out
    assert 'tier 2: it was run on another tree than the unmodified one was' in printed.out


def test_a_control_that_is_red_and_a_gap_of_which_something_is_said_fail_the_matrix(tmp_path, capsys):
    """THE SECOND REVIEW'S CASES, through the matrix itself (records made by hand, read back).
    A change that is no defect with forty of its tests red and no rule named printed QUIET,
    exit 0; and the gap that nothing is declared to see printed SURVIVES, exit 0, beside a
    test that passed and said the rule that is named for the row. Both fail the matrix now,
    and neither is called killed. And the rows the harness is red on and cannot name are
    held to being exactly that."""
    every = list(load(suite_run()).tests)
    assert len(every) > 100

    def matrix(name, seeded) -> tuple:
        results = results_of(tmp_path / str(len(list(tmp_path.iterdir()))), {
            (UNMODIFIED, 1): suite_run(), (name, 1): seeded})
        status = runner.main([name, '--from', str(results), '--another-tree'])
        return status, capsys.readouterr().out
    for name in CONTROLS[1:]:
        status, out = matrix(name, suite_run({test: [] for test in every[:40]}, exitstatus=1))
        assert status == 1 and 'RED   <== NOT AS DECLARED' in out and f'1 ROWS ARE NOT AS DECLARED: {name}' in out
        assert 'a control, and 40 tests are red on it and name no rule' in out and ' no rule x40 ' in out
        assert '2 rows: 1 QUIET, 1 RED' in out and 'KILLED' not in out
        # ONE test that is red is a control that is red.
        status, out = matrix(name, suite_run({every[-1]: []}, exitstatus=1))
        assert status == 1 and 'RED   <== NOT AS DECLARED' in out and '1 tests are red on it and name no rule' in out
        # ... and one of which a red test names a rule is reported.
        status, out = matrix(name, suite_run({every[-1]: ['I2/now']}, exitstatus=1))
        assert status == 1 and 'REPORTED   <== NOT AS DECLARED' in out
        status, out = matrix(name, suite_run())
        assert status == 0 and '2 rows: 2 QUIET' in out and 'NOT AS DECLARED' not in out
    # The gap that nothing sees (D2): nothing is red, and a test that passes says something new.
    tests = {test: ('passed', []) for test in every}
    tests[every[3]] = ('passed', [('judge-x', ['I2/now', 'I2/filled'])])
    status, out = matrix('D2', recorded(tests, exitstatus=0))
    assert status == 1 and 'SEEN   <== NOT AS DECLARED' in out and '1 ROWS ARE NOT AS DECLARED: D2' in out
    assert 'declared a gap of the harness that nothing sees, and 1 tests say something new of it: I2/now in' in out
    # ... and red with no rule named, it is seen: and is not said to be killed.
    status, out = matrix('D2', suite_run({every[0]: []}, exitstatus=1))
    assert status == 1 and 'SEEN   <== NOT AS DECLARED' in out and 'KILLED' not in out
    assert "1 tests are red: {'no rule': 1}" in out
    assert matrix('D2', suite_run())[0] == 0
    # The rows the harness is red on and cannot name: red, and no rule that is named for the row is said.
    for name in TRIPS:
        named = {'R6': 'I5d/cancel', 'P13': 'I10/attached'}.get(name, 'I1a/unauthorised')
        assert named.partition('/')[0] in rules_named(SEEDS[name])
        status, out = matrix(name, suite_run({every[0]: [], every[1]: ['I2/now']}, exitstatus=1))
        assert status == 0 and '2 rows: 1 QUIET, 1 TRIPS' in out and 'NOT AS DECLARED' not in out
        status, out = matrix(name, suite_run())
        assert status == 1 and 'SURVIVES   <== NOT AS DECLARED' in out
        status, out = matrix(name, suite_run({every[0]: [], every[1]: ['I2/now', named]}, exitstatus=1))
        assert status == 1 and 'NAMED   <== NOT AS DECLARED' in out and 'KILLED' not in out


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
    # A probe is run, and what is read back is not: asked for together, neither is done.
    assert runner.main(['D6', '--probe', 'tests/no_such.py', '--from', str(tmp_path)]) == 2
    assert '--probe and --from are not asked for together' in capsys.readouterr().err
    monkeypatch.setattr(runner, 'dirt', lambda root: ' M trader/sdk.py')
    assert runner.main(['D6']) == 2 and 'the working tree is not clean' in capsys.readouterr().err
    assert ran == []
    # --list names the rows and runs nothing.
    assert runner.main(['--list']) == 0
    listed = capsys.readouterr().out.splitlines()
    assert [line.split()[0] for line in listed] == list(SEEDS) and ran == []
    assert list(tmp_path.iterdir()) == [], 'a matrix that was not run made something under the temporary directory'


# ---------------------------------------------------------------------------
# A matrix of its own: the runner's whole course on a small tree, its runs made by hand
# ---------------------------------------------------------------------------

ONE = Seed('ONE', 'x is two', (Edit('trader/a.py', 'x = 1\n', 'x = 2\n'),), '1', 'I3',
           (Expect('I3/unplaced', ('t.py::a',)),))
TWO = Seed('TWO', 'x is three (a row of the small matrix that no test asks for)',
           (Edit('trader/a.py', 'x = 1\n', 'x = 3\n'),), '1', 'I3', (Expect('I3/unplaced', ('t.py::b',)),))
QUIET = {'t.py::a': ('passed', []), 't.py::b': ('passed', [])}
KILLED = {'t.py::a': ('failed', [('s', ['I3/unplaced'])]), 't.py::b': ('passed', [])}


@pytest.fixture
def small(monkeypatch, tmp_path):
    """A matrix on a small tree of its own: the runner's working tree is that tree, its rows are
    the unmodified tree and two kills that are each held in one test (the tests here ask for
    ONE of them: a matrix runs the rows it is asked for, and the control), its suite is one
    file, and whatever it makes under the temporary directory it makes under this test's."""
    root = a_tree(tmp_path / 'tree')
    (tmp_path / 'tmp').mkdir()
    monkeypatch.setattr(runner, 'ROOT', root)
    monkeypatch.setattr(seeding, 'SEEDS', {UNMODIFIED: SEEDS[UNMODIFIED], 'ONE': ONE, 'TWO': TWO})
    monkeypatch.setattr(seeding, 'SUITE', ('t.py',))
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path / 'tmp'))
    return root


def by_hand(happens=lambda leg, root: None, **runs):
    """``runner.run`` made by hand: a run is what ``runs`` says of its seed (by default the
    unmodified tree is quiet and ONE is killed), written down as a run writes it; and while it
    is being made, ``happens(leg, root)``. ``run.asked``: what each run was asked with."""
    runs = {UNMODIFIED: QUIET, 'ONE': KILLED, **runs}

    def run(leg, seed, root, files, tree, results, work, hash_seed, timeout, keep=False):
        happens(leg, root)
        run.asked.append((leg.label, hash_seed, timeout))
        failed = any(outcome == 'failed' for outcome, _judges in runs[leg.seed].values())
        text = recorded(runs[leg.seed], exitstatus=int(failed))
        (results / f'{leg.label}.jsonl').write_text(text)
        (results / f'{leg.label}.meta.json').write_text(json.dumps(
            {'seed': leg.seed, 'tier': leg.tier, 'selection': list(leg.selection), 'edits': seeding.identity(seed),
             'seconds': 1.0, 'faults': [], 'copy': '/copy', 'tree': tree}))
        return runner.Ran(leg, load(text), 1.0, (), tree)
    run.asked = []
    return run


def git_in(root: Path, *arguments: str) -> None:
    subprocess.run(['git', '-C', str(root), '-c', 'user.name=nobody', '-c', 'user.email=nobody@example.invalid',
                    *arguments], check=True, capture_output=True)


def test_a_working_tree_that_changed_while_the_matrix_ran_is_evidence_of_nothing(small, monkeypatch, capsys, tmp_path):
    """THE TREE IS THE SAME TREE AFTER THE LAST RUN AS BEFORE THE FIRST, to the byte of every
    file, or the matrix is refused whole: status 2, nothing judged, NOTHING PRINTED AS FOUND,
    and no word left that it ended (so what it recorded is not read back either). A file that
    appeared, a file of production's that was edited (which is what a seed that leaked out of
    its copy would look like), one that was edited and committed, one that is gone: each is
    another tree. What git ignores is no file of the tree."""
    root, made = small, []

    def matrix(happens, *arguments) -> tuple:
        results = tmp_path / 'tmp' / f'results-{len(made)}'
        made.append(by_hand(happens))
        monkeypatch.setattr(runner, 'run', made[-1])
        status = runner.main(['ONE', '--results', str(results), *arguments])
        return status, capsys.readouterr(), results

    def during(leg_of: str, change):
        """``change(root)`` is made while the run of ``leg_of`` is."""
        return lambda leg, tree: change(tree) if leg.seed == leg_of else None

    def restored() -> None:
        git_in(root, 'reset', '-q', '--hard', first)
        git_in(root, 'clean', '-q', '-fd')
        assert runner.fingerprint(root) == clean
    first, clean = runner.git(root, 'rev-parse', 'HEAD').strip(), runner.fingerprint(root)
    # Left alone, the matrix ends, judges, and writes down which tree it ran on.
    status, printed, results = matrix(lambda leg, tree: None)
    assert status == 0 and '2 rows: 1 KILLED, 1 QUIET' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert 'the working tree is clean, and is the tree it was' in printed.err
    assert sorted(path.name for path in results.iterdir()) == [
        'ONE.t1.jsonl', 'ONE.t1.meta.json', 'matrix.txt', 'run.json', 'unmodified.t1.jsonl', 'unmodified.t1.meta.json']
    kept = json.loads((results / 'run.json').read_text())
    assert (kept['tree'], kept['clean'], kept['jobs'], kept['hash_seed']) == (clean, True, runner.JOBS, '0')
    # (... and which rows it ran, and which runs they were.)
    assert (kept['rows'], kept['runs']) == ([UNMODIFIED, 'ONE'], ['unmodified.t1', 'ONE.t1'])
    assert sorted(label for label, _seed, _limit in made[-1].asked) == ['ONE.t1', 'unmodified.t1']
    # ... and what it recorded is what a later matrix reads back, as evidence, of the tree that stands.
    assert runner.main(['ONE', '--from', str(results)]) == 0
    again = capsys.readouterr()
    assert '2 rows: 1 KILLED, 1 QUIET' in again.out and 'was left as it was: the tree as it stands' in again.err
    assert 'the records were last run into by a matrix of 2 rows (unmodified ONE)' in again.err
    assert 'ANOTHER TREE' not in again.out
    # Read back once the tree has MOVED ON (a line was added to a file since), the same records are records of
    # another tree than the one that stands. They are judged and printed, the last line that is printed says
    # what they are, and the matrix fails; unless the caller says that is meant.
    (root / 'trader' / 'a.py').write_text('x = 1\ny = 1\n')
    assert runner.main(['ONE', '--from', str(results)]) == 1
    moved = capsys.readouterr()
    assert '2 rows: 1 KILLED, 1 QUIET' in moved.out and 'NOT AS DECLARED' not in moved.out
    assert 'ANOTHER tree than the one that stands' in moved.err and moved.out.rstrip().endswith(
        'and not of this one. The matrix fails; say --another-tree where the difference is meant.')
    assert runner.main(['ONE', '--from', str(results), '--another-tree']) == 0
    assert capsys.readouterr().out.rstrip().endswith('and not of this one (--another-tree: that is meant).')
    (root / 'trader' / 'a.py').write_text('x = 1\n')
    assert runner.fingerprint(root) == clean
    changes = {
        'a file appeared': (lambda tree: (tree / 'stray.txt').write_text('x\n'), '?? stray.txt'),
        'a file of production was edited': (lambda tree: (tree / 'trader' / 'a.py').write_text('x = 2\n'),
                                            ' M trader/a.py'),
        'a file was edited and committed': (lambda tree: ((tree / 'trader' / 'a.py').write_text('x = 3\n'),
                                                          git_in(tree, 'commit', '-q', '-a', '-m', 'meanwhile')), ''),
        'a file is gone': (lambda tree: (tree / 'trader' / 'a.py').unlink(), ' D trader/a.py')}
    for what, (change, status_line) in changes.items():
        for leg_of in (UNMODIFIED, 'ONE'):
            status, printed, results = matrix(during(leg_of, change))
            assert status == 2 and printed.out == '', (what, printed.out)
            assert ('THE MATRIX WAS NOT RUN: THE WORKING TREE CHANGED while the matrix ran: nothing it found is '
                    'evidence.') in printed.err and status_line in printed.err, (what, printed.err)
            assert 'the tree it was' not in printed.err
            # No word is left that it ended; and so nothing it recorded is read back.
            assert sorted(path.name for path in results.iterdir()) == [
                'ONE.t1.jsonl', 'ONE.t1.meta.json', 'unmodified.t1.jsonl', 'unmodified.t1.meta.json'], what
            assert runner.main(['ONE', '--from', str(results)]) == 2
            refused = capsys.readouterr()
            assert refused.out == '' and 'has no record of a matrix that ended' in refused.err
            restored()
    # Nothing was run twice, and nothing was run in vain: both runs were made each time.
    assert all(len(run.asked) == 2 for run in made)
    # A matrix that is run INTO THE RECORDS OF ONE THAT ENDED, and is refused, takes that one's word with it: what
    # is in the directory now is not what the matrix that ended left.
    status, _printed, ended = matrix(lambda leg, tree: None)
    assert status == 0 and (ended / 'run.json').exists() and (ended / 'matrix.txt').exists()
    monkeypatch.setattr(runner, 'run', by_hand(during('ONE', changes['a file appeared'][0])))
    assert runner.main(['ONE', '--results', str(ended)]) == 2 and not (ended / 'run.json').exists()
    assert runner.main(['ONE', '--from', str(ended)]) == 2
    assert 'has no record of a matrix that ended' in capsys.readouterr().err
    restored()
    # What git ignores is no file of the tree: it may change.
    ignored = during('ONE', lambda tree: (tree / 'ignored' / 'cache.py').write_text('y = 2\n'))
    status, printed, _results = matrix(ignored)
    assert status == 0 and '2 rows: 1 KILLED, 1 QUIET' in printed.out
    # A probe is run the same way, and is refused the same way: nothing is printed of what it found.
    status, printed, _results = matrix(lambda leg, tree: None, '--probe', 't.py::a')
    assert status == 0 and printed.out.startswith('ONE: 1 of 2 tests are red')
    status, printed, _results = matrix(during('ONE', changes['a file appeared'][0]), '--probe', 't.py::a')
    assert status == 2 and printed.out == '' and 'THE WORKING TREE CHANGED' in printed.err
    restored()
    # A tree that is not clean is not run on (nothing is run, nothing is made) ...
    (root / 'trader' / 'new.py').write_text('z = 1\n')
    status, printed, results = matrix(lambda leg, tree: None)
    assert status == 2 and 'the working tree is not clean' in printed.err and '?? trader/new.py' in printed.err
    assert made[-1].asked == [] and not results.exists()
    # ... unless it is asked for, as it is: and then it has to be THAT tree afterwards.
    status, printed, results = matrix(lambda leg, tree: None, '--allow-dirty')
    assert status == 0 and 'the working tree is the tree it was (it was not clean: --allow-dirty)' in printed.err
    assert json.loads((results / 'run.json').read_text())['clean'] is False
    status, printed, _results = matrix(during('ONE', lambda tree: (tree / 'trader' / 'new.py').write_text('z = 2\n')),
                                       '--allow-dirty')
    assert status == 2 and printed.out == '' and 'THE WORKING TREE CHANGED' in printed.err


def test_a_harness_that_is_not_green_on_the_unmodified_tree_stops_the_matrix_and_nothing_is_made_in_the_tree(
        small, monkeypatch, capsys, tmp_path):
    """Run (not read back), on the small tree. Where the unmodified tree's own run is red, or is
    no evidence, nothing can be said of any seed: status 2, nothing printed as found, and what
    was queued behind it is not run. (Read back, its records say the same.) A PROBE is held to
    the same: what it would print is a difference against that run. And nothing of the matrix
    is made inside the tree it runs on: not its records, not its copies."""
    root = small

    def matrix(run, *arguments) -> tuple:
        results = tmp_path / 'tmp' / f'results-{len(list((tmp_path / "tmp").iterdir()))}'
        monkeypatch.setattr(runner, 'run', run)
        status = runner.main(['ONE', '--results', str(results), '--jobs', '1', *arguments])
        return status, capsys.readouterr(), results
    for arguments in ((), ('--probe', 't.py::a')):
        status, printed, results = matrix(by_hand(), *arguments)
        assert status == 0 and printed.out, 'a control that is green: the matrix (or the probe) says what it found'
        red = by_hand(unmodified=KILLED)
        status, printed, results = matrix(red, *arguments)
        assert status == 2 and printed.out == '', arguments
        assert 'the harness is not green on the unmodified tree in tier 1, so nothing can be said of any seed: 1 ' \
               'tests are red' in printed.err
        # One run at a time, the control first: the seed's run was not made at all.
        assert [label for label, _seed, _limit in red.asked] == ['unmodified.t1']
        assert 'ONE.t1' in printed.err and 'NO EVIDENCE: not run: the harness is not green' in printed.err
        assert not (results / 'matrix.txt').exists()
        if not arguments:
            assert runner.main(['ONE', '--from', str(results)]) == 2
            assert 'the harness is not green on the unmodified tree' in capsys.readouterr().err

        # ... and so does a control whose run is no evidence (here: it was killed at its time limit).
        def unfinished(leg, seed, tree_root, files, tree, records, work, hash_seed, timeout, keep=False):
            return runner.Ran(leg, load(''), 1.0, ('it was still running at its time limit, and was killed',), tree)
        status, printed, results = matrix(unfinished, *arguments)
        assert status == 2 and printed.out == '' and 'and was killed' in printed.err, arguments
    # The records are kept outside the tree, and the copies are made outside it: asked otherwise, the matrix is
    # refused before it has made anything. (A record in the tree is a file of the tree that was not there.)
    before, run = runner.fingerprint(root), by_hand()
    monkeypatch.setattr(runner, 'run', run)
    for inside in (root / 'records', root / 'ignored' / 'records', root):
        assert runner.main(['ONE', '--results', str(inside)]) == 2
        printed = capsys.readouterr()
        assert 'nothing of the matrix is made inside the working tree' in printed.err and str(inside) in printed.err
        assert 'where the records are to be kept' in printed.err and printed.out == ''
    monkeypatch.setattr(tempfile, 'tempdir', str(root / 'ignored'))
    assert runner.main(['ONE']) == 2
    assert 'the temporary directory, where the copies are made' in capsys.readouterr().err
    assert run.asked == [] and runner.fingerprint(root) == before and not (root / 'records').exists()
    assert sorted(path.name for path in (root / 'ignored').iterdir()) == ['cache.py']


def test_a_matrix_that_took_longer_than_its_budget_fails_whatever_it_found(small, monkeypatch, capsys, tmp_path):
    """THE BUDGET is what the whole matrix may take, from its first line to its judgment. Over
    it the status is 1 and the matrix says OVER BUDGET, with every row as it is declared: a
    gate that takes twice what it took when it was sized is a gate nobody waits for. What is
    only read back took no time that anybody budgets. (The time is the runner's own clock,
    which the test holds: nothing here waits.)"""
    clock = [1000.0]
    monkeypatch.setattr(runner, 'CLOCK', lambda: clock[0])

    def matrix(minutes: float, *arguments) -> tuple:
        """The matrix, whose runs take ``minutes`` between them."""
        results = tmp_path / 'tmp' / f'results-{len(list((tmp_path / "tmp").iterdir()))}'
        took = by_hand(lambda leg, root: clock.__setitem__(0, clock[0] + minutes * 60.0) if leg.seed == 'ONE' else None)
        monkeypatch.setattr(runner, 'run', took)
        status = runner.main(['ONE', '--results', str(results), *arguments])
        return status, capsys.readouterr(), results, took
    assert (runner.BUDGET_MINUTES, runner.TIMEOUT_MINUTES, runner.JOBS) == (180.0, 45.0, 4)
    status, printed, results, took = matrix(179.0)
    assert status == 0 and 'OVER BUDGET' not in printed.out
    assert '2 rows: 1 KILLED, 1 QUIET; 179.0 minutes with 4 jobs (the budget is 180)' in printed.out
    assert json.loads((results / 'run.json').read_text())['minutes'] == 179.0
    # (What one run may take, and the hash seed, reach every run as they were asked for.)
    assert sorted(took.asked) == [('ONE.t1', '0', 45.0 * 60.0), ('unmodified.t1', '0', 45.0 * 60.0)]
    status, printed, results, took = matrix(181.0)
    assert status == 1 and 'OVER BUDGET: 181.0 minutes, where 180 is what the matrix may take' in printed.out
    # ... and that is all that is wrong with it: every row is as it is declared, and is shown.
    assert '2 rows: 1 KILLED, 1 QUIET' in printed.out and 'NOT AS DECLARED' not in printed.out
    assert (results / 'matrix.txt').exists() and (results / 'run.json').exists()
    # The budget is the one that is asked for; at it is not over it; and a budget of nothing is passed by any run.
    for minutes, asked, status_of in ((10.5, '10', 1), (10.0, '10', 0), (9.5, '10', 0), (0.001, '0', 1),
                                      (181.0, '181.5', 0)):
        status, printed, _results, _took = matrix(minutes, '--budget-minutes', asked)
        assert status == status_of and ('OVER BUDGET' in printed.out) == bool(status_of), (minutes, asked)
    status, printed, results, took = matrix(1.0, '--timeout-minutes', '2', '--hash-seed', '7')
    assert status == 0 and sorted(took.asked) == [('ONE.t1', '7', 120.0), ('unmodified.t1', '7', 120.0)]
    # Read back, a matrix has no budget to pass: however long ago it was, and whatever the clock says now.
    clock[0] += 10 ** 6
    monkeypatch.setattr(runner, 'CLOCK', lambda: clock.__setitem__(0, clock[0] + 10 ** 6) or clock[0])
    assert runner.main(['ONE', '--from', str(results), '--budget-minutes', '0']) == 0
    assert 'OVER BUDGET' not in capsys.readouterr().out


def test_a_copy_that_is_not_the_tree_the_matrix_began_on_is_evidence_of_nothing(small, monkeypatch, tmp_path):
    """The tree is compared before the first run and after the last, an hour apart. A file that
    somebody edits and puts back in between is the same file both times, and it is in every
    copy that was made meanwhile. So EVERY COPY is held to the tree as it was when the matrix
    began (a digest over every file): a run whose copy is another tree is not made at all,
    says so, and takes with it what an earlier run of the same leg left in the records. This
    is the runner's own ``run``, on the small tree."""
    root = small
    files, results, work = runner.files_of(root), tmp_path / 'results', tmp_path / 'copies'
    tree, before = runner.contents(root, files), runner.fingerprint(root)
    results.mkdir()
    work.mkdir()
    leg = runner.Leg('ONE', 1, ('t.py',))
    # What an earlier run of this leg left: a record that says it was killed, with no fault beside it.
    by_hand()(leg, ONE, root, files, tree, results, work, '0', 60.0)
    assert runner.recorded(leg, ONE, results).faults == ()
    copy_of = runner.copy_of

    def edited_meanwhile(source, to, names):
        (root / 'trader' / 'a.py').write_text('x = 1  # somebody is editing this\n')
        try:
            copy_of(source, to, names)
        finally:
            (root / 'trader' / 'a.py').write_text('x = 1\n')
    monkeypatch.setattr(runner, 'copy_of', edited_meanwhile)
    ran = runner.run(leg, ONE, root, files, tree, results, work, '0', 60.0)
    assert runner.fingerprint(root) == before, 'before and after, it is the same tree'
    assert ran.faults == ('Refused: its copy is not the tree the matrix began on: the working tree changed while it '
                          'was copied',) and ran.run.tests == {} and ran.tree == tree
    # Nothing was run in that copy (there is no log of it), the copy is gone, the record the earlier run left is
    # gone with it, and what is written beside says why: read back, it is no evidence.
    assert list(work.iterdir()) == [] and sorted(path.name for path in results.iterdir()) == ['ONE.t1.meta.json']
    kept = json.loads((results / 'ONE.t1.meta.json').read_text())
    assert set(kept) == set(runner.META) and kept['faults'] == list(ran.faults) and kept['tree'] == tree
    assert runner.recorded(leg, ONE, results).faults == (f'{results} has no record of ONE.t1',)
    (outcome,) = [row.outcome for row in runner.judged([ONE], {
        (UNMODIFIED, 1): runner.Ran(runner.Leg(UNMODIFIED, 1, ('t.py',)), load(recorded(QUIET, 0)), 1.0, (), tree),
        ('ONE', 1): ran})]
    assert (outcome.status, outcome.ok) == ('NO EVIDENCE', False) and 'its copy is not the tree' in outcome.said[0]
    # THE CASE THE RULE IS FOR: a file is edited after the matrix began, IS STILL EDITED while a copy is made and
    # held to the tree, and is put back before the matrix ends. The copy is a faithful copy of the working tree
    # as it is at that moment, and it is not the tree the matrix began on: the run is not made. (Held to the
    # tree as it is when the copy is made, it would be made, of a tree nobody recorded. The seed of this row
    # still applies to the edited file: nothing else would stop it.)
    monkeypatch.setattr(runner, 'copy_of', copy_of)
    (root / 'trader' / 'a.py').write_text('x = 1\n# somebody is editing this\n')
    try:
        assert runner.contents(root, files) != tree and runner.anchors([ONE], root) == []
        ran = runner.run(leg, ONE, root, files, tree, results, work, '0', 60.0)
    finally:
        (root / 'trader' / 'a.py').write_text('x = 1\n')
    assert runner.fingerprint(root) == before, 'before and after, it is the same tree'
    assert ran.faults == ('Refused: its copy is not the tree the matrix began on: the working tree changed while it '
                          'was copied',) and ran.run.tests == {} and ran.tree == tree
    # (No harness was started in it: there is no log of a run, and no copy is left.)
    assert list(work.iterdir()) == [] and sorted(path.name for path in results.iterdir()) == ['ONE.t1.meta.json']
    # A copy that IS the tree is seeded, and the harness is started in it. (This small tree has no harness to
    # start: what comes back is a run that did not end, and says so. The seed was applied to the copy, and to
    # nothing else.)
    monkeypatch.setattr(runner, 'copy_of', copy_of)
    ran = runner.run(leg, ONE, root, files, tree, results, work, '0', 60.0, keep=True)
    assert not any('its copy is not the tree' in fault for fault in ran.faults)
    assert ran.faults[:1] == ('it did not end: its record has no last line',)
    assert 'trader was imported from nowhere, and not from the copy' in ran.faults
    (copy,) = work.iterdir()
    assert (copy / 'trader' / 'a.py').read_text() == 'x = 2\n' and (root / 'trader' / 'a.py').read_text() == 'x = 1\n'
    assert runner.fingerprint(root) == before
    log = (results / 'ONE.t1.log').read_text()
    assert log.startswith("# ONE.t1: x is two\n# seeded: ['trader/a.py']\n") and '-p execution_model.seeds' in log
    assert json.loads((results / 'ONE.t1.meta.json').read_text())['copy'] == str(copy.resolve())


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


def test_a_fault_of_the_recorder_itself_is_never_the_tests_and_makes_the_run_no_evidence(tmp_path, monkeypatch):
    """The recorder records and alters nothing. It hands back what the judge's own function
    returned, whatever happens to its own writing: a fault of the RECORDER is caught, is never
    raised into the test that was being judged (it cannot turn a test red, or green), and is
    written into the last line of the record, which makes the run evidence of nothing. And
    what is judged while no test is running is filed, under a name of its own."""
    class Attribution:
        pinned = ()

        def finding_for(self, verdict, step, record):
            return None

    class AJudge:                   # as much of a judge as the recorder reads
        attribution, steps = Attribution(), []

        def scenario(self):
            return (('disposition', 'prompt'),)

    class NoJudge:                  # ... and something it cannot read
        pass
    step = types.SimpleNamespace(
        kind='call', name='sell', env=None, number=1, received=(),
        unattributed=(types.SimpleNamespace(rule='I3', clause='unplaced'),),
        after=types.SimpleNamespace(truth={1: 100.0}, orders=()))
    # (The judge's own function, for this test: it hands back the step. Put back when the test ends, with the
    # recorder's tap on it.)
    monkeypatch.setattr(Judge, '_record', lambda judge, kind, name, before, seen, verdicts, **more: step)
    record = tmp_path / 'record.jsonl'
    recorder = seeding.Recorder(str(record))
    recorder.tap()
    assert Judge._record(AJudge(), 'call', 'sell', None, None, ()) is step          # while no test is running
    recorder.pytest_runtest_logstart('t::a', None)
    assert Judge._record(NoJudge(), 'call', 'sell', None, None, ()) is step, 'the judge\'s step is handed back'
    recorder.pytest_runtest_logreport(types.SimpleNamespace(when='call', outcome='passed'))
    recorder.pytest_runtest_logfinish('t::a', None)
    recorder.pytest_sessionfinish(None, 0)
    run = load(record.read_text())
    assert {name: (test.outcome, [[each.kind for each in said] for _signature, said in test.judges])
            for name, test in run.tests.items()} == {seeding.OUTSIDE: ('passed', [['I3/unplaced']]),
                                                     't::a': ('passed', [])}
    assert run.exitstatus == 0 and run.foreign == ()
    assert run.faults == ("t::a: AttributeError: 'NoJudge' object has no attribute 'scenario'",)
    assert runner.faults_of(dataclasses.replace(run, trader='/copy/trader/__init__.py',
                                                harness='/copy/tests/execution_model/__init__.py'), Path('/copy')) == [
        "the recorder failed 1 times: t::a: AttributeError: 'NoJudge' object has no attribute 'scenario'"]


class AJudge:
    """As much of a judge as the recorder reads: what its world was built with, what it was
    handed, and its steps."""

    class Attribution:
        pinned = ()

        def finding_for(self, verdict, step, record):
            return None

    def __init__(self, *scenario):
        self.attribution, self.steps, self.built = self.Attribution(), [], scenario or (('disposition', 'prompt'),)

    def scenario(self):
        return self.built


def a_step(name: str, *kinds: str, kind: str = 'call', env=None, truth: float = 100.0, received: int = 0,
           working: int = 0):
    """As much of a judged step as the recorder reads: what it is called, and what stood in it."""
    stood = tuple(types.SimpleNamespace(rule=each.partition('/')[0], clause=each.partition('/')[2]) for each in kinds)
    return types.SimpleNamespace(kind=kind, name=name, env=env, number=1, received=(None,) * received,
                                 unattributed=stood,
                                 after=types.SimpleNamespace(truth={1: truth}, orders=(None,) * working))


class Recording:
    """A recorder on a judge whose own function hands back the step it is given: tests are begun
    and ended as pytest begins and ends them, steps are judged as a judge judges them, and
    the record is read as the runner reads it."""

    def __init__(self, tmp_path, monkeypatch):
        # (The judge's own function, for this test: it hands back the step it is handed as what it saw. Put back
        # when the test ends, with the recorder's tap on it.)
        monkeypatch.setattr(Judge, '_record', lambda judge, kind, name, before, seen, verdicts, **more: seen)
        self.path = tmp_path / 'record.jsonl'
        self.recorder = seeding.Recorder(str(self.path))
        self.recorder.tap()

    def judged(self, judge, *steps) -> None:
        for step in steps:
            assert Judge._record(judge, step.kind, step.name, None, step, ()) is step, 'the step is handed back'

    def test(self, name: str, *plays) -> None:
        """One test: each of ``plays`` is (judge, step, ...), judged in that order."""
        self.recorder.pytest_runtest_logstart(name, None)
        for judge, *steps in plays:
            self.judged(judge, *steps)
        self.recorder.pytest_runtest_logreport(types.SimpleNamespace(when='call', outcome='passed'))
        self.recorder.pytest_runtest_logfinish(name, None)

    def read(self) -> Run:
        self.recorder.pytest_sessionfinish(None, 0)
        return load(self.path.read_text())


def of_each(test: Ended) -> list:
    """The judges of a test as they are on record: [(signature, ['rule/clause@step', ...]), ...]."""
    return [(signature, [f'{each.kind}@{each.step}' for each in verdicts]) for signature, verdicts in test.judges]


def test_what_is_first_is_written_down_in_the_order_it_was_judged_and_said(tmp_path, monkeypatch):
    """WHAT IS "FIRST" IS WRITTEN BY THE RECORDER, and the matrix rests on three orders of it: the
    judges of a test in the order each FIRST JUDGED a step; what a judge said in the order of
    its STEPS; and what stood in one step in the order the SPECIFICATION said it. (Each of
    the three, reversed on the reading side, turned 7, 30 and 26 of the 65 rows of a whole
    matrix into NOT KILLED; reversed in the recorder, no test noticed.) Held here on judges
    made by hand, and by the real harness in ``PROBE``."""
    recording = Recording(tmp_path, monkeypatch)
    # One world in which verdicts stand in two steps, two of them in one step; and another, played after it has
    # begun and before it has ended. The same two worlds are then played the other way round.
    first = (a_step('buy', 'I1a/unauthorised'), a_step('wait'), a_step('sell', 'I8/unneeded', 'I5f/undisclosed'))
    other = (a_step('close', 'I3/unplaced'),)
    one, two = AJudge(('disposition', 'prompt')), AJudge(('disposition', 'ack-held'))
    recording.test('t::one-then-two', (one, first[0]), (two, *other), (one, *first[1:]))
    three, four = AJudge(('disposition', 'prompt')), AJudge(('disposition', 'ack-held'))
    recording.test('t::two-then-one', (four, *other), (three, *first))
    run = recording.read()
    assert run.faults == () and list(run.tests) == ['t::one-then-two', 't::two-then-one']
    said_first = ['I1a/unauthorised@buy', 'I8/unneeded@sell', 'I5f/undisclosed@sell']
    forward, backward = of_each(run.tests['t::one-then-two']), of_each(run.tests['t::two-then-one'])
    # The judges, in the order each first judged (not the order they ended in, and not the order of anything
    # else about them: the same two signatures stand in both orders).
    assert [said for _signature, said in forward] == [said_first, ['I3/unplaced@close']]
    assert [said for _signature, said in backward] == [['I3/unplaced@close'], said_first]
    assert [signature for signature, _said in forward] == [signature for signature, _said in backward][::-1]
    assert len({signature for signature, _said in forward}) == 2
    # ... and that is the order a test is read in: what it says first is the first judge's first step's first.
    assert [each.kind for each in seeding.said(run)['t::one-then-two']] == [
        'I1a/unauthorised', 'I8/unneeded', 'I5f/undisclosed', 'I3/unplaced']
    assert [each.kind for each in seeding.said(run)['t::two-then-one']] == [
        'I3/unplaced', 'I1a/unauthorised', 'I8/unneeded', 'I5f/undisclosed']
    # (Two tests that play worlds of their own on the unmodified tree, and say nothing there: no judge of them is
    # an echo, whatever its signature.)
    control = load(recorded({'t::one-then-two': ('passed', [('quiet', [])]),
                             't::two-then-one': ('passed', [('quiet', [])])}, 0))
    seeded = load(recording.path.read_text().replace('"outcome": "passed"', '"outcome": "failed"'))
    assert [(each.test, each.first.kind) for each in reds(control, seeded)] == [
        ('t::one-then-two', 'I1a/unauthorised'), ('t::two-then-one', 'I3/unplaced')]
    assert first_said(control, seeded).first == Said('I1a', 'unauthorised', 'buy')


def test_a_judge_is_known_by_what_its_world_was_built_with_and_by_every_step_it_judged_in_the_test(
        tmp_path, monkeypatch):
    """THE SIGNATURE of a judge is what an echo is known by (a judge of a later test with the
    signature of an earlier one is the same world played again): so it is the SAME for the
    same world with the same steps and the same verdicts standing, in whatever test, and
    ANOTHER for a world that was built otherwise (another disposition: the same steps can
    come out the same), for another step, another kind of step, a world in which something
    else is wrong, another position, another count of frames or of working orders, and
    another verdict standing. And a judge that goes on judging in a LATER test is a judge of
    that test from there on: what it says there is written down there."""
    recording = Recording(tmp_path, monkeypatch)
    plain = a_step('sell', 'I3/unplaced')
    worlds = {
        'the same': (AJudge(('disposition', 'prompt')), plain),
        'the same again': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced')),
        'built otherwise': (AJudge(('disposition', 'cancel-late')), plain),
        'built with more': (AJudge(('disposition', 'prompt'), ('zmq_start', 0.5)), plain),
        'another step': (AJudge(('disposition', 'prompt')), a_step('close', 'I3/unplaced')),
        'another kind of step': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced', kind='event')),
        'something is wrong in it': (AJudge(('disposition', 'prompt')),
                                     a_step('sell', 'I3/unplaced', env=S.Env(overnight=True))),
        'nothing is wrong in it': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced', env=S.Env())),
        'another position': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced', truth=60.0)),
        'another frame': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced', received=1)),
        'another working order': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/unplaced', working=1)),
        'another verdict': (AJudge(('disposition', 'prompt')), a_step('sell', 'I3/final')),
        'no verdict': (AJudge(('disposition', 'prompt')), a_step('sell')),
        'a step more': (AJudge(('disposition', 'prompt')), plain, a_step('wait')),
    }
    for name, play in worlds.items():
        recording.test(f't::{name}', play)
    # One judge, across two tests: it begins in one, and goes on judging in the next.
    going_on = AJudge(('disposition', 'prompt'))
    recording.test('t::begins', (going_on, a_step('sell', 'I3/unplaced')))
    recording.test('t::goes-on', (going_on, a_step('close', 'I8/unneeded')))
    run = recording.read()
    assert run.faults == ()
    signatures = {}
    for name in worlds:
        ((signature, said),) = of_each(run.tests[f't::{name}'])
        signatures[name] = signature
        assert len(signature) == 64 and bool(said) == (name != 'no verdict'), name
    assert signatures['the same'] == signatures['the same again']
    others = [name for name in worlds if name not in ('the same', 'the same again')]
    assert len({signatures[name] for name in others} | {signatures['the same']}) == len(others) + 1, (
        'two worlds that differ have one signature: ' + str(sorted(
            name for name in others if list(signatures.values()).count(signatures[name]) > 1
            or signatures[name] == signatures['the same'])))
    # What is wrong in a world is written with every verdict of it (and a world in which nothing is wrong, or
    # whose step states none, says so).
    assert [each.wrong for _signature, said in run.tests['t::something is wrong in it'].judges for each in said] == [
        ('overnight',)]
    assert [each.wrong for name in ('nothing is wrong in it', 'the same')
            for _signature, said in run.tests[f't::{name}'].judges for each in said] == [(), ()]
    # THE JUDGE THAT GOES ON: each test has what was judged IN it, under a signature of what was judged in it.
    assert of_each(run.tests['t::begins']) == [(signatures['the same'], ['I3/unplaced@sell'])]
    ((later, said),) = of_each(run.tests['t::goes-on'])
    assert said == ['I8/unneeded@close'] and later != signatures['the same']
    # ... so it is the same judge to an echo as one that played those steps alone.
    (tmp_path / 'alone').mkdir()
    alone = Recording(tmp_path / 'alone', monkeypatch)
    alone.test('t::alone', (AJudge(('disposition', 'prompt')), a_step('close', 'I8/unneeded')))
    assert of_each(alone.read().tests['t::alone']) == [(later, ['I8/unneeded@close'])]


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


def held_to(seed: Seed) -> tuple:
    """A row, for its pin: (the tests it is held in, eight digits of a SHA-256 over everything
    that decides what the matrix does with it). That is its kind, its edits, the tier and the
    rule that are named for it, every expectation (the verdict, the tests, the tier, what is
    said after), what it never hears, whether the harness trips over it, and the row it is
    another seed of. Not the words it has for a person."""
    what = {'kind': seed.kind, 'edits': [dataclasses.astuple(edit) for edit in seed.edits], 'tier': seed.tier,
            'rule': seed.rule, 'expect': [dataclasses.astuple(expect) for expect in seed.expect],
            'never': list(seed.never), 'trips': seed.trips, 'of': seed.of}
    return (sum(len(expect.tests) for expect in seed.expect),
            hashlib.sha256(json.dumps(what, sort_keys=True).encode()).hexdigest()[:8])


# WHAT EVERY ROW IS HELD TO, PINNED: row -> (the tests it is held in, a digest of the row: ``held_to``). A row
# that is held in one test less, to another clause, in another tier, or whose edit is another edit, is a line
# here that changes; and whoever changes it has run the matrix for that row (``scripts/execution_kill_matrix.py
# ID``) and read what it said. Nothing else notices: a row that is held to less is still killed.
PINNED = {
    'unmodified': (0, '20ab42f2'), 'D1a': (23, '64180d52'), 'D1b': (19, '6203972d'), 'D1c': (2, '6972e60b'),
    'D1': (23, '2e71187f'), 'D2': (0, '341784e9'), 'D3': (54, '8b9a84f6'), 'D3~B': (52, '06059788'),
    'D4': (20, 'de5d9a7d'), 'D4~A': (19, '566afae0'), 'D5': (29, '02de9f9b'), 'D6': (3, '7cc099aa'),
    'D7': (27, '700fbf95'), 'D8': (5, '3c82c42e'), 'D9a': (49, '7c113c24'), 'D9~A': (3, 'cced325c'),
    'D9b': (3, '698f7ea6'), 'D9c': (3, '131ffeff'), 'D10a': (3, '031e68bd'), 'D10b': (3, 'c321bea3'),
    'D11': (1, 'b09b030a'), 'D12': (28, '5c098f02'), 'D12~B': (28, '39742624'), 'JS1': (3, '8af8a0d7'),
    'J1': (4, 'e32a9a18'), 'JS2': (26, 'a9d59c85'), 'JS3': (11, '1d346b64'), 'JS4': (9, 'bff55c81'),
    'J2': (1, 'c8509edb'), 'JS5': (29, '0fa74bb0'), 'S13': (31, '330404bb'), 'J4': (2, 'c35e6ce5'),
    'JS7': (3, '999b44a9'), 'JS8': (2, '58ca3edf'), 'JS9': (13, '3acebd8c'), 'JS10': (2, '64b75afc'),
    'S3': (2, '607a8394'), 'JS11': (1, 'de210e89'), 'S4': (3, '74367e38'), 'S6': (54, 'ad3d93cb'),
    'S7': (3, '83b35a1c'), 'S8': (1, '29d6b129'), 'S9': (3, '85ff4ade'), 'S10': (20, '6722253b'),
    'S11': (2, '4fa5ceb1'), 'S12': (1, '676bd409'), 'S14': (1, 'b0b68640'), 'J3': (3, '4a585e34'),
    'J6': (17, '4493b710'), 'J9': (5, '505b3d10'), 'J11': (13, '67a03524'), 'S5': (1, '52a57d3e'),
    'R1': (4, 'bc0740f5'), 'R2': (4, 'f0b3079d'), 'R3': (4, 'dd56c345'), 'R4': (5, '374296bb'), 'R5': (5, '0f415bff'),
    'R6b': (28, '14151911'), 'R6': (0, 'dcf8514c'), 'R7': (39, '8f29a953'), 'R8': (46, 'd37b487e'),
    'R9': (14, 'ab8a64b5'), 'R10': (4, '7cb315e8'), 'N1': (0, '4c2ed911'), 'N2': (0, 'cf01e442'),
    'P1': (10, '141f4b07'), 'P2': (0, '360a2092'), 'P3': (45, 'a58d9f18'), 'P4': (14, '9ba48f4b'),
    'P5': (0, '554567ca'), 'P5b': (0, '1e2282e3'), 'P6': (11, '53d3efec'), 'P7': (61, '600ce446'),
    'P8': (1, '67fa6383'), 'P9': (4, 'c0d2d77b'), 'P10': (14, '1dbb6756'), 'P11': (5, '73a4b88f'),
    'P12': (3, 'feb82d05'), 'P13': (0, '37cd4abd'), 'P14': (4, 'b560ce49'), 'P15': (0, '86336037'),
}


def test_what_every_row_is_held_to_is_pinned():
    """Re-recording what a row is held to is a reviewed act, as re-recording the counts of the
    exploration is. (Before this, a row of five tests cut to one passed every test here and
    was still KILLED: a kill matrix that is weakened is not a matrix that fails.)"""
    found = {name: held_to(seed) for name, seed in SEEDS.items()}
    changed = [name for name in found if found[name] != PINNED.get(name)]
    assert list(found) == list(PINNED) and not changed, (
        f'these rows are not held to what is pinned of them: {changed or sorted(set(found) ^ set(PINNED))}. If that '
        f'is meant, run the matrix for them, and pin:\n'
        + '\n'.join(f'    {name!r}: {found[name]!r},' for name in found if name in changed or name not in PINNED))
    # NOT VACUOUS: the review's own three ways of weakening a row, each of which passed every other test here.
    row, eleven, eight = SEEDS['D9b'], SEEDS['D11'], SEEDS['D8']
    typo = dataclasses.replace(row, expect=(*row.expect[:2], Expect('I3/unplaced', seeding.pinned(
        f'{seeding.AN_EXIT_GOES_OUT}[the daily PnL cannot be red]'))))
    another_clause = dataclasses.replace(eleven, expect=(Expect('I5e/unvaluable', seeding.worlds('quote-unset')),))
    in_less = dataclasses.replace(eight, expect=(Expect('I1a/unauthorised', seeding.worlds('margin-refused')),))
    assert (held_to(typo)[0], held_to(another_clause)[0], held_to(in_less)[0]) == (
        PINNED['D9b'][0], PINNED['D11'][0], 1) and PINNED['D8'][0] == 5
    assert all(held_to(changed)[1] != PINNED[changed.id][1] for changed in (typo, another_clause, in_less))
    # ... and the words a row has for a person are not what is pinned.
    assert held_to(dataclasses.replace(row, what='said otherwise', sources=(), since='today')) == PINNED['D9b']


SMOKE = f'{PATH}::test_fn_b_an_exit_that_fits_beside_an_unacknowledged_exit_leaves_it_alone'


def test_one_seed_in_a_copy_of_this_tree_is_named_by_its_rule_and_the_tree_is_left_as_it_was(tmp_path, monkeypatch):
    """THE WHOLE CHAIN, ONCE. D6 (a fresh order's unreported quantities read as unreadable: the
    exit beside it is refused) is put back into a copy of this tree, and FN-B's pinned sequence,
    two exits that fit beside each other while the broker holds its acknowledgements back, is
    run against it and against an unmodified copy, by the runner's own functions.

    On the unmodified tree the sequence is its finding (a strict xfail: the second exit
    cancels the first, I8). On the seeded one it is RED, and what it says that it does not say
    of the unmodified tree is, first and alone, that the exit was not placed: I3, which is
    what the row holds that test to. Both runs are evidence: they ended, and ``trader`` and
    the harness were imported from the copies and nothing from this tree. And this tree is,
    to the byte of every file, the tree it was.

    The caller of these two runs has a selection of its own in its environment that would
    leave them with no test at all, and a shard: neither run inherits either."""
    row = SEEDS['D6']
    expect = next(expect for expect in row.expect if SMOKE in expect.tests)
    assert expect.first == 'I3/unplaced' and expect.tier == 1
    monkeypatch.setenv('PYTEST_ADDOPTS', '-k no_test_of_the_suite_is_called_this')
    monkeypatch.setenv('MMR_EXEC_MODEL_SHARD', '2/2')
    before, files = runner.fingerprint(REPOSITORY), runner.files_of(REPOSITORY)
    tree = runner.contents(REPOSITORY, files)
    results, work = tmp_path / 'results', tmp_path / 'copies'
    results.mkdir()
    work.mkdir()
    legs = [runner.Leg(name, 1, (SMOKE,)) for name in (UNMODIFIED, 'D6')]
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        control, seeded = pool.map(
            lambda leg: runner.run(leg, SEEDS[leg.seed], REPOSITORY, files, tree, results, work, '0', 540.0), legs)
    assert runner.fingerprint(REPOSITORY) == before, 'THE WORKING TREE CHANGED'
    assert list(work.iterdir()) == [], 'a copy of the tree was left behind'
    for ran in (control, seeded):
        assert ran.faults == (), (ran.faults, (results / f'{ran.leg.label}.log').read_text()[-3000:])
        assert list(ran.run.tests) == [SMOKE] and ran.run.foreign == () and ran.tree == tree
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
    assert again.run == seeded.run and again.faults == () and again.tree == tree
    # ... and only as evidence of the row whose edits they were made with.
    assert runner.recorded(legs[1], SEEDS['D7'], results).faults == (
        'it was made with other edits than this row has now',)
    # What the runner wrote beside each record is everything it writes, and where the copy was.
    for ran in (control, seeded):
        kept = json.loads((results / f'{ran.leg.label}.meta.json').read_text())
        assert tuple(kept) == runner.META and kept['faults'] == [] and kept['tree'] == tree
        assert ran.run.trader == os.path.join(kept['copy'], 'trader', '__init__.py')


# A module of tests made for the recorder: every way a test can end; a judge in which a finding answers for the
# verdict, one in which it stands for want of room, one that was handed no findings; two worlds played in a known
# order, and in the other, with verdicts standing in two steps of one of them and two in one step; the same
# steps in worlds of two dispositions; one judge that judges in two tests; and a module that is imported from
# the working tree the copy was made of.
PROBE = textwrap.dedent('''
    import importlib.util
    import os
    import sys

    import pytest

    from execution_model import catalogue, explore


    def test_passes():
        pass


    def test_fails():
        assert False


    def test_skipped_in_its_body():
        pytest.skip('cannot run')


    @pytest.mark.skip(reason='marked')
    def test_skipped_by_a_mark():
        pass


    @pytest.mark.skipif(True, reason='a condition')
    def test_skipped_by_a_condition():
        pass


    def test_skipped_for_want_of_a_module():
        pytest.importorskip('no_such_module_at_all')


    @pytest.mark.xfail(strict=True, run=False)
    def test_expected_to_fail_and_never_run():
        assert False


    @pytest.mark.xfail(strict=True)
    def test_fails_as_it_is_expected_to():
        assert False


    @pytest.mark.xfail(strict=True)
    def test_passes_where_it_is_expected_to_fail():
        pass


    @pytest.fixture
    def broken():
        raise RuntimeError('the set-up')


    def test_whose_set_up_fails(broken):
        pass


    @pytest.fixture
    def breaks():
        yield
        raise RuntimeError('the tear-down')


    def test_whose_tear_down_fails(breaks):
        pass


    def test_fails_and_its_tear_down_fails(breaks):
        assert False


    # Two exits that fit beside each other while the broker holds its acknowledgements back: the second cancels
    # the first (FN-B's shape: I8).
    SCENARIO = catalogue.SCENARIOS['slow-broker/nominal/long-100/ack-held/d2']
    BESIDE = ('approve.sell-40-lmt', 'simple.sell-40-mkt')


    def test_a_finding_answers_for_the_verdict():
        played = explore.play(SCENARIO, BESIDE)
        assert played.stands == () and [finding for finding, _kind in played.answered] == ['FN-B']


    def test_the_verdict_stands_where_its_finding_has_no_room():
        played = explore.play(SCENARIO, BESIDE, ceilings={})
        assert (played.stands, played.shaped) == (('I8/unneeded',), ('FN-B',))


    def test_the_verdict_stands_where_no_finding_was_handed_over():
        played = explore.play(SCENARIO, BESIDE, pinned=())
        assert (played.stands, played.shaped) == (('I8/unneeded',), ('',))


    # WHAT IS FIRST. One world in which verdicts stand in two steps, two of them in one step (with no finding
    # handed over, everything the specification says stands): in a process whose positions request goes
    # unanswered, beside an exit that rests, a flip through the approve path opens (I1a) and leaves more
    # reductions working than there are shares (I2), in ONE step; and they are still working when its frames
    # have arrived (I2), in the next. And a world in which nothing stands. Played one after the other in one
    # test, and the other way round in the next. (Until BUG-05 it was an exit of the slow broker's world that
    # cancelled another and did not say so: I8 and I5f in one step. The approve path names what it cancels now.)
    UNANSWERED = catalogue.SCENARIOS['beside-an-exit/positions-unanswered/long-100/prompt/d1']
    ORDERS = ('simple.sell-40-mkt', 'approve.sell-150-lmt', 'protect.stp')
    STANDS = ('I1a/unauthorised', 'I2/now', 'I2/now')
    NOTHING = ('protect.stp',)


    def test_two_worlds_are_played_one_after_the_other():
        assert explore.play(UNANSWERED, ORDERS, pinned=()).stands == STANDS
        assert explore.play(UNANSWERED, NOTHING, pinned=()).stands == ()


    def test_the_same_two_worlds_are_played_the_other_way_round():
        assert explore.play(UNANSWERED, NOTHING, pinned=()).stands == ()
        assert explore.play(UNANSWERED, ORDERS, pinned=()).stands == STANDS


    def test_the_same_steps_come_out_the_same_in_worlds_of_two_dispositions():
        # A limit order that rests, against a broker that confirms a cancel at once and one that confirms it
        # late: nothing is cancelled, and nothing of what a signature reads of a step differs.
        seen = []
        for name in ('conversions/nominal/long-100/prompt/d2', 'conversions/nominal/long-100/cancel-late/d2'):
            steps = []
            played = explore.play(catalogue.SCENARIOS[name], ('simple.sell-100-lmt',), pinned=(), steps=steps)
            assert played.stands == ()
            seen.append([(step.kind, step.name, sorted(step.after.truth.items()), len(step.received),
                          len(step.after.orders)) for step in steps])
        assert seen[0] == seen[1] and len(seen[0]) == 4


    class TestOneJudgeInTwoTests:
        # ONE world, and so one judge, for the two tests of this class: the first two requests of ORDERS are made
        # in one test, and the third in the next. (What stands in the second test stands in the wait before its
        # request: the frames of the flip have arrived.)
        @pytest.fixture(scope='class')
        def scene(self):
            with catalogue.Scene(UNANSWERED.environment, UNANSWERED.start, disposition=UNANSWERED.disposition,
                                 zmq_start=UNANSWERED.zmq_start) as scene:
                for name in UNANSWERED.family.given:
                    assert catalogue.named(name).run(scene) is not None
                yield scene

        def test_a_judge_begins_in_one_test(self, scene):
            for name in ORDERS[:2]:
                assert catalogue.named(name).run(scene) is not None
            assert [f'{each.rule}/{each.clause}' for each in scene.judge.verdicts] == list(STANDS[:2])

        def test_and_goes_on_judging_in_the_next(self, scene):
            assert catalogue.named(ORDERS[2]).run(scene) is not None
            assert [f'{each.rule}/{each.clause}' for each in scene.judge.verdicts] == list(STANDS)


    def test_a_module_of_the_working_tree_is_imported():
        origin = os.environ['MMR_KILL_MATRIX_ORIGIN']
        spec = importlib.util.spec_from_file_location(
            'stray_of_the_working_tree', os.path.join(origin, 'trader', 'common', 'singleton.py'))
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        assert module.Singleton.__module__ == 'stray_of_the_working_tree'
''')
ENDED = {
    'test_passes': 'passed', 'test_fails': 'failed',
    # NOT RUN, whatever it is called: skipped in its body, by a mark, by a condition, for want of a module; and
    # an "expected failure" that is marked not to be run at all.
    'test_skipped_in_its_body': 'skipped', 'test_skipped_by_a_mark': 'skipped',
    'test_skipped_by_a_condition': 'skipped', 'test_skipped_for_want_of_a_module': 'skipped',
    'test_expected_to_fail_and_never_run': 'skipped',
    # An expected failure that RAN and failed is the one thing that is "xfailed"; one that passed where it is
    # strictly expected to fail has failed.
    'test_fails_as_it_is_expected_to': 'xfailed', 'test_passes_where_it_is_expected_to_fail': 'failed',
    # A set-up or a tear-down that raised is an error, whatever the test itself did.
    'test_whose_set_up_fails': 'error', 'test_whose_tear_down_fails': 'error',
    'test_fails_and_its_tear_down_fails': 'error',
    'test_a_finding_answers_for_the_verdict': 'passed',
    'test_the_verdict_stands_where_its_finding_has_no_room': 'passed',
    'test_the_verdict_stands_where_no_finding_was_handed_over': 'passed',
    'test_two_worlds_are_played_one_after_the_other': 'passed',
    'test_the_same_two_worlds_are_played_the_other_way_round': 'passed',
    'test_the_same_steps_come_out_the_same_in_worlds_of_two_dispositions': 'passed',
    'TestOneJudgeInTwoTests::test_a_judge_begins_in_one_test': 'passed',
    'TestOneJudgeInTwoTests::test_and_goes_on_judging_in_the_next': 'passed',
    'test_a_module_of_the_working_tree_is_imported': 'passed'}
# The tests of it that play a world, each with how many: every other has no judge.
PLAYS = {
    'test_a_finding_answers_for_the_verdict': 1, 'test_the_verdict_stands_where_its_finding_has_no_room': 1,
    'test_the_verdict_stands_where_no_finding_was_handed_over': 1,
    'test_two_worlds_are_played_one_after_the_other': 2, 'test_the_same_two_worlds_are_played_the_other_way_round': 2,
    'test_the_same_steps_come_out_the_same_in_worlds_of_two_dispositions': 2,
    'TestOneJudgeInTwoTests::test_a_judge_begins_in_one_test': 1,
    'TestOneJudgeInTwoTests::test_and_goes_on_judging_in_the_next': 1}


def test_the_recorder_writes_down_what_a_run_was_and_the_faults_of_a_real_run_reach_the_judgment(tmp_path):
    """THE RECORDER, FOR REAL, and what the runner makes of what it wrote. Three runs in copies of
    this tree, by the runner's own ``run``:

    * a module of tests made for the purpose (``PROBE``). Every way a test can end is written
      down as what it is: above all, a test that pytest did NOT RUN is ``skipped`` (five ways
      of not running one), and ``xfailed`` is only a test that ran and failed as expected. In
      a judge that was handed findings, what a finding answers for is NOT written down, and
      what stands for want of room is, with the finding whose shape it has; two judges of the
      same world in which the same verdict stands have one signature. WHAT IS FIRST is
      written down in the order it was said: two worlds are played one after the other, and
      then the other way round, and the judges of each test are in the order they were
      played in; in one of the worlds verdicts stand in two steps, two of them in one step,
      and they are in the order of the steps and, within the step, in the order the
      specification said them. Two worlds of two dispositions in which the same steps come
      out the same are two judges; and one judge that goes on judging in a second test is
      written down in both, with what it said in each. And a module that was imported from
      the working tree is named, alone: nothing of the copy, and nothing of the
      interpreter's environment, which is inside the working tree.
    * a selection that cannot be collected: pytest ends otherwise than a run of tests ends.
    * a run that is still going at its time limit, and is killed.

    None of the three is evidence, each says why, and what each says REACHES THE JUDGMENT: a
    row is NO EVIDENCE, the unmodified tree is not green. Read back from its record alone,
    with the faults the runner wrote beside it taken away, each still says the same."""
    before, files = runner.fingerprint(REPOSITORY), runner.files_of(REPOSITORY)
    tree = runner.contents(REPOSITORY, files)
    results, work, probe = tmp_path / 'results', tmp_path / 'copies', tmp_path / 'probe'
    for each in (results, work, probe):
        each.mkdir()
    module = probe / 'test_what_a_recorder_writes.py'
    module.write_text(PROBE)
    legs = [runner.Leg(UNMODIFIED, 1, (str(module),)),
            runner.Leg('D6', 1, ('tests/no_such_file_of_the_suite.py',)),
            runner.Leg('D7', 1, (SMOKE,))]
    limits = {UNMODIFIED: 540.0, 'D6': 540.0, 'D7': 0.01}       # (no interpreter is up in a hundredth of a second)
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        zoo, uncollected, killed = pool.map(
            lambda leg: runner.run(leg, SEEDS[leg.seed], REPOSITORY, files, tree, results, work, '0',
                                   limits[leg.seed]), legs)
    assert runner.fingerprint(REPOSITORY) == before, 'THE WORKING TREE CHANGED'
    assert list(work.iterdir()) == [], 'a copy of the tree was left behind'
    log = (results / 'unmodified.t1.log').read_text()[-4000:]
    # (A test is known by its id, from where pytest was started: the directory the copies and the module share.)
    where = f'{probe.name}/{module.name}'

    # -- how every test ended ---------------------------------------------------------------------------------------
    assert {name.partition('::')[2]: test.outcome for name, test in zoo.run.tests.items()} == ENDED, log
    assert {name.partition('::')[0] for name in zoo.run.tests} == {where}
    assert zoo.run.exitstatus == 1 and zoo.run.faults == ()
    assert [name.partition('::')[2] for name, test in zoo.run.tests.items() if test.red] == [
        name for name, outcome in ENDED.items() if outcome in ('failed', 'error')]
    assert 'RuntimeError: the set-up' in zoo.run.tests[f'{where}::test_whose_set_up_fails'].words

    # -- what stood in a judge ----------------------------------------------------------------------------------------
    def judge_of(test: str) -> tuple:
        (only,) = zoo.run.tests[f'{where}::{test}'].judges
        return only
    answered, stands, unhanded = (judge_of(test) for test in (
        'test_a_finding_answers_for_the_verdict', 'test_the_verdict_stands_where_its_finding_has_no_room',
        'test_the_verdict_stands_where_no_finding_was_handed_over'))
    assert answered[1] == (), 'what a finding answers for is not something the harness said of the tree'
    handed = len(explored.PINNED)
    assert handed > 10 and stands[1] == (Said('I8', 'unneeded', 'simple.sell-40-mkt', (), 'FN-B', handed),)
    assert unhanded[1] == (Said('I8', 'unneeded', 'simple.sell-40-mkt', (), '', 0),)
    # A signature is what a world was built with, each step of it, and what STOOD in each: the same world with the
    # same verdict standing is the same judge (which is what an echo is known by), and one in which it was
    # answered for is another.
    assert stands[0] == unhanded[0] != answered[0] and len(answered[0]) == 64
    assert {name.partition('::')[2]: len(test.judges) for name, test in zoo.run.tests.items() if test.judges} == PLAYS

    # -- what is FIRST: the order of the judges, of a judge's steps, and of what stands in one step --------------------
    # The matrix rests on all three (each, reversed, turns rows of a whole matrix into NOT KILLED), and the
    # recorder is what writes them down.
    def judges_of(test: str) -> list:
        return of_each(zoo.run.tests[f'{where}::{test}'])
    # In the order of its STEPS, and within one step in the order the SPECIFICATION said it: the flip opens (I1a)
    # and leaves more working than is held (I2), in that order; then the wait in which its frames arrive.
    in_order = ['I1a/unauthorised@approve.sell-150-lmt', 'I2/now@approve.sell-150-lmt', 'I2/now@arrive']
    forward = judges_of('test_two_worlds_are_played_one_after_the_other')
    backward = judges_of('test_the_same_two_worlds_are_played_the_other_way_round')
    # The judges of a test, in the order each first judged: the two worlds, and then the same two the other way
    # round. (The same two signatures, in both orders: no order of anything else about them is both.)
    assert [said for _signature, said in forward] == [in_order, []]
    assert [said for _signature, said in backward] == [[], in_order]
    assert [signature for signature, _said in forward] == [signature for signature, _said in backward][::-1]
    assert forward[0][0] != forward[1][0]
    # ... which is the order a test is read in, and so what it says FIRST.
    read = seeding.said(zoo.run)
    assert [each.kind for each in read[f'{where}::test_two_worlds_are_played_one_after_the_other']] == [
        'I1a/unauthorised', 'I2/now', 'I2/now']
    assert [each.kind for each in read[f'{where}::test_the_same_two_worlds_are_played_the_other_way_round']] == [
        'I1a/unauthorised', 'I2/now', 'I2/now']
    # The same steps, with the same of the world after each, in worlds of two dispositions: two judges. (A judge
    # of a later test that says what a judge of another world said before it is no echo of it.)
    prompt, late = judges_of('test_the_same_steps_come_out_the_same_in_worlds_of_two_dispositions')
    assert prompt[1] == late[1] == [] and prompt[0] != late[0]
    # ONE judge in two tests: what it says in each is written down in each, in the order it said it there.
    (began,), (went_on,) = (judges_of(f'TestOneJudgeInTwoTests::{test}') for test in (
        'test_a_judge_begins_in_one_test', 'test_and_goes_on_judging_in_the_next'))
    assert (began[1], went_on[1]) == (in_order[:2], in_order[2:]) and began[0] != went_on[0]

    # -- where everything came from -----------------------------------------------------------------------------------
    inside = str(work.resolve()) + os.sep
    assert zoo.run.trader.startswith(inside) and zoo.run.harness.startswith(inside)
    assert zoo.run.foreign == ('stray_of_the_working_tree',)

    # -- and what the runner has against each run ---------------------------------------------------------------------
    skipped = [f'{where}::{name}' for name, outcome in ENDED.items() if outcome == 'skipped']
    assert zoo.faults == ('imported from the working tree: stray_of_the_working_tree',
                          f'5 tests were skipped: {skipped[:3]}')
    assert uncollected.run.exitstatus not in (None, 0, 1) and uncollected.run.tests == {}
    assert uncollected.faults[0] == (f'pytest ended with status {uncollected.run.exitstatus}: it did not run its '
                                     f'tests to their end')
    assert killed.faults[0] == 'it was still running at its time limit, and was killed'
    assert 'it did not end: its record has no last line' in killed.faults and killed.run.tests == {}

    # -- which reaches the judgment -----------------------------------------------------------------------------------
    for ran in (zoo, uncollected, killed):
        with pytest.raises(runner.Refused, match='the harness is not green on the unmodified tree in tier 1'):
            runner.green({(UNMODIFIED, 1): dataclasses.replace(ran, leg=legs[0])}, results)
    control = runner.Ran(legs[0], load(recorded({SMOKE: ('xfailed', [('pin', ['I8/unneeded'])])}, exitstatus=0)),
                         1.0, (), tree)
    rows = runner.judged([SEEDS['D6'], SEEDS['D7']], {(UNMODIFIED, 1): control, ('D6', 1): uncollected,
                                                      ('D7', 1): killed})
    assert [(row.outcome.status, row.outcome.ok) for row in rows] == [('NO EVIDENCE', False)] * 2
    assert rows[0].outcome.said[0] == f'tier 1: {uncollected.faults[0]}'
    assert rows[1].outcome.said[0] == 'tier 1: it was still running at its time limit, and was killed'
    # (A gap of the harness is "no test is red": true of a run that ran nothing, and no evidence of it.)
    (gap,) = runner.judged([SEEDS['D2']], {(UNMODIFIED, 1): control,
                                           ('D2', 1): dataclasses.replace(killed, leg=runner.Leg('D2', 1, (SMOKE,)))})
    assert (gap.outcome.status, gap.outcome.ok) == ('NO EVIDENCE', False)

    # -- and is read again off the record, whatever was written beside it ---------------------------------------------
    for leg, ran in zip(legs, (zoo, uncollected, killed)):
        meta = results / f'{leg.label}.meta.json'
        kept = json.loads(meta.read_text())
        assert kept['faults'] == list(ran.faults) and kept['faults']
        meta.write_text(json.dumps({**kept, 'faults': []}))            # as if the runner had found no fault
        again = runner.recorded(leg, SEEDS[leg.seed], results)
        if ran is killed:                                               # (killed before it began to write: no record)
            assert not (results / f'{leg.label}.jsonl').exists()
            assert again.faults == (f'{results} has no record of D7.t1',)
        else:
            assert again.faults == ran.faults and again.run == ran.run, 'a record is read again for what it says'
