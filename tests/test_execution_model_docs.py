"""``docs/EXECUTION_MODEL.md``, held to the tree it describes.

A document about a harness is a hand-maintained list of what the harness is, and a list
nobody checks is wrong within a week: a finding that was fixed is still on it, a tier is
quoted at the size it had, a limit that was inconvenient is no longer there. So what the
document says that the tree can answer for, the tree answers for here:

* the LIST OF PINNED FINDINGS is every finding id the harness has, and no other. Where one
  id names two findings (it does, three times), both are rows, and the collision is held as
  what it is, so that whoever gives the findings one register has to bring the document;
* the TABLE OF RULES is the specification's own, rule for rule and clause for clause;
* every FIGURE (the size of each tier, the single-step product, the chokepoint table, the
  kill matrix, the reach ledger) is the figure the tree gives;
* every FILE the document names is there, and so is every command and option it tells
  somebody to type;
* THE CLAIM, THE LIMITS AND THE TRIAGE are there: each limit of the design by its words, so
  that one cannot be dropped quietly, and each step of the procedure.

And, since the review of 2026-12-12 (the document called what predicates answer for in the
exploration "the debt a green run carries", and it carries more; it said no command touches
the operator's files, and every one imports ``trader``; it gave a command for the gate that
pre-commit skipped):

* WHAT A GREEN RUN CARRIES is said in the claim, the limits, the tally and the list, in the
  three ways there are, with the figures of the second and the third computed from the
  single-step product's own records and from the catalogue;
* WHAT A RUN TOUCHES of the operator's files, how the tally reads a test, what the guard
  reads of a judge and what it does not see are said as they are;
* the WORKED EXAMPLE of a verdict is what the pinned finding it shows really prints, and the
  test the triage names is a test.

And, since the review of 2026-12-13 (with "depth 3" made "depth 5", a limit turned round under
its heading, or a limit dropped whole, every test here was green; the table of tiers called
tier 3 "nightly"; and the full single-step product was given as the product of its three
factors, which counts the pairs that are no cell):

* THE BOUND OF THE CLAIM is computed: every number of the table of tiers (how deep, where
  opening is allowed and where a world refuses; how many scenarios; which kinds of broker;
  which event table) and of the first limit is the catalogue's own;
* EACH LIMIT IS HELD BY WHAT IT SAYS, not by its heading: the sentences that make it the
  limit it is are in its bullet word for word, no bullet of the section is outside the
  table, and where the tree can answer for a limit (what is not built has no file) it does;
* WHAT THE GUARD SEES AND WHAT NOTHING SEES is said as it is: a line kept as text is a
  removed line; an added line can switch a rule off (the judge's teeth tests see it) or
  loosen one (nothing does), and what is added is held by the review of its diff;
* HOW THE COMMAND ENDS, what it does before it starts a process, and what a tally carries
  beside its verdict; the number of tests of a tier (collected for real); what a finding is
  said to say (the rules of the shapes its register keeps); what the kill matrix costs; and
  that no run is called "nightly".

It reads the document and the tree. It runs the command's own ``--help``, collects two tiers
(and runs nothing of them) and, for the worked
example, one pinned finding as the failure it is; that the command it gives for the gate
through pre-commit RUNS the gate is held in ``tests/test_execution_model_tally.py``, which
reads the command out of this document. Sentences are looked for with every run of white
space read as one space: where a line of the document breaks is not what is held.
"""
from __future__ import annotations

import ast
import dataclasses
import importlib.util
import itertools
import json
import math
import os
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
import yaml

from execution_model import catalogue, explored, findings, seeds, tally

REPOSITORY = Path(__file__).resolve().parents[1]
# What the reach ledger comes to today. The document's dated parts say 583 of 1,104: three decisions went on 2026-12-28, and ten came with the pair of `protect` on the 29th.
LEDGER_NOW = (589, 1118)
DOCUMENT = REPOSITORY / 'docs' / 'EXECUTION_MODEL.md'
TEXT = DOCUMENT.read_text(encoding='utf-8')

pytestmark = pytest.mark.timeout(120)


def flat(text: str) -> str:
    return re.sub(r'\s+', ' ', text)


def section(number: int) -> str:
    """One numbered section of the document, heading and all."""
    found = re.search(rf'^## {number}\. .*?(?=^## \d+\. |\Z)', TEXT, re.MULTILINE | re.DOTALL)
    assert found, f'the document has no section {number}'
    return found.group(0)


def says(number: int, *sentences: str) -> None:
    """Every one of ``sentences`` is in section ``number``, word for word."""
    told = flat(section(number))
    for sentence in sentences:
        assert flat(sentence) in told, f'section {number} of the document no longer says: {sentence!r}'


def rows(text: str) -> list:
    """The rows of every table in ``text``: a list of cells each, headings and rules left out."""
    table = []
    for line in text.splitlines():
        if line.startswith('|') and not re.match(r'^\|[\s:|-]+\|$', line):
            table.append([cell.strip() for cell in line.strip().strip('|').split('|')])
    return table


def _specification():
    spec = importlib.util.spec_from_file_location(
        'execution_spec_for_the_document', REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py')
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module             # (a dataclass looks its module up while it is being made)
    try:
        spec.loader.exec_module(module)
    finally:
        del sys.modules[spec.name]
    return module


S = _specification()


# ---------------------------------------------------------------------------
# The list of pinned findings
# ---------------------------------------------------------------------------

# Names the harness's own tests make up to show what its machinery refuses (a finding that
# answers for anything, a ceiling for a finding nobody is called). None is a finding.
MADE_UP = {'FN-X', 'FN-Z', 'FN-ZZ', 'FN-NOBODY'}

# One id, two findings: the two statements, each in the file that makes it. Held here so that
# the day the findings are given one register, this fails and the document is brought along.
TWO_UNDER_ONE_ID = {
    'FN-V': (('tests/invariants/test_execution_path.py',                # (closed IN PART by BUG-69, and pinned
              "@finding('FN-V', 'for as long as the first setup of a process is owed"),     # for the rest)
             ('tests/test_execution_model_table.py',
              "'FN-V: while the broker does not answer a positions or an open-orders request, new exposure is placed")),
    'FN-W': (('tests/invariants/test_execution_path.py',
              "@finding('FN-W', 'while the broker leaves positions requests unanswered"),
             ('tests/invariants/test_execution_chokepoint_table.py',
              "'FN-W: a US stock whose contract names one US venue as its route and ANOTHER as its listing")),
    'FN-AK': (('tests/test_execution_model_soak.py',                    # (closed in part by BUG-69, as FN-V is)
               "'FN-AK': ('BUG-69, commit d6be2b3f (owner decision 17a)',"),
              ('tests/test_execution_reach.py',
               "'FN-AK (a provisional id: reported with the reach ledger")),
}


def harness_files() -> list:
    """Where a finding can be on record: the harness, the specification's directory, the model's
    test files and its scripts. (Not this file, which names the made-up ones.)"""
    files = sorted((REPOSITORY / 'tests' / 'execution_model').glob('*.py'))
    files += sorted((REPOSITORY / 'tests' / 'execution_model').glob('*.md'))
    files += sorted((REPOSITORY / 'tests' / 'invariants').glob('*execution*.py'))
    files += [REPOSITORY / 'tests' / 'invariants' / 'README.md']
    files += [REPOSITORY / name for name in tally.model_files()]
    files += sorted((REPOSITORY / 'scripts').glob('execution_*.py'))
    return [path for path in dict.fromkeys(files) if path != Path(__file__).resolve()]


def ids_in_the_tree() -> set:
    return {found for path in harness_files() for found in re.findall(r'FN-[A-Z]+\b', path.read_text())}


def closed_rows() -> dict:
    """The rows of the table of findings that a merged fix unit closed: id -> (the finding as it
    was, what closed it, what holds it now)."""
    table = section(10).split('### Closed by a merged fix unit')[1].split('**Closed in part')[0]
    return {row[0]: tuple(row[1:]) for row in rows(table) if row[0].startswith('FN-')}


def listed() -> list:
    """The id of every row of the list of findings, in order: an id that is two rows is there twice."""
    return [re.match(r'FN-[A-Z]+', row[0]).group(0) for row in rows(section(10)) if row[0].startswith('FN-')]


def test_the_list_of_pinned_findings_is_every_finding_the_harness_has_and_no_other():
    in_the_tree = ids_in_the_tree()
    assert MADE_UP <= in_the_tree, 'a name that is declared as made up is in no file of the harness any more'
    real = in_the_tree - MADE_UP
    in_the_document = set(listed())
    assert real - in_the_document == set(), (
        f'{sorted(real - in_the_document)} are on record in the harness and are no row of section 10 of '
        f'{DOCUMENT.relative_to(REPOSITORY)}: add each, with where it is pinned')
    assert in_the_document - real == set(), (
        f'{sorted(in_the_document - real)} are rows of section 10 and are on record nowhere in the harness: a '
        f'finding that was fixed or renamed goes from the list in that change')
    assert len(real) == 40 and 'FN-X' not in real and 'FN-Z' not in real
    # Every finding a register of the harness keeps is among them. (The registers are not the whole of it:
    # most findings made since the design are pinned where they were found, with no predicate.)
    kept = ({finding.id for finding in findings.PINNED} | {finding.id for finding in explored.FOUND}
            | set(findings.DESIGN) | set(findings.NOT_PINNED_HERE) | set(findings.BEYOND_THE_CATALOGUE))
    assert kept <= in_the_document and len(kept) == 19
    # ... and so is every finding a register keeps as CLOSED: it is a row of the last table, with what closed it.
    # (FN-AD is closed IN PART, for the conversion of an entry: it is no row of the last table, and is pinned.)
    in_part = {'FN-AD'}
    closed = set(findings.CLOSED) | {identity.split()[0] for identity in explored.CLOSED}
    assert closed == {'FN-D', 'FN-J', 'FN-L', 'FN-AC', 'FN-AF'} | in_part and closed - in_part <= set(closed_rows())
    assert closed & {finding.id for finding in tuple(findings.PINNED) + tuple(explored.FOUND)} == in_part


def test_an_id_that_names_two_findings_is_two_rows_and_the_document_says_so():
    """FN-V, FN-W and FN-AK each name two findings in two files of the harness. That is a defect
    of the register and the document does not hide it: FN-W and FN-AK have two rows each, FN-V's
    second meaning is FN-W's first (and both rows say so), and the paragraph under the list says
    which ids and why it matters."""
    for name, statements in TWO_UNDER_ONE_ID.items():
        for file, statement in statements:
            assert statement in (REPOSITORY / file).read_text(), (
                f'{file} no longer says of {name}: {statement!r}. If the findings were given one id each, bring '
                f'section 10 of the document and this table along')
    twice = sorted(name for name, count in Counter(listed()).items() if count > 1)
    assert twice == ['FN-AK', 'FN-W'], twice
    says(10, 'The ids are not unique', 'FN-V, FN-W and FN-AK each name two different findings in different files',
         'records this same finding under the id FN-V', 'The soak\'s name for the same start-up',
         'the unanswered start-up sync as FN-V and FN-AK, both closed in part by the same unit',
         'FN-X, FN-Z and FN-ZZ are names the harness\'s own tests make up, with FN-NOBODY',
         'a change that says "fixes FN-W" does not say which')


def test_the_designs_findings_are_the_rows_of_their_table_and_only_what_a_unit_closed_is_called_closed():
    design = section(10).split('### The design\'s findings')[1].split('### ')[0]
    assert [row[0] for row in rows(design) if row[0].startswith('FN-')] == [
        name for name in findings.DESIGN if name not in findings.CLOSED]
    read = section(10).split('### Read in the code by the design')[1].split('### ')[0]
    assert [row[0] for row in rows(read) if row[0].startswith('FN-')] == [f'FN-{letter}' for letter in 'OPQS']
    # What the list says of all that are pinned, before the first row: a pin is a debt.
    says(10, 'None of the findings that are pinned has been signed off, and none has been tried against the paper '
             'gateway.')
    assert 'None has been fixed' not in flat(TEXT)
    # THE CLOSED ONES are a table of their own, and a row of it names the unit and the commit that closed the
    # finding and a test that is there. A finding is in ONE of the two: closed, or a row of the lists above it.
    closed = closed_rows()
    assert list(closed) == ['FN-D', 'FN-J', 'FN-L', 'FN-R', 'FN-AC', 'FN-AF', 'FN-AI', 'FN-AJ',
                            "FN-AK (the reach ledger's, provisional)", 'FN-AM (provisional)', 'FN-AP (provisional)',
                            'FN-N', 'FN-AO (provisional)']
    above = section(10).split('### Closed by a merged fix unit')[0]
    pinned_rows = [row[0] for row in rows(above) if row[0].startswith('FN-')]
    assert not set(closed) & set(pinned_rows), 'a finding is a row of the closed list and of another'
    says(10, '**Thirteen findings have been closed by fix units that were merged, and seven more in part.**',
         '**Closed in part, and still pinned for the rest.**',
         'Two more, FN-AM and FN-AP, and one of the ways the soak had found FN-A, were closed when it was brought '
         'onto the trunk as of `fast-batch-17`')
    # The five that are closed in part are each named there, and each is still a row of a list above: what is
    # left of it is pinned. (FN-V and the soak's FN-AK stood in the closed table until the review of 2026-12-15:
    # the half of them that refuses an exit for good was not closed, and a merged unit had made it worse.)
    in_part = flat(section(10).split('**Closed in part, and still pinned for the rest.**')[1].split('### ')[0])
    assert re.findall(r'(FN-[A-Z]+)(?:, and FN-AK as the soak named the same start-up)?: ', in_part) == [
        'FN-K', 'FN-W', 'FN-AH', 'FN-V', 'FN-AD', 'FN-A']
    assert 'FN-AK as the soak named the same start-up' in in_part and '`d6be2b3f`' in in_part
    assert {'FN-K', 'FN-W', 'FN-AH', 'FN-V', 'FN-AK', 'FN-AD', 'FN-A'} <= set(pinned_rows)
    # (The seventh, with unit W1: FN-A is closed where the position report arrives within the unit's bound of the fill
    # an order waits for it after, and pinned where it does not. The unit is named and no commit of it is quoted:
    # it was not published when this was written.)
    assert 'FN-A: since unit W1' in in_part and 'What unit W1 changed' in in_part
    # (The sixth, on the final trunk: FN-AD is closed for the conversion of an entry, D61, and pinned on a cancel
    # and on the conversion of an exit. The exploration's register says which commit, and so does the paragraph.)
    assert set(explored.CLOSED) - {'FN-J (further)', 'FN-AC', 'FN-AF'} == {'FN-AD (the conversion of an entry)'}
    assert '2085429a' in explored.CLOSED['FN-AD (the conversion of an entry)'][0] and '`2085429a`' in in_part
    for name, (_was, by, held) in closed.items():
        assert re.search(r'BUG-\d+, commits? `[0-9a-f]{8}`', by), (name, by)
        tests_named = re.findall(r'`(tests/[\w/]+\.py)` \(((?:`\w+(?:\.\.\.)?`(?:, )?)+)', held)
        assert tests_named, (name, held)
        for file, names in tests_named:
            source = (REPOSITORY / file).read_text()
            for test in re.findall(r'`(\w+)(\.\.\.)?`', names):
                assert f'def {test[0]}' in source, (name, file, test[0])
    # What a register says closed a finding is what its row says.
    for name, (by, _what, _held) in {**findings.CLOSED, **{identity.split()[0]: told for identity, told
                                                           in explored.CLOSED.items()}}.items():
        if name == 'FN-AD':                     # (closed in part: its commit is in that paragraph, held above)
            continue
        for commit in re.findall(r'commit ([0-9a-f]{8})', by):
            assert f'`{commit}`' in closed[name][1], (name, commit)
    # The commits are commits of this repository: all of them, wherever its history is there to be asked. (A copy
    # of the tree has no history, or one of its own that knows none of them: nothing can be asked there.)
    commits = sorted(set(re.findall(r'`([0-9a-f]{8})`', ' '.join(' '.join(row) for row in closed.values()))))
    assert len(commits) >= 8, commits
    known = [commit for commit in commits if subprocess.run(
        ['git', '-C', str(REPOSITORY), 'cat-file', '-t', commit], capture_output=True, text=True,
        timeout=60).stdout.strip() == 'commit']
    assert known in ([], commits), f'the history knows some of these commits and not {sorted(set(commits) - set(known))}'


def test_what_a_merged_unit_made_worse_is_said_with_the_unit_and_is_pinned_where_the_document_says():
    """A model that is brought onto fixed code can show that a fix TOOK SOMETHING AWAY. Where it
    did, the document says which unit, what was placed before and what is refused now, and
    names the strict xfail that pins each sequence; the tree answers for all of it: the test
    is there, it is a strict xfail, and its reason names the unit and the commit. And the
    document says what a record that was taken again carried for it, walk by walk, and that
    two older predicates answer for these verdicts (the review of 2026-12-15: one such verdict
    had been taken into the soak's record under a sentence that was true of the totals).

    And, since the review of 2026-12-16 (the account of the second trunk named an opening
    that D41 lets through and not the exit it cuts in the same world; and an answer that
    says "nothing was sent" of an exit that was sent had been taken into the nightly run's
    record unseen): the table has a row for each, each row names a green test and a strict
    xfail of the reach ledger's file, and the sequences the document counts are that
    file's own table and the catalogue's scenarios."""
    worse = section(10).split('### Made worse by a merged unit')[1].split('### ')[0]
    says(10, '**One merged unit made two sequences WORSE for an exit, and both are pinned as findings against it**',
         '**BUG-69, commit `d6be2b3f`**', 'opens refused, exits served until setup completes',
         'The unit\'s message says no exit is affected. Two are, and each was placed on the tree before the unit',
         '**Neither has a predicate of its own, and two older findings answer for them in a record.**',
         'Narrowing those two predicates is not done.',
         '**That one is in the soak\'s record of the fixed seed: walk 29, symbol 29**',
         'true of the totals and false of that walk',
         '77 walks draw the same symbols on both trees and differ in 76 caller actions, of which 74 say less with '
         'the same orders sent and 2 are this instant of walk 29; walks 58 and 68 draw other symbols, and in '
         'neither is a reduction left unplaced')
    table = [row for row in rows(worse) if len(row) == 4 and row[0] != 'Sequence']
    # Two exits a unit refuses that were placed (BUG-69); one opening a unit places that was refused, and one exit
    # the same unit cuts in the same world (D41); and what a third unit makes the service say of an exit that is
    # asked again (BUG-182); and the stop an operator had asked to cancel, brought back on two doors (D57, D36).
    assert len(table) == 7 and all('placed' in before and 'I3/final' in since for _seq, before, since, _pin in table[:2])
    opening, cut, told, direct, approve = table[2:]
    assert '`protect.stp > cancel.oldest > reject-next-201 > simple.sell-100-mkt`' in direct[0]
    assert 'No verdict' in direct[1] and 'No verdict' in approve[1] and '`I6/type`, `I6/more`, `I1b/value`' in direct[2]
    assert len(re.findall(r'`(test_\w+)`', direct[3])) == 2 and '`tests/test_execution_reach.py`' in direct[3]
    table = table[:2]
    (_sequence, before, since, pinned) = opening
    assert 'it was refused: REJECTED, "nothing was sent", no frame' in before and 'I1a/unauthorised' in since
    assert len(re.findall(r'`(test_\w+)`', pinned)) == 2 and '`tests/test_execution_reach.py`' in pinned
    says(10, '**A second unit, on the trunk of `fast-batch-17`, lets one opening through that\nwas refused before '
             'it, and that is pinned as a finding against it too**',
         '**In the same world it cuts an exit that\nwent out whole, and a third unit makes the service say "nothing '
         'was sent" of an exit that\nwas sent and has filled, when it is asked again**',
         '**So the unit cuts an exit in that world as well as placing an opening.**',
         '**BUG-182 (fix unit C14), commit `62c231c6`**', '**Whether I5a is to read the\nintent is the owner\'s**')
    # The two that the review of the first account found: each row names a green test and a strict xfail of the
    # reach ledger's file, the xfail's reason names the unit and its commit, and the sequences are the file's.
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    reach_tree = ast.parse(reach)
    for (sequence, before, since, pinned), was, now, reason, unit in (
            (cut, '**SELL 150 MKT was placed whole**, SUBMITTED',
             '**SELL 100 MKT is placed and the other 50 shares of a genuine reduction are refused**',
             'D41_WORSE_FOR_AN_EXIT', 'D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A'),
            (told, 'leaves "not submitted" unset', '**says "not submitted"**',
             'BUG_182_WORSE', 'BUG-182 (fix unit C14, commit 62c231c6:')):
        assert was in before and now in since and 'The specification says nothing' in since, sequence
        green, strict = re.findall(r'`(test_\w+)`', pinned)
        assert '`tests/test_execution_reach.py`' in pinned and strict.startswith('test_finding_')
        tests = {node.name: node for node in reach_tree.body if isinstance(node, ast.FunctionDef)}
        # (Since unit W1 the pin against D41 is of the position report that does not come within the unit's bound of the
        # fill: the row against `position-late` is an ordinary test, and the strict xfail is on the row against
        # `position-held`. BUG-182's pin is whole, as it was.)
        whole = f'pytest.mark.xfail(strict=True, raises=AssertionError, reason={reason})'
        where_held = ("pytest.mark.parametrize('probe', [pytest.param(D41_EXIT_PROBE, id='position-late'), "
                      f"pytest.param(D41_EXIT_PROBE_HELD, id='position-held', marks={whole})])")
        assert [ast.unparse(mark) for mark in tests[strict].decorator_list] == [
            where_held if reason == 'D41_WORSE_FOR_AN_EXIT' else whole]
        assert not any('xfail' in ast.unparse(mark) for mark in tests[green].decorator_list)
        (text,) = [ast.literal_eval(node.value) for node in reach_tree.body if isinstance(node, ast.Assign)
                   and [ast.unparse(target) for target in node.targets] == [reason]]
        assert text.startswith(unit), reason
    assert "D41_EXIT_SEQUENCE = 'sdk.approve.buy-100-lmt > fill > simple.sell-150-mkt'" in reach
    assert "D41_EXIT_PROBE = {**D41_PROBE, 'then': D41_EXIT_SEQUENCE.split(' > ')}" in reach
    # "Seven sequences of the four scenarios of the nightly run whose world asks for a proposal, and the direct
    # path alike": the rows of the file's table, and the scenarios of the catalogue.
    (asked_again,) = [ast.literal_eval(node.value) for node in reach_tree.body if isinstance(node, ast.Assign)
                      and [ast.unparse(target) for target in node.targets] == ['ASKED_AGAIN_AFTER_IT_FILLED']]
    in_a_scenario = [where for where, _sequence, _status in asked_again if isinstance(where, str)]
    assert len(asked_again) == 8 and len(in_a_scenario) == 7 and sorted(set(in_a_scenario)) == sorted(
        scenario.name for scenario in catalogue.NIGHTLY if dict(scenario.environment.states).get('approval_required'))
    assert len(set(in_a_scenario)) == 4 and 'green, to the field, eight sequences' in told[3]
    assert Counter(status for _where, _sequence, status in asked_again) == {'SUBMITTED': 4, 'PARTIAL': 4}
    # THE EXTENT of the finding against D41 (three sweeps outside the model, after the review of 2026-12-16):
    # the six rows of its table are the reach file's seven sequences in the catalogue's own world, each with
    # its strict xfail; who answers is the file's; and "no record could have shown it" is the catalogue's.
    says(10, '**The extent of it: every world in which no quote is to be had, the catalogue\'s own among them, '
             'against a broker that is late.**',
         '**Where the market is not silent, nothing differs**', '**No record could have shown any of it**',
         'every one of the 103 scenarios of the three tiers in a world that states an opening policy is against '
         'the prompt broker',
         '**And what D41 lets through is not of one world: wherever no quote is to be had, a direct exit asked '
         'while a report of the fill before it is behind goes out for more than is left, where it waited; and one '
         'asked beside a resting exit the broker has not acknowledged is deferred, where it was placed**',
         'The unit did what the owner decided (a reduction waits for no quote): what it uncovered is FN-A, FN-AB '
         'and FN-B')
    sweeps = [row for row in rows(worse) if len(row) == 3 and re.fullmatch(r'\d+ of 234', row[2])]
    assert [(row[1], row[2]) for row in sweeps] == [('13,446', '18 of 234'), ('7,254', '18 of 234'),
                                                   ('18,018', '10 of 234')]
    extent = [row for row in rows(worse) if len(row) == 3 and row not in sweeps
              and row[0] not in ('Sweep', 'In `quote-silent`, from a long of 100')]
    # (Six rows of the three sweeps, and the two that the second review of that pass found: a stop that was kept
    # is cancelled, and a fourth broker.)
    assert [row[0].split(';')[0] for row in extent] == [
        'position report behind', 'position report behind', 'position report behind', 'EXECUTION report behind',
        'acknowledgement behind', 'acknowledgement behind', 'position report OR execution report behind',
        'a CANCEL the broker has not confirmed (`cancel-late`): a strategy\'s stop over all 100, the operator\'s '
        'cancel of it, and a direct SELL of 100, or of 40, at once']
    assert '**the STOP IS CANCELLED**' in extent[6][2] and '**No finding answers**' in extent[6][2]
    assert '**DEFERRED, nothing sent**' in extent[7][2] and 'No verdict on either tree' in extent[7][2]
    extent = extent[:6]
    assert all('FN-A answers' in since for _what, _before, since in extent[:3])
    assert all('FN-B answers' in since for _what, _before, since in extent[4:])
    assert '**No finding answers**' in extent[3][2] and '**SELL 100 MKT goes out with nothing held**' in extent[0][2]
    assert '**the exit is DEFERRED, nothing sent**' in extent[4][2] and '`I8/unneeded`' in extent[5][2]
    (pinned,) = [ast.literal_eval(node.value) for node in reach_tree.body if isinstance(node, ast.Assign)
                 and [ast.unparse(target) for target in node.targets] == ['D41_WHERE_NO_QUOTE_IS_TO_BE_HAD']]
    # (Since unit W1 the rows of the position report are of the report that does not come inside the bound; against
    # `position-late` the same four sequences are ordinary tests of what each did before D41: the last column.)
    assert [(broker, answers) for (broker, _sequence), (*_what, answers, _before) in pinned.items()] == [
        ('position-held', 'FN-A'), ('position-held', 'FN-A'), ('position-held', 'FN-A'), ('position-held', 'FN-A'),
        ('exec-late', None), ('ack-late', 'FN-B'), ('ack-late', 'FN-B')]
    (landed,) = [ast.literal_eval(node.value) for node in reach_tree.body if isinstance(node, ast.Assign)
                 and [ast.unparse(target) for target in node.targets] == ['W1_THE_REPORT_LANDS']]
    assert list(landed) == [sequence for (broker, sequence) in pinned if broker == 'position-held']
    assert [(frames, told) for frames, told, _cancelled, _took in landed.values()] == [
        ([], (False, 'REJECTED', True)), ([], (False, 'REJECTED', True)),
        ([('SELL', '60.0', 'MKT')], (True, 'PARTIAL', False)), ([('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False))]
    assert [before for *_what, before in pinned.values()] == [
        'refused REJECTED, nothing sent', 'refused REJECTED, nothing sent', 'SELL 60 MKT, PARTIAL',
        'the working rest (60) cancelled and named, SELL 40 MKT, SUBMITTED',
        'the working rest (60) cancelled and named, SELL 60 MKT, PARTIAL',
        'the resting exit cancelled and named, SELL 100 MKT, SUBMITTED',
        'SELL 40 MKT beside the resting exit, nothing cancelled, SUBMITTED']
    for test in ('test_where_no_quote_is_to_be_had_a_direct_exit_is_read_before_the_broker_has_caught_up_since_it_'
                 'waits_for_no_quote',
                 'test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more',
                 'test_no_scenario_pairs_a_world_that_refuses_with_a_broker_that_is_late'):
        assert f'`{test}`' in flat(worse) and f'def {test}(' in reach, test
    assert 'marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=D41_EXTENT)' in reach
    (text,) = [ast.literal_eval(node.value) for node in reach_tree.body if isinstance(node, ast.Assign)
               and [ast.unparse(target) for target in node.targets] == ['D41_EXTENT']]
    assert text.startswith('D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A, FN-AB and FN-B')
    refusing = [scenario for scenario in catalogue.scenarios(3) if scenario.environment.states]
    assert len(refusing) == 103 and {scenario.disposition.name for scenario in refusing} == {'prompt'}
    assert len(catalogue.scenarios(3)) == 152 and 'quote-silent' in catalogue.ENVIRONMENTS
    says(11, '**A world that refuses, against a broker that is late.**',
         'Every scenario in a world that states an opening policy is against the prompt broker (103 of the 152)')
    pins = (REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py').read_text()
    module = ast.parse(pins)
    for (_sequence, _before, _since, pinned), identity in zip(table, ('FN-V', 'FN-I')):
        (name,) = re.findall(r'`(test_\w+)`', pinned)
        assert pinned.startswith(identity) and name.startswith(f'test_{identity.lower().replace("-", "_")}_')
        (test,) = [node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == name]
        (mark,) = [ast.unparse(each) for each in test.decorator_list]
        assert mark.startswith(f"finding('{identity}', ") and 'BUG-69, commit d6be2b3f' in mark, name
    soak = (REPOSITORY / 'tests' / 'test_execution_model_soak.py').read_text()
    for held in ('AGAINST_THE_UNIT = (', 'TAKEN_AGAIN_OVER = {',
                 'WHAT THE RECORD BELOW WAS TAKEN AGAIN OVER, WALK BY WALK',
                 'def test_an_exit_asked_while_a_first_setup_is_owed_is_refused_for_good_and_two_older_findings_'
                 'answer_for_it():',
                 'def test_the_one_verdict_the_record_was_taken_again_over_is_the_exit_that_a_merged_unit_refuses():',
                 'def owed_setup(verdict, step, record) -> str:',
                 'def test_no_other_walk_of_the_fixed_seed_carries_an_exit_that_was_refused_while_a_first_setup_was_'
                 'owed():'):
        assert held in soak, held


def test_what_the_second_trunk_changed_is_said_and_what_it_names_is_in_the_tree():
    """The model was brought onto a trunk twice. Of the second time the document says what was
    compared and what differed, what was closed, what is still made worse, the one order a
    record lost, where the specification is behind a decision of the owner's, and what the
    model cannot say of the units that were merged. What it names is held to the tree: the
    tests are there, the soak's file says the walk, the register that lost a clause says what
    closed it, the two findings that were closed are no longer shown as pinned, and the two
    pins against BUG-69 are still strict. (Since the review of 2026-12-16 the table of what
    was compared has a row for the 31 scenarios of the nightly run, which the first account
    had not compared and had said it had; what the row counts is held to the record, the
    catalogue and the reach file's table.)"""
    second = section(10).split('### What the second trunk changed')[1].split('### What the third trunk changed')[0]
    assert '### ' not in second
    says(10, 'as of the tag `fast-batch-17`: 300 commits and about 110 fix units after',
         '**No rule of the specification changed, and findings against two of the units are pinned.**',
         '**What every record was taken again over was measured, step by step; for the scenarios that only tier '
         '3 explores, only after a review said that it had not been.**',
         '**The exploration\'s other 11,957 sequences, the 31 scenarios that only tier 3 explores, were not in '
         'that comparison.**',
         '**Made worse on it: a market order with no approval, where one was refused (D41 against FN-A).**',
         '**Made worse on it, and found by review: an exit that is cut, and an answer that says too much (D41 '
         'again; BUG-182).**',
         '**Made worse on it, and found by looking where no tier looks: the extent of D41.**',
         'a sweep of the two trees over what no tier plays',
         'That is so of all 27,898 sequences of the three tiers.',
         '**The reach ledger was taken again**',
         'No order frame, no success or durable status of an answer and no verdict differs in any sequence of the '
         'exploration or in any cell of the product.',
         '**Still made worse.**', 'the unit that repairs them (D07b) is not on the tag, and both pins stand',
         '**Walk 30 of the soak: a protective stop that was placed is refused for good, and it is FN-AB at one '
         'more instant.**',
         '**Decision 12, and where the specification is behind it.**',
         'It is not pinned as a finding against the unit, because the owner\'s words cover it, and no rule was '
         'changed for it, because no sequence of the catalogue reaches it (one client).',
         '**What the model cannot say of those units.**')
    table = [row for row in rows(second) if len(row) == 3 and row[0] != 'Where']
    assert [row[0] for row in table] == ['the exploration, tier 2', 'the exploration, tier 3 only', 'the full product',
                                         'the soak, 80 walks']
    assert all(re.search(r'BUG-182', by) for _where, _what, by in table)
    assert [bool(re.search(r'D39', by)) for _where, _what, by in table] == [True, False, True, True]
    # The row of the nightly run's scenarios (compared after the review of 2026-12-16): how many sequences and
    # scenarios it is of is the record's and the catalogue's, and the seven are the reach file's own table.
    nightly = [scenario.name for scenario in catalogue.NIGHTLY]
    assert (len(nightly), sum(RECORD[name]['sequences'] for name in nightly)) == (31, 11_957)
    # (27,898 on that trunk, which is what the section says of it; one sequence fewer on the final trunk: D57.)
    assert sum(RECORD[scenario.name]['sequences'] for scenario in catalogue.scenarios(3)) == 27_898 - 1
    asking = [name for name in nightly if dict(catalogue.SCENARIOS[name].environment.states).get('approval_required')]
    only_tier_3 = table[1][1]
    assert len(asking) == 4 and 'all in the four scenarios whose world asks for an approved proposal' in only_tier_3
    assert '37 answers' in only_tier_3 and '30 of the 37 are refusals of a NEW request' in only_tier_3
    assert '**7 are of a request ASKED AGAIN after its exit has filled' in only_tier_3
    assert 'nothing else differs in any of the 11,957 sequences' in only_tier_3
    assert '27 of the 31 scenarios are the same in every line' in only_tier_3
    soak = (REPOSITORY / 'tests' / 'test_execution_model_soak.py').read_text()
    judge = (REPOSITORY / 'tests' / 'test_execution_model_judge.py').read_text()
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    for held, where in (
            ('def test_an_order_asked_after_a_fill_waits_for_its_position_report_and_none_of_the_walk_is_read_on_one_'
             'that_is_behind():', soak),
            ("'FN-A (further: a report that lands while the call runs)': (", soak),
            ('BUG-66, commit c7c5c6b8 (D41, owner decision 16a)', soak),
            ('AND WHAT IT WAS TAKEN AGAIN OVER THE SECOND TIME, WALK BY WALK', soak),
            ('walk 30    lag/exec-late. The same thirty symbols, and ONE ORDER FEWER', soak),
            ('def test_an_exit_is_cut_or_deferred_around_an_order_this_client_did_not_place_as_the_owner_decided(',
             judge),
            ('def test_finding_an_opening_entry_whose_leg_is_the_unset_sentinel_is_refused_before_the_broker_is_asked_'
             'anything(', reach),
            ('# CLOSED by BUG-246, commit a29a4062', reach)):
        assert held in where, held
    for test in re.findall(r'`(test_\w+)`', second):
        assert f'def {test}' in soak + judge + reach, test
    # The finding against D41: its two tests are in the reach file, one of them a strict xfail that names the
    # unit, and the table of what merged units made worse has its row.
    worse = section(10).split('### Made worse by a merged unit')[1].split('### ')[0]
    says(10, '**D41 (BUG-66), commit `c7c5c6b8`**', '**SELL 100 MKT is placed with nothing held**')
    for test, asked in (('test_a_sequence_that_was_a_probe_places_an_unapproved_market_order_since_a_reduction_waits_'
                         'for_no_quote', ''),
                        ('test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_'
                         'asked_for', 'probe')):
        assert f'`{test}`' in worse and f'def {test}({asked}):' in reach, test
    # (Since unit W1 the strict xfail is on the row of the report that does not come inside the bound.)
    assert ("pytest.param(D41_PROBE_HELD, id='position-held',\n                 marks=pytest.mark.xfail(strict=True, "
            "raises=AssertionError, reason=D41_WORSE))])") in reach
    assert 'D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A' in reach
    # ... and what the section says the ledger came to THEN is what the ledger's file says it was. (The ledger on
    # file is the third trunk's: its figures are held where that trunk's part of the section is. Of the 132 lines
    # that were written on the second trunk, 118 stand.)
    says(10, '496 of 912 branches are reached, where 431 of 750 were', '132 lines were written for it',
         'Eight lines rest on reading alone')
    assert 'it was 496 of 912: 65/158, 117/184, 19/26, 46/84, 37/62, 24/60, 17/26, 31/54, 36/80, 104/178' in reach
    assert 'SECOND_TRUNK_LINES = (10, 54, 26, 0, 28)' in reach and sum((10, 54, 26, 0, 28)) == 118
    assert 'still stand (they were 132)' in reach
    assert "'an exit beside an order another client placed, for part of the position': Request(" in reach
    # The two that were closed are shown by no pin any more, and the three that are left of that file are.
    module = ast.parse(reach)
    (shown,) = [node.value for node in module.body if isinstance(node, ast.Assign)
                and [ast.unparse(target) for target in node.targets] == ['SHOWN']]
    assert [ast.unparse(key) for key in shown.keys] == ['FN_AL', 'FN_AN']
    (closed,) = [node.value for node in module.body if isinstance(node, ast.Assign)
                 and [ast.unparse(target) for target in node.targets] == ['CLOSED']]
    assert [ast.unparse(key) for key in closed.keys] == ['FN_AM', 'FN_AP']
    # ... and the two exits BUG-69 refuses are pinned still, strictly, as findings against it.
    pins = ast.parse((REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py').read_text())
    against = [node.name for node in pins.body if isinstance(node, ast.FunctionDef)
               and any('BUG-69, commit d6be2b3f' in ast.unparse(mark) and ast.unparse(mark).startswith('finding(')
                       for mark in node.decorator_list)]
    assert sorted(against) == [
        'test_fn_i_an_exit_asked_while_production_reconnects_to_run_its_setup_again_is_not_refused_for_good',
        'test_fn_v_a_close_asked_while_the_first_setup_is_owed_is_not_refused_for_good_as_an_open']
    # What section 11 says is not built is the rule the decision asks to be restated.
    says(11, '**A second client in the catalogue, and the specification\'s rule of whose an order is.**',
         'a `View` does not say which client placed an order')
    assert not any(field.name in ('client', 'client_id', 'placed_here') for field in dataclasses.fields(S.BrokerOrder))


def test_what_the_reviews_of_the_last_two_passes_found_is_said_and_what_it_names_is_in_the_tree():
    """Two adversarial reviews (2026-12-16) found what the accounts of the second and the third
    trunk had left out or said too widely. The document says each where the account was: the
    extent of the finding against D41 is against four brokers and has a cancelled stop in it;
    D57 and D36 carry FN-E to two more doors, which is a finding against them; "nothing that
    a rule names" was true of the catalogue only; the specification is behind decision 4 in
    two places; FN-AE is held to the approve path; and one row of the kill matrix was not as
    declared on the final trunk. What it names is held to the tree."""
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    worse = section(10).split('### Made worse by a merged unit')[1].split('### ')[0]
    third = section(10).split('### What the third trunk changed')[1].split('### ')[0]
    # The second review of the second pass: D41, a seventh and an eighth shape, a fourth broker.
    says(10, '**Two more shapes and a fourth broker: the three sweeps had no entry with attached legs and no '
             'cancel.**',
         '**the STOP IS CANCELLED** and named',
         'So what D41 changed is against FOUR of the nine brokers, in eight shapes, and TWO verdicts of the extent '
         'are of no finding\'s shape',
         '**The cancelled stop is worse for a protective order**')
    assert 'D41_AGAINST_A_STOP)' in reach and "D41_BEHIND_A_CANCEL_BROKER = 'cancel-late'" in reach
    # (Six rows of the table and the nominal world's; and, since unit W1, the three that are closed against
    # `position-late`, the nominal world's twin, and the entry of the sequences staged in the measured order;
    # and, since the unit's review, the entry and its own leg of the sequences with own fills that went
    # opposite ways.)
    assert reach.count("'approve.buy-100-lmt.stop > ") == 6 + 1 + 3 + 1 + 1 + 1
    # The review of the third pass: FN-E on two more doors, pinned strictly against the two units.
    says(10, '**D57, commit `3063fb2b`, and D36, commit `6cbfda59`**', '**against FN-E, on two more doors.**',
         '**re-places the stop the operator had asked to cancel**',
         '**The owner had not decided it when it was pinned, and has since**',
         '**And FN-AE\'s harm at the direct door (D57).**')
    assert "'direct': ('protect.stp > cancel.oldest > reject-next-201 > simple.sell-100-mkt', 'D57', '3063fb2b')" in reach
    assert "'approve': ('protect.stp > cancel.oldest > reject-next-201 > approve.sell-100-mkt', 'D36', '6cbfda59')" in reach
    assert 'marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=behind_answer_b(door))' in reach
    assert '@pytest.mark.xfail(strict=True, raises=AssertionError, reason=D57_AT_THE_DIRECT_DOOR)' in reach
    for test in re.findall(r'`(test_\w+)`', worse + third):
        assert f'def {test}(' in reach + (REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py').read_text() + (
            REPOSITORY / 'tests' / 'test_execution_model_soak.py').read_text() + (
            REPOSITORY / 'tests' / 'test_execution_model.py').read_text(), test
    # FN-AE is held to the approve path, in the register the gate judges with.
    explored_text = (REPOSITORY / 'tests' / 'execution_model' / 'explored.py').read_text()
    assert "and step.action.kind != 'simple'\n           and _its_one_order_was_rejected_by_the_broker(step)," in (
        explored_text)
    # What the account of the third trunk said too widely is said of the catalogue, and of what is outside it.
    says(10, 'None of them moved a verdict against a rule IN ANY SEQUENCE OF THE CATALOGUE',
         '**Made worse on it, IN THE CATALOGUE: nothing that a rule names; and one walk in which two pinned findings '
         'answer for more. OUTSIDE IT: FN-E on two more doors**',
         '**What a put-back brings back, where the catalogue does not look.**',
         '**In 450 a verdict stands on this trunk where nothing stood on the trunk of `fast-batch-17`, and in none '
         'the other way.**',
         '**The rule is NOT revised here**',
         '**But the shape of its 25th symbol was on record before D36, and that is a measurement**')
    put_back = [row for row in rows(third) if len(row) == 5 and row[0] != 'What']
    assert len(put_back) == 4 and all('`reject-next-201' in row[1] or 'reject-next-201 >' in row[1] for row in put_back)
    assert 'THE_SPECIFICATION_IS_BEHIND_DECISION_4 = {' in reach
    # (The specification itself is as it was: the rule that reads a put-back still takes only the order again.)
    spec = (REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py').read_text()
    assert 'and not more(abs(shares(w) - o.left)):' in spec and 'need -= shares(w)           # it serves the request' in spec
    says(2, '**The specification is behind the owner\'s decision 4 in two places, and the catalogue reaches '
            'neither.**')
    says(11, '**The rule that reads a put-back, restated to decision 4; and put-backs beyond the prompt broker.**',
         '**And a second verdict, and a fourth broker**',
         '**A direct order that contradicts itself (D79, decision 6), judged.**', '**What that hides for an EXIT**')
    # The kill matrix: P6 is declared without the world in which D60 refuses first, and pinned so.
    says(10, '**The whole matrix was then run on this trunk by the review of this pass, and ONE ROW WAS NOT AS '
             'DECLARED: P6**')
    wiring = (REPOSITORY / 'tests' / 'test_execution_kill_matrix_wiring.py').read_text()
    assert "'P6': (8, '5d537ce3')" in wiring
    p6 = seeds.SEEDS['P6']
    assert sum(len(expect.tests) for expect in p6.expect) == 8
    assert not [test for expect in p6.expect for test in expect.tests if 'quote-unset' in test]


def test_what_the_third_trunk_changed_is_said_and_what_it_names_is_in_the_tree():
    """The model was brought onto the final trunk, `fast-batch-26`. Of that the document says
    what the harness had to learn before a single opening was placed, what every record was
    taken again over and what was NOT compared, what was closed, what D07b repairs of the two
    exits BUG-69 refused and what it leaves, the one walk in which findings answer for more,
    and what the reach ledger came to when it was taken again there, in a pass of its own:
    how many branches, how many lines, and the reach that was lost. What it names is held
    to the tree."""
    third, units = section(10).split('### What the third trunk changed')[1].split(
        '### What the units of 2026-12-16 changed')
    units = units.split('### What unit W1 changed')[0]      # (the unit after them has a part of its own)
    assert '### ' not in third and '### ' not in units
    says(10, '**No rule of the specification changed.**',
         '**The harness had two things to learn, and until it had, every opening of the model was refused.**',
         'in a World a quote does not age, and no world has a quote that is old, delayed, frozen, halted or not '
         'typed.',
         '**Closed on it.**',
         '**The two exits BUG-69 refused for good: repaired within the life of a process, and pinned for the rest.**',
         '**Still pinned as the second trunk left them, and nothing on this trunk repairs any:**',
         '**Walk 43 of the soak\'s fixed seed** is the one place in any record where a finding answers for more than '
         'it did',
         '**The reach ledger was taken again on this trunk, in a pass of its own**',
         '**Reach was really lost, in two branches, by one unit**',
         '**What the model cannot say of these units.**')
    table = [row for row in rows(third) if len(row) == 3 and row[0] != 'Where']
    assert [row[0].split(':')[0].split(',')[0].split(' (')[0] for row in table] == [
        'the exploration', 'the exploration', 'the single-step product', 'the full product', 'the soak']
    assert 'NOT compared step by step this time' in table[3][1]
    # What the harness learned is in the harness: the gateway types a quote, and the World sets the fifth seam.
    harness = REPOSITORY / 'tests' / 'execution_model'
    assert 'IN.MARKET_DATA_TYPE, MarketDataType_pb2.MarketDataType(reqId=request.reqId, marketDataType=1)' in (
        harness / 'gateway.py').read_text()
    assert 'trader._quote_clock = _real_time.time' in (harness / 'world.py').read_text()
    # The figures of the first row are the record's: tier 2 is one sequence fewer, and FN-AD answers for one.
    tier_2 = catalogue.scenarios(2)
    assert sum(RECORD[scenario.name]['sequences'] for scenario in tier_2) == 15_940 and '15,940 sequences' in table[0][0]
    answered: Counter = Counter()
    for scenario in tier_2:
        answered.update(RECORD[scenario.name]['attributed'])
    assert answered['FN-AD'] == 1 and RECORD['slow-broker/nominal/long-100/ack-late/d3']['sequences'] == 276
    # What was closed is closed in the tree: no pin on FN-N's sequence or on FN-AO's, and the tests are there.
    pins = (REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py').read_text()
    assert "@closed('FN-N', 'D57 (BUG-05, commit 3063fb2b;" in pins and "@read_in_the_code(\n    'FN-N'" not in pins
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    reach_tree = ast.parse(reach)
    tests = {node.name: node for node in reach_tree.body if isinstance(node, ast.FunctionDef)}
    for name in ('test_finding_fn_ao_what_an_intent_is_journaled_as_does_not_hang_on_a_word_of_the_request',
                 'test_finding_fn_ao_a_flip_is_journaled_by_a_word_of_the_request_and_the_specification_has_no_word_'
                 'for_it'):
        assert not any('xfail' in ast.unparse(mark) for mark in tests[name].decorator_list), name
    exploration = (REPOSITORY / 'tests' / 'test_execution_model.py').read_text()
    for name in ('test_a_conversion_of_an_entry_asked_with_the_link_down_is_answered_with_a_refusal',
                 'test_an_exit_through_the_approve_path_that_the_broker_rejects_puts_the_stop_back_and_names_the_leg_'
                 'that_is_lost'):
        assert f'def {name}():' in exploration, name
    # The two pins against BUG-69 are still strict, and each says what D07b repairs and what it leaves.
    module = ast.parse(pins)
    against = {node.name: [ast.unparse(mark) for mark in node.decorator_list] for node in module.body
               if isinstance(node, ast.FunctionDef)
               and any('BUG-69, commit d6be2b3f' in ast.unparse(mark) for mark in node.decorator_list)}
    assert len(against) == 2 and all(
        mark.startswith('finding(') and 'Since D07b (commit b24be8c8)' in mark
        and 'after a restart of the process the refusal is replayed for good' in mark
        for marks in against.values() for mark in marks)
    assert pins.count('must(judge, again.report.ok and sent(again) == 40.0') == 2
    assert pins.count("'after a restart of the process the refusal of the close was not replayed')") == 2
    # ... and the pins against D41 and BUG-182 are as they were (the test of the second trunk holds their text).
    assert 'marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=D41_EXTENT)' in reach
    # The four seeds that were made again are rows of the matrix, pinned as they are now.
    wiring = (REPOSITORY / 'tests' / 'test_execution_kill_matrix_wiring.py').read_text()
    for row in ('D9a', 'S8', 'J3', 'N2'):
        assert row in seeds.SEEDS and f"'{row}': (" in wiring, row
    says(11, '**The reach ledger of the final trunk.**', '**A quote an opening is refused for.**')
    # What the section says the ledger came to on this trunk is what the ledger and its file say: the branches and
    # the reach, the lines that are this trunk's, what was carried, the probes, and the two branches that tier 2
    # took on the trunk before and takes no more - each with a line that says so, and the first with a request.
    ledger = json.loads((REPOSITORY / 'scripts' / 'execution_reach_baseline.json').read_text())
    assert (ledger['reached'], ledger['branches']) == LEDGER_NOW               # it was 583 of 1,104 then
    says(10, 'The ten placement functions have 1,104 branches, where they had 912, and tier 2 reaches 583 of them, '
             'where it reached 496',
         '153 lines were written for it from reading the code, and three carried lines that were untrue of this '
         'trunk were written again',
         '156 lines say in their signature that they are this trunk\'s, and 365 were carried',
         'Eleven more probes than there were (55)')
    held = [outcome for entry in ledger['functions'].values() for decision in entry['decisions']
            for outcome in (decision[name] for name in ('true', 'false', 'item', 'exhausted', 'caught', 'uncaught')
                            if name in decision)]
    lines = [outcome for outcome in held if not outcome['scenarios']]
    # (55 probes when that trunk's ledger was taken, as the section says. Two lines more carry one since
    # 2026-12-22: a protective trailing stop that states no trail became a symbol of the catalogue.)
    assert len(lines) == LEDGER_NOW[1] - LEDGER_NOW[0] and sum(1 for line in lines if 'probe' in line) == 57
    # (156 when that trunk's ledger was taken, as the section says: one of them was written again when the ledger
    # was taken with the units of 2026-12-16 on the tree, and says so in its signature.)
    assert sum(1 for line in lines if line['signed'].startswith('the ledger of the trunk of fast-batch-26')) == 155
    assert sum(1 for line in lines if line['signed'].startswith('the ledger with the units of 2026-12-16')) == 1
    assert 'THIRD_TRUNK_LINES = (18, 32, 57, 0, 48)' in reach and sum((18, 32, 57, 0, 48)) == 155
    assert 'UNITS_OF_2026_12_16_LINES = (0, 0, 1, 0, 0)' in reach
    lost = {(decision['test'], name): decision[name]
            for decision in ledger['functions']['Trader._place_expressive_order']['decisions']
            for name in ('true', 'false')
            if 'REACH LOST ON THE TRUNK OF fast-batch-26' in decision.get(name, {}).get('why', '')}
    assert sorted(lost) == [('converted is not None', 'false'), ('leg_errors', 'true')]
    assert all('84efe2c3' in line['why'] and not line['scenarios'] for line in lost.values())
    assert sum(1 for line in lines if 'REACH LOST' in line['why']) == 2
    assert "'an opening entry at the market whose stop the market is already through': Request(" in reach
    assert "_LEGS_REFUSED_BY_THE_QUOTE = T + '_place_expressive_order :: if leg_errors #1 -> true'" in reach
    # (Nobody answers for that verdict: FN-AE, whose harm it is, is held to the approve path.)
    assert "'protect.stp > reject-next-201 > simple.sell-150-mkt': (\n        (None, 'I12/unplaced SIMX" in reach
    # (And FN-I answers for the one verdict of the probe that was put on a line afterwards: the close refused
    # right after a restart, while production reconnects to run its setup again.)
    assert ("'restart > simple.sell-40-mkt > long-wait > simple.buy-40-mkt > retry': (\n"
            "        ('FN-I', 'I3/final SIMX") in reach
    says(10, 'The eleventh was put on a line afterwards', 'a pinned finding answers for it: FN-I\'s')


def test_what_the_units_of_2026_12_16_changed_is_said_and_what_it_names_is_in_the_tree():
    """The model was brought onto the tree with three of the four units that build the owner's
    answers of 2026-12-16 (W4, W2, W3). Of that the document says that no rule and no record
    changed, both digests of the gate, what is closed (what the caller is told of a stop
    that is restored although its cancellation had been asked for) and what stands (the
    rule that reads a put-back, behind answer B: three strict pins whose reasons say so),
    what the kill matrix was run over, and what the reach ledger came to: no decision more
    or fewer, and one carried line written again. And that it was brought onto them twice:
    as they were built, and in a last pass after their reviews had added six commits of
    production code, one statement of which is inside a placement function. What it names
    is held to the tree."""
    units = section(10).split('### What the units of 2026-12-16 changed')[1].split('### What unit W1 changed')[0]
    assert '### ' not in units
    says(10, '**The model was brought onto these three units twice that day, and every figure of this part is '
             'the final tree\'s unless it says otherwise.**',
         '**One statement of that is inside one of the ten placement functions**',
         '**And the ledger was taken a second time that day, on the final tree, by `record` again.**',
         '**No rule of the specification changed, and none had to.**',
         '**No judged step differs from the published tree\'s, in any record that was played, and no record was '
         'taken again.**',
         '**Both digests of the gate are the published tree\'s.**',
         '**Closed on it: what the caller is told, which was one of the two things pinned against D57 and D36.**',
         '**Re-worded, and still pinned: the rule.**',
         '**Made worse on it: nothing that the model can see.**',
         '**The kill matrix.**',
         '**The reach ledger was taken again, and no decision came or went.**',
         '**One carried line was untrue of this tree and was written again**',
         '**What the model cannot say of these units.**', '**W1 was not on that tree.**')
    table = [row for row in rows(units) if len(row) == 4 and row[0] != 'Unit']
    assert [row[0].split(' ')[0] for row in table] == ['W4', 'W2', 'W3']
    assert [row[1][:4] for row in table] == ['D: "', 'B: "', 'C: "']
    # Both digests of the gate are quoted whole, and no figure was left to be filled in.
    assert len(set(re.findall(r'`([0-9a-f]{64})`', units))) >= 2 and '@@' not in TEXT
    says(4, '**The seventeenth was the run of the model as it stood on the published tree**',
         '**The sixteenth was the run with those three units as they were built**')
    # (The run of the model as it stands is the twenty-first, with the unit's bound at three seconds: the end of
    # the part of section 10 on unit W1.)
    says(4, '**The twenty-first is the run of the model as it stands**',
         '**The twentieth was the run of the model with the unit\'s bound at two seconds**',
         '**The nineteenth was the run on the final tree of unit W1, before the review of the model\'s '
         'adaptation**',
         '**The eighteenth was the run with unit W1 on the tree as it was revised, before its review**')
    # The six commits of the units' reviews are named. (The two ids the first account of this part quoted for
    # the tree it ran on are not commits of this history, and are not quoted.)
    for commit in ('a3d5327c', '20f20079', 'd94a5298', '9d6ecd86', '028a614f', '47266136'):
        assert f'`{commit}`' in units, commit
    assert 'bbaed518' not in TEXT and '44d00ad3' not in TEXT
    # The units' own differentials, which the section sends the reader to, are files of the tree.
    for name in ('tests/test_pulse_counts_blocking_reservations_exit_differential.py',
                 'tests/test_put_back_words_exits_unchanged.py',
                 'tests/test_guarded_self_checks_exit_differential.py',
                 'tests/test_self_checks_guarded_and_counted.py'):
        assert f'`{name}`' in units and (REPOSITORY / name).is_file(), name
    # What is closed is an ordinary test, on three doors, to the sentence production says.
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    tests = {node.name: node for node in ast.parse(reach).body if isinstance(node, ast.FunctionDef)}
    told = tests['test_the_reply_of_a_request_that_brings_back_a_stop_whose_cancellation_had_been_asked_for_says_so']
    assert not any('xfail' in ast.unparse(mark) for mark in told.decorator_list)
    assert "'protect': 'protect.stp > cancel.oldest > reject-next-201 > protect.trail'}" in reach
    sentence = ('whose cancellation had been asked for and not yet confirmed when this placement displaced it: '
                'cancel order')
    assert sentence in flat(units) and "r'whose cancellation had been asked for and not yet confirmed when this " \
        "placement displaced it: cancel order '" in reach
    executioner = (REPOSITORY / 'trader' / 'trading' / 'executioner.py').read_text()
    assert 'whose cancellation had been asked for and not ' in executioner
    # What stands is three strict pins, and each reason names the answer and the unit and says the rule is as it was.
    assert 'marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=behind_answer_b(door))' in reach
    reason = ast.unparse(tests['behind_answer_b'])
    assert 'answer B' in reason and 'W2 (commit 08f42216)' in reason and 'not revised here' in reason
    pins = ast.parse((REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py').read_text())
    (fn_e,) = [ast.unparse(mark) for node in pins.body
               if isinstance(node, ast.FunctionDef) and node.name.startswith('test_fn_e_')
               for mark in node.decorator_list]
    assert fn_e.startswith("finding('FN-E'") and 'answer B' in fn_e and 'W2 (commit 08f42216)' in fn_e
    assert 'not revised here' in fn_e
    spec = (REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py').read_text()
    assert '(``displaced`` never holds an order whose cancellation the' in spec
    says(2, '**And it is behind his answer B of 2026-12-16 in the same rule**')
    says(11, 'is answered (2026-12-16, answer B: it is restored, and the reply says so; built by W2)')
    # The rows of the kill matrix it names are rows.
    kill = units.split('**The kill matrix.**')[1].split('**The reach ledger was taken again')[0]
    named = re.findall(r'\b(?:D|J|JS|S|R|P|N)\d+[a-z]?\b', kill)
    assert set(named) == {'S8', 'J3', 'R1', 'P10', 'D1b', 'D7', 'D9a', 'J1', 'JS10', 'S3',     # with the units as built
                          'JS8', 'D6', 'JS11', 'P9', 'JS2'}                                   # more, on the final tree
    assert all(row in seeds.SEEDS for row in named), named
    # The ledger: the same branches and the same reach; one line is this pass's, and it is the clause the
    # section names. The guard a self-check is asked through is no function of the ten.
    ledger = json.loads((REPOSITORY / 'scripts' / 'execution_reach_baseline.json').read_text())
    assert (ledger['reached'], ledger['branches']) == LEDGER_NOW               # it was 583 of 1,104 then
    own = [(function, decision['kind'], decision['test'], decision['nth'], name, decision[name]['why'])
           for function, entry in ledger['functions'].items() for decision in entry['decisions']
           for name in ('true', 'false', 'item', 'exhausted', 'caught', 'uncaught')
           if name in decision and not decision[name]['scenarios']
           and decision[name]['signed'].startswith('the ledger with the units of 2026-12-16')]
    assert [each[:5] for each in own] == [('Trader._place_order_simple', 'except', 'Exception', 3, 'caught')]
    assert 'Trader._asked_guarded' in own[0][5] and 'Rests on reading alone' in own[0][5]
    assert '`Trader._place_order_simple :: except Exception #3 -> caught`' in units
    assert "GUARDED_SINCE_W3 = 'Trader._place_order_simple :: except Exception #3 -> caught'" in reach
    script = (REPOSITORY / 'scripts' / 'execution_reach.py').read_text()
    runtime = (REPOSITORY / 'trader' / 'trading' / 'trading_runtime.py').read_text()
    assert '_asked_guarded' not in script and '    def _asked_guarded(self, where: str, checked' in runtime
    # The one statement the reviews' commits put into a placement function is the last thing that function does
    # before it answers; the helper it calls is no function of the ten, and the function has the 23 lines the
    # part says were read against it.
    assert ('        self._note_releases_held_unrecorded(account, detail)\n        return total\n' in runtime
            and runtime.count('self._note_releases_held_unrecorded(') == 1)
    assert '_note_releases_held_unrecorded' not in script
    assert 'Trader.unobserved_reduction_quantity' in ledger['functions']
    noted = ledger['functions']['Trader.unobserved_reduction_quantity']
    assert (noted['reached'], noted['branches']) == (31, 54) and 'The 23 lines of that function' in flat(units)


def test_what_unit_w1_changed_is_said_and_what_it_names_is_in_the_tree():
    """The model was brought onto unit W1 as it was revised to the owner's answers of 2026-12-18
    (before the order lock an order waits for the broker's position picture: for at most two
    seconds then, and for at most three since the owner's decision of 2026-12-19, onto which
    the model was brought that day), in a pass of its own. Of that the document says what closed and against which
    broker, what the revision closed that was pinned against the first build, what is pinned
    for what remains, what the unit does against the order of messages the paper gateway
    was measured to send, how many judged steps differ from the published tree's and of
    which kinds, both digests of the gate, what is worse and which answer covers it - and
    what the unit's review changed, set in front of the model by a last pass on the final
    tree: the rule of the first state (own fills that went opposite ways), the restart
    baseline, the ledger taken again and the gate run again. What it names is held to the
    tree and to the records."""
    part = section(10).split('### What unit W1 changed')[1]
    assert '### ' not in part
    says(10, '**Before the account order lock an order waits, for at most three seconds, in the three states in which '
             'the trader knows that its position picture is behind or incomplete, and is then judged afresh, as '
             'every order is.**',
         '**The reviews then added six commits, three of them to production code, and the model was brought onto '
         'the final tree in a last pass the same day: every figure of this part is the final tree\'s unless it '
         'says otherwise**',
         '**What the unit\'s review changed, in front of the model.**',
         '**the position report is behind exactly while the size the broker last told is not the size the own '
         'fills seen explain and the latest own fill was counted less than three seconds ago**',
         '**The two `I2/now` are answered by no pinned finding, on either tree**',
         '**The simulated gateway cannot show the difference**',
         '**No rule of the specification changed, no predicate, and no seed.**',
         '**28 outcomes of the model\'s own tests changed on the unit.**',
         '**Closed on it, where the position report arrives inside the wait**',
         '**Still pinned, for what remains: the report that does not arrive inside the bound**',
         '**The bound runs from the fill, not from the asking**',
         '**FN-AB and FN-B are not the unit\'s, and their pins did not move**',
         '**Closed by the revision: a report that is one fill behind does not end the wait.**',
         '**Closed by the revision: after a restart an order\'s history is no fill seen now.**',
         '**The gateway\'s measured message order, in front of the unit.**',
         '**Every one is an ordinary test: there is no pin against the unit.**',
         '**Staged again, because they were built on a stale exit.**',
         '**What every record was taken again over was read, judged step by judged step.**',
         '**No sequence sends an exit more than three seconds later than it did**',
         '**The soak\'s record of the fixed seed was taken again too, and its walks read.**',
         '**no request of any walk waits outside the three states**',
         '**Made worse on it, and which of the owner\'s answers covers each.**',
         '**The kill matrix.**',
         '**The reach ledger was taken again on the final tree, and no decision came or went.**',
         '**What the model cannot say of the unit.**')
    assert [row[0][:3] for row in rows(part) if len(row) == 3 and row[0][:1] == '('] == ['(a)', '(b)', '(c)']
    # The commits the part quotes are the three production commits of the unit's review, the first and the last
    # of its six, the unit as it stood before them, and the commit the gate ran on (and, since the
    # twentieth run, the fixture of tests/conftest.py and the commit that run was of): commits of this history,
    # wherever its history is there to be asked (a copy of the tree has none). Its bound and its kernel are
    # production's.
    quoted = sorted(set(re.findall(r'`([0-9a-f]{7,12})`', part)))
    # (... and, since the bound of three seconds, the tree with the unit at two seconds as it was published and the
    # commit the gate ran on with the bound at three.)
    assert quoted == sorted({'03134fae', '8bedf8f9', '0860d1a2', 'd4e96c44', 'b90df3f9', '092b83e2',
                             '959a4e11', 'f9432bed', '44a61721', '46e531cc'}) and '@@' not in TEXT
    known = [commit for commit in quoted if subprocess.run(
        ['git', '-C', str(REPOSITORY), 'cat-file', '-t', commit], capture_output=True, text=True,
        timeout=60).stdout.strip() == 'commit']
    assert known in ([], quoted), f'the history knows some of these commits and not {sorted(set(quoted) - set(known))}'
    runtime = (REPOSITORY / 'trader' / 'trading' / 'trading_runtime.py').read_text()
    assert '    POSITION_PICTURE_WAIT_S = 3.0\n' in runtime
    from execution_model import gateway
    from execution_model.runtime import WORLD_MODULES
    from execution_model.world import World
    assert 'trader.trading.position_picture' in WORLD_MODULES and World.GAP == 0.05
    kernel = (REPOSITORY / 'trader' / 'trading' / 'position_picture.py').read_text()
    assert sorted(re.findall(r'^(?:import|from) (\S+)', kernel, re.MULTILINE)) == ['__future__', 'deal', 'math', 'typing']
    # The broker of the measured order: none of the catalogue's nine, with the times the document gives.
    assert gateway.POSITION_MEASURED.name not in gateway.DISPOSITIONS and len(gateway.DISPOSITIONS) == 9
    assert (gateway.OLD_SIZE_AGAIN, gateway.TRUE_SIZE_AFTER, gateway.AHEAD, gateway.NEW_SIZE_AGAIN) == (
        0.016, 1.45, 0.01, 0.012)
    says(10, 'the old size again 0.016 s after an opening fill\'s report and the true size 1.45 s after it; for any '
             'other fill the new size, the fill\'s report 0.01 s later, and the new size again 0.012 s after that')
    says(11, '**A family against the broker of the measured message order.**',
         '**The position picture\'s other two states.**')
    assert not [scenario.name for scenario in catalogue.scenarios(3) if scenario.disposition.measured]
    # What the record came to: three scenarios differ, FN-A answers for nothing where the report is half a second
    # late and for 515 where it is held, and tier 2 puts 34,416 frames on the wire.
    late, held, given = ('lag/nominal/long-100/position-late/d3', 'lag/nominal/long-100/position-held/d3',
                         'every-class.fill-unreported/nominal/long-100/position-held/d2')
    for name in (late, held, given):
        assert f'`{name}`' in part, name
    assert [RECORD[name]['sequences'] for name in (late, held, given)] == [246, 161, 455]
    total = sum(RECORD[scenario.name]['sequences'] for scenario in catalogue.scenarios(3))
    assert total == 27_897 and total - 246 - 161 - 455 == 27_035 and len(catalogue.scenarios(3)) == 152
    says(10, '| 149 of the 152 | 27,035 | Nothing: the record there was, to the digest |',
         'That is 2,759 judged steps in 511 sequences: 2,718 differ in the clock alone, 15 in the clock and the '
         'reported position, and 26',
         'Of the 511 requests that wait, 28 wait 0.45 to 0.55 s and 483 waited 1.95 s then, and wait 2.95 s since '
         'the bound is three seconds.')
    assert 28 + 28 + 455 == 511 == 28 + 483 and 15 + 56 + 2_647 == 2_718 and 56 + 56 + 2_647 == 2_759
    assert RECORD[late]['attributed'] == {} and RECORD[late]['orders'] == 493
    fn_a = {scenario.name: RECORD[scenario.name]['attributed'].get('FN-A', 0) for scenario in catalogue.scenarios(2)}
    assert {name: count for name, count in fn_a.items() if count} == {held: 19, given: 496}
    assert sum(RECORD[scenario.name]['orders'] for scenario in catalogue.scenarios(2)) == 34_416
    says(10, 'in tier 2 it answers for 515 where it answered for 534',
         'Three order frames more reach the broker in the whole of tier 2 (34,416)')
    # The soak's record: its totals are the file's, and the account of the walks is at its foot.
    soak = (REPOSITORY / 'tests' / 'test_execution_model_soak.py').read_text()
    assert "'answered': {'FN-A': 27, " in soak and "'FN-I': 96, " in soak and "'counts': {'orders': 757, " in soak
    assert 'AND THE FOURTH TIME, WALK BY WALK (2026-12-18' in soak and 'walk 30    lag/exec-late. The clock, and' in soak
    says(10, 'Seven of the 80 walks are not the published tree\'s lines, six of them in the clock alone',
         'The soak\'s file at tier 3, which plays every walk against the record: 171 passed, 9 failed as pinned.')
    # What is closed is ordinary tests; what remains is strict xfails on the rows of the broker that holds its
    # position report; and the rows of the execution report and the acknowledgement are the strict xfails they were.
    reach = (REPOSITORY / 'tests' / 'test_execution_reach.py').read_text()
    bench = (REPOSITORY / 'tests' / 'test_execution_model_gateway.py').read_text()
    for test in re.findall(r'`(test_\w+)`', part):
        assert f'def {test}(' in reach + soak, test
    assert 'def test_the_messages_of_a_fill_come_in_the_order_the_paper_gateway_was_measured_to_send_them(' in bench
    tests = {node.name: node for node in ast.parse(reach).body if isinstance(node, ast.FunctionDef)}
    for name, reason in (
            ('test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_asked_for',
             'D41_WORSE'),
            ('test_finding_a_direct_exit_of_150_with_200_held_goes_out_whole_where_a_proposal_is_asked_for',
             'D41_WORSE_FOR_AN_EXIT')):
        (mark,) = [ast.unparse(each) for each in tests[name].decorator_list]
        assert mark.count('pytest.param(') == 2 and "id='position-late')" in mark, name
        assert (f"id='position-held', marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason={reason}))"
                in mark), name
    for name, closed, reason in (
            ('test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more',
             'W1_THE_REPORT_LANDS', 'D41_EXTENT'),
            ('test_finding_where_no_quote_is_to_be_had_a_direct_exit_that_fits_beside_a_stop_leaves_the_stop',
             'W1_THE_STOP_IS_LEFT', 'D41_AGAINST_A_STOP')):
        (mark,) = [ast.unparse(each) for each in tests[name].decorator_list]
        assert f'for number, sequence in enumerate({closed})]' in mark, name
        assert mark.count('xfail(') == 1 and f'reason={reason})' in mark, name
    strict = tests['test_finding_an_exit_asked_after_two_fills_whose_reports_do_not_come_is_held_to_what_the_fills_left']
    assert [ast.unparse(each) for each in strict.decorator_list] == [
        'pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_TWO_FILLS_AND_NO_REPORT)']
    # What the unit's review changed: the sequences with own fills that went opposite ways are ordinary tests
    # where a report lands or nothing is behind, and what remains where neither report comes is a strict xfail
    # on the four rows that say a verdict.
    opposite = {name: [ast.unparse(each) for each in node.decorator_list] for name, node in tests.items()
                if 'opposite_ways' in name}
    assert sorted(opposite) == [
        'test_after_two_own_fills_that_went_opposite_ways_in_the_measured_order_and_against_a_prompt_broker_nothing_waits',
        'test_finding_an_order_asked_after_two_fills_that_went_opposite_ways_is_held_to_what_the_fills_left',
        'test_the_report_of_one_of_two_own_fills_that_went_opposite_ways_does_not_end_the_wait',
        'test_where_neither_report_of_two_fills_that_went_opposite_ways_comes_the_order_is_what_it_was_after_the_bound']
    for name, marks in opposite.items():
        pinned = [mark for mark in marks if 'xfail' in mark]
        assert pinned == (['pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_OPPOSITE_WAYS_AND_NO_REPORT)']
                          if name.startswith('test_finding_') else []), name
    held_rows = ast.literal_eval(ast.unparse(next(
        node.value for node in ast.parse(reach).body if isinstance(node, ast.Assign)
        and ast.unparse(node.targets[0]) == 'W1_OPPOSITE_WAYS_HELD')).replace(
            'W1_AN_ENTRY_AND_ITS_LEG', "'entry'").replace('W1_A_BUY_AND_PART_OF_A_RESTING_EXIT', "'buy'"))
    assert [(row[0], row[4], row[5]) for row in held_rows] == [
        ('entry', ('I2/now', 'I2/now'), []), ('entry', ('I2/now', 'I2/now'), []), ('entry', ('I3/final',), ['FN-A']),
        ('buy', (), []), ('buy', ('I3/final',), ['FN-A']), ('buy', (), [])]
    says(10, 'six rows.)', 'four strict xfails', 'eight rows', 'two rows:')
    # No test of the staged sequences, of the one-fill-behind report where it lands, or of the restart is pinned.
    for name in tests:
        if 'measured_order' in name or 'restart' in name or name.startswith('test_a_position_report_that_is_one_fill'):
            assert not any('xfail' in ast.unparse(mark) for mark in tests[name].decorator_list), name
    constants = {ast.unparse(node.targets[0]): node.value for node in ast.parse(reach).body
                 if isinstance(node, ast.Assign) and len(node.targets) == 1}
    assert [ast.literal_eval(constants[name]) for name in ('W1_BOUND', 'W1_ARRIVES', 'W1_HELD_WAIT',
                                                           'W1_TRUE_SIZE_COMES')] == [3.0, 0.05, 2.95, 1.4]
    for reason in ('D41_WORSE', 'D41_WORSE_FOR_AN_EXIT', 'D41_EXTENT', 'D41_AGAINST_A_STOP', 'W1_TWO_FILLS_AND_NO_REPORT',
                   'W1_OPPOSITE_WAYS_AND_NO_REPORT'):
        text = ast.literal_eval(constants[reason])
        assert 'answer A of 2026-12-16' in text and 'answers of 2026-12-18' in text and 'position-held' in text, reason
        assert not re.search(r'\b[0-9a-f]{8}\b(?<!c7c5c6b8)', text), reason        # no commit of the unit is quoted
    # The tables of what remains are of the broker that holds its position report, and of the two the unit does
    # not cover.
    extent, stop = (ast.literal_eval(constants[name]) for name in (
        'D41_WHERE_NO_QUOTE_IS_TO_BE_HAD', 'D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED'))
    assert [broker for broker, _sequence in extent] == ['position-held'] * 4 + ['exec-late', 'ack-late', 'ack-late']
    assert sorted({broker for broker, _sequence in stop}) == ['exec-late', 'position-held']
    # The gate: two digests, each a SHA-256, and the first is the digest of the whole runs on the published tree.
    digests = re.findall(r'`([0-9a-f]{64})`', part)
    assert len(digests) == 2 and len(set(digests)) == 2
    published = re.findall(r'`([0-9a-f]{64})`', section(10).split('### What the units of 2026-12-16 changed')[1]
                           .split('### What unit W1 changed')[0])
    assert digests[0] == published[0] and digests[1] != published[1]
    # The last pass, on the final tree. The ledger was taken again: the file is of that measurement, and its
    # reach digest is the one the reach file pins. The gate was run again on the commit the part names, and its
    # digests are the two above (no third is quoted). The kill matrix and the default tier are said as they ended.
    ledger = json.loads((REPOSITORY / 'scripts' / 'execution_reach_baseline.json').read_text())
    assert (ledger['reached'], ledger['branches']) == LEDGER_NOW               # it was 583 of 1,104 then
    assert (ledger['measured']['scenarios'], ledger['measured']['sequences']) == (121, 15_940)
    assert "REACH_WITH_W1 = '410d74e47084b6acce3b5843b101b09574139ea80924899216b14b625a37ee7f'" in reach
    says(10, '**583 of 1,104 branches are reached, function for function what was on record, and each of the other '
             '521 has its signed line: every one was carried by identity to the branch it was written for, none '
             'was written, and no branch crossed between reached and not reached.**',
         '**the number of scenarios that 66 branches run in, which is one scenario\'s doing**',
         '64 branches run in one scenario more and two in one fewer',
         'It takes 43 more branches of `Trader._place_expressive_order` there, 14 of the flip\'s split',
         '(`410d74e4...ee7f`, where the published tree\'s is `d260b84a...5bf8`)',
         '`static` and `probes` hold on the new ledger (55 probes, each takes its branch), and the four tests pass.',
         '**And the gate is GREEN on the final tree, to both digests.**',
         'on `092b83e2` with nothing uncommitted',
         'Both of its digests are the eighteenth\'s, the two above',
         '**Nine rows and the control were judged, in one run of the matrix that ended',
         'What holds the exits of the unit beyond that is its own differential against the published tree (252 '
         'cells: nine exits in each of 28 pictures), which is not the model\'s.',
         'It was 243 cells in 27 pictures when the model\'s last pass on the unit ended.',
         'No sequence of the model stages that picture')
    says(4, '| the nineteenth, the same unit with the six commits that its review added and the reach ledger taken '
            'again (668 tests; on a machine that the unit\'s independent confirmation was using) |',
         '**Both of its digests are the eighteenth\'s**',
         '**With unit W1 on the tree `check` was not run.**',
         '2,532 tests, 2,440 passed and 92 failed as they are pinned to, none red. The twenty-six more are the '
         'reach ledger\'s file\'s (340 passed, 26 pinned)')
    differential = (REPOSITORY / 'tests' / 'test_position_picture_exit_differential.py').read_text()
    cells = {ast.unparse(node.targets[0]): len(node.value.keys) for node in ast.parse(differential).body
             if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) in ('EXITS', 'PICTURES')}
    # (27 pictures until the one that was added after the model's last pass on the unit: the wait that ends by
    # its bound one fill behind. The model stages no sequence of it.)
    assert cells == {'EXITS': 9, 'PICTURES': 28} and 9 * 28 == 252 and 9 * 27 == 243
    assert "'entry-and-its-leg-both-never'" in differential and '`entry-and-its-leg-both-never`' in part
    # The gate on the head that has the fixture of tests/conftest.py (the unit's per-order notes are opened before
    # every test, as a request's handler opens them): the twentieth run, GREEN to the same two digests, on the
    # commit the part names, two commits before the one that records it; and the default tier as it ended there.
    conftest = (REPOSITORY / 'tests' / 'conftest.py').read_text()
    assert 'def _an_orders_position_picture_notes_start_clean():' in conftest
    assert 'trading_runtime.position_picture_wait_begins()' in conftest
    says(10, '**And GREEN on the head that has the test fixture, to both digests.**',
         'on `f9432bed` with nothing uncommitted', 'Both of its digests are the two above')
    says(4, '| the twentieth, the same tree with the fixture of `tests/conftest.py` that opens the unit\'s per-order '
            'notes before every test, and with what the review of the model\'s adaptation asked for (668 tests;',
         '**Both of its digests are the eighteenth\'s and the nineteenth\'s**',
         'Two commits follow the one it ran on',
         '2,548 tests, 2,456 passed and 92 failed as they are pinned to, none red. The sixteen more are the reach '
         'ledger\'s file\'s (356 passed, 26 pinned)')
    assert 2_532 + 16 == 2_548 and 340 + 16 == 356 and 2_456 + 92 == 2_548
    # What the review of the adaptation asked for (2026-12-18). The account of the ledger counts what the two
    # ledger files give (66 branches: 64 in one scenario more, of four functions, and two in one fewer); the same
    # is said over the pin of the reach digest. The published ledger is not a file of this tree, so the figures
    # are held to each other and to the file's comment, and not counted again here.
    assert 43 + 14 + 5 + 2 == 64 and 64 + 2 == 66 and 8 + 2 * 3 == 14
    assert 'sixty branches' not in flat(part) and '58 branches' not in flat(part)
    over_the_pin = flat(reach.split("REACH_WITH_W1 = '410d74e4")[0].rsplit('WITH UNIT W1 ON THE TREE', 1)[1].replace('#', ' '))
    assert ('66 branches run in another NUMBER of scenarios' in over_the_pin
            and '64 branches that the scenario did not take it takes now (43 of `Trader._place_expressive_order`, 14 '
                'of the flip\'s split, 5 of `Trader._run_order_intent`, 2 of `Trader._place_standalone_order`)'
            in over_the_pin)
    # The third state, where the positions of a connection stay unread: said in the table of the states and among
    # what is worse, and held by four ordinary rows in the world whose positions request goes unanswered.
    says(10, '**An exit and a protective order asked in the state are judged the whole bound later than on the '
             'published tree, and are then what they were, and each order after them waits the bound again**',
         '**An exit and a protective order asked on a connection whose positions stay unread are delayed by the '
         'whole bound, and so is each order after them.**',
         '**Three more of the same rules, named by the review of the adaptation.**',
         '**"No verdict is new" is of those sweeps, which start from flat and from a long: from a short, one is.**')
    unread = ast.literal_eval(constants['W1_UNREAD_AND_ASKED'])
    assert ast.literal_eval(constants['W1_POSITIONS_STAY_UNREAD']) == 'positions-unanswered' in catalogue.ENVIRONMENTS
    assert [(sequence, [published for _frames, _told, published in calls], list(said) != [])
            for sequence, calls, said, _answering in unread] == [
        ('drop > long-wait > simple.sell-100-mkt', [0.0], False), ('drop > long-wait > protect.stp', [0.0], False),
        ('drop > long-wait > simple.sell-100-mkt > simple.sell-40-mkt', [0.0, 0.05], False),
        ('restart > long-wait > simple.sell-100-mkt', [0.1], True)]
    says(10, '3.0 s after they are asked where the published tree placed them at once',
         'waits its own 3.0 s (3.05 s where 0.05 s', 'after 3.1 s where 0.1 s', 'four ordinary rows')
    same = ast.literal_eval(constants['W1_SAME_RULES'])
    assert len(same) == 6 and [row[4] for row in same] == ['', '', '', 'the order', 'its two legs', 'its two legs']
    says(10, 'six sequences against the two brokers')
    for name in ('test_where_the_positions_of_a_connection_stay_unread_an_exit_and_a_protective_order_are_later_by_'
                 'the_whole_bound',
                 'test_three_more_requests_that_are_judged_on_the_true_position_are_what_a_prompt_broker_makes_of_them'):
        assert f'`{name}`' in part and not any('xfail' in ast.unparse(mark) for mark in tests[name].decorator_list), name
    # No sentence stands in quotation marks as the owner's that his answers do not hold. The one that did (of the
    # order that is read as going through zero where no quote is to be had) is withdrawn, and the item rests on
    # words he did say; every answer the part quotes is in the record of his answers, to the letter (his answer
    # on the direct door's deadline, of 2026-12-19, is held to it where the deadline is held, below).
    says(10, '**No sentence of the owner\'s names this clock, and it is none of the three examples that his third '
             'question listed.**')
    assert 'as he was asked it' not in flat(part) and 'the quote read before the lock included' not in flat(part)
    record = flat((REPOSITORY / 'docs' / 'REMEDIATION_2026-12.md').read_text())
    for answer in ('"Wait 2 s, then as today"', '"Compare with expected size"', '"Yes, judge on the truth"',
                   '"Accept it"', '"Yes, it follows"', 'is then judged afresh',
                   'waits up to 2 seconds for the position report, the row\'s size or the first positions read',
                   'a fill typed into TWS on the same instrument in the same moment costs one full 2 s wait',
                   'an order on an instrument that has just filled can be delayed by up to 2 s',
                   'one wait per connection'):
        assert answer.strip('"') in flat(part) and answer in record, answer
    # (... and so is the one sentence of answer A that the reach ledger's file quotes.)
    said_in_the_file = 'Where the picture has not arrived in 2 s the behaviour is the one before, and stays pinned'
    assert said_in_the_file in record and said_in_the_file in flat(reach.replace('#', ' '))
    assert 'just filled can be delayed' in flat(part) and 'that just filled can be delayed' not in flat(part)
    # THE BOUND OF THREE SECONDS (the owner's decision of 2026-12-19). The part says that the bound was raised and
    # keeps answer A in its words; the thirteen lags it gives are the unit's own table; what the records were
    # taken again over is said to the count, and is what the files hold; the gate's run names its commit and
    # quotes no third digest. His decision is quoted as it was given, "whatever you recommend", with the question
    # it answers, and both are in the record of his answers, to the letter (the question in the entry of unit
    # W1b, the answer there and in the table of the answers of 2026-12-19). One sentence beside them is not the
    # owner's and is held to the part alone: what he had been told with the recommendation ("that changes the
    # figure you accepted, so it is yours to decide").
    for answer in ('"Raise the W1 bound from 2 s to 3 s?"', '"whatever you recommend"'):
        assert answer in flat(part) and answer in record, answer
    says(10, '**The bound is three seconds since 2026-12-19; it was two, the figure of the answer, in every pass '
             'of 2026-12-18.**',
         '**Every clock below that IS the bound is the tree\'s as it stands, played on it**',
         '**The bound of three seconds.**',
         'Asked "Raise the W1 bound from 2 s to 3 s?", with the recommendation to do so, the owner answered '
         '"whatever you recommend".',
         'His answer A keeps its words ("Wait 2 s, then as today"); the figure in it is what was raised.',
         '**no rule of the specification, no predicate, no symbol, no seed and no broker of the gateway was '
         'changed to bring the model onto it.**',
         '2,548 tests, 2,430 passed, 92 failed as they are pinned to, and 26 RED',
         '**150 are their record, to the digest**', '**and two differ, in their digests alone**',
         '**That is 2,703 judged steps in 483 sequences, and every one of them differs in the instant it was '
         'judged at and in nothing else: by exactly one second.**',
         '**And one waits that did not wait**',
         '**In walk 78 one thing does that is no clock, and it is the harness\'s doing**',
         'seven ordinary rows', '*Made worse by the third second, and what covers each.*',
         '*The gate, with the bound at three seconds: GREEN, to both digests.*',
         'on `46e531cc` with nothing uncommitted',
         '*The kill matrix, with the bound at three seconds.*', '*The reach ledger.*',
         '*What the model cannot say of the third second.*')
    assert '`Trader.POSITION_PICTURE_WAIT_S` is 3.0' in flat(part)
    kernel_test = ast.parse((REPOSITORY / 'tests' / 'test_position_picture_kernel.py').read_text())
    (lags,) = [ast.literal_eval(node.value) for node in kernel_test.body if isinstance(node, ast.Assign)
               and ast.unparse(node.targets[0]) == 'FIRST_FILL_REPORT_LAGS']
    assert len(lags) == 13 and (min(lags), max(lags)) == (0.907, 1.947) and sum(2.0 - lag < 0.1 for lag in lags) == 4
    in_words = ', '.join(f'{lag:.3f}' for lag in lags[:-1]) + f' and {lags[-1]:.3f} s'
    assert in_words in flat(part) and in_words in flat((REPOSITORY / 'tests' / 'execution_model' / 'UNVERIFIED.md')
                                                         .read_text())
    # The two scenarios whose digests were taken again are the two against the broker that holds its position
    # report, and the counts of what differs add up: 28 and 455 sequences, 56 and 2,647 judged steps, 17, 4 and 7
    # requests of the first by what they take.
    says(10, '| `lag/nominal/long-100/position-held/d3` | 28 of 161 | 56 of 1,136 |',
         '| `every-class.fill-unreported/nominal/long-100/position-held/d2` | all 455 | 2,647 of 4,922 |',
         '7,652 of them at a later instant')
    assert 28 + 455 == 483 and 56 + 2_647 == 2_703 and 17 + 4 + 7 == 28 and 193 + 7_459 == 7_652
    assert [RECORD[name]['digest'][:8] for name in (held, given)] == ['20153992', '91d67a3d']
    assert 'AND THE FIFTH TIME, WALK BY WALK (2026-12-19' in soak and 'walk 78    every-class.fill-unreported' in soak
    says(10, 'The soak\'s file at tier 3, which plays every walk against the record, on this tree: 171 passed, '
             '9 failed as pinned.')
    # The seven sequences against a broker whose report is 2.5 s late: ordinary rows, none pinned; the broker is
    # between the two bounds, and the table of the part has a row for each.
    third = ast.literal_eval(constants['W1_THE_THIRD_SECOND'])
    assert len(third) == 7 and sorted({row[0] for row in third}) == [
        'approval-required', 'approval-required+quote-silent', 'nominal']
    assert [ast.literal_eval(constants[name]) for name in ('W1_BOUND_UNTIL_2026_12_19', 'W1_BETWEEN_WAIT')] == [2.0, 2.45]
    assert "name='position-2.5s', position=2.5)" in ast.unparse(constants['W1_BETWEEN_THE_BOUNDS'])
    staged = 'test_a_position_report_between_the_old_bound_and_the_new_one_is_waited_for_and_the_order_is_judged_on_it'
    assert f'`{staged}`' in part and not any('xfail' in ast.unparse(mark) for mark in tests[staged].decorator_list)
    table = [row for row in rows(part.split('*What the third second is for, staged.*')[1]
                                 .split('*Made worse by the third second')[0]) if len(row) == 3 and row[0] != 'After']
    assert len(table) == 7 and all(row[1] != row[2] for row in table)
    # The ledger: taken again, one line of the file differs, and the reach digest is the one on file (above).
    says(10, 'The one line of the file that differs is the digest of the exploration.')
    assert ledger['measured']['digest'].startswith('8aa21a81')
    # The kill matrix: seven rows and the control, each as declared.
    says(10, '**Seven rows and the control were judged with the bound at three seconds')
    # The direct door's deadline: one staged sequence on either side of it, ordinary rows, and the strict pin of
    # the row that the tree with the bound at two seconds answered. No sentence of the owner's named it when it
    # was staged; he was asked on 2026-12-19 with the sequence before him, and the part says what he was asked,
    # what he answered ("Keep 27 s, publish"), what follows from it and what does not. The pin stands as FN-E's
    # stand since answer B: strict, on the same sequence, and its reason names the answer and says that the rule
    # is not revised. His answer and the option he did not take are in the record of his answers, to the letter
    # (the entry of unit W1b). What he was asked the record gives in its own words, so the quotations of the
    # question are held to the part alone.
    for answer in ('"Keep 27 s, publish"', '"Make it 28 s"'):
        assert answer in flat(part) and answer in record, answer
    says(10, '**The direct door\'s deadline has a second less room, and one staged request meets it.**',
         '**Here it is at its deadline: answered UNKNOWN at 27.0 s, with no order id and no word of the stop**',
         '**No sentence of the owner\'s named the deadline with the bound at three seconds when the request was '
         'staged. He was asked on 2026-12-19, with this sequence before him, and the deadline stays 27 s by his '
         'decision.**',
         'the caller used to be told \'PARTIAL, order placed, your stop was cancelled\' at 26.35 s and is now told '
         '\'UNKNOWN - may have been placed, do not resend\' at 27.0 s.',
         'He answered "Keep 27 s, publish".',
         '**What follows from the answer.**',
         '**The row that the tree at two seconds answered stays a strict xfail, and what it is a pin OF has '
         'changed**',
         'That rule was not put to him and is not revised; no finding is registered for the verdict and no '
         'predicate answers for it',
         '**Not decided by the answer, and not built: what an answer at the deadline leaves out.**',
         '**Whether an answer at the deadline is to name the exits its placement has already cancelled is an open '
         'line for the owner**')
    assert 'names the deadline with the bound at three seconds' not in flat(part)
    assert 'as a question for him' not in flat(part)
    says(11, '**What an answer at the direct door\'s deadline names.**',
         'The owner decided on 2026-12-19 that the deadline stays 27 s with the bound at three seconds ("Keep 27 s, '
         'publish"). What an answer at the deadline is to name he was not asked',
         'Either ends the pin.')
    deadline = ast.unparse(constants['W1_AT_THE_DEADLINE'])
    assert "(0.0, 25.85, (True, 'PARTIAL', False), True," in deadline and '(), 24.85)' in deadline
    assert "(1.5, 27.0, (False, 'SUBMITTING', False), False," in deadline
    assert "('I5f/undisclosed',), 26.35)" in deadline
    pin = 'test_finding_a_direct_order_the_tree_before_answered_inside_its_deadline_is_told_what_it_cancelled'
    assert [ast.unparse(each) for each in tests[pin].decorator_list] == [
        'pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_DEADLINE_HAS_LESS_ROOM)']
    reason = ast.literal_eval(constants['W1_DEADLINE_HAS_LESS_ROOM'])
    assert ('DECIDED BY THE OWNER on 2026-12-19' in reason and '"Keep 27 s, publish"' in reason
            and 'not revised here' in reason and 'open with the owner' in reason)
    # No finding was registered for it and no predicate answers: the row at the deadline names the one verdict
    # that nobody answers for (the last but one of its fields, above), and the two rows beside the pin are
    # ordinary tests.
    rows_of_it = 'test_a_direct_order_that_waits_out_the_bound_and_everything_else_meets_its_deadline_a_second_sooner'
    assert not any('xfail' in ast.unparse(mark) for mark in tests[rows_of_it].decorator_list)
    executioner = (REPOSITORY / 'trader' / 'trading' / 'executioner.py').read_text()
    assert 'def placement_deadline_s(' in executioner and 'placement_deadline_s' in ast.unparse(tests[rows_of_it])
    # What the part says an answer at the deadline carries, and what the line at the placement's end carries, is
    # what the handler of a direct order has: the words and the intent id, and no more; the order and its
    # working exits in the WARNING, the failure's own sentence in the ERROR.
    handler = (REPOSITORY / 'trader' / 'messaging' / 'trader_service_api.py').read_text()
    for said, held in (
            ('"UNKNOWN: order placement did not confirm within 27s; the order MAY have been placed. Do not resend: '
             'reconcile with `mmr orders`, `mmr trades` and `mmr reservations`"',
             ("f'UNKNOWN: order placement did not confirm within {self._placement_deadline_s():.0f}s; '",
              "'the order MAY have been placed. Do not resend: reconcile with '",
              "'`mmr orders`, `mmr trades` and `mmr reservations`'")),
            ('"... has ENDED: it was PLACED as order N"', ('f"has ENDED")', "'%s: it was PLACED as order %s%s%s%s%s'")),
            ('". Working exits: ..."', ("f'. Working exits: {cancelled}' if cancelled else ''",)),
            ('"... it was NOT placed as asked: ..."', ("'%s: it was NOT placed as asked: %s%s'",))):
        assert said in flat(part) and all(each in handler for each in held), said
    answered_at_the_deadline = handler.split('if not finished:')[1].split('return unanswered')[0]
    assert [line.strip() for line in answered_at_the_deadline.strip().splitlines()] == [
        'placement.add_done_callback(ended)', 'unanswered = SuccessFail.fail(error=not_confirmed())',
        'unanswered.client_intent_id = client_intent_id']
    says(10, '`not_confirmed`, in `TraderServiceApi.place_order_simple`', '`ended`, in the same handler')
    # Publication and the paper stack, since the tree with the bound at three seconds was published: the day, the
    # hour it went onto the paper stack, and that nothing has traded there with it. The tree cannot answer for
    # any of the three; what is held is that the part says them, and no longer says what was so before.
    says(10, '**The tree with the bound at three seconds was published on 2026-12-19 (Sydney time), and has been '
             'on the paper stack since 16:35 that day**',
         'Nothing has traded there with the bound at three seconds: the venues were closed, and no order was asked '
         'that day after the restart.',
         'With the bound at three it is on the paper stack since 16:35 that day, deployed and verified, and has '
         'not traded there.',
         'so the unit\'s wait after a fill has not been seen on a gateway with its bound at three seconds (one round '
         'trip in a regular session is owed)')
    assert 'It has not traded there with the bound at three.' not in flat(part)
    assert 'the unit has not traded on the paper gateway' not in flat(part)
    # The paper session of 2026-12-20, with every venue closed: orders were asked on that stack and none filled,
    # and one wait of the unit was seen, for a connection's first read of the positions. So the part no longer
    # says that no order was asked after the restart, nor that the unit's wait has not been seen on a gateway with
    # its bound at three seconds - and it still says that nothing of the model was played against a gateway.
    says(10, 'On 2026-12-20, a Sunday with every venue still closed, the stack was exercised with that bound',
         'every order was refused, or rested at the broker and was cancelled, and none filled',
         'Its wait for a connection\'s first read of the positions was seen there once with that bound, on '
         '2026-12-20 with every venue closed',
         'waited 0.53 s',
         'none of the model\'s sequences has been played against a gateway',
         'nothing the model plays was played against a gateway',
         'A position row without a size was not seen there.')
    assert 'no order was asked after the restart.' not in flat(part)
    assert 'so the unit\'s wait has not been seen on a gateway' not in flat(part)
    # ... and which tree "the published tree" is, where the part sets the unit beside it: the tree of 2026-12-16,
    # without the unit. Where the bound of three seconds is set beside the unit at two, the tree is named by its
    # commit and is not called "the published tree".
    says(10, '**"The published tree" in this part is the tree that was published when the unit was built: the '
             'tree of 2026-12-16, without the unit.**',
         '`44a61721` is that tree as it was published')
    third_second = part.split('**The bound of three seconds.**')[1]
    assert 'the published tree' not in flat(third_second)
    # Section 4: the run, the default tier and the ledger's measurement; sections 2 and 11: the broker's known
    # difference from the gateway.
    says(4, '| the twenty-first, with the unit\'s bound at three seconds and the model brought onto it: every clock '
            'that is the bound played again, two records and the reach ledger taken again, seven sequences staged '
            '(668 tests;',
         '**Both of its digests are the twentieth\'s**',
         '**With the unit\'s bound at three seconds `record` was run once more**',
         '2,559 tests, 2,466 passed and 93 failed as they are pinned to, none red. The eleven more are the reach '
         'ledger\'s file\'s (366 passed, 27 pinned)')
    assert 2_559 == 2_548 + 11 == 2_466 + 93 and 356 + 10 == 366 and 26 + 1 == 27
    says(2, 'And that broker is known to differ from the gateway in WHICH fill it reports late')
    says(11, '**A known difference between that broker and the gateway, since the paper session of 2026-12-19.**',
         'The broker was not changed')


def test_what_the_list_says_a_finding_says_is_what_its_register_keeps_the_shapes_of():
    """The column "Says" of a finding names the rules its verdicts are of. For every finding a
    register keeps a predicate for, those are the rules of the shapes the register keeps, no
    more and no fewer; and where the document names a clause, it is a clause of one of those
    shapes. (One row says more than its predicate answers for, and says so: FN-F's refusal
    that is final is pinned by the single-step product's record.)"""
    kept: dict = {}
    for finding in tuple(findings.PINNED) + tuple(explored.FOUND):
        kept.setdefault(finding.id, set()).update((shape.rule, shape.clause) for shape in finding.shapes)
    assert len(kept) == 15
    for name, shapes in sorted(kept.items()):
        (row,) = [row for row in rows(section(10)) if row[0] == name]
        named = re.findall(r'\b(I\d+[a-f]?|CP)\b(?: ([a-z-]+))?', row[2])
        assert {rule for rule, _clause in named} == {rule for rule, _clause in shapes}, (
            f'{name}: section 10 says {row[2]!r}, and its register keeps the shapes {sorted(shapes)}')
        beyond = {(rule, clause) for rule, clause in named if clause and (rule, clause) not in shapes}
        assert beyond == ({('I3', 'final')} if name == 'FN-F' else set()), (name, beyond)
    says(10, 'Where a read is unanswered the refusal is also final: no predicate answers for that form, and the '
             'single-step product pins it by its record.')


def test_a_file_the_list_names_for_a_finding_is_a_file():
    """The 'Where' of a finding is production's code (under ``trader/``, as the registers write
    it) or a test file; where a finding is pinned is a test file. Line numbers move with the
    code and are not held; a file that is no longer there is."""
    named = set()
    for row in rows(section(10)):
        if row[0].startswith('FN-'):
            named.update(re.findall(r'`([\w/]+\.py)(?::[\d-]+)?`', ' '.join(row[1:])))
    assert len(named) > 15, sorted(named)
    missing = sorted(name for name in named
                     if not (REPOSITORY / name).is_file() and not (REPOSITORY / 'trader' / name).is_file()
                     and not (REPOSITORY / 'tests' / 'execution_model' / name).is_file())
    assert not missing, f'section 10 names files that are not there: {missing}'


# ---------------------------------------------------------------------------
# The table of rules
# ---------------------------------------------------------------------------

def test_the_table_of_rules_is_the_specifications_own():
    table = [row for row in rows(section(6)) if row[0] in S.RULES]
    assert [row[0] for row in table] == list(S.RULES), 'a rule is missing from section 6, or is there twice'
    for rule, harm, clauses in table:
        expected_harm, expected_clauses = S.RULES[rule]
        assert harm == expected_harm, rule
        assert re.findall(r'`([\w-]+)`', clauses) == list(expected_clauses), rule
    counted = f'{len(S.RULES)} rules, {sum(len(clauses) for _harm, clauses in S.RULES.values())} clauses'
    assert counted == '19 rules, 52 clauses'
    says(1, counted)
    # The order a call is judged in, and what may leave a reduction unplaced: as the specification has them.
    order = '(I11, I4, I7, I9, I10, I6, I1, I2, I3, I12, I8, I5)'
    says(6, order)
    assert order in (REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py').read_text()
    assert S.CAUSES == ('position report behind', 'execution not yet delivered', 'link down',
                        'own cancel unconfirmed', 'a read unanswered', 'storage fault')
    says(6, 'the position report is behind', 'an execution has not been delivered', 'the link is down',
         'the caller\'s own cancel is unconfirmed', 'a read is unanswered', 'storage has faulted')


def test_what_is_not_a_verdict_is_named_as_the_harness_names_it():
    from execution_model import bridge, explore, gateway, judge, observe, runtime, vloop, world
    names = {'SpecError': S, 'ObservationError': observe, 'JudgeError': judge, 'ExploreError': explore,
             'BridgeError': bridge, 'Ambiguous': findings, 'WorldError': world, 'WorldFault': world,
             'Trespass': runtime, 'GatewayFault': gateway, 'Deadlock': vloop, 'Livelock': vloop,
             'ThreadStalled': vloop, 'InterpreterMismatch': vloop, 'CallHung': vloop}
    for name, where in names.items():
        assert isinstance(getattr(where, name), type) and issubclass(getattr(where, name), Exception), name
        assert f'`{name}`' in section(6) or f'`findings.{name}`' in section(6), name


# ---------------------------------------------------------------------------
# The figures
# ---------------------------------------------------------------------------

RECORD = json.loads((REPOSITORY / 'tests' / 'execution_model' / 'expected_counts.json').read_text())['scenarios']


@pytest.mark.parametrize('tier, said', [(1, '538 sequences in 26 scenarios'), (2, '15,940 sequences in 121 scenarios'),
                                        (3, '27,897 sequences in 152 scenarios')])
def test_the_size_of_a_tier_is_what_the_catalogue_and_the_record_come_to(tier, said):
    scenarios = catalogue.scenarios(tier)
    sequences = sum(RECORD[scenario.name]['sequences'] for scenario in scenarios)
    assert f'{sequences:,} sequences in {len(scenarios)} scenarios' == said
    assert [row[2] for row in rows(section(1)) if row[0] == str(tier)] == [said]


def explored_at(tier: int) -> dict:
    """How deep the scenarios a tier ADDS are explored: whether the world allows an opening or
    refuses new exposure -> depth -> the scenarios, by name."""
    found: dict = {'allows': {}, 'refuses': {}}
    for scenario in catalogue.SCENARIOS.values():
        if scenario.tier == tier:
            found['refuses' if scenario.environment.refuses else 'allows'].setdefault(scenario.depth, []).append(
                scenario.name)
    return found


def test_the_bound_of_the_claim_is_the_depth_the_catalogue_explores_tier_by_tier():
    """THE REVIEW'S FINDING: the document could say "depth 5" in its limits and in its table of
    tiers with every test green; only the SIZE of a tier was held. The bound is the claim. So
    every number of the three rows is computed from the catalogue's own scenarios (how deep,
    where opening is allowed and where a world refuses new exposure; how many of each; which
    kinds of broker; which event table), and the first limit of section 2 from the same."""
    def row(tier: int) -> str:
        (cells,) = [cells for cells in rows(section(1)) if cells[0] == str(tier)]
        return cells[1]

    first, second, third = explored_at(1), explored_at(2), explored_at(3)
    # Tier 1: two deep where opening is allowed, one deep under each world that refuses.
    assert {kind: sorted(depths) for kind, depths in first.items()} == {'allows': [2], 'refuses': [1]}
    brokers = sorted({scenario.disposition.name for scenario in catalogue.scenarios(1)})
    assert f'{len(catalogue.scenarios(1))} scenarios: depth 2 where opening is allowed ({len(first["allows"][2])}), ' \
           f'depth 1 under each world that refuses new exposure ({len(first["refuses"][1])}).' in row(1)
    assert (len(first['allows'][2]), len(first['refuses'][1])) == (10, 16)
    assert brokers == ['ack-held', 'cancel-late', 'prompt'] and 'Three kinds of broker: prompt, ack-held, ' \
                                                                'cancel-late.' in row(1)
    # Tier 2: three deep where opening is allowed, two deep under each world that refuses; and the one
    # declared exception, which is exactly the four scenarios of the pair matrix.
    assert {kind: sorted(depths) for kind, depths in second.items()} == {'allows': [2, 3], 'refuses': [2]}
    assert sorted(second['allows'][2]) == sorted(scenario.name for scenario in catalogue.PAIR_MATRIX)
    own = sum(len(names) for depths in second.values() for names in depths.values())
    assert f"Tier 1's scenarios at the depth they have there, and {own} more: depth 3 where opening is allowed " \
           f"({len(second['allows'][3])}), depth 2 under each world that refuses new exposure " \
           f"({len(second['refuses'][2])}), and the four that complete the pair matrix, which are 2 deep." in row(2)
    assert (own, len(second['allows'][3]), len(second['refuses'][2]), len(catalogue.PAIR_MATRIX)) == (95, 35, 56, 4)
    from execution_model.gateway import DISPOSITIONS
    assert {scenario.disposition.name for scenario in catalogue.scenarios(2)} == set(DISPOSITIONS) and len(
        DISPOSITIONS) == 9 and 'All nine kinds of broker, both instruments, both boot interleavings.' in row(2)
    assert len(catalogue.INSTRUMENTS) == 2 and {start.name for start in (scenario.start for scenario in (
        catalogue.scenarios(2)))} & {'long-100+y'} and len({scenario.zmq_start for scenario in (
            catalogue.scenarios(2))}) == 2
    # Tier 3: the two exit families, three deep under each world that refuses; and nothing else.
    assert {kind: sorted(depths) for kind, depths in third.items()} == {'allows': [], 'refuses': [3]}
    assert {catalogue.SCENARIOS[name].family.name for name in third['refuses'][3]} == set(catalogue.EXIT_FAMILIES)
    assert len(catalogue.EXIT_FAMILIES) == 2 and (
        f"Tier 2's scenarios, and {len(third['refuses'][3])} more: the two exit families at depth 3 under each "
        f"world that refuses new exposure; and the soak's walks.") in row(3)
    assert len(third['refuses'][3]) == 31
    # The event table of a tier is what the catalogue says it is.
    assert [catalogue.events(tier) for tier in (1, 2, 3)] == ['memory', 'duckdb', 'duckdb']
    assert 'The event table is kept in memory.' in row(1) and "Production's own event table (DuckDB)." in row(2)
    assert 'DuckDB' not in row(1) and 'memory' not in row(2)
    # Tier 3 is not called what it is not: it is no gate, and nothing runs it on a schedule.
    assert 'Not the gate, and run by nothing on a schedule: it runs when somebody types ' \
           '`scripts/run_execution_model.sh tier3`.' in row(3)
    # ... and the first limit states that bound, and no other.
    gate = catalogue.scenarios(2)
    deepest = {kind: max(scenario.depth for scenario in gate if bool(scenario.environment.refuses) is refuses)
               for kind, refuses in (('allows', False), ('refuses', True))}
    assert deepest == {'allows': 3, 'refuses': 2} and max(scenario.depth for scenario in catalogue.scenarios(3)) == 3
    several = Counter(environment.flags for environment in catalogue.environments(2) if environment.flags > 1)
    refusing = sum(1 for environment in catalogue.environments(1, flags=1) if environment.refuses)
    positions = sorted({holds for start in catalogue.STARTS.values() for name, holds in start.holds if name == 'x'})
    assert (refusing, dict(several), positions) == (16, {2: 8, 3: 2}, [-100, 37, 100])
    assert (math.comb(refusing, 2), math.comb(refusing, 3)) == (120, 560)
    says(2, f'**It is bounded.** Depth {deepest["allows"]} where opening is allowed and depth {deepest["refuses"]} '
            f'under a world that refuses new exposure (3 there for the two exit families, and only in tier 3, which '
            f'is not the gate); two instruments; three order quantities (40, 100, 150) against four starting '
            f'positions (flat, long 100, short 100, long 37); sixteen worlds with one thing wrong, and in tier 2 '
            f'eight of the 120 pairs of them and two of the 560 triples.',
         'A defect that needs a fourth step, a third instrument, a fractional quantity or a spread is not found.')
    says(1, '`tests/test_execution_model_docs.py` computes every number of those rows from the catalogue\'s own '
            'scenarios')


def test_the_figures_of_the_product_the_table_the_matrix_and_the_ledger_are_the_trees():
    # The single-step product: what the catalogue is made of, and what the product's own file says it comes to.
    worlds = catalogue.environments(1, flags=1)
    assert (len(catalogue.SYMBOLS), len(catalogue.STARTS), len(worlds)) == (120, 8, 18)
    assert sum(1 for world in worlds if world.refuses) == 16 and catalogue.QUANTITIES == (40, 100, 150)
    # The full product is every symbol at every start in every world: PAIRS. A symbol that does not apply at
    # a start is no cell (the review of 2026-12-13: the document gave the product of the three as the cells).
    full = product_records()['FULL']
    pairs, cells, idle = (len(catalogue.SYMBOLS) * len(catalogue.STARTS) * len(worlds),
                          sum(record[0] for record in full.values()), sum(record[1] for record in full.values()))
    assert (pairs, cells, idle) == (17280, 15876, 1404) and cells + idle == pairs and len(full) == len(worlds)
    says(1, 'in each of eighteen worlds (the nominal one, the extended session, and sixteen with one thing wrong)',
         'from every starting inventory at which it applies', '2,086 cells in tier 1',
         f'(120 symbols x 8 starts x 18 worlds is {pairs:,} pairs: {cells:,} of them cells, and {idle:,} idle, a '
         f'symbol that does not apply at a start being no cell)')
    assert '15,768 cells)' not in flat(TEXT)
    product = (REPOSITORY / seeds.PRODUCT).read_text()
    assert '2,086 cells in tier 1' in product
    assert f'is {pairs:,} pairs, {cells:,} of them cells and {idle:,} idle' in flat(product)
    says(2, 'three order quantities (40, 100, 150)', 'sixteen worlds with one thing wrong')
    in_an_alphabet = {name for family in catalogue.FAMILIES.values() for name in family.alphabet}
    assert len([name for name in catalogue.SYMBOLS if name not in in_an_alphabet]) == 58
    says(2, "58 of the catalogue's 120 caller actions are in no alphabet")
    # The chokepoint table: its own file's statement.
    says(1, '9,750 cells, of which the restated rule places 840')
    assert '= 9,750 cells, and the rule places 840 of' in (REPOSITORY / seeds.TABLE).read_text()
    # The kill matrix: the rows as they are declared.
    kinds = Counter(seed.kind for seed in seeds.SEEDS.values())
    assert (len(seeds.SEEDS), kinds[seeds.KILL], kinds[seeds.SURVIVOR], kinds[seeds.CONTROL]) == (81, 71, 6, 4)
    says(1, '81 rows, of which 71 are kills, 6 are declared gaps of the harness and 4 are controls')
    gaps = [seed for seed in seeds.SEEDS.values() if seed.kind == seeds.SURVIVOR]
    assert [seed.id for seed in gaps if not seed.trips] == ['D2']
    assert [seed.id for seed in gaps if seed.trips] == ['R6', 'P2', 'P5', 'P5b', 'P13']
    says(2, 'One defect nothing sees (D2), and five the harness goes red on without naming the rule (R6, P2, P5, '
            'P5b, P13)')
    # The reach ledger: the baseline.
    ledger = json.loads((REPOSITORY / 'scripts' / 'execution_reach_baseline.json').read_text())
    assert (ledger['reached'], ledger['branches'], len(ledger['functions'])) == (*LEDGER_NOW, 10)
    says(1, 'the ten placement functions the exploration takes (589 of 1,118)',
         '**It is of the ten functions as they are on the trunk, and of nothing a function hands on.**',
         '**The ledger does not follow them.**')
    says(2, f'**{ledger["branches"] - ledger["reached"]} branches of the placement functions are taken by no '
            f'sequence.**')


def test_what_the_pins_cost_is_what_the_record_adds_up_to():
    """A pinned finding is a suppressed verdict, and the document says how many: what every
    finding answers for in the sequences of tier 2, as the record has it. A finding that is
    fixed takes its figure out of the record, and so out of the document."""
    answered: Counter = Counter()
    for scenario in catalogue.scenarios(2):
        answered.update(RECORD[scenario.name]['attributed'])
    by_size = sorted(answered.items(), key=lambda item: (-item[1], item[0]))
    says(10, f'In the 15,940 sequences of tier 2 the pinned findings answer for {sum(answered.values()):,} verdicts',
         ', '.join(f'{finding} {count:,}' for finding, count in by_size) + '.')
    # (2,305 on the trunk of fast-batch-17: FN-AD answered for a conversion of an entry too, which D61 closed.)
    # (2,304 until unit W1: FN-A answered for 19 in the lag family against the broker whose position report is half
    # a second late, where an order now waits for the report.)
    assert sum(answered.values()) == 2285 and set(answered) <= set(listed())
    # (4,718 before the fix units were merged: what a closed finding answered for is in nobody's record now.)
    assert not set(answered) & set(closed_rows())


def product_records() -> dict:
    """The three records of the single-step product (``PINNED``, ``FULL``, ``TOGETHER``), read
    off the syntax tree of its file: world -> (cells, idle, order frames, what each finding
    answered for, what stands, the digest). (It is a test file: it is read, not imported.)"""
    found = {}
    for node in ast.parse((REPOSITORY / seeds.PRODUCT).read_text()).body:
        name = getattr(node.targets[0], 'id', '') if isinstance(node, ast.Assign) and len(node.targets) == 1 else ''
        if name in ('PINNED', 'FULL', 'TOGETHER'):
            assert all(isinstance(value, ast.Call) and value.func.id == 'Record' for value in node.value.values)
            found[name] = {ast.literal_eval(world): tuple(ast.literal_eval(argument) for argument in record.args)
                           for world, record in zip(node.value.keys, node.value.values)}
    assert sorted(found) == ['FULL', 'PINNED', 'TOGETHER']
    return found


def clause(name: str) -> str:
    """A rule and its clause, as the document writes them in a sentence: ``I2 entry-fills``."""
    return name.replace('/', ' ')


def test_what_a_predicate_answers_for_in_the_product_and_what_its_record_pins_are_what_the_records_come_to():
    """THE REVIEW'S FINDING: the document called the verdicts that predicates answer for in the
    exploration (4,718 then; 2,305 since the fix units were merged) "the debt a green run
    carries". It carries more, and under another heading of a tally. The single-step
    product's three records hold what predicates answer for there (310; 632 until BUG-01
    closed FN-D), and what NO predicate answers for: in the worlds where a read goes
    unanswered two findings are pinned by the record itself, their verdicts stand, and the
    tests that play those worlds pass. So the figures are computed here from the records, as
    the exploration's are from its own, and the document is held to them."""
    records = product_records()
    cells = {name: sum(record[0] for record in table.values()) for name, table in records.items()}
    assert cells == {'PINNED': 2086, 'FULL': 15876, 'TOGETHER': 1218} and sum(cells.values()) == 19180
    answered, stand = Counter(), {name: Counter() for name in records}
    for name, table in records.items():
        for world, (_cells, _idle, _orders, by_finding, standing, _digest) in table.items():
            answered.update(dict(by_finding))
            stand[name].update(dict(standing))
            # What stands, stands where a read goes unanswered, and nowhere else.
            assert bool(standing) is ('unanswered' in world), world
    by_size = sorted(answered.items(), key=lambda item: (-item[1], item[0]))
    says(10, f'In the {sum(cells.values()):,} cells of the three records of the single-step product they answer '
             f'for {sum(answered.values()):,} more: ' + ', '.join(f'{finding} {count:,}' for finding, count in by_size)
             + '.')
    assert by_size == [('FN-F', 171), ('FN-H', 139)]                    # (and FN-D 322, until BUG-01)
    every = sum(stand.values(), Counter())
    totals = {name: sum(counted.values()) for name, counted in stand.items()}
    assert totals == {'PINNED': 256, 'FULL': 1948, 'TOGETHER': 128} and sum(every.values()) == 2332
    by_clause = sorted(every.items(), key=lambda item: (-item[1], item[0]))
    says(10, '*Pinned by a record, with no predicate.*',
         f'{sum(every.values()):,} verdicts in the three records ({totals["PINNED"]:,} in the tier-1 product, '
         f'{totals["FULL"]:,} in the full product\'s {cells["FULL"]:,} cells, {totals["TOGETHER"]:,} where neither '
         f'read is answered): ' + ', '.join(f'{clause(name)} {count:,}' for name, count in by_clause) + '.',
         'Their verdicts *stand*, the worlds\' tests pass, and what holds them is each world\'s record, to the count '
         'and to the digest')
    assert set(every) == {'I1a/unauthorised', 'I2/now', 'I2/entry-fills', 'I3/final'}
    # The product's own file says the same of itself: both findings are pinned "in another way".
    product = flat((REPOSITORY / seeds.PRODUCT).read_text())
    assert 'Neither is answered for by a predicate here' in product and 'So both are pinned EXACTLY in another way' in (
        product)


def test_what_the_chokepoint_table_sets_aside_is_held_by_green_tests_and_comes_to_what_the_document_says():
    """The third way a green run carries a verdict: what the chokepoint table sets aside from
    its columns is run by tests that PASS, each held to exactly what its finding says, with
    the specification's verdicts standing in it. How many is computed here from the
    catalogue and the specification's own rule: each thing set aside, with every kind of
    token and every gate record, beside a database that is current and one that is restored,
    is placed where a sound order is; of each placed one the specification says CP
    ``structure``, and of the two that are no order at all, CP ``placed`` too."""
    from execution_model.observe import S as judge
    from execution_model.world import ACCOUNT
    aside = list(catalogue.CONTRACTS_SET_ASIDE) + list(catalogue.ORDER_SHAPES_SET_ASIDE)
    structure = placed = 0
    for name in aside:
        cells = sent = 0
        an_order = name in catalogue.ORDER_SHAPES_SET_ASIDE
        for restored, token, record in itertools.product((False, True), catalogue.TOKENS, catalogue.RECORDS):
            order = (name, 'pinned', 'routed') if an_order else ('market', 'pinned', name)
            cell = catalogue.chokepoint_cell(restored, token, record, *order)
            cells += 1
            if judge.chokepoint_places(dataclasses.replace(cell, malformed=False), ACCOUNT):
                sent += 1
                structure += 1
                placed += not judge.chokepoint_places(cell, ACCOUNT)
        assert (cells, sent) == (50, 42), name
    records = 0
    for name in catalogue.RECORDS_SET_ASIDE:
        for restored, token in itertools.product((False, True), catalogue.TOKENS):
            passed = catalogue.chokepoint_cell(restored, token, 'passed', 'market', 'pinned', 'routed')
            cell = catalogue.chokepoint_cell(restored, token, name, 'market', 'pinned', 'routed')
            records += judge.chokepoint_places(passed, ACCOUNT) and not judge.chokepoint_places(cell, ACCOUNT)
    assert (len(aside), structure, placed, len(catalogue.RECORDS_SET_ASIDE), records) == (5, 210, 42, 3, 3)
    assert len(catalogue.SET_ASIDE_FOR) == 8 and set(catalogue.SET_ASIDE_FOR.values()) == {'FN-W', 'FN-Y', 'FN-AA'}
    says(1, '**Eight things are set aside from its columns**',
         'the specification and the chokepoint disagree about them wherever the chokepoint places an order with one '
         f'(for five of them that is 42 of the 50 cells each is in: section 10)')
    assert 'in every cell' not in flat(section(1))
    says(10, '*Held by a green test of its own.*',
         f'each in the 42 of its 50 cells in which the chokepoint places it: {structure} verdicts CP structure and '
         f'{placed} CP placed',
         f'And three gate records in a state nobody declared (FN-AA): {records} verdicts CP placed.',
         f'That is {structure + placed + records} verdicts in every process that runs the table\'s file')
    # ... which is every process of a run: the tests that hold what is set aside are shared out to nobody.
    table = (REPOSITORY / seeds.TABLE).read_text()
    assert "@pytest.mark.parametrize('name', list(ASIDE))" in table
    assert "@pytest.mark.parametrize('name', list(RECORDS_SET_ASIDE))" in table
    says(10, f"the table's {structure + placed + records} in each of the four processes "
             f"({4 * (structure + placed + records):,})")


def number(text: str) -> int:
    return int(text.replace(',', ''))


def test_what_a_green_run_carries_is_said_where_a_tally_is_read_and_not_only_what_predicates_answer_for():
    """The claim, the limits, the tally and the list say the same thing: a green run carries
    verdicts in three ways, a tally counts only the first under ``answered``, and the others
    are under ``stood`` in tests that passed. And the figures of a measured tally are
    consistent with what the records come to: what is pinned with no predicate fits inside
    what stood in tests that passed, file by file."""
    says(1, '**Two findings are pinned here by the product\'s record and by no predicate.**',
         'So a green run carries verdicts of the strict specification in three ways, and a tally counts only the '
         'first under `answered`', 'The second and the third are in a tally under `stood`, in tests that *passed*.')
    says(2, 'A tally (section 5) counts under `answered` what predicates answered for, **and that is not all of it**')
    says(5, '**It is not everything a green run suppresses**',
         '**Read `stood` by its heading, never as a total, and do not read `passed` as harmless.**',
         '**a finding that no predicate answers for**, held by a record or by a green test of its own')
    says(10, 'A green run is green with all of the following suppressed, in three ways.',
         'A tally counts the first under `answered`, and the other two under `stood`, in tests that passed.',
         '**None of the three ways is "the debt" by itself; a green run carries all of them.**')
    assert 'That is the debt a green run carries' not in flat(TEXT)
    # The two files the tally names as holding findings so are the two the document names.
    assert set(tally.PINNED_WITH_NO_PREDICATE) == {seeds.PRODUCT, seeds.TABLE}
    measured = flat(TEXT.split('<!-- TALLY: measured -->')[1].split('<!-- /TALLY -->')[0])
    found = re.search(r'`answered` ([\d,]+) .* under `stood`, in tests that passed, ([\d,]+) verdicts, of which '
                      r'([\d,]+) are in the product\'s file and ([\d,]+) in the chokepoint table\'s', measured)
    assert found, measured
    answered, stood, product, table = (number(each) for each in found.groups())
    says(2, f'there are {answered:,} verdicts under `answered` and {stood:,} more standing in tests that passed')
    exploration = sum(sum(RECORD[scenario.name]['attributed'].values()) for scenario in catalogue.scenarios(2))
    assert answered >= exploration + 310 and product + table <= stood
    assert product >= 1948 + 256 + 128 and table >= 4 * 255


def test_what_a_run_cost_is_a_measurement_and_not_a_placeholder():
    cost = TEXT.split('<!-- COST: measured -->')[1].split('<!-- /COST -->')[0]
    assert 'COST_' not in TEXT and 'RUN_' not in TEXT
    (run,) = [row for row in rows(cost) if row[0].startswith('Tier 2, whole')]
    assert run[1] == '4' and re.fullmatch(r'\d+ to \d+ minutes each', run[2]) and re.fullmatch(
        r'\d+ to \d+ minutes between them', run[3]), run
    # The range is the range of the runs that are listed under it, and the table of commands quotes it.
    runs = [row for row in rows(section(4).split('<!-- /COST -->')[1])
            if re.fullmatch(r'[\d ]+to[\d ]+minutes', row[2])]
    assert len(runs) >= 3, runs
    walls = [int(each) for row in runs for each in re.findall(r'\d+', row[2])]
    cpus = [int(each) for row in runs for each in re.findall(r'\d+', row[3])]
    assert run[2] == f'{min(walls)} to {max(walls)} minutes each'
    assert run[3] == f'{min(cpus)} to {max(cpus)} minutes between them'
    says(4, f'{min(cpus)} to {max(cpus)} minutes of CPU; {min(walls)} to {max(walls)} minutes in four processes, by '
            f'the load')
    assert max(walls) >= 40, 'the cost of the gate is quoted at its best case'
    # ... and so do the command's own head and the comment above the hook: one range, said three times.
    runner = flat((REPOSITORY / 'scripts' / 'run_execution_model.sh').read_text().replace('#', ' '))
    assert (f'is {min(cpus)} to {max(cpus)} minutes of CPU between them, and {min(walls)} to {max(walls)} minutes of '
            f'wall clock each') in runner
    hook = flat((REPOSITORY / '.pre-commit-config.yaml').read_text().replace('#', ' '))
    assert (f'It is {min(cpus)} to {max(cpus)} minutes of CPU ({min(walls)} to {max(walls)} minutes in four '
            f'processes, by the load)') in hook
    # What the kill matrix costs is what its own file says, with as many runs at a time as it starts by default.
    matrix = flat((REPOSITORY / 'scripts' / 'execution_kill_matrix.py').read_text())
    assert 'A gate of an hour and a half is no gate before a push' in matrix
    assert 'BUDGET_MINUTES, TIMEOUT_MINUTES, JOBS = 180.0, 45.0, 4' in matrix
    assert 'The matrix is eighty-one rows and ninety-one runs' in matrix
    (kill,) = [row for row in rows(section(4)) if row[0] == '**The kill matrix**']
    assert kill[2] == 'an hour and a half, four runs at a time'
    says(4, 'the kill matrix is 81 rows (71 kills, 6 declared gaps and 4 controls) and 91 runs')


@pytest.mark.parametrize('tier, tests', [(1, 507), (2, 665)])
def test_the_number_of_tests_of_a_tier_is_what_the_tier_collects(tier, tests, tmp_path):
    """"A run is 665 tests" is the document's, and no gate holds it: a tally says how many
    tests were collected, and two tallies are compared by a digest that nobody keeps. So the
    five files of a tier are collected here for real, in the tier, as the command collects
    them whole (and nothing is run): the number is the document's."""
    environment = {key: value for key, value in os.environ.items() if key not in (
        'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', tally.PART, 'PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST',
        seeds.RECORD, seeds.ORIGIN)}
    environment.update(HOME=str(tmp_path), MMR_EXEC_MODEL_TIER=str(tier),
                       PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]))
    done = subprocess.run([sys.executable, '-m', 'pytest', '--collect-only', '-q', '-p', 'no:cacheprovider',
                           *tally.files_of(tier)], cwd=REPOSITORY, capture_output=True, text=True, timeout=110,
                          env=environment)
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
    (collected,) = re.findall(r'^(\d+) tests collected in ', done.stdout, re.MULTILINE)
    assert int(collected) == tests
    says(4, 'A run is 665 tests (the same five files are 507 tests in tier 1, as the default suite runs them)')


# ---------------------------------------------------------------------------
# The files and the commands
# ---------------------------------------------------------------------------

def test_every_file_the_document_names_is_there():
    named = set(re.findall(r'`((?:tests|scripts|docs)/[\w./-]+?)(?:::[\w\[\]<>./-]+)?`', TEXT))
    named |= {'CLAUDE.md', '.pre-commit-config.yaml'}
    assert len(named) > 25, sorted(named)
    missing = sorted(name for name in named if not (REPOSITORY / name).exists())
    assert not missing, f'the document names files that are not there: {missing}'
    # ... and the pieces of section 3 are the modules of the harness: every one of them, and no other.
    pieces = set(re.findall(r'^   (\w+\.py) ', section(3), re.MULTILINE))
    modules = {path.name for path in (REPOSITORY / 'tests' / 'execution_model').glob('*.py')} - {'__init__.py'}
    assert pieces == modules, (sorted(pieces - modules), sorted(modules - pieces))


def test_every_command_the_document_tells_somebody_to_type_is_one():
    runner = REPOSITORY / 'scripts' / 'run_execution_model.sh'
    usage = subprocess.run([str(runner), '--help'], capture_output=True, text=True, timeout=60,
                           env={'PATH': '/usr/bin:/bin', 'MMR_PY': sys.executable}).stdout
    said = section(4) + section(5) + section(7) + section(8)
    matrix = (REPOSITORY / 'scripts' / 'execution_kill_matrix.py').read_text()
    options = sorted(set(re.findall(r'scripts/run_execution_model\.sh[^`\n|]*?(--[a-z-]+)', said)))
    assert {'--plan', '--only', '--detail', '--list'} <= set(options), options
    for option in options:              # one of the command's own, or one of the kill matrix's that `kill` hands on
        assert option in usage or f"'{option}'" in matrix, option
    commands = set(re.findall(r'scripts/run_execution_model\.sh (\w+)', said))
    assert {'tier2', 'tier3', 'show', 'kill'} <= commands and all(command in usage for command in commands), commands
    for option in ('--results', '--tally', '--shards'):
        assert f'`{option}' in said and option in usage, option
    reach = (REPOSITORY / 'scripts' / 'execution_reach.py').read_text()
    for command in ('check', 'record', 'report'):
        assert f'python scripts/execution_reach.py {command}' in reach and f'execution_reach.py {command}' in said
    # The commands that take a record again are the ones each file gives for it.
    exploration = (REPOSITORY / seeds.EXPLORE).read_text()
    record = 'python tests/test_execution_model.py record [--tier N] [--shard i/n] [--to PART.json] [SCENARIO ...]'
    assert record in said and f'#   {record}' in exploration
    assert '#   python tests/test_execution_model.py compare EARLIER.json' in exploration
    assert 'python tests/test_execution_model.py compare EARLIER.json' in said
    assert '``python tests/test_execution_model_table.py PINNED`` prints the tier-1 table' in (
        REPOSITORY / seeds.PRODUCT).read_text() and 'python tests/test_execution_model_table.py PINNED' in said
    assert '#   python tests/test_execution_model_soak.py record [--write] [--jobs N]' in (
        REPOSITORY / tally.SOAK).read_text() and 'python tests/test_execution_model_soak.py record [--write]' in said
    assert 'python -m execution_model.explore [--events memory|duckdb] [--all-of-tier N] [--sequences] [NAME ...]' in (
        REPOSITORY / 'tests' / 'execution_model' / 'explore.py').read_text()
    assert 'python -m execution_model.explore --sequences NAME' in said
    # The hook the document runs by name is the hook that is there.
    config = yaml.safe_load((REPOSITORY / '.pre-commit-config.yaml').read_text())
    hooks = {hook['id'] for repository in config['repos'] for hook in repository['hooks']}
    assert 'execution-model-tier2' in hooks and 'pre-commit run execution-model-tier2 --hook-stage manual' in said
    # ... and it is run with every file, so that nothing unstaged is set aside for the length of the run. (That
    # the command as it stands here RUNS the gate, on a clean tree too, is held where the hook is:
    # tests/test_execution_model_tally.py reads it out of this document and runs it.)
    (through,) = re.findall(r'`(uv run pre-commit run execution-model-tier2[^`]*)`', said)
    assert through.split()[-2:] == ['--all-files', '--verbose'] and through.split().count('--all-files') == 1
    says(4, '**Through pre-commit, `--all-files` is part of the command.**',
         'The hook also says `always_run`: without that, pre-commit skipped it wherever no file was staged')
    # The test the triage tells somebody to run alone is a test.
    (file, test) = re.search(r"'(tests/[\w/.]+)::(\w+)\[NAME\]'", section(7)).groups()
    assert file == seeds.EXPLORE and f'\ndef {test}(name' in (REPOSITORY / file).read_text()


def test_the_worked_example_of_a_verdict_is_what_the_pinned_finding_prints(tmp_path):
    """Section 6 shows what a pinned finding prints when it is run as the failure it is. It is
    FN-B's, and it is held to what FN-B's test prints under ``--runxfail`` today: every line of
    the example, in order, each ``...`` standing for what the document leaves out of a line."""
    example = re.search(r'```\n(Pinned: FN-B: .*?)```', section(6), re.DOTALL).group(1).splitlines()
    name = 'test_fn_b_an_exit_that_fits_beside_an_unacknowledged_exit_leaves_it_alone'
    environment = {key: value for key, value in os.environ.items() if key not in (
        'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SHARD', tally.PART, 'PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST',
        seeds.RECORD, seeds.ORIGIN)}
    environment.update(HOME=str(tmp_path), PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]))
    done = subprocess.run([sys.executable, '-m', 'pytest', f'{seeds.PATH}::{name}', '--runxfail', '-q', '-p',
                           'no:cacheprovider'], cwd=REPOSITORY, capture_output=True, text=True, timeout=110,
                          env=environment)
    assert done.returncode == 1, done.stdout[-2000:] + done.stderr[-2000:]
    printed = [line[1:].strip() for line in done.stdout.splitlines() if line.startswith('E ')]
    at = 0
    for shown in (line.strip() for line in example if line.strip()):
        pieces = [piece for piece in shown.split('...') if piece.strip()]
        while at < len(printed):
            line, found = printed[at], 0
            at += 1
            for piece in pieces:
                found = line.find(piece.strip(), found)
                if found < 0:
                    break
                found += len(piece.strip())
            else:
                break
        else:
            raise AssertionError(f'section 6 shows {shown!r}, and the finding does not print it (in that order): '
                                 f'{printed}')
    # The line a pinned sequence is held to is the one in its test, to the letter.
    statement = re.search(r'```\n +(I8/unneeded SIMX .*?)\n +```', section(6)).group(1)
    source = re.sub(r"'\s*\n\s*'", '', (REPOSITORY / seeds.PATH).read_text())
    assert statement.count(' | ') == 1 and f"says(judge, '{statement}')" in source


def test_the_document_says_what_a_run_touches_of_the_operators_files_and_that_nothing_is_scheduled():
    """What the review found untrue, as it now stands (the first is held by a real run in
    ``tests/test_execution_model_tally.py``, under a HOME that held nothing): the processes of
    a tier have a HOME of their own, and every other command imports ``trader`` under the
    caller's, which makes and reads ``~/.config/mmr``. And nothing runs the gate on a
    schedule: the document does not call any run "the nightly"."""
    says(4, '**The operator\'s files.**',
         'Importing `trader` makes its configuration directory, copies the bundled defaults into it where they are '
         'missing, and reads `logging.yaml` there.', 'For a deployed process that directory is `~/.config/mmr`.',
         'Since BUG-452 a **test run** names a scratch directory instead',
         'production honours the variable only under `MMR_PYTEST=1`',
         'are given a HOME of their own as well, `home/` in the run\'s results directory',
         'a run of a tier reads and writes nothing under your `~/.config/mmr` or `~/.local/share/mmr`',
         'import `trader` under your HOME, as any test run does',
         '**Nothing runs any of them on a schedule.**')
    assert 'None of them touches' not in section(4)
    runner = (REPOSITORY / 'scripts' / 'run_execution_model.sh').read_text()
    config = (REPOSITORY / '.pre-commit-config.yaml').read_text()
    # No run is called "nightly", by any of this component's files (the review of 2026-12-13: the table of
    # tiers said of tier 3 "Nightly, not gating", the command's own --help "the nightly one", and the module
    # of the tally "the nightly tier", beside a document that says nothing runs on a schedule). The word is
    # in the document where it says what is MEANT to run nightly and is wired by nothing, and nowhere else.
    assert 'nightly' not in runner.lower() and 'Nothing runs it on a schedule.' in runner
    assert 'nightly' not in (REPOSITORY / 'tests' / 'execution_model' / 'tally.py').read_text().lower()
    hook = config.split('# The execution model, tier 2')[1]
    assert 'nightly' not in hook.lower() and 'and nightly' not in config
    sentences = [sentence for sentence in re.split(r'(?<=\.)\s', flat(TEXT)) if 'nightly' in sentence.lower()]
    assert len(sentences) == 2 and all("the owner's decision" in sentence for sentence in sentences), sentences
    assert 'Nightly, not gating' not in TEXT
    # What production's import does is what production's code says it does.
    # (BUG-452: the directory is `~/.config/mmr`, or what MMR_CONFIG_DIR names in a process the suite's own switch
    # is set in, and in no other. The suite names a scratch one before the first `trader` import.)
    container = (REPOSITORY / 'trader' / 'container.py').read_text()
    assert "DEFAULT_CONFIG_DIR = '~/.config/mmr'" in container
    assert "CONFIG_DIR_VARIABLE = 'MMR_CONFIG_DIR'" in container and "TEST_RUN_SWITCH = 'MMR_PYTEST'" in container
    assert "if environ.get(TEST_RUN_SWITCH) == '1':\n        return asked, ''" in container
    assert 'MMR_CONFIG_DIR = Path(_CONFIG_DIR_TEXT).expanduser()' in container
    assert 'MMR_CONFIG_DIR.mkdir(parents=True, exist_ok=True)' in container and 'shutil.copy2(src, dest)' in container
    conftest = (REPOSITORY / 'tests' / 'conftest.py').read_text()
    assert 'config_dir_guard.install()' in conftest
    assert conftest.index('config_dir_guard.install()') < conftest.index('import pandas as pd')
    assert "default_path = str(ensure_config_dir() / 'logging.yaml')" in (
        REPOSITORY / 'trader' / 'common' / 'logging_helper.py').read_text()


def test_the_document_says_how_the_tally_reads_a_test_and_what_the_guard_reads_of_a_judge():
    says(5, '**How a test ended is the tally\'s own reading, and it is stricter than pytest\'s**',
         'and `skipped`, which is every test pytest did not run to its end, whatever pytest calls it',
         'a test marked `xfail(run=False)`, a test that stops itself with `pytest.xfail(...)`',
         'pytest ends with status 0 on a run of those; the tally of the same run is red.',
         'nothing was skipped while it was collected',
         'in the whole of a tier every file of it comes to some test',
         'the process itself ended with the status pytest had when its tests were over',
         'in the whole of a tier, some judge judged something')
    says(7, '"Says first" is the first verdict that *stood* in the test, and that is not always the new one')
    says(9, 'every Python module of the spec that is not a test file, whatever it is called',
         'A judge is read twice, and what either reading finds is a removed rule line.',
         '`GIT_DIFF_OPTS`', '`diff.interHunkContext`',
         '**A judge that is renamed or deleted is every line of it removed**')
    guard = (REPOSITORY / 'scripts' / 'invariants_guard.py').read_text()
    assert 'A judge is read TWICE' in guard and 'WHAT THE GUARD DOES NOT SEE' in guard


def test_the_document_says_what_the_guard_sees_of_a_line_that_is_kept_and_what_nothing_sees_of_one_that_is_added():
    """THE REVIEW'S FINDINGS, as the document, the guard and the judge's own tests now say them.
    A line of code that is kept as text and is no longer the line it was is a removed rule
    line (it went through). And what an ADDED line does to the lines that are kept the guard
    does not see: it can switch a rule off, which the judge's teeth tests see, and it can
    LOOSEN one, which nothing sees. The document said that the teeth tests are what fails on
    an added line; that is true of the first and not of the second. Both halves are shown on
    the real judge in ``tests/test_invariants_guard_judge_rules.py``."""
    says(9, '**A line that is kept as text and is no longer the line of code it was is a removed rule line too**',
         'is three insertions and no deletion',
         'it is the line it was while it is still code (prose is not), and still the first line of a statement, a '
         'line that continues one, or a line inside a string, as it was',
         'The commit that makes a judge unreadable for the guard',
         '**What the guard does not see is what an added line does to the lines that are kept.**',
         'they can **switch it off**', 'they can **loosen it**',
         'That passes the guard **and every one of the judge\'s teeth tests**',
         '**what is added to a judge is held by the review of its diff**',
         'not by this hook, and not by the teeth tests alone',
         'The first line of defence for a rule that is deleted or switched off is its teeth test')
    says(8, 'Added lines can switch a rule off, and they can loosen one, and the guard sees neither, by design.',
         '**Nothing holds the second.**',
         'What is added to the specification is therefore read, line by line, by whoever reviews the change',
         '**Two additions are changed lines, and are asked for it**')
    for section_of_it in (8, 9):
        told = flat(section(section_of_it))
        for untrue in ('What fails on it is the judge\'s own teeth tests', 'Step 2 is what does',
                       'What the guard does not see is an added line.**'):
            assert untrue not in told, f'section {section_of_it} still says: {untrue}'
    guard = flat((REPOSITORY / 'scripts' / 'invariants_guard.py').read_text())
    for sentence in ('A LINE THAT IS KEPT AS TEXT AND IS NO LONGER THE LINE OF CODE IT WAS is a removed rule line '
                     'too', 'they can SWITCH IT OFF', 'they can LOOSEN it', 'That fails NOTHING',
                     'So what is ADDED to a judge is held by the review of the diff, line by line'):
        assert sentence in guard, sentence
    assert 'What sees that is the judge\'s own teeth tests' not in guard
    # The judge's own tests say of themselves what they cannot hold, and the guard's tests show both halves.
    teeth = flat((REPOSITORY / 'tests' / 'invariants' / 'test_execution_spec.py').read_text())
    assert 'A guard ADDED to a rule, which is what a tolerance for a known defect looks like, is noticed only if ' \
           'a trace of this file runs into it.' in teeth
    shown = (REPOSITORY / 'tests' / 'test_invariants_guard_judge_rules.py').read_text()
    for test in ('def test_one_added_line_can_switch_a_rule_off_and_that_is_for_the_judges_own_tests_to_see(',
                 'def test_added_lines_can_loosen_a_rule_and_neither_the_guard_nor_the_judges_own_tests_see_it(',
                 'def test_a_rule_line_of_the_real_specification_that_is_kept_as_text_is_removed('):
        assert test in shown, test
    # ... under whatever interpreter the hook runs under: the variable the document names is the tests' own.
    says(9, '`MMR_GUARD_PYTHON=/usr/bin/python3` runs every guard those tests start under that interpreter')
    assert "GUARD_PYTHON = os.environ.get('MMR_GUARD_PYTHON') or sys.executable" in shown
    # What git prints is read as git printed it, by both rules; and the guard asks for it so.
    says(9, 'Both rules read what git prints as git printed it.',
         'a name that git prints in quotes (one that holds a quote, or a byte outside ASCII) used to slip the first '
         'rule', 'And a line ends at a line feed and nowhere else')
    says(9, 'They are asked for with renames taken apart (`--no-renames`, BUG-455)',
         'a property file that is renamed to a name pytest does not collect is taken to be deleted')
    source = (REPOSITORY / 'scripts' / 'invariants_guard.py').read_text()
    assert ('["git", "diff", "--cached", "--name-only", "-z", "--no-renames",\n'
            '         "--diff-filter=ACMRD"],') in source
    assert 'splitlines()' not in source.split('"""', 2)[2].replace('``splitlines()``', '')
    # The override the document names is the one the guard reads.
    says(9, '`ALLOW_SPEC_REVISION=1` overrides it')
    assert 'os.environ.get("ALLOW_SPEC_REVISION") != "1"' in (REPOSITORY / 'scripts' / 'invariants_guard.py').read_text()
    # The rules and the causes are written one rule, and one list, a line: which is why a clause more, or a
    # cause more, is a changed line.
    judge = (REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py').read_text()
    assert "\n    'I3': ('a position that cannot be left', ('unplaced', 'final')),\n" in judge
    assert '\nCAUSES = (' in judge


def test_the_document_says_how_the_command_ends_and_what_a_tally_carries_beside_its_verdict():
    """The statuses of the command (the review of 2026-12-13: a failed ``mkdir`` ended it with
    1, the status of a red run, and a tally that could not be copied ended a GREEN run with
    1), what it does before it starts a process, and the two things a tally carries that are
    no part of its verdict: the event table and the digest of what was said. Each is held to
    what the command and the module say of themselves; that they DO it is held, by real runs,
    in ``tests/test_execution_model_tally.py``."""
    says(4, '**1 is the status of a run that is evidence and is red, and of nothing else**',
         'the status it ends with is read back off that tally',
         'Interrupted (SIGINT, SIGTERM, SIGHUP), it stops its processes and ends with **130**: there is no verdict.',
         'It writes no tally then, unless it was already writing one: that tally is the run\'s, the command says '
         'that it was not read to you, and it ends with 130 all the same.',
         '**Nothing ends a run but its tests ending, or you.**', 'the run as a whole has no deadline',
         'the next line the command prints is then a write that fails, and it stops its processes and ends with 2',
         '**What the command does before it runs anything.**', '**no process is started**')
    says(5, 'It ends with 1 for a red tally and for nothing else.',
         'in every process the harness\'s catalogue made of that tier the tier that was asked for',
         '**`over` is not empty in a green run of a whole tier.**', 'A whole run of tier 2 in four processes says '
                                                                     '`FN-K 16`',
         '**It does not change when one more verdict stands in a test that passes**',
         'It is no part of the verdict on a run.',
         'of a test that was not run to its end, why it was not')
    says(7, 'If the command ended with 2 and wrote no tally, it says why on its last lines')
    runner = flat((REPOSITORY / 'scripts' / 'run_execution_model.sh').read_text().replace('#', ' '))
    for sentence in ('1 is the status of a run that IS evidence and is red, and of nothing else',
                     '130 interrupted (SIGINT, SIGTERM, SIGHUP)', 'ends "$says"', 'ends 130', "trap '' PIPE",
                     'interrupted while the tally of the run was being written',
                     'no process of it is started', '--timeout=900',
                     'every test is bounded (pytest\'s --timeout, 900 s), and the run as a whole is not'):
        assert sentence in runner, sentence
    module = (REPOSITORY / 'tests' / 'execution_model' / 'tally.py').read_text()
    assert 'def collected_whole(' in module and 'def said_digest(' in module and "'events': " in module
    # The eight things that make a run evidence, one bullet each: none can go.
    evidence = section(5).split('What makes a run evidence')[1].split('The rest of it:')[0]
    bullets = [flat(each).strip() for each in re.split(r'^\* ', evidence, flags=re.MULTILINE)[1:]]
    for at, opens in enumerate((
            'the tier was collected whole, in one process with no shard, before anything ran;',
            'nothing was skipped while it was collected',
            'every process that was given files wrote its part, in the tier and the shard it was started as',
            'in every process the harness\'s catalogue made of that tier the tier that was asked for',
            'every process ran every test it collected, and the recorder had no fault;',
            'the readings of a process agree',
            'between them the processes ran every test of the whole collection and no other',
            '`trader` and the harness were imported from this tree;',
            'in the whole of a tier, some judge judged something.')):
        assert bullets[at].startswith(opens), (at, bullets[at][:80])
    assert len(bullets) == 9
    # The two tests whose verdicts are beyond a ceiling on purpose say 3 and 1 of them (held where the recorder
    # is: tests/test_execution_model_tally.py), in each of four processes. (FN-K's since BUG-05 closed FN-J, whose
    # they were: 4 and 1.)
    measured = flat(TEXT.split('<!-- TALLY: measured -->')[1].split('<!-- /TALLY -->')[0])
    assert 'And `over` is FN-K 16: the two tests of the exploration that see a verdict beyond a ceiling stand (3 ' \
           'and 1 of them), in each of the four processes.' in measured and 16 == 4 * (3 + 1)
    exploration = (REPOSITORY / seeds.EXPLORE).read_text()
    for test in ('def test_a_finding_answers_for_no_more_than_is_on_record_for_it_in_that_sequence(',
                 'def test_a_verdict_that_is_new_stands_in_the_sequence_it_is_new_in_and_in_no_other('):
        assert test in exploration, test


def test_what_the_document_says_a_tier_runs_and_a_tally_holds_is_what_they_are():
    for name in tally.files_of(3):
        assert f'`{name}`' in section(4), name
    says(4, 'are the default suite\'s and are not run by this command',
         'ends with **0** when the run is green, **1** when it is red, and **2** when the run is evidence of nothing')
    for status, word in ((0, 'GREEN'), (1, 'RED'), (2, 'EVIDENCE OF NOTHING')):
        assert f'**{word}** (status {status})' in section(5)
    # Every field of a tally that the document explains is a field of one, and what it leaves to its prose
    # is the verdict on the run and what was asked for.
    made = tally.merge(2, [('tests/a.py',)], tally.Part(collected=(), tier='2', exitstatus=0), [tally.Part(
        collected=(), tier='2', exitstatus=5)])
    explained = set(re.findall(r'`(\w+)`', ' '.join(row[0] for row in rows(section(5)))))
    assert explained <= set(made) and {'answered', 'over', 'stood', 'red', 'digest', 'tests', 'judged'} <= explained
    assert set(made) - explained == {'about', 'green', 'tier', 'shards', 'whole', 'partial', 'faults'}


# ---------------------------------------------------------------------------
# The claim, the limits and the triage
# ---------------------------------------------------------------------------

def test_the_document_states_the_claim():
    says(1, '**every** sequence of at most `depth` symbols', 'produces **no verdict** from the specification',
         'other than verdicts that a pinned finding answers for: by an exact predicate on the structured record, '
         'counted, and within a ceiling that is on record for that sequence', 'Nothing is sampled.',
         '**The single-step product.**', '**The chokepoint table.**', '**The specification\'s own obligations**',
         '**The kill matrix.**', '**The reach ledger.**', '**It is not a proof.**')


# Each limit of the claim -> what it SAYS: its heading, and under it the sentences that make it the limit it
# is. (The review of 2026-12-13: only the bold headings were held. Under "**One request at a time.**" the
# document could say that two requests racing ARE explored, under "**The broker is a model.**" that the replay
# of a recorded session HAS been done, and under "**The AutoExecutor is not in the loop**" that the clamp is
# INSIDE every claim, with every test green; and a limit with no heading in this list could go whole.)
LIMITS = {
    '**It is bounded.**': (
        'A defect that needs a fourth step, a third instrument, a fractional quantity or a spread is not found.',
        '"Every sequence" is every sequence over an alphabet somebody chose',
        'are in no alphabet, and only the single-step product holds them.'),
    '**The broker is a model.**': (
        '`tests/execution_model/gateway.py` is not IBKR.',
        'A model that is wrong about IBKR in the direction the code is wrong passes; one that is wrong the other '
        'way reports defects that are not there.',
        'Every behaviour it has without a measurement is a row of `tests/execution_model/UNVERIFIED.md`, and a '
        'verdict that stands is tagged with the rows its world rested on.',
        'Replaying a recorded paper-gateway session against the gateway (section 11) has not been done.',
        '**The paper smoke test stays necessary.**'),
    '**One request at a time.**': (
        'Two RPCs racing for the order lock are not explored.',
        'Thread schedules inside the lifecycle tracker are not explored at all: the harness waits for threads, it '
        'does not schedule them.'),
    '**Graceful death only.**': (
        'A restart is `Trader.shutdown()` and a new process on the same files; journals are flushed first.',
        'A process killed at an await is not modelled.'),
    '**The date is real.**': (
        'The risk gate\'s hourly and daily windows do not age with virtual time; the limits are set where they '
        'cannot bind unless a scenario says so.',),
    '**I1b observes the implementation\'s own gate.**': (
        'It can say the gate was shown too little.',
        'It cannot say the gate\'s arithmetic is right: that is the kernel properties\' job.'),
    '**The specification is behind the owner\'s decision 4 in two places, and the catalogue reaches neither.**': (
        'a put-back with the request\'s own side, type and price is counted as part of the request, and one that '
        'is cut to the position is a new order.',
        'The catalogue\'s 20 sequences with a put-back have neither, so the gate is green',
        'Held as exact observations and not revised'),
    '**Tier 1 runs on an in-memory event table.**': (
        'Its claim rests on tier 2 exploring the same scenarios on DuckDB and coming to the same record, to the '
        'digest.',),
    '**Not in the loop at all:**': (
        'the RPC transport (the ZMQ socket, transport faults and the client\'s side of a deadline; the server\'s '
        'dispatch, the codec and the error reply are production\'s own and are in it)',
        'everything that is published (tickers, PnL, book updates), the strategy service, the CLI, market-data '
        'streaming, position sizing, FX, options, futures, amount-sized orders, non-USD instruments, GTD orders.'),
    '**The AutoExecutor is not in the loop**': (
        '**The AutoExecutor is not in the loop**: the never-oversell clamp, the protective stop and strategy '
        'attribution are outside every claim here, and the seeded defect for the clamp (row D2 of the kill matrix) '
        'is a declared survivor.',),
    '**Four more things are not as they are in production.**': (
        'ib_async\'s request pacing is off (45 requests a second: a frame queued behind the throttle after '
        '`placeOrder` returned is not seen; one family of the soak turns it on).',
        'Logging is off, so what the code would only have logged is seen only where a rule looks for it.',
        'Quotes are snapshot ticks at one fixed price an instrument (10.00 and 20.00): no spread, no stream, no '
        '10197.',
        'And only *waiting* is virtual: every production timeout keeps its value, but the calendar and the '
        'lifecycle tracker\'s threads are real.',
        '`tests/execution_model/runtime.py` declares every replacement and what it could hide (`REPLACED`), and a '
        'test holds that list to what is really installed.'),
    '**A pinned finding is a suppressed verdict.**': (
        'The harness is green *with* the findings of section 10 pinned.',
        'Each is a place where the code leaves the specification; none of those has been signed off, and none has '
        'been tried against the paper gateway.',
        'The ones a merged fix unit closed are no longer pinned: section 10 lists them last, each with the unit '
        'that closed it.'),
    '**Six rows of the kill matrix are declared gaps.**': (
        'One defect nothing sees (D2), and five the harness goes red on without naming the rule (R6, P2, P5, P5b, '
        'P13).',),
    'branches of the placement functions are taken by no sequence.**': (
        'A branch no sequence takes is a branch the model says nothing about, however green it is.',),
    '**The soak samples.**': ('Tier 3\'s walks see what they happen to draw.',),
    '**The specification is code and can be wrong.**': (
        'It was, in every prototype of this harness, several times.',
        'Its teeth tests and the kill matrix bound that risk; they do not remove it.'),
}


def limits_of_the_document() -> list:
    """The limits of section 2 as the document lists them: one bullet each, flattened."""
    body = section(2).split('Read this before quoting a green run to anyone.')[1]
    return [flat(each).strip() for each in re.split(r'^\* ', body, flags=re.MULTILINE)[1:]]


@pytest.mark.parametrize('limit', sorted(LIMITS))
def test_the_document_states_what_the_harness_cannot_show(limit):
    """Each limit, by its heading AND by what it says: every sentence of it that this table
    holds is in the bullet the heading opens, word for word. A limit that is taken out of the
    document takes its entry out of this table, and somebody reads that; and one whose words
    are turned round under a heading that is kept fails here."""
    (bullet,) = [each for each in limits_of_the_document() if limit in each]
    for sentence in LIMITS[limit]:
        assert flat(sentence) in bullet, f'under {limit} the document no longer says: {sentence!r}'


def test_every_limit_of_the_document_is_held_and_every_limit_of_the_design_is_among_them():
    """No bullet of section 2 is outside the table above (a limit added to the document is
    held from the day it is added, and none can go unseen), each bullet opens with what it
    is, in bold, and the nine limits the design names are all there."""
    bullets = limits_of_the_document()
    assert len(bullets) == 15 and len(LIMITS) == 16         # (the AutoExecutor is in the bullet of what is not
    #                                                          in the loop, and is held by its own words)
    held = {limit: [each for each in bullets if limit in each] for limit in LIMITS}
    assert all(len(found) == 1 for found in held.values()), {limit: len(found) for limit, found in held.items()}
    covered = {found[0] for found in held.values()}
    assert covered == set(bullets), [each[:60] for each in bullets if each not in covered]
    assert all(each.startswith('**') for each in bullets), [each[:60] for each in bullets]
    # FINAL.md, section 13: bounded; the broker is a model; one request at a time; graceful death only; the
    # date is real; I1b observes the implementation's gate; tier 1 on an in-memory event store; not in the loop
    # (and the AutoExecutor); the specification is code and can be wrong.
    design = ('**It is bounded.**', '**The broker is a model.**', '**One request at a time.**',
              '**Graceful death only.**', '**The date is real.**', '**I1b observes the implementation\'s own gate.**',
              '**Tier 1 runs on an in-memory event table.**', '**Not in the loop at all:**',
              '**The AutoExecutor is not in the loop**', '**The specification is code and can be wrong.**')
    assert set(design) <= set(LIMITS)


def test_what_a_limit_says_is_not_built_is_not_in_the_tree():
    """A limit is a statement about the tree, and where the tree can answer for it, it does:
    the day one of these is built, this fails, and the limit is taken out with what replaces
    it. The replay of a recorded gateway session has no file; the AutoExecutor has no
    specification, and the seeded defect for its clamp is a declared survivor that nothing
    sees; tier 1 is played on the table that is kept in memory and the tiers above it on
    production's; every replacement is declared; and what the gateway does without a
    measurement has its file."""
    for built_later in ('tests/test_execution_model_gateway_conformance.py', 'scripts/record_gateway_session.py',
                        'tests/execution_model/transcripts', 'tests/invariants/executor_spec.py'):
        assert not (REPOSITORY / built_later).exists(), (
            f'{built_later} is there: bring section 2 and section 11 of the document along')
    survivor = seeds.SEEDS['D2']
    assert survivor.kind == seeds.SURVIVOR and not survivor.trips
    assert [catalogue.events(tier) for tier in (1, 2, 3)] == ['memory', 'duckdb', 'duckdb']
    from execution_model import runtime
    assert len(runtime.REPLACED) >= 10 and (REPOSITORY / 'tests' / 'execution_model' / 'UNVERIFIED.md').is_file()
    says(11, 'Replay of a recorded paper-gateway session against the simulated gateway.',
         'Until it exists every verdict that turns on broker semantics rests on documentation.',
         '**The AutoExecutor**: its specification')


def test_the_document_says_how_a_failure_is_triaged_and_how_the_harness_is_added_to():
    says(7, '**1. Is the run evidence?**', '**2. Which test is red, and what did it say first?**',
         '**3. What kind of red is it?**', '**4. Whose fault is the verdict?**', '**5. What to do with it.**',
         '**Taking a record again is a reviewed act.**',
         'Never bend the specification, the gateway or the harness around it, and never skip the step.')
    assert [line for line in section(8).splitlines() if line.startswith('### ')] == [
        '### A symbol', '### A rule', '### A seed']
    says(9, '**In a judge**', '**it is every removed line of code.**')
    headings = re.findall(r'^## (\d+)\. (.+)$', TEXT, re.MULTILINE)
    assert [int(number) for number, _title in headings] == list(range(1, 12))
    says(11, 'Replay of a recorded paper-gateway session', 'Triage of the findings', 'Structured answers in production',
         '`observe.disclosed_ids`', 'The AutoExecutor', 'Faults, crash points, concurrency, depth',
         'Mutation testing of the orchestration')
