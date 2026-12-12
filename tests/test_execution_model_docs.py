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

It reads the document and the tree. It runs the command's own ``--help`` and, for the worked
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
    'FN-V': (('tests/invariants/test_execution_path.py',
              "@finding('FN-V', 'a first connect whose start-up sync the broker leaves unanswered dies"),
             ('tests/test_execution_model_table.py',
              "'FN-V: while the broker does not answer a positions or an open-orders request, new exposure is placed")),
    'FN-W': (('tests/invariants/test_execution_path.py',
              "@finding('FN-W', 'while the broker leaves positions requests unanswered"),
             ('tests/invariants/test_execution_chokepoint_table.py',
              "'FN-W: a US stock whose contract names one US venue as its route and ANOTHER as its listing")),
    'FN-AK': (('tests/test_execution_model_soak.py',
               "'FN-AK', 'A process that starts while the broker leaves the positions or the open-orders request"),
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
    assert kept <= in_the_document and len(kept) == 21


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
         'records this same finding under the id FN-V', 'The same mechanism is pinned as FN-AK by the soak',
         'FN-X, FN-Z and FN-ZZ are names the harness\'s own tests make up, with FN-NOBODY',
         'a change that says "fixes FN-W" does not say which')


def test_the_designs_findings_are_the_rows_of_their_table_and_none_is_called_fixed():
    design = section(10).split('### The design\'s findings')[1].split('### ')[0]
    assert [row[0] for row in rows(design) if row[0].startswith('FN-')] == list(findings.DESIGN)
    read = section(10).split('### Read in the code by the design')[1].split('### ')[0]
    assert [row[0] for row in rows(read) if row[0].startswith('FN-')] == [f'FN-{letter}' for letter in 'NOPQRS']
    # What the list says of all of them, before the first row: a pin is a debt.
    says(10, 'None has been fixed, none has been signed off, and none has been tried against the paper gateway.')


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


@pytest.mark.parametrize('tier, said', [(1, '538 sequences in 26 scenarios'), (2, '15,942 sequences in 121 scenarios'),
                                        (3, '27,899 sequences in 152 scenarios')])
def test_the_size_of_a_tier_is_what_the_catalogue_and_the_record_come_to(tier, said):
    scenarios = catalogue.scenarios(tier)
    sequences = sum(RECORD[scenario.name]['sequences'] for scenario in scenarios)
    assert f'{sequences:,} sequences in {len(scenarios)} scenarios' == said
    assert [row[2] for row in rows(section(1)) if row[0] == str(tier)] == [said]


def test_the_figures_of_the_product_the_table_the_matrix_and_the_ledger_are_the_trees():
    # The single-step product: what the catalogue is made of, and what the product's own file says it comes to.
    worlds = catalogue.environments(1, flags=1)
    assert (len(catalogue.SYMBOLS), len(catalogue.STARTS), len(worlds)) == (119, 8, 18)
    assert sum(1 for world in worlds if world.refuses) == 16 and catalogue.QUANTITIES == (40, 100, 150)
    says(1, 'in each of eighteen worlds (the nominal one, the extended session, and sixteen with one thing wrong)',
         '2,086 cells in tier 1', '(119 symbols x 8 starts x 18 worlds: 15,768 cells)')
    product = (REPOSITORY / seeds.PRODUCT).read_text()
    assert '2,086 cells in tier 1' in product and '15,768 of them cells' in product
    says(2, 'three order quantities (40, 100, 150)', 'sixteen worlds with one thing wrong')
    in_an_alphabet = {name for family in catalogue.FAMILIES.values() for name in family.alphabet}
    assert len([name for name in catalogue.SYMBOLS if name not in in_an_alphabet]) == 57
    says(2, "57 of the catalogue's 119 caller actions are in no alphabet")
    # The chokepoint table: its own file's statement.
    says(1, '9,000 cells, of which the restated rule places 840')
    assert '= 9,000 cells, and the rule places 840 of' in (REPOSITORY / seeds.TABLE).read_text()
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
    assert (ledger['reached'], ledger['branches'], len(ledger['functions'])) == (395, 640, 10)
    says(1, 'the ten placement functions the exploration takes (395 of 640)')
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
    says(10, f'In the 15,942 sequences of tier 2 the pinned findings answer for {sum(answered.values()):,} verdicts',
         ', '.join(f'{finding} {count:,}' for finding, count in by_size) + '.')
    assert sum(answered.values()) == 4718 and set(answered) <= set(listed())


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
    """THE REVIEW'S FINDING: the document called the 4,718 verdicts that predicates answer for
    in the exploration "the debt a green run carries". It carries more, and under another
    heading of a tally. The single-step product's three records hold what predicates answer
    for there (632), and what NO predicate answers for: in the worlds where a read goes
    unanswered two findings are pinned by the record itself, their verdicts stand, and the
    tests that play those worlds pass. So the figures are computed here from the records, as
    the exploration's are from its own, and the document is held to them."""
    records = product_records()
    cells = {name: sum(record[0] for record in table.values()) for name, table in records.items()}
    assert cells == {'PINNED': 2086, 'FULL': 15768, 'TOGETHER': 1218} and sum(cells.values()) == 19072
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
    assert by_size == [('FN-D', 322), ('FN-F', 171), ('FN-H', 139)]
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
    assert (len(aside), structure, placed, len(catalogue.RECORDS_SET_ASIDE), records) == (6, 252, 84, 3, 3)
    assert len(catalogue.SET_ASIDE_FOR) == 9 and set(catalogue.SET_ASIDE_FOR.values()) == {'FN-W', 'FN-Y', 'FN-AA'}
    says(1, '**Nine things are set aside from its columns**')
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
    assert answered >= exploration + 632 and product + table <= stood
    assert product >= 1948 + 256 + 128 and table >= 4 * 339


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
         'Importing `trader` makes `~/.config/mmr`, copies the bundled defaults into it where they are missing, and '
         'reads `logging.yaml` there.',
         'are given a HOME of their own, `home/` in the run\'s results directory',
         'a run of a tier reads and writes nothing under your `~/.config/mmr` or `~/.local/share/mmr`',
         'import `trader` under your HOME, as any test run does',
         '**Nothing runs any of them on a schedule.**')
    assert 'None of them touches' not in section(4)
    runner = (REPOSITORY / 'scripts' / 'run_execution_model.sh').read_text()
    config = (REPOSITORY / '.pre-commit-config.yaml').read_text()
    assert "nightly run's" not in runner and 'Nothing runs it on a schedule.' in runner
    assert 'and nightly' not in config and 'and nightly' not in section(4)
    # What production's import does is what production's code says it does.
    container = (REPOSITORY / 'trader' / 'container.py').read_text()
    assert "MMR_CONFIG_DIR = Path('~/.config/mmr').expanduser()" in container
    assert 'MMR_CONFIG_DIR.mkdir(parents=True, exist_ok=True)' in container and 'shutil.copy2(src, dest)' in container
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
         '**A judge that is renamed or deleted is every line of it removed**',
         '**What the guard does not see is an added line.**')
    says(8, 'one added line can switch a rule off, and the guard does not see it')
    guard = (REPOSITORY / 'scripts' / 'invariants_guard.py').read_text()
    assert 'A judge is read TWICE' in guard and 'WHAT THE GUARD DOES NOT SEE' in guard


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


LIMITS = ('**It is bounded.**', '**The broker is a model.**', '**The paper smoke test stays necessary.**',
          '**One request at a time.**', '**Graceful death only.**', '**The date is real.**',
          '**I1b observes the implementation\'s own gate.**', '**Tier 1 runs on an in-memory event table.**',
          '**Not in the loop at all:**', '**The AutoExecutor is not in the loop**',
          '**A pinned finding is a suppressed verdict.**', '**Six rows of the kill matrix are declared gaps.**',
          'branches of the placement functions are taken by no sequence.**', '**The soak samples.**',
          '**The specification is code and can be wrong.**')


@pytest.mark.parametrize('limit', LIMITS)
def test_the_document_states_what_the_harness_cannot_show(limit):
    """Each limit, by its words: a limit that is taken out of the document takes its line out of
    this list, and somebody reads that."""
    says(2, limit)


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
