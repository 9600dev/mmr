"""The comment in scripts/crosshair_check.py that says what an OK from the
CrossHair gate means for trader/data/fill_pairing.py reasons over a table
that is executed: SEEDED_DEFECTS in tests/test_fill_pairing_contracts.py,
where each of the defects is refused by the function's own contract.

This file holds the comment to that table: where it says the defects are,
how many it says there are, and how many of each kind it draws its two
conclusions from.

It also holds the comment to ITSELF and to what is pinned, because that is
how it went stale. The comment has a table of its own - the verdicts of
CrossHair that differ from one measurement to the next - and sentences
around it that count the table's columns and rows; and the counterexamples
CrossHair printed are pinned beside SEEDED_DEFECTS. A later measurement
found a defect the comment listed as never found: the sentence said six
verdicts differ where there were seven, and no test could tell. Now the
counts are read off the table, every row is one of the seventeen defects of
the arithmetic and the amount, and a counterexample cannot be pinned for a
defect unless the comment quotes it and shows a measurement that found it.

The docstring of trader/data/fill_pairing.py says the same things in fewer
words. It is held to the comment in the one way a test can: either it is
the text that agrees with the comment, or the comment says that it is not.

It is a file of its own, and not a test beside the table, because the file
with the table is in the mutation oracle (pyproject.toml,
pytest_add_cli_args_test_selection). A mutation run copies tests/ and trader/
into its working directory and not scripts/: a test that read the registry
from there would fail the clean run of scripts/run_mutation.sh before a
single mutant was tried.
"""
import pathlib
import re

from test_fill_pairing_contracts import PINNED_COUNTEREXAMPLES, SEEDED_DEFECTS, _ARITHMETIC_AND_AMOUNT
from trader.data import fill_pairing

REPO = pathlib.Path(__file__).resolve().parent.parent

_STEPS = ('closed_against_lot', 'extended_lot', 'merged_exit')
_RUNS = re.compile(r'\d+/\d+')
_NUMBER = {2: 'two', 3: 'three', 4: 'four', 5: 'five', 6: 'six', 7: 'seven', 8: 'eight', 9: 'nine',
           10: 'ten', 11: 'eleven', 12: 'twelve'}

# The rows of the comment's own table - the verdicts that differ from one
# measurement to another: the function, the words the comment calls the row
# by, and the defect of SEEDED_DEFECTS it is.
_ROWS_THAT_DIFFER = [
    ('closed_against_lot', 'half the PnL', 'half the PnL'),
    ('closed_against_lot', 'one and a half times the PnL', 'one and a half times the PnL'),
    ('extended_lot', 'the higher of the two prices as the basis', 'the basis is the higher of the two prices'),
    ('extended_lot', 'the basis unchanged', 'the basis does not move'),
    ('extended_lot', "the new fill's price", 'the basis is the price of the new fill'),
    ('merged_exit', 'at its latest partial', 'the exit is priced at its latest partial'),
    ('merged_exit', 'at its first partial', 'the exit is priced at its first partial'),
]


def _comment():
    """The registry's text with the comment marks and the line breaks taken out."""
    return ' '.join((REPO / 'scripts' / 'crosshair_check.py').read_text().replace('#', ' ').split())


def _table():
    """The table in the comment: the heads of its columns, one per
    measurement, and its rows - the function, the words the row is called
    by and one cell per column, (verdict, runs): ('found', '4/4'),
    ('clean', '') where no count is on record, ('.', '') where the
    measurement did not run the defect."""
    lines = [line.strip().lstrip('#').strip()
             for line in (REPO / 'scripts' / 'crosshair_check.py').read_text().splitlines()]
    top = next(index for index, line in enumerate(lines) if line.split()[:2] == ['package', 'reviewer'])
    end = next(index for index, line in enumerate(lines) if index > top and line.startswith('(a dot'))
    rows, function, label = [], None, []
    for line in lines[top + 1:end]:
        words = line.split()
        if len(words) == 1 and words[0] in _STEPS:              # a function, on a line of its own
            function = words[0]
            continue
        cells = []
        while words and (words[-1] in ('found', 'clean', '.') or _RUNS.fullmatch(words[-1])):
            word = words.pop()
            cells.append((words.pop(), word) if _RUNS.fullmatch(word) else (word, ''))
        label += words                                         # a row may begin on the line before
        if cells:
            rows.append((function, ' '.join(label), cells[::-1]))
            label = []
    assert label == [], f'the table ends in the middle of a row: {label}'
    return lines[top].split(), rows


def test_the_comment_says_where_the_defects_are_and_how_many():
    assert f'the {len(SEEDED_DEFECTS)} of SEEDED_DEFECTS in tests/test_fill_pairing_contracts.py' in _comment()
    assert len(SEEDED_DEFECTS) == 37


def test_the_two_conclusions_of_the_comment_are_drawn_from_the_counts_of_the_table():
    """Found in every run: the row readers, the shares, the unknown prices,
    the sign. Found in some runs and not in others, or in none: the
    arithmetic and the amount - the defects the table also puts through the
    books of the ledger."""
    kinds = [seen_through for _name, _defect, seen_through, *_rest in SEEDED_DEFECTS]
    found_every_time = sum(1 for kind in kinds if kind in ('reader', 'shares', 'unknown price', 'sign'))
    comment = _comment()
    assert f'Found in every run that was made of them, {found_every_time} defects' in comment
    assert f'Found in some runs and not in others, or in none, {len(_ARITHMETIC_AND_AMOUNT)} defects' in comment
    assert found_every_time + len(_ARITHMETIC_AND_AMOUNT) == len(SEEDED_DEFECTS)
    for kind, counted in (('row readers and summed_pnl, all 10', 'reader'), ('the SHARES, all 6', 'shares'),
                          ('the UNKNOWN PRICES, all 3', 'unknown price'),
                          ('the ARITHMETIC of extended_lot, 6', None), ('the ARITHMETIC of merged_exit, 5', None),
                          ('the AMOUNT of realized PnL in closed_against_lot, 6', 'amount')):
        assert kind in comment, kind
        if counted is not None:
            assert kinds.count(counted) == int(kind.rsplit(' ', 1)[1]), kind
    arithmetic = [name for name, _defect, seen_through, *_rest in SEEDED_DEFECTS if seen_through == 'arithmetic']
    assert (arithmetic.count('extended_lot'), arithmetic.count('merged_exit')) == (6, 5)


def test_the_sentences_around_the_comment_s_table_count_what_the_table_holds():
    """How many measurements, how many verdicts that differ, and which runs
    of one measurement disagreed with each other: each number in the text is
    read off the table, so a row or a column added to one and not to the
    other fails here. (The text said six verdicts differ when a fourth
    measurement had made it seven.)"""
    heads, rows = _table()
    comment = _comment()
    assert heads == ['package', 'reviewer', 'follow-up', 'verifier', 'second']
    assert f'The same defects were measured {_NUMBER[len(heads)]} times with the same command' in comment
    assert f'Between measurements {_NUMBER[len(rows)]} verdicts differ, in both directions' in comment
    assert [(function, label) for function, label, _cells in rows] == [
        (function, label) for function, label, _defect in _ROWS_THAT_DIFFER]
    for function, label, cells in rows:
        assert len(cells) == len(heads), f'{function}, {label}: a cell for every measurement'
        verdicts = [verdict for verdict, _runs in cells]
        assert 'found' in verdicts and 'clean' in verdicts, f'{function}, {label}: no two measurements differ'
    # In both directions: found by the first measurement and not by a later one, and the reverse.
    assert {cells[0][0] for _function, _label, cells in rows} == {'found', 'clean'}
    # Runs of ONE measurement that disagreed: the cells that are not n in n.
    mixed = [runs for _function, _label, cells in rows for _verdict, runs in cells
             if runs and len(set(runs.split('/'))) == 2]
    assert f'with {_NUMBER[len(mixed)]} exceptions that the table shows ({" and ".join(mixed)})' in comment


def test_every_row_of_the_comment_s_table_is_a_defect_of_the_arithmetic_or_of_the_amount():
    """The verdicts that differ are all among the seventeen defects the
    comment calls weak evidence, each of them once: a verdict that changed
    for a defect in the shares, an unknown price or the sign would take back
    the comment's first conclusion, and has to be written there."""
    seventeen = [(name, defect) for name, defect, _wrong in _ARITHMETIC_AND_AMOUNT]
    listed = [(function, defect) for function, _label, defect in _ROWS_THAT_DIFFER]
    assert len(set(listed)) == len(listed) and set(listed) <= set(seventeen)


def test_a_pinned_counterexample_is_quoted_by_the_comment_and_its_defect_is_shown_as_found():
    """What went stale. The comment listed one and a half times the PnL
    under the defects no run had found; the next measurement produced a
    counterexample for it. Every counterexample that is pinned beside the
    table (PINNED_COUNTEREXAMPLES) is quoted in the comment, call for call,
    and its defect is a row of the comment's table with a measurement that
    found it - so one cannot be pinned while the comment says otherwise."""
    comment = _comment()
    _heads, rows = _table()
    label_of = {(function, defect): label for function, label, defect in _ROWS_THAT_DIFFER}
    found_by_some = {(function, label) for function, label, cells in rows
                     if 'found' in [verdict for verdict, _runs in cells]}
    assert len(PINNED_COUNTEREXAMPLES) >= 3
    for name, defect, call, _printed in PINNED_COUNTEREXAMPLES:
        quoted = f"{name}({', '.join(repr(number) for number in call)})"
        assert quoted in comment, f'{quoted} is pinned and not quoted'
        assert (name, defect) in label_of, f'{name}, {defect}: pinned, and no row of the table'
        assert (name, label_of[(name, defect)]) in found_by_some


def test_the_module_docstring_agrees_with_the_comment_or_the_comment_says_that_it_does_not():
    """Two texts say what an OK means: the comment, and WHAT THEY DO NOT SAY
    in the docstring of trader/data/fill_pairing.py. The docstring was
    written from the first measurement and gives its verdicts as facts. One
    of two states is honest, and this holds the pair to one of them:

      * the docstring is still that text, and the comment says so - that the
        docstring gives the first measurement's verdicts and that the
        comment is the later one;
      * the docstring says what the comment says - a verdict on one defect
        is not a fixed fact, the table is in the registry - and the comment
        no longer calls it the older text.

    Brought in line by halves - the docstring rewritten and the remark left
    standing, or the remark taken out over the old docstring - it fails. In
    the second state the docstring gives no count of its own that a later
    measurement would make wrong: if it names how many verdicts differ, it
    is the number of rows of the table."""
    docstring = ' '.join(fill_pairing.__doc__.split())
    comment = _comment()
    first_measurement = 'says nothing about how much is realised' in docstring
    in_line = 'is not a fixed fact' in docstring and 'scripts/crosshair_check.py has the table' in docstring
    remark = 'still gives the verdicts of the first measurement as if they were fixed' in comment
    assert first_measurement != in_line, 'the docstring is neither the first text nor the one in line'
    assert remark == first_measurement
    # In either state the docstring counts the defects, and they are the table's.
    counted = re.search(r'(\d+) defects in the two row readers and the four steps', docstring)
    assert counted is not None and int(counted.group(1)) == len(SEEDED_DEFECTS)
    if in_line:
        _heads, rows = _table()
        assert 'SEEDED_DEFECTS in tests/test_fill_pairing_contracts.py' in docstring
        counted = re.search(r'(\d+|three|four|five|six|seven|eight|nine|ten|eleven|twelve) verdicts differ',
                            docstring, re.I)
        assert counted is None or counted.group(1).lower() == _NUMBER[len(rows)]
        for no_longer in ('seven of eight found', 'six of seven found', 'No defect in the AMOUNT found'):
            assert no_longer not in docstring


def test_this_file_and_no_test_of_the_table_s_file_reads_the_registry():
    """The reason this file exists, held: it is not in the mutation oracle,
    and the file that is does not open scripts/crosshair_check.py."""
    oracle = re.search(r'pytest_add_cli_args_test_selection\s*=\s*\[(.*?)\]',
                       (REPO / 'pyproject.toml').read_text(), re.S).group(1)
    assert '"tests/test_fill_pairing_contracts.py"' in oracle
    assert 'test_fill_pairing_crosshair_registry' not in oracle
    table_file = (REPO / 'tests' / 'test_fill_pairing_contracts.py').read_text()
    assert 'read_text' not in table_file and 'open(' not in table_file
