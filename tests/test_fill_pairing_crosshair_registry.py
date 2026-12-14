"""The comment in scripts/crosshair_check.py that says what an OK from the
CrossHair gate means for trader/data/fill_pairing.py reasons over a table
that is executed: SEEDED_DEFECTS in tests/test_fill_pairing_contracts.py,
where each of the defects is refused by the function's own contract.

This file holds the comment to that table: where it says the defects are,
how many it says there are, and how many of each kind it draws its two
conclusions from.

It is a file of its own, and not a test beside the table, because the file
with the table is in the mutation oracle (pyproject.toml,
pytest_add_cli_args_test_selection). A mutation run copies tests/ and trader/
into its working directory and not scripts/: a test that read the registry
from there would fail the clean run of scripts/run_mutation.sh before a
single mutant was tried.
"""
import pathlib
import re

from test_fill_pairing_contracts import SEEDED_DEFECTS, _ARITHMETIC_AND_AMOUNT

REPO = pathlib.Path(__file__).resolve().parent.parent


def _comment():
    """The registry's text with the comment marks and the line breaks taken out."""
    return ' '.join((REPO / 'scripts' / 'crosshair_check.py').read_text().replace('#', ' ').split())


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


def test_this_file_and_no_test_of_the_table_s_file_reads_the_registry():
    """The reason this file exists, held: it is not in the mutation oracle,
    and the file that is does not open scripts/crosshair_check.py."""
    oracle = re.search(r'pytest_add_cli_args_test_selection\s*=\s*\[(.*?)\]',
                       (REPO / 'pyproject.toml').read_text(), re.S).group(1)
    assert '"tests/test_fill_pairing_contracts.py"' in oracle
    assert 'test_fill_pairing_crosshair_registry' not in oracle
    table_file = (REPO / 'tests' / 'test_fill_pairing_contracts.py').read_text()
    assert 'read_text' not in table_file and 'open(' not in table_file
