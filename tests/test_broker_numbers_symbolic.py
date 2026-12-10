"""The broker-number readers, checked symbolically.

``tests/invariants/test_broker_numbers.py`` states what ``num`` /
``num_or_none`` / ``is_unset`` / ``reported`` must do and samples it with
Hypothesis. This runs CrossHair over the same statements, written as ``deal``
contracts on typed wrappers (``tests/broker_number_contracts.py``): the solver
looks for ANY ``None`` / ``bool`` / ``int`` / ``float`` / ``str`` /
``Decimal`` that breaks one, rather than drawing examples. It is how the
integer spelling of IBKR's unset sentinel (a 309-digit int equal to the
largest double) was found to matter.

It is a bounded search, not a proof: a clean result means "no counterexample
within the budget". The second test is what makes that worth something - the
same search over a deliberately wrong copy of the readers finds the planted
defect inside the same budget.

The search budget per wrapper is ``MMR_CROSSHAIR_SECONDS`` (default 2, so the
whole file costs about half a minute of one CPU; run it with 30 for a
deliberate pass). A slow machine cannot turn a pass into a failure: only a
counterexample fails. The planted-defect searches are given a long budget and
stop at the first counterexample, which takes a second or two.
"""
import os
import pathlib
import subprocess
import sys

import pytest

pytest.importorskip('crosshair')

from broker_number_contracts import CONTRACTS

TESTS = pathlib.Path(__file__).resolve().parent
REPO = TESTS.parent
BUDGET_S = os.environ.get('MMR_CROSSHAIR_SECONDS', '2')

pytestmark = pytest.mark.skipif('MUTANT_UNDER_TEST' in os.environ, reason='runs CrossHair in a subprocess; not under mutmut')


def _crosshair(target, *, search_path, budget_s=BUDGET_S):
    """Run ``crosshair check`` on one wrapper; ``(exit code, what it printed)``."""
    environment = {**os.environ, 'PYTHONINTMAXSTRDIGITS': '1000000',
                   'PYTHONPATH': os.pathsep.join([*map(str, search_path), str(REPO)])}
    run = subprocess.run(
        [sys.executable, '-m', 'crosshair', 'check', f'broker_number_contracts.{target}',
         '--per_condition_timeout', str(budget_s)],
        cwd=search_path[0], env=environment, capture_output=True, text=True)
    return run.returncode, (run.stdout + run.stderr).strip()


@pytest.mark.parametrize('target', CONTRACTS)
def test_no_value_a_broker_field_can_hold_breaks_a_reader(target):
    code, printed = _crosshair(target, search_path=[TESTS])
    assert code == 0 and not printed, printed


# (what is wrong, the reader's line as it is, the line as broken, the wrapper that must object)
WRONG_READERS = [
    ('the unset sentinel counts as a number',
     '    return None if number == UNSET_DOUBLE else number', '    return number', 'as_float'),
    ('True counts as one share',
     '    if value is None or isinstance(value, bool):\n        return None\n    try:\n        number = float(value)',
     '    if value is None:\n        return None\n    try:\n        number = float(value)', 'num'),
    ('num_or_none lets a NaN through',
     '    return None if number is None or math.isnan(number) else number',
     '    return None if number is None else number', 'num_or_none'),
    ('a NaN handed to num becomes the default',
     '    number = _as_float(value)\n    return default if number is None else number',
     '    number = _as_float(value)\n    return default if number is None or number != number else number', 'num'),
    ('a reported zero takes the default',
     '    return default if value is None else float(value)', '    return default if not value else float(value)', 'reported'),
]


@pytest.mark.parametrize('what, right, wrong, target', WRONG_READERS, ids=[row[0] for row in WRONG_READERS])
def test_the_search_finds_a_planted_defect(tmp_path, what, right, wrong, target):
    source = (REPO / 'trader' / 'common' / 'ib_compat.py').read_text()
    assert source.count(right) == 1, 'ib_compat.py changed: update the planted defect'
    (tmp_path / 'ib_compat_wrong.py').write_text(source.replace(right, wrong))
    wrappers = (TESTS / 'broker_number_contracts.py').read_text()
    assert wrappers.count('from trader.common import ib_compat') == 1
    (tmp_path / 'broker_number_contracts.py').write_text(
        wrappers.replace('from trader.common import ib_compat', 'import ib_compat_wrong as ib_compat'))

    code, printed = _crosshair(target, search_path=[tmp_path], budget_s=45)

    assert code != 0 and 'error: false when calling' in printed, f'{what}: CrossHair found nothing ({printed!r})'
