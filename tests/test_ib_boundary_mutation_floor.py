"""Is a fall in the mutation score of the IB-boundary modules a failed gate?

``trader/common/ib_compat.py``, ``trader/trading/order_acceptance.py`` and
``trader/trading/book.py`` are in mutmut's scope (pyproject.toml,
``[tool.mutmut] only_mutate``): the readers every broker number passes
through, the verdict that decides whether a displaced stop is re-placed, the
open-order count behind ``max_open_orders``.

Being in the scope means their mutants are generated and run. Whether a run
PASSES is another list: ``scripts/mutation_score.py --check`` compares a run
with ``scripts/mutation_baseline.json`` and judges the modules that file
records - and no others. A module in the scope with no recorded floor is
measured, printed and never judged: every one of its mutants can survive and
the gate says ``OK``. That is the state these three were integrated in, and
the state of every module that entered the scope after the last recording.

Recording a floor is a human-reviewed act after a full mutation pass whose
numbers have been seen twice (``check_against_baseline``'s docstring), so
this file records none. It states what has to be true once one is: a run in
which no test kills a single mutant of one of these modules is a FAILED gate.
Until then that statement is a strict xfail; the recording - or a gate that
refuses a scope module with no floor - expires it.
"""
import importlib.util
import json
import pathlib
import re

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent

MODULES = ('trader/common/ib_compat.py', 'trader/trading/order_acceptance.py', 'trader/trading/book.py')
# One that has had a floor since the gate existed: the control for the statement below.
FLOORED = 'trader/trading/order_math.py'

NO_FLOOR = ('NEW-WP-08-3: a module in the mutation scope with no floor in scripts/mutation_baseline.json is not '
            'judged by the gate - a run in which every one of its mutants survives is reported "mutation gate OK"')


def _gate():
    spec = importlib.util.spec_from_file_location('mutation_score', REPO / 'scripts' / 'mutation_score.py')
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _scope():
    block = re.search(r'only_mutate\s*=\s*\[(.*?)\]', (REPO / 'pyproject.toml').read_text(), re.S)
    assert block, 'could not locate only_mutate in pyproject.toml'
    return set(re.findall(r'"([\w/.]+\.py)"', block.group(1)))


def _a_run_where_every_mutant_survives_in(module):
    """A complete run: each module that has a floor exactly at its recorded
    numbers, and ``module`` with 173 mutants of which no test killed one."""
    gate = _gate()
    recorded = json.loads(gate.BASELINE.read_text())['modules']
    run = {name: {'killed': entry['killed'], 'survived': entry['survived'], 'timeout': entry.get('timeout', 0)}
           for name, entry in recorded.items()}
    run[module] = {'killed': 0, 'survived': 173, 'timeout': 0}
    return gate, run


def test_the_three_modules_are_in_the_mutation_scope():
    # The premise of everything below: a module outside the scope has no mutants to judge.
    assert set(MODULES) <= _scope()
    assert FLOORED in _scope()


def test_the_run_at_the_recorded_numbers_passes_and_a_dead_floored_module_fails_it(capsys):
    # The control: the run built here is one the gate accepts, and the same change that is made to the
    # three modules below - not one mutant killed - fails it for a module that has a floor.
    gate = _gate()
    recorded = json.loads(gate.BASELINE.read_text())['modules']
    at_the_floor = {name: {'killed': entry['killed'], 'survived': entry['survived'], 'timeout': entry.get('timeout', 0)}
                    for name, entry in recorded.items()}
    assert gate.check_against_baseline(at_the_floor) == 0
    gate, run = _a_run_where_every_mutant_survives_in(FLOORED)
    assert gate.check_against_baseline(run) == 1
    assert f'mutation gate FAILED [{FLOORED}]' in capsys.readouterr().err


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=NO_FLOOR)
@pytest.mark.parametrize('module', MODULES)
def test_a_run_in_which_no_mutant_of_the_module_is_killed_fails_the_gate(module):
    gate, run = _a_run_where_every_mutant_survives_in(module)
    assert gate.check_against_baseline(run) == 1, (
        f'{module}: 173 mutants, none killed, and the gate reported OK - the module has no floor')
