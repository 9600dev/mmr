"""The two wrong-code lists of the gateway recovery still fit the code they are about.

``scripts/watchdog_shell_mutants.py`` (the bash watchdog) and
``scripts/gateway_glue_mutants.py`` (the trader's glue) each hold textual
changes that break one rule, and the test that must fail for each. They are
run by hand - a quarter of an hour, and three minutes - so nothing in the
suite noticed when one of them stopped fitting: an entry whose text is no
longer in the file is an entry that checks nothing (the runners say
``ANCHOR`` and fail, when somebody runs them), and a selector that names a
test which was renamed selects no test at all.

This file is the part that can be checked in a second, at every run: each
entry still finds its text exactly once, changes it, and names tests that
exist. It also holds the documents to the lists: the review of 2026-12-11
found three counts in CLAUDE.md that the code had outgrown ("five small
methods", "forty-seven wrong scripts", "six rules"), and a count nobody is
made to update is a count that will be wrong again.

It does NOT run the wrong versions. That is what the two scripts are for.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
import re

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'scripts' / f'{name}.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SHELL = _load('watchdog_shell_mutants')
GLUE = _load('gateway_glue_mutants')


def _words(selector):
    """The names a ``pytest -k`` expression asks for."""
    return [word for word in re.findall(r'[A-Za-z0-9_]+', selector) if word not in ('and', 'or', 'not')]


def test_every_wrong_script_still_fits_the_watchdog():
    script = SHELL.SCRIPT.read_text()
    names = [entry[0].split()[0] for entry in SHELL.MUTANTS]
    assert names == [f's{number:02d}' for number in range(1, len(names) + 1)]          # numbered, in order, no gap
    for name, old, new, selector in SHELL.MUTANTS:
        assert script.count(old) == 1, f'{name}: its text is in the script {script.count(old)} times, not once'
        assert old != new, f'{name}: changes nothing'
        assert _words(selector), f'{name}: names no test'


def test_every_wrong_script_names_tests_that_exist():
    tests = SHELL.TESTS.read_text()
    for name, _old, _new, selector in SHELL.MUTANTS:
        missing = [word for word in _words(selector) if word not in tests]
        assert not missing, f'{name}: nothing in {SHELL.TESTS.name} is called {missing}'


def test_every_wrong_version_of_the_glue_still_fits_its_file():
    names = [entry[0].split()[0] for entry in GLUE.MUTANTS]
    assert len(names) == len(set(names)), names
    for name, file, old, new, tests, selector in GLUE.MUTANTS:
        text = (ROOT / file).read_text()
        assert text.count(old) == 1, f'{name}: its text is in {file} {text.count(old)} times, not once'
        assert old != new, f'{name}: changes nothing'
        source = (ROOT / tests).read_text()
        missing = [word for word in _words(selector) if word not in source]
        assert not missing, f'{name}: nothing in {tests} is called {missing}'


def test_the_runner_that_asks_every_test_names_the_files_that_run_the_script():
    """``--every-test`` is how a rule that nothing holds is found. It has to
    run every file that executes the watchdog, or a survivor means less than
    it says."""
    sandbox, own_harness = 'from gateway_watchdog_sandbox import', "WATCHDOG = ROOT / 'scripts/ib_gateway_watchdog.sh'"
    executing = sorted(path.name for path in (ROOT / 'tests').glob('test_*.py')
                       if path != Path(__file__).resolve()
                       and (sandbox in path.read_text() or own_harness in path.read_text()))
    asked = sorted(path.name for path in SHELL.EVERY_TEST + [SHELL.PORT_TESTS])
    assert executing == asked


PYTEST_SAYS = '''\
........................................................................ [ 85%]
...........F
=================================== FAILURES ===================================
___ test_the_statement_the_trader_writes_is_the_one_the_watchdog_counts ___
E       AssertionError: assert [] == ['gateway rec...disconnected']
------------------------------ Captured log call -------------------------------
ERROR    trading_runtime:trading_runtime.py:4568 the gateway has been logged out of IBKR for 600s with its API port up: IB reported the connection lost (1100) - and (spell cccccccc/1): the watchdog restarts the gateway container
=========================== short test summary info ============================
FAILED tests/test_gateway_recovery_trader.py::test_the_statement_the_trader_writes_is_the_one_the_watchdog_counts - AssertionError: assert [] == ['gateway rec...disconnected']
FAILED tests/test_ib_gateway_watchdog_session.py::test_a_stamp_that_was_removed_is_no_stamp_at_the_next_check[in the future-session] - assert 0 == 42
ERROR tests/test_gateway_recovery_drill.py - ImportError: no such module
!!!!!!!!!!!!!!!!!!!!!!!!!! stopping after 1 failures !!!!!!!!!!!!!!!!!!!!!!!!!!!
1 failed, 83 passed in 3.93s
'''


@pytest.mark.parametrize('runner', [SHELL, GLUE], ids=['watchdog_shell_mutants', 'gateway_glue_mutants'])
def test_the_runners_say_which_test_failed(runner):
    """KILLED means that a test failed - and `1 failed, 83 passed` is the
    same line for the case that holds the rule and for a test that fails by
    itself. The final review of 2026-12-11 recorded two wrong scripts as
    killed that no test notices: the closed-loop test of the trader failed
    for a reason of its own (twice in forty-five runs of its file) and the
    runner did not say that it was THAT test. Both runners end every line
    with the names; a kill by a test that has nothing to do with the change
    is a run to repeat."""
    assert runner.failed_tests(PYTEST_SAYS) == [
        'test_gateway_recovery_trader.py::test_the_statement_the_trader_writes_is_the_one_the_watchdog_counts',
        'test_ib_gateway_watchdog_session.py::test_a_stamp_that_was_removed_is_no_stamp_at_the_next_check'
        '[in the future-session]',
        'test_gateway_recovery_drill.py']
    # (not the trader's own ERROR lines, which pytest shows with a failure: only its summary)
    assert runner.failed_tests('300 passed in 401.12s (0:06:41)\n') == []
    # ... and it is what main() prints: the names are on the line of the result
    source = (ROOT / 'scripts' / f'{runner.__name__}.py').read_text()
    assert "<- {\", \".join(by_what)}" in source and 'failed_tests(' in source.split('def main()')[1]


@pytest.mark.parametrize('document,sentence', [
    ('docs/BEHAVIOUR.md', 'holds {shell} wrong scripts'),
    ('docs/BEHAVIOUR.md', '({glue} changes, each made in a temporary copy of the checkout'),
    ('docs/MONITORING.md', '({glue} today'),
])
def test_the_documents_give_the_numbers_the_lists_have(document, sentence):
    """A count in a document that nothing makes anybody update is a count
    that is wrong after the next change. Add an entry, change the sentence."""
    expected = sentence.format(shell=len(SHELL.MUTANTS), glue=len(GLUE.MUTANTS))
    assert expected in (ROOT / document).read_text(), f'{document} should say: {expected!r}'


def test_the_documents_name_the_trader_s_part_method_by_method():
    """(``tests/test_gateway_recovery_trader.py`` holds the code to this list.)"""
    text = (ROOT / 'docs/BEHAVIOUR.md').read_text()
    assert "the Trader's part is nine methods" in text
    for method in ('_publish_gateway_state', '_say_gateway_state', '_gateway_unstated_reason', '_gateway_prospect',
                   '_say_gateway_prospect_change', '_gateway_files_seen', '_gateway_pulse_text', '_gateway_status',
                   '_farm_epoch'):
        assert f'`{method}`' in text, method
