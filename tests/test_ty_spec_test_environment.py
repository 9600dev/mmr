"""The type-checker spec test never creates or changes a Python environment (BUG-444).

``tests/invariants/test_approved_order.py::test_ty_rejects_bare_contract_order_to_sink``
checks with the real type checker that an order cannot reach the broker
without its approval token. It used to start the checker with ``uv run ty`` in
whatever tree it ran in. ``uv run`` first creates or re-syncs that tree's
environment: in a scratch worktree with none it built one (146 packages,
786 MB in one recorded copy) WITHOUT the checker, which is in an optional
extra, and the test then failed with "ty did not flag the gate-skipping call
as a type error" - words that read as a hole in the type gate, not as a
missing tool. Where two trees shared one environment the run re-pointed the
installed ``trader`` at the tree that ran last.

What is held here, with a recording stub ``uv`` first on the search path (the
pattern of ``tests/container_runtime_guard.py``) in every case:

  1. the spec test starts no ``uv``, whatever it finds or does not find;
  2. the checker is looked for beside the interpreter that is running the
     tests, else in the tree's own environment, else on the search path;
  3. it is told to resolve imports from the environment the tests run in
     (``--python``), and is started in the tree the spec file is in;
  4. no checker to be found is a FAILURE that names the tool and the command
     that installs it; only a machine with no ``uv`` either skips, as before;
  5. the property is the same: a checker that prints the expected diagnostic
     passes, one that prints only a summary fails with the words it always
     failed with, and one that flags the minted-token call fails too.

The spec test is CALLED here, not collected: each case gives it an interpreter
directory, a tree and a search path of its own, so no case depends on what is
installed on the machine, and none can build anything.
"""
from __future__ import annotations

import importlib.util
import itertools
import os
import shutil
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SPEC_FILE = REPO / 'tests' / 'invariants' / 'test_approved_order.py'

UV_STUB_EXIT = 97

_UV_STUB = '''#!/bin/sh
# Written by tests/test_ty_spec_test_environment.py: no test may start uv.
printf 'uv %s\\n' "$*" >> "{log}"
echo "tests may not run uv: it creates or re-syncs an environment" >&2
exit {code}
'''

_TY_STUB = '''#!/bin/sh
# Written by tests/test_ty_spec_test_environment.py: a stand-in type checker.
# (shell builtins only: nothing but this file's stand-ins is on the search path)
printf '{name} cwd=%s args=%s\\n' "$PWD" "$*" >> "{log}"
{output}
exit 0
'''

# What ty 0.0.63 prints for the probe (--output-format concise), and its summary.
FLAGGED = ('ty_probe_approved_order.py:8:50: error[invalid-argument-type] Argument to '
           'bound method `subscribe_place_order_direct` is incorrect: Expected '
           '`ApprovedOrder`, found `Contract`')
TOO_MANY = ('ty_probe_approved_order.py:8:60: error[too-many-positional-arguments] Too many '
            'positional arguments to bound method `subscribe_place_order_direct`: '
            'expected 2, got 3')
SUMMARY = 'Found 2 diagnostics'
CLEAN = 'All checks passed!'
GOOD_CALL_FLAGGED = ('ty_probe_approved_order.py:12:50: error[invalid-argument-type] Argument '
                     'to bound method `subscribe_place_order_direct` is incorrect: Expected '
                     '`Order`, found `ApprovedOrder`')

_serial = itertools.count()


def _quoted(line: str) -> str:
    """``line`` as one word of a shell command."""
    return "'" + line.replace("'", "'\\''") + "'"


def _executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


class World:
    """One machine as the spec test sees it: the directory of the interpreter
    that runs the tests, the tree the spec file is in, and the search path -
    each empty of a checker until a case puts one there. ``uv`` is on the
    search path and records every call (``uv=False``: a machine without it).
    """

    def __init__(self, tmp_path: Path, monkeypatch, uv: bool = True):
        self.root = tmp_path / 'world'
        self.interpreter_bin = self.root / 'running-env' / 'bin'
        self.tree = self.root / 'tree'
        self.path_bin = self.root / 'search-path'
        self.uv_log = self.root / 'uv-calls.log'
        self.ty_log = self.root / 'ty-calls.log'
        for directory in (self.interpreter_bin, self.tree, self.path_bin):
            directory.mkdir(parents=True)
        if uv:
            _executable(self.path_bin / 'uv',
                        _UV_STUB.format(log=self.uv_log, code=UV_STUB_EXIT))
        self.spec = _load_spec_file()
        # The interpreter "running the tests" is one in a directory of ours ...
        monkeypatch.setattr(sys, 'executable', str(self.interpreter_bin / 'python'))
        # ... the tree is ours (before the repair the test worked its tree out
        # in its own body: there this line changes nothing and ``uv`` is run) ...
        monkeypatch.setattr(self.spec, '_REPO', self.tree, raising=False)
        # ... and nothing else is on the search path.
        monkeypatch.setenv('PATH', str(self.path_bin))

    def checker(self, where: str, *output: str) -> Path:
        """A stand-in checker named ``where`` that prints ``output``."""
        directory = {'beside-interpreter': self.interpreter_bin,
                     'tree-environment': self.tree / '.venv' / 'bin',
                     'search-path': self.path_bin}[where]
        return _executable(directory / 'ty', _TY_STUB.format(
            name=where, log=self.ty_log,
            output='\n'.join(f"printf '%s\\n' {_quoted(line)}" for line in output)))

    def run(self, tmp_path: Path) -> tuple[str, str]:
        return outcome_of(self.spec, tmp_path)

    def uv_calls(self) -> list[str]:
        return _lines(self.uv_log)

    def ty_calls(self) -> list[str]:
        return _lines(self.ty_log)


PASSED, SKIPPED, NO_CHECKER, PROPERTY_FAILED = 'passed', 'skipped', 'no checker', 'property failed'


def outcome_of(spec_module, tmp_path: Path) -> tuple[str, str]:
    """Call the spec test and say how it ended, with its words. Nothing it
    raises escapes: a skip raised in there would otherwise SKIP the test that
    called it, and a missing checker turned into a skip would pass unseen."""
    probe_dir = tmp_path / f'probe-{next(_serial)}'
    probe_dir.mkdir()
    try:
        spec_module.test_ty_rejects_bare_contract_order_to_sink(probe_dir)
    except pytest.skip.Exception as skipped:
        return SKIPPED, str(skipped)
    except pytest.fail.Exception as failed:
        return NO_CHECKER, str(failed)
    except AssertionError as failed:
        return PROPERTY_FAILED, str(failed)
    return PASSED, ''


def _lines(path: Path) -> list[str]:
    try:
        return [line for line in path.read_text().splitlines() if line.strip()]
    except FileNotFoundError:
        return []


def _load_spec_file():
    """The spec file as a module of its own, so that what a case changes on it
    is gone with the case."""
    spec = importlib.util.spec_from_file_location(
        f'approved_order_spec_under_test_{next(_serial)}', SPEC_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


# ---------------------------------------------------------------------------
# 1. no uv, whatever is found
# ---------------------------------------------------------------------------

def test_with_a_checker_present_the_spec_test_passes_and_starts_no_uv(world, tmp_path):
    world.checker('beside-interpreter', FLAGGED, TOO_MANY, SUMMARY)

    assert world.run(tmp_path) == (PASSED, '')

    assert world.uv_calls() == []
    assert len(world.ty_calls()) == 1


def test_with_no_checker_the_spec_test_starts_no_uv_either(world, tmp_path):
    """The dangerous repair: fall back on ``uv run ty`` when nothing is found.
    That is the case in which uv builds an environment."""
    how, _ = world.run(tmp_path)

    assert how == NO_CHECKER
    assert world.uv_calls() == []
    assert not (world.tree / '.venv').exists()


def test_the_real_checker_is_used_without_uv_when_it_is_installed(tmp_path, monkeypatch):
    """Not a stand-in: the spec test as the suite runs it, in this tree, with a
    recording ``uv`` in front of the real one. It passes and no ``uv`` ran."""
    beside = Path(sys.executable).parent / 'ty'
    if not beside.is_file():
        pytest.skip('no type checker beside this interpreter: the spec test itself '
                    'reports that, and the stand-in cases above hold the rule')
    stubs = tmp_path / 'stubs'
    log = tmp_path / 'uv-calls.log'
    _executable(stubs / 'uv', _UV_STUB.format(log=log, code=UV_STUB_EXIT))
    monkeypatch.setenv('PATH', os.pathsep.join([str(stubs), os.environ.get('PATH', '')]))
    assert shutil.which('uv') == str(stubs / 'uv')

    assert outcome_of(_load_spec_file(), tmp_path) == (PASSED, '')

    assert _lines(log) == []


# ---------------------------------------------------------------------------
# 2. where the checker is looked for, in order
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('present, used', [
    (('beside-interpreter', 'tree-environment', 'search-path'), 'beside-interpreter'),
    (('tree-environment', 'search-path'), 'tree-environment'),
    (('search-path',), 'search-path'),
    (('beside-interpreter', 'search-path'), 'beside-interpreter'),
])
def test_the_checker_is_looked_for_beside_the_interpreter_then_in_the_tree_then_on_the_path(
        world, tmp_path, present, used):
    for where in present:
        world.checker(where, FLAGGED, TOO_MANY, SUMMARY)

    assert world.run(tmp_path) == (PASSED, '')

    calls = world.ty_calls()
    assert len(calls) == 1
    assert calls[0].startswith(used + ' ')
    assert world.uv_calls() == []


# ---------------------------------------------------------------------------
# 3. what the checker is told
# ---------------------------------------------------------------------------

def test_the_checker_resolves_imports_from_the_environment_the_tests_run_in(world, tmp_path):
    """A scratch tree that borrows another tree's environment: third-party
    imports come from the environment that is running the tests (``--python``),
    and ``trader`` is the code of the tree the spec file is in (the checker is
    started there)."""
    world.checker('beside-interpreter', FLAGGED, TOO_MANY, SUMMARY)

    assert world.run(tmp_path) == (PASSED, '')

    (call,) = world.ty_calls()
    location, _, arguments = call.partition(' args=')
    assert os.path.realpath(location.split(' cwd=', 1)[1]) == os.path.realpath(world.tree)
    words = arguments.split(' ')
    assert words[0] == 'check'
    assert '--python' in words
    assert words[words.index('--python') + 1] == sys.prefix
    assert 'run' not in words and 'sync' not in words


# ---------------------------------------------------------------------------
# 4. no checker
# ---------------------------------------------------------------------------

def test_no_checker_is_a_failure_that_names_the_tool_and_how_to_install_it(world, tmp_path):
    how, said = world.run(tmp_path)

    # a failure: not a skip, not a pass, and not the property's own assertion
    assert how == NO_CHECKER
    assert '`ty`' in said
    assert 'uv sync --all-extras' in said
    assert 'not installed' in said
    # ... and it does not read as a hole in the type gate
    assert 'did not flag' not in said
    # one sentence
    assert '\n' not in said.strip()
    assert world.uv_calls() == []


def test_with_no_checker_and_no_uv_the_spec_test_is_skipped_as_it_always_was(
        tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, uv=False)

    assert world.run(tmp_path) == (SKIPPED, 'ty dev toolchain (uv) not present')


def test_a_machine_with_a_checker_and_no_uv_runs_the_property(tmp_path, monkeypatch):
    """Skipping moved in the strict direction only: this machine used to skip."""
    world = World(tmp_path, monkeypatch, uv=False)
    world.checker('beside-interpreter', CLEAN)

    how, said = world.run(tmp_path)

    assert how == PROPERTY_FAILED
    assert said.startswith('ty did not flag the gate-skipping call as a type error.')
    assert len(world.ty_calls()) == 1


# ---------------------------------------------------------------------------
# 5. the property is what it was
# ---------------------------------------------------------------------------

def test_a_checker_that_prints_only_a_summary_fails_as_before(world, tmp_path):
    world.checker('beside-interpreter', CLEAN)

    how, said = world.run(tmp_path)

    assert how == PROPERTY_FAILED
    assert said.startswith('ty did not flag the gate-skipping call as a type error.')
    # the checker ran and said so: the failure shows ITS words, as it always did
    assert CLEAN in said
    assert len(world.ty_calls()) == 1
    assert world.uv_calls() == []


def test_a_checker_that_flags_the_minted_token_call_fails_as_before(world, tmp_path):
    world.checker('beside-interpreter', FLAGGED, GOOD_CALL_FLAGGED, SUMMARY)

    how, said = world.run(tmp_path)

    assert how == PROPERTY_FAILED
    assert said.startswith('ty wrongly flagged the minted-token call.')
    assert GOOD_CALL_FLAGGED in said


def test_the_two_assertions_of_the_property_are_word_for_word_what_they_were():
    """The repair changes how the checker is found and started, and nothing of
    what is asserted about its output."""
    source = SPEC_FILE.read_text()
    for line in (
        "    assert any(\n"
        "        'invalid-argument-type' in ln and 'Expected `ApprovedOrder`' in ln\n"
        "        and 'found `Contract`' in ln\n"
        "        for ln in out.splitlines()\n"
        "    ), f'ty did not flag the gate-skipping call as a type error.\\n{out}'\n",
        "    assert not any('found `ApprovedOrder`' in ln for ln in out.splitlines()), (\n"
        "        f'ty wrongly flagged the minted-token call.\\n{out}'\n"
        "    )\n",
        "        await ex.subscribe_place_order_direct(Contract(), Order())\n",
        "        tok = mint_approved_order(Contract(), Order(), is_exit=False)\n"
        "        await ex.subscribe_place_order_direct(tok)  # OK\n",
    ):
        assert source.count(line) == 1, line
    assert "'uv', 'run'" not in source
    assert "['uv'" not in source
