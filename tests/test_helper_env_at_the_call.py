"""A helper runs each command with the environment as it is AT THE CALL (fix unit
D81; BUG-101; the owner's decision 13 of 2026-12-13).

The rule, as the brief states it:

1. every command a helper starts gets ``{**os.environ, 'PYTHONDONTWRITEBYTECODE':
   '1', 'NO_COLOR': '1'}`` built when the helper is called - there is no copy taken
   when the module is loaded, and none taken at the first call and kept;
2. in container mode the names ``_py_prefix()`` writes after `-e` and the values
   docker copies are then from the same environment; in host mode the child sees
   the role as it is at the call.

tests/test_helper_env_forwarding.py holds the two ends a session notices (a role
set after the skill was loaded reaches the command; a session that became a
proposer cannot approve or open). This file holds the rule itself: for ANY change
to the environment between load and call, and between one call and the next; for
every way a helper starts a command; and in the text of the module, so that the
next helper with a ``subprocess`` call of its own cannot bring a copy back.

It also holds what the owner's answer PERMITS and no longer refuses (the triage
text of the question): a role removed inside the agent's process after the skill
was loaded no longer binds in host mode, and an approver key set there after
load reaches the command - by name, never in a command line.

The subprocess layer is a recorder; nothing is started.
"""
from __future__ import annotations

import ast
import asyncio
import os

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from agent_surface_harness import (HELPERS_PATH, InProcessMmr, RecordingSdk, child_environment,  # noqa: F401
                                   environment, load_helpers, no_role_from_the_shell,
                                   nothing_leaves_the_process)

CONSTANTS = {'PYTHONDONTWRITEBYTECODE': '1', 'NO_COLOR': '1'}

# Every way a helper starts a command: three through _invoke, two with a
# subprocess call of their own (they pipe an answer to a prompt).
ENTRY_POINTS = {
    'a text helper': lambda module: module._run_cli_sync('approve', '42', timeout=90),
    'a JSON helper': lambda module: module._run_cli_json_sync('proposals'),
    'an SDK script': lambda module: module._run_sdk_script_sync('print(1)'),
    'close_all_positions': lambda module: asyncio.run(module.MMRHelpers.close_all_positions()),
    'universe_delete': lambda module: asyncio.run(module.MMRHelpers.universe_delete('old_watchlist')),
}

# The names the helper itself is steered by are never forwarded (and MMR_CONTAINER
# would rename the container the recorder looks for): they are not varied.
_STEERS_THE_HELPER = {'MMR_SKILL_EXEC', 'MMR_CONTAINER', 'MMR_LOG_DIR', 'MMR_ALLOW_HOST_DB'}
_NAMES = ['MMR_ROLE', 'MMR_APPROVER_KEY', 'MMR_AUTO_EXECUTE_DISABLED', 'MMR_AUTO_EXECUTE_LIVE', 'MMR_DILL_STRICT',
          'MMR_D81_NOT_A_SETTING', 'D81_NOT_OURS', 'PYTHONDONTWRITEBYTECODE', 'NO_COLOR']
_VALUES = st.sampled_from(['proposer', 'approver', 'operator', '1', '0', '', 's3cr3t-out-of-band'])
# name -> a value, or None for "not in the environment"
_AN_ENVIRONMENT = st.fixed_dictionaries({name: st.none() | _VALUES for name in _NAMES})


def _expected_at_the_call() -> dict:
    return {**os.environ, **CONSTANTS}


def _holds_the_rule(run, mode: str) -> None:
    """``run`` was started just now: its environment is this process's as it is,
    plus the two constants; and in container mode docker is told to copy exactly
    the MMR_* names of THAT environment (so every name has its value there)."""
    assert run.env == _expected_at_the_call()
    if mode == 'container':
        named = [item for item in run.docker_env if '=' not in item]
        assert named == sorted(name for name in run.env
                               if name.startswith('MMR_') and name not in _STEERS_THE_HELPER)
        assert all(run.env[name] == os.environ[name] for name in named)
    else:
        assert not run.in_container


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('entry', ENTRY_POINTS)
@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(at_load=_AN_ENVIRONMENT, at_first_call=_AN_ENVIRONMENT, at_second_call=_AN_ENVIRONMENT)
def test_a_command_gets_the_environment_as_it_is_when_the_helper_is_called(entry, mode, at_load, at_first_call,
                                                                           at_second_call):
    """Any names set, changed or removed between the load and the call, and between
    one call and the next: each command's environment is the one of ITS call."""
    with environment(MMR_CONTAINER=None, **at_load):
        module, fake = load_helpers(mode)
        with environment(**at_first_call):
            ENTRY_POINTS[entry](module)
            _holds_the_rule(fake.last, mode)
        with environment(**at_second_call):
            ENTRY_POINTS[entry](module)
            _holds_the_rule(fake.last, mode)
    assert len(fake.runs) == 2


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_the_second_command_of_a_session_runs_under_the_role_taken_after_the_first(entry, mode):
    """A copy taken at the first call and kept would pass every test that loads the
    module and calls it once."""
    with environment(MMR_ROLE=None, MMR_APPROVER_KEY=None, MMR_CONTAINER=None):
        module, fake = load_helpers(mode)
        ENTRY_POINTS[entry](module)
        assert child_environment(fake.last) == {'MMR_ROLE': None, 'MMR_APPROVER_KEY': None}
        with environment(MMR_ROLE='proposer'):
            ENTRY_POINTS[entry](module)
            assert child_environment(fake.last)['MMR_ROLE'] == 'proposer'
        ENTRY_POINTS[entry](module)
        assert child_environment(fake.last)['MMR_ROLE'] is None


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_more_than_the_role_is_as_it_is_at_the_call(entry, mode):
    """Refreshing MMR_ROLE alone would leave the key, and every switch a command
    reads, as they were when the skill was loaded."""
    with environment(MMR_ROLE='approver', MMR_APPROVER_KEY=None, MMR_AUTO_EXECUTE_DISABLED='1', MMR_CONTAINER=None):
        module, fake = load_helpers(mode)
        with environment(MMR_APPROVER_KEY='s3cr3t-out-of-band', MMR_AUTO_EXECUTE_DISABLED=None,
                         MMR_D81_NOT_A_SETTING='late'):
            ENTRY_POINTS[entry](module)
            run = fake.last
            _holds_the_rule(run, mode)
    assert child_environment(run) == {'MMR_ROLE': 'approver', 'MMR_APPROVER_KEY': 's3cr3t-out-of-band'}
    assert 'MMR_AUTO_EXECUTE_DISABLED' not in run.env and 'MMR_AUTO_EXECUTE_DISABLED' not in run.argv
    assert run.env['MMR_D81_NOT_A_SETTING'] == 'late'
    assert not any('s3cr3t-out-of-band' in part for part in run.argv)     # by name, never in a command line


def test_the_mapping_is_built_anew_by_every_call():
    with environment(MMR_ROLE=None):
        module, _ = load_helpers()
        first = module._child_env()
        assert first == _expected_at_the_call() and 'MMR_ROLE' not in first
        first['MMR_ROLE'] = 'operator'                   # what a caller does to its copy stays there
        assert 'MMR_ROLE' not in module._child_env() and 'MMR_ROLE' not in os.environ
        with environment(MMR_ROLE='proposer', NO_COLOR='0', PYTHONDONTWRITEBYTECODE=''):
            second = module._child_env()
            assert second['MMR_ROLE'] == 'proposer'
            assert {name: second[name] for name in CONSTANTS} == CONSTANTS     # the two constants win
        assert module._child_env() is not second


# --------------------------------------------------------------------------- what the answer permits

@pytest.mark.parametrize('mode', ['host', 'container'])
def test_a_role_removed_after_the_skill_was_loaded_no_longer_binds(mode):
    """The owner's answer, from the triage text: "a role removed or relaxed inside
    the agent's own process after the helper was loaded no longer binds (in host
    mode the load-time role still does today)". The role is a rail for a
    cooperating loop; the control is the key and the notional tier."""
    sdk = RecordingSdk()
    with environment(MMR_ROLE='proposer', MMR_CONTAINER=None):
        module, fake = load_helpers(mode, respond=InProcessMmr(sdk))
        with environment(MMR_ROLE=None):
            text = asyncio.run(module.MMRHelpers.approve(42))
    assert child_environment(fake.last)['MMR_ROLE'] is None
    assert len(sdk.made('approve')) == 1 and 'Refused by role policy' not in text


@pytest.mark.parametrize('mode', ['host', 'container'])
def test_a_role_relaxed_after_the_skill_was_loaded_is_the_one_that_judges(mode):
    sdk = RecordingSdk()
    with environment(MMR_ROLE='proposer', MMR_CONTAINER=None):
        module, fake = load_helpers(mode, respond=InProcessMmr(sdk))
        with environment(MMR_ROLE='approver'):
            asyncio.run(module.MMRHelpers.approve(42))
    assert child_environment(fake.last)['MMR_ROLE'] == 'approver' and len(sdk.made('approve')) == 1


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_an_approver_key_set_after_the_skill_was_loaded_reaches_the_command_by_name(entry, mode):
    with environment(MMR_APPROVER_KEY=None, MMR_CONTAINER=None):
        module, fake = load_helpers(mode)
        with environment(MMR_APPROVER_KEY='s3cr3t-out-of-band'):
            ENTRY_POINTS[entry](module)
    run = fake.last
    assert child_environment(run)['MMR_APPROVER_KEY'] == 's3cr3t-out-of-band'
    assert not any('s3cr3t-out-of-band' in part for part in run.argv)
    assert ('MMR_APPROVER_KEY' in run.docker_env) is (mode == 'container')


# --------------------------------------------------------------------------- the text of the module

_TREE = ast.parse(HELPERS_PATH.read_text())
_STARTS_A_PROCESS = {'run', 'Popen', 'call', 'check_call', 'check_output', 'getoutput', 'getstatusoutput',
                     'create_subprocess_exec', 'create_subprocess_shell'}


def _is_os_environ(node: ast.AST) -> bool:
    return (isinstance(node, ast.Attribute) and node.attr == 'environ'
            and isinstance(node.value, ast.Name) and node.value.id == 'os')


def _evaluated_at_load(tree: ast.Module) -> list:
    """Every node Python evaluates while the module is being loaded: everything but
    the BODIES of functions and lambdas (their defaults and decorators run at load)."""
    found: list = []

    def visit(node: ast.AST) -> None:
        found.append(node)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            at_load = [*node.decorator_list, node.args, *([node.returns] if node.returns else [])]
        elif isinstance(node, ast.Lambda):
            at_load = [node.args]
        else:
            at_load = list(ast.iter_child_nodes(node))
        for child in at_load:
            visit(child)

    visit(tree)
    return found


def _reads_one_name(node: ast.AST, parents: dict) -> bool:
    """``os.environ.get('<NAME>'[, default])`` or ``os.environ['<NAME>']``: one
    variable, by a literal name."""
    parent = parents.get(node)
    if isinstance(parent, ast.Subscript) and parent.value is node:
        return isinstance(parent.slice, ast.Constant) and isinstance(parent.slice.value, str)
    if isinstance(parent, ast.Attribute) and parent.attr == 'get':
        call = parents.get(parent)
        return (isinstance(call, ast.Call) and call.func is parent and bool(call.args)
                and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str))
    return False


def _environment_copies_at_load(tree: ast.Module) -> list:
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    return [f'line {node.lineno}: {ast.unparse(parents.get(node, node))}' for node in _evaluated_at_load(tree)
            if _is_os_environ(node) and not _reads_one_name(node, parents)]


def test_nothing_copies_the_environment_while_the_module_is_loaded():
    """A mapping made from ``os.environ`` at load is the copy BUG-101 was. What the
    module may read at load is one variable by its name (the container's name)."""
    assert _environment_copies_at_load(_TREE) == []


@pytest.mark.parametrize('source', [
    '_ENV = {**os.environ, "NO_COLOR": "1"}',
    '_ENV = dict(os.environ)',
    '_ENV = os.environ.copy()',
    '_ENV = {k: v for k, v in os.environ.items()}',
    'def close_all_positions(env=dict(os.environ)):\n    return env',
    'class MMRHelpers:\n    _ENV = {**os.environ}',
    '_ROLE = os.environ.get(_NAME)',
], ids=['a display', 'dict()', '.copy()', 'a comprehension', 'a default argument', 'a class attribute',
        'a name that is not a literal'])
def test_the_reader_finds_a_copy_made_at_load(source):
    assert len(_environment_copies_at_load(ast.parse('import os\n' + source))) == 1


@pytest.mark.parametrize('source', [
    '_CONTAINER = os.environ.get("MMR_CONTAINER", "mmr-mmr-1")',
    'def _child_env():\n    return {**os.environ, "NO_COLOR": "1"}',
    'f = lambda: dict(os.environ)',
])
def test_the_reader_passes_one_named_variable_and_whatever_a_function_does_when_called(source):
    assert _environment_copies_at_load(ast.parse('import os\n' + source)) == []


def _process_starts(tree: ast.Module) -> list:
    """(the function it is in, the call) for every call that starts a process."""
    found = []
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(function):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in _STARTS_A_PROCESS
                    and isinstance(node.func.value, ast.Name) and node.func.value.id in ('subprocess', 'asyncio')):
                found.append((function.name, node))
    return found


def test_every_command_a_helper_starts_takes_its_environment_from_the_one_function():
    """``env=_child_env()``, written so, at every place the module starts a process:
    _invoke, and the helpers with a ``subprocess`` call of their own. The one
    exception is the probe that asks docker whether the container is running - it
    is no helper's command and hands no environment at all (it inherits this
    process's, as it is)."""
    starts = _process_starts(_TREE)
    by_function: dict = {}
    for name, call in starts:
        handed = [keyword.value for keyword in call.keywords if keyword.arg == 'env']
        by_function.setdefault(name, []).append(ast.unparse(handed[0]) if handed else None)
    assert by_function.pop('_container_running') == [None]
    assert {'_invoke', 'close_all_positions', 'universe_delete'} <= set(by_function)
    assert {name: handed for name, handed in by_function.items() if handed != ['_child_env()']} == {}
    # ... and nothing starts a process at load, or by another door
    in_functions = {id(call) for _, call in starts}
    assert [ast.unparse(node) for node in ast.walk(_TREE)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr in _STARTS_A_PROCESS and id(node) not in in_functions] == []
    assert [ast.unparse(node) for node in ast.walk(_TREE) if isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name) and node.value.id == 'os'
            and (node.attr.startswith(('exec', 'spawn', 'posix_spawn')) or node.attr in ('system', 'popen', 'fork'))] == []


def test_the_one_function_reads_the_environment_and_nothing_it_kept():
    """`_child_env` is one expression over ``os.environ``: it reads no module-level
    name (a copy kept between calls would be one) and assigns nothing."""
    (function,) = [node for node in _TREE.body if isinstance(node, ast.FunctionDef) and node.name == '_child_env']
    body = [node for node in function.body
            if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant))]      # the docstring
    (only,) = body
    assert isinstance(only, ast.Return)
    assert {node.id for node in ast.walk(only) if isinstance(node, ast.Name)} == {'os'}
    assert not [node for node in ast.walk(function) if isinstance(node, (ast.Global, ast.Nonlocal, ast.NamedExpr))]
