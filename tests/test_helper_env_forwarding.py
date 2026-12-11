"""What crosses from the agent's session into the command a helper starts (G80, BUG-101).

In container mode a helper runs `docker exec ... python -m trader.mmr_cli <argv>`.
The ONE thing that makes the role gate work there is that the helper names every
``MMR_*`` variable with ``-e NAME``: docker copies the value from the docker
client's environment, so ``MMR_ROLE`` reaches the in-container CLI without being
written into a command line. Nothing tested it: "forward no MMR_* name" and
"append -e MMR_ROLE=operator" both passed every test.

The defect pinned here (BUG-101): the NAMES are read from the live environment
when a command is built, but the VALUES every child receives are a snapshot taken
when the helper module was imported. A session that becomes a proposer after the
skill was loaded names MMR_ROLE and delivers nothing - in host mode as well.

The subprocess layer is a recorder (argv, environment, stdin); for the end-to-end
statements the command is the real CLI run in process with the role the helper
really delivered (agent_surface_harness.child_environment models docker's
documented `-e` semantics; docker is never run).
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import pytest

from agent_surface_harness import (NO_SUCH_MARKER, InProcessMmr, RecordingSdk, child_environment,  # noqa: F401
                                   environment, load_helpers, no_role_from_the_shell,
                                   nothing_leaves_the_process)

BUG_101 = pytest.mark.xfail(strict=True, reason=(
    'BUG-101: the helper builds the -e names from the live environment but hands every child the '
    'environment it copied at import, so a role set after the skill was loaded is named and not delivered'))

# Every way a helper starts a command. The first three go through _invoke; the
# last two call subprocess.run themselves (to pipe an answer to a prompt).
ENTRY_POINTS = {
    'a text helper': lambda module: module._run_cli_sync('approve', '42', timeout=90),
    'a JSON helper': lambda module: module._run_cli_json_sync('proposals'),
    'an SDK script': lambda module: module._run_sdk_script_sync('print(1)'),
    'close_all_positions': lambda module: asyncio.run(module.MMRHelpers.close_all_positions()),
    'universe_delete': lambda module: asyncio.run(module.MMRHelpers.universe_delete('old_watchlist')),
}
THROUGH_INVOKE = ('a text helper', 'a JSON helper', 'an SDK script')


def _docker_options(run) -> list:
    """docker's own arguments: everything before the container name."""
    return run.argv[:run.argv.index('mmr-mmr-1')]


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_in_container_mode_the_role_is_named_for_docker_and_its_value_is_in_the_clients_environment(entry):
    with environment(MMR_ROLE='proposer', MMR_CONTAINER=None):
        module, fake = load_helpers('container')
        ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[:2] == ['docker', 'exec']
    assert 'MMR_ROLE' in run.docker_env                          # by name: docker copies the value ...
    assert run.env['MMR_ROLE'] == 'proposer'                     # ... from the environment it is started with
    assert child_environment(run)['MMR_ROLE'] == 'proposer'


@pytest.mark.parametrize('entry', ENTRY_POINTS)
@pytest.mark.parametrize('role', [None, 'proposer', 'approver'])
def test_the_helper_never_states_a_role_of_its_own(entry, role):
    """`-e MMR_ROLE=operator` in the argv would make every helper command an
    operator's, whatever the session is. A role travels by name or not at all."""
    with environment(MMR_ROLE=role, MMR_CONTAINER=None):
        module, fake = load_helpers('container')
        ENTRY_POINTS[entry](module)
    run = fake.last
    assert not any(part.startswith('MMR_ROLE=') for part in run.argv)
    assert ('MMR_ROLE' in run.docker_env) is (role is not None)
    assert child_environment(run)['MMR_ROLE'] == role


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_a_secret_travels_by_name_and_is_never_in_the_command_line(entry):
    """An argv is visible to every process on the machine; the approver key is the
    out-of-band secret of the notional tier."""
    with environment(MMR_APPROVER_KEY='s3cr3t-out-of-band', MMR_ROLE='approver', MMR_CONTAINER=None):
        module, fake = load_helpers('container')
        ENTRY_POINTS[entry](module)
    run = fake.last
    assert 'MMR_APPROVER_KEY' in run.docker_env and run.env['MMR_APPROVER_KEY'] == 's3cr3t-out-of-band'
    assert not any('s3cr3t-out-of-band' in part for part in run.argv)
    assert not any('approver' == part or part.endswith('=approver') for part in run.argv)


def test_only_mmr_variables_cross_and_not_the_ones_that_steer_the_helper_itself():
    """What is named for docker: every MMR_* variable of the session except the four
    that configure the helper (where to run, which container, the HOST's log
    directory, the host-DB override) - and nothing else of the environment."""
    session = {'MMR_ROLE': 'proposer', 'MMR_APPROVER_KEY': 'k', 'MMR_AUTO_EXECUTE_DISABLED': '1',
               'MMR_SKILL_EXEC': 'container', 'MMR_LOG_DIR': '/host/only', 'MMR_ALLOW_HOST_DB': '0',
               'MMR_CONTAINER': 'mmr-mmr-1', 'AWS_SECRET_ACCESS_KEY': 'not-ours', 'TWS_PASSWORD': 'not-ours'}
    with environment(**session):
        module, fake = load_helpers('container')
        module._run_cli_sync('portfolio')
        expected = {name for name in os.environ if name.startswith('MMR_')} - {
            'MMR_SKILL_EXEC', 'MMR_CONTAINER', 'MMR_LOG_DIR', 'MMR_ALLOW_HOST_DB'}
    named = [item for item in fake.last.docker_env if '=' not in item]
    assert set(named) == expected and len(named) == len(set(named))
    assert {'MMR_ROLE', 'MMR_APPROVER_KEY', 'MMR_AUTO_EXECUTE_DISABLED'} <= set(named)
    assert [item for item in fake.last.docker_env if '=' in item] == ['NO_COLOR=1', 'PYTHONDONTWRITEBYTECODE=1']
    assert not any('not-ours' in part or part in ('AWS_SECRET_ACCESS_KEY', 'TWS_PASSWORD') for part in fake.last.argv)


def test_the_docker_command_has_no_terminal_and_runs_in_the_containers_checkout():
    with environment(MMR_CONTAINER=None):
        module, fake = load_helpers('container')
        module._run_cli_sync('portfolio')
    options = _docker_options(fake.last)
    assert options[:3] == ['docker', 'exec', '-i'] and '-t' not in options
    assert options[options.index('-w') + 1] == '/home/trader/mmr'
    assert fake.last.argv[fake.last.argv.index('mmr-mmr-1') + 1:] == ['python', '-m', 'trader.mmr_cli', 'portfolio']


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_in_host_mode_the_child_inherits_the_role(entry):
    with environment(MMR_ROLE='approver'):
        module, fake = load_helpers('host')
        ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[0] == 'uv' and 'docker' not in run.argv
    assert child_environment(run)['MMR_ROLE'] == 'approver'


@pytest.mark.parametrize('forced,expected', [('container', 'docker'), ('host', 'uv'), (' Container\n', 'docker'),
                                             ('HOST', 'uv')])
def test_a_forced_exec_mode_decides_where_a_command_runs_without_asking_docker(forced, expected):
    """MMR_SKILL_EXEC=container | host is an instruction, in any case and with blanks
    around it: no marker file is looked for and docker is not probed. (Which of the
    two a helper is in decides whether the role travels by `-e` or by inheritance.)"""
    with environment(MMR_SKILL_EXEC=forced, MMR_CONTAINER=None):
        module, fake = load_helpers()
        module._exec_mode_cache = None                   # let the module decide for itself
        module._run_cli_sync('portfolio')
    (run,) = fake.runs                                   # the one command; no `docker inspect` before it
    assert run.argv[0] == expected


def test_the_helper_under_test_never_looks_into_the_developers_own_mmr_directories(monkeypatch):
    """`exec_mode()` stats the container-volume marker whatever the mode, and auto
    mode decides by it. The module's own constant is a file in
    ~/.local/share/mmr/data: under test it is a path that cannot exist, so that no
    result here depends on - or touches - the machine the suite runs on."""
    asked = []
    real = os.stat

    def recording(path, *args, **kwargs):
        asked.append(path if isinstance(path, int) else os.fspath(path))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(os, 'stat', recording)
    module, fake = load_helpers()
    report = asyncio.run(module.MMRHelpers.exec_mode())
    module._exec_mode_cache = None                       # auto mode: the decision is made from the marker
    assert module._exec_mode() == 'host'
    assert report['db_marker_present'] is False and report['mode'] == 'host'
    private = (str(Path.home() / '.local' / 'share' / 'mmr'), str(Path.home() / '.config' / 'mmr'))
    assert [path for path in asked if isinstance(path, str) and path.startswith(private)] == []
    assert str(NO_SUCH_MARKER) in asked and not str(NO_SUCH_MARKER).startswith(str(Path.home()))
    assert all(run.argv[:2] == ['docker', 'inspect'] for run in fake.runs)     # all it "ran": a recorded probe


# --------------------------------------------------------------------------- BUG-101

def _late(entry: str, mode: str):
    marks = [BUG_101] if entry in THROUGH_INVOKE else []
    return pytest.param(entry, mode, id=f'{entry}, {mode} mode', marks=marks)


@pytest.mark.parametrize('entry,mode', [_late(entry, mode) for entry in ENTRY_POINTS for mode in ('host', 'container')])
def test_a_role_set_after_the_skill_was_loaded_reaches_the_command(entry, mode):
    """The session decides to be a proposer AFTER the helper module was imported (an
    llmvm session loads the skill first and is told its role later). The command the
    helper starts must run with that role; a role that is named and not delivered is
    an operator."""
    with environment(MMR_ROLE=None, MMR_CONTAINER=None):
        module, fake = load_helpers(mode)
        with environment(MMR_ROLE='proposer'):
            ENTRY_POINTS[entry](module)
    assert child_environment(fake.last)['MMR_ROLE'] == 'proposer'


def _helper_calls():
    return {
        'approve(42)': (lambda helpers: helpers.approve(42), 'approve'),
        'buy': (lambda helpers: helpers.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'), 'buy'),
        'sell': (lambda helpers: helpers.sell('GOOGL', limit_price=171.25, amount=5000.0), 'sell'),
    }


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('call', _helper_calls())
def test_a_proposer_sessions_helpers_are_refused_by_the_gate(mode, call):
    """End to end, role set before the skill is loaded: the command a helper starts
    is judged by the role gate where it runs, and the refused capability is not
    reached."""
    invoke, capability = _helper_calls()[call]
    sdk = RecordingSdk()
    with environment(MMR_ROLE='proposer', MMR_CONTAINER=None):
        module, _ = load_helpers(mode, respond=InProcessMmr(sdk))
        text = asyncio.run(invoke(module.MMRHelpers))
    assert sdk.made(capability) == [] and sdk.acted == []
    assert 'Refused by role policy' in text


@BUG_101
@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('call', _helper_calls())
def test_a_session_that_became_a_proposer_cannot_approve_or_open_through_a_helper(mode, call):
    """The harm BUG-101 allows, stated at the far end: the role is set after the skill
    was loaded, the helper is called, and the capability the role removes is
    exercised."""
    invoke, capability = _helper_calls()[call]
    sdk = RecordingSdk()
    with environment(MMR_ROLE=None, MMR_CONTAINER=None):
        module, _ = load_helpers(mode, respond=InProcessMmr(sdk))
        with environment(MMR_ROLE='proposer'):
            asyncio.run(invoke(module.MMRHelpers))
    assert sdk.made(capability) == []
