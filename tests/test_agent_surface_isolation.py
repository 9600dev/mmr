"""The agent-surface harness keeps its commands in this process, whatever the code
under test does.

The tests of this package run "the mmr command" - the real ``cli.main()`` - a few
thousand times: ``approve 42``, ``strategies enable orb_googl``, ``session reset``,
``data backup``, every row of the parser. On a Docker install ``main()`` hands a
DB-backed command to ``docker exec ... mmr <argv>`` before it does anything else,
and the developer's machine IS a Docker install with the paper stack running.

Until this file the only thing between those tests and the live container was one
environment variable that the code under test reads (``MMR_NO_CONTAINER_PROXY``).
On 2026-12-11 a wrong implementation of exactly that line - the plan's own canary
- was applied to a scratch copy of the tree while the tests were run there, and
220 of their commands were really executed in the container. No order resulted;
a strategy was enabled, two configuration files were rewritten and maintenance
commands were run on the databases.

What is stated here does not mention that variable, except to take it away:

* a command run through ``run_mmr`` - directly, or by a helper in a worker thread
  - is never handed to docker, on a Docker install, from a terminal or a pipe,
  with every opt-out absent, and whatever the proxy function has become;
* the real proxy runs only for a test that hands ``run_mmr`` the ``Docker``
  stand-in (the control: the same install then does hand the command over);
* nothing a test runs can start a process by any route the standard library has;
  an attempt is refused before anything starts and is not swallowed;
* that holds for the helpers as well - also where a helper reaches past the
  recorder the harness puts under it, while its module is being loaded, and in
  the one place where helpers are called before any fixture exists (a sweep over
  all of them, run when a test module is imported);
* a command that was given no configuration finds one in a temporary directory;
* every test module that uses the harness is sealed for the whole of each test.

This module tries, on purpose, to start processes (a binary at a path that cannot
exist) to see them refused. It therefore does NOT import the autouse seal - that
one ends the session on an attempt - and seals what it runs itself.
"""
from __future__ import annotations

import ast
import asyncio
import os
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import agent_surface_harness as harness
import trader.mmr_cli as cli
from agent_surface_harness import (Docker, InProcessMmr, LeftTheProcess, RecordingSdk, cli_rows,  # noqa: F401
                                   desk, handlers_recorded, load_helpers, no_role_from_the_shell, run_mmr, sealed)
from trader import container as container_module
from trader.common.reactivex import SuccessFail

# Every variable that could keep a command on the host is ABSENT in these runs.
NO_OPT_OUT = {'MMR_NO_CONTAINER_PROXY': None, 'MMR_ALLOW_HOST_DB': None, 'MMR_CONTAINER': None}
_DO_NOTHING = frozenset({'help', 'h', '?', 'exit', 'quit', 'q'})
ROWS = cli_rows()


@pytest.fixture
def install(tmp_path, monkeypatch) -> Docker:
    """A Docker install as the container proxy sees it: the configuration names a
    database that has the container-volume marker beside it, docker is installed
    and says the container is running. Returned is the stand-in for docker; a test
    puts its recorders in place itself (``install.installed()``) - so that a proxy
    that DID run would be seen, and would still start nothing."""
    data = tmp_path / 'data'
    data.mkdir()
    (data / '.db_in_container_volume').write_text('marker')
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    monkeypatch.setattr(container_module.Container, 'instance',
                        classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    return Docker()


# --------------------------------------------------------------------------- the container proxy

@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
@pytest.mark.parametrize('row', ROWS, ids=lambda row: row.label)
def test_no_command_is_handed_to_docker_with_every_opt_out_gone(install, row, terminal):
    """EVERY row of the parser, from a pipe and from a terminal, on a Docker install
    whose container is running, with no variable set that would keep it on the
    host: docker is not asked anything - not even whether the container runs - and
    the command is dispatched here."""
    sdk = RecordingSdk()
    with install.installed(), handlers_recorded() as handlers:
        run_mmr(row.argv, sdk, tty=terminal, environ=NO_OPT_OUT)
    assert install.asked == [] and install.execs == []
    assert handlers or sdk.acted or row.command in _DO_NOTHING


def test_the_rows_walked_include_every_command_the_proxy_would_hand_over():
    """So that the walk above cannot thin out unnoticed: it covers the whole parser,
    and with it each command of the proxied set under every sub-action it has."""
    commands = {row.command for row in ROWS}
    assert cli._DB_BACKED_COMMANDS <= commands and len(ROWS) > 200
    assert {'approve', 'propose', 'reject', 'strategies', 'session', 'data', 'backtests'} <= commands
    assert {('strategies', 'enable'), ('strategies', 'deploy'), ('session', 'reset'), ('data', 'backup'),
            ('backtests', 'delete')} <= {(row.command, row.action) for row in ROWS}


@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
@pytest.mark.parametrize('argv', [['approve', '3'], ['strategies', 'enable', 'orb_googl'], ['session', 'reset']],
                         ids=lambda argv: ' '.join(argv))
def test_the_same_install_hands_the_command_over_once_the_stand_in_is_handed_in(install, argv, terminal):
    """The control. This install IS one the real proxy acts on: with the stand-in
    handed to ``run_mmr`` the same command is given to docker and nothing is done
    here - so the statement above is not true merely because nothing would have
    happened anyway."""
    sdk = RecordingSdk()
    with handlers_recorded() as handlers:
        run_mmr(argv, sdk, tty=terminal, environ=NO_OPT_OUT, docker=install)
    (exec_argv, _), = install.execs
    assert exec_argv[:2] == [Docker.BINARY, 'exec'] and exec_argv[-len(argv) - 1:] == ['mmr', *argv]
    assert handlers == [] and sdk.acted == []


HELPER_CALLS = {
    'approve': lambda h: h.approve(42),
    'reject': lambda h: h.reject(42, reason='changed thesis'),
    'propose': lambda h: h.propose('BHP', 'BUY', quantity=300, limit_price=41.5, exchange='ASX', currency='AUD'),
    'enable_strategy': lambda h: h.enable_strategy('orb_googl'),
    'disable_strategy': lambda h: h.disable_strategy('orb_googl'),
    'reload_strategies': lambda h: h.reload_strategies(),
    'strategy_deploy': lambda h: h.strategy_deploy('orb_gld', conids=[51529211]),
    'strategy_undeploy': lambda h: h.strategy_undeploy('orb_gld'),
    'proposals': lambda h: h.proposals(),
    'cli: session reset': lambda h: h.cli('session reset'),
}


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('name', HELPER_CALLS)
def test_a_command_a_helper_starts_is_not_handed_to_docker_either(install, name, mode):
    """The path the incident took: a helper starts its command, the harness runs it
    in a worker thread, and the command is a DB-backed one. Still nothing for
    docker, and the command is dispatched in this process, once."""
    sdk = RecordingSdk()
    module, fake = load_helpers(mode, respond=InProcessMmr(sdk, environ=NO_OPT_OUT))
    with install.installed(), handlers_recorded() as handlers:
        asyncio.run(HELPER_CALLS[name](module.MMRHelpers))
    assert install.asked == [] and install.execs == []
    assert len(fake.runs) == 1 and (handlers or sdk.acted)


def test_whatever_the_proxy_has_become_it_is_not_called(install, monkeypatch):
    """The worst the code under test could turn into: a proxy with no early return
    at all, which hands every command to docker. ``run_mmr`` does not call it."""
    called = []

    def hands_everything_over(cmd):
        called.append(cmd)
        os.execvp(Docker.BINARY, [Docker.BINARY, 'exec', '-u', 'trader', 'mmr-mmr-1', 'mmr', *sys.argv[1:]])

    monkeypatch.setattr(cli, '_maybe_proxy_to_container', hands_everything_over)
    sdk = RecordingSdk()
    with install.installed():
        run_mmr(['approve', '3'], sdk, environ=NO_OPT_OUT)
    assert called == [] and install.execs == [] and install.asked == []
    assert [call.args for call in sdk.made('approve')] == [(3,)]
    assert cli._maybe_proxy_to_container is hands_everything_over        # and it is put back afterwards


def test_a_proxy_the_harness_cannot_find_is_an_error_and_no_command_runs(monkeypatch):
    """If the function is renamed the harness has nothing to replace - and must not
    go on to run ``main()`` with whatever took its place."""
    monkeypatch.delattr(cli, '_maybe_proxy_to_container')
    sdk = RecordingSdk()
    with pytest.raises(AttributeError):
        run_mmr(['approve', '3'], sdk)
    assert sdk.calls == []


# --------------------------------------------------------------------------- no process, by any route

DOCKER_ARGV = [Docker.BINARY, 'exec', '-u', 'trader', 'mmr-mmr-1', 'mmr', 'approve', '42']

# The standard library's ways to start a process, each aimed at a binary that does
# not exist (so that a seal that failed would end in FileNotFoundError, not docker).
ROUTES = {
    'subprocess.run': lambda: subprocess.run(DOCKER_ARGV, capture_output=True),
    'subprocess.Popen': lambda: subprocess.Popen(DOCKER_ARGV),
    'subprocess.check_output': lambda: subprocess.check_output(DOCKER_ARGV),
    'subprocess.call': lambda: subprocess.call(DOCKER_ARGV),
    'os.execvp': lambda: os.execvp(Docker.BINARY, DOCKER_ARGV),
    'os.execv': lambda: os.execv(Docker.BINARY, DOCKER_ARGV),
    'os.execve': lambda: os.execve(Docker.BINARY, DOCKER_ARGV, {}),
    'os.posix_spawn': lambda: os.posix_spawn(Docker.BINARY, DOCKER_ARGV, {}),
    'an asyncio subprocess': lambda: asyncio.run(asyncio.create_subprocess_exec(*DOCKER_ARGV)),
}


@pytest.mark.parametrize('route', ROUTES)
def test_inside_a_seal_no_route_starts_a_process(route):
    """The call is refused where it is made, and the attempt is kept: it says WHAT
    was to be started."""
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess) as refusal:
            ROUTES[route]()
    assert len(attempts) == 1 and Docker.BINARY in attempts[0] and attempts[0] in str(refusal.value)


_WITH_A_SECRET = {'MMR_APPROVER_KEY': 's3cr3t-out-of-band', 'PATH': '/usr/bin'}


@pytest.mark.parametrize('route', [
    lambda: subprocess.run(DOCKER_ARGV, env=_WITH_A_SECRET),
    lambda: subprocess.Popen(DOCKER_ARGV, env=_WITH_A_SECRET),
    lambda: os.execve(Docker.BINARY, DOCKER_ARGV, _WITH_A_SECRET),
    lambda: os.posix_spawn(Docker.BINARY, DOCKER_ARGV, _WITH_A_SECRET),
], ids=['subprocess.run', 'subprocess.Popen', 'os.execve', 'os.posix_spawn'])
def test_what_is_reported_of_an_attempt_is_never_the_environment_it_was_to_run_with(route):
    """The interpreter hands the hook the child's environment too. The attempt ends
    up in a failure message and in the session's last line: what was to be started
    is in it, the environment - the approver key travels there - is not."""
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess) as refusal:
            route()
    (attempt,) = attempts
    assert Docker.BINARY in attempt
    assert 's3cr3t' not in attempt and 'MMR_APPROVER_KEY' not in attempt and 's3cr3t' not in str(refusal.value)


def _audited(event: str) -> None:
    """Raise the auditing event the interpreter raises before it starts a process,
    without starting one."""
    sys.audit(event, Docker.BINARY, DOCKER_ARGV, None, None)


@pytest.mark.parametrize('event', ['subprocess.Popen', 'os.exec', 'os.posix_spawn', 'os.spawn', 'os.system',
                                   'os.fork', 'os.forkpty', 'pty.spawn'])
def test_every_event_that_precedes_a_process_is_refused_inside_a_seal_and_only_there(event):
    """The interpreter announces each of these BEFORE the process exists; that is
    where the seal stands. Outside a seal the announcement passes untouched: the
    hook stays installed for the rest of the session and must not weigh on it."""
    _audited(event)                                      # nothing is sealed: nothing happens
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess):
            _audited(event)
        _audited('open')                                 # an event that starts no process is nobody's business
    assert len(attempts) == 1 and attempts[0].startswith(f'{event}: ')
    _audited(event)                                      # unsealed again
    assert harness._seals == []


def test_an_attempt_is_not_swallowed_by_the_code_that_made_it():
    """`except Exception` - the container proxy wraps its docker probe in one - does
    not catch the refusal; and an attempt that something DID catch is still known
    when the block ends."""
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess):
            try:
                subprocess.run(DOCKER_ARGV)
            except Exception:                            # as the proxy does
                pass
        try:
            subprocess.run(DOCKER_ARGV)
        except BaseException:                            # somebody determined
            pass
    assert len(attempts) == 2


def test_a_seal_holds_the_threads_started_inside_it_and_none_that_was_already_running():
    """A helper runs its command in a worker thread: threads started inside the seal
    are held like the thread that sealed. A thread that was already running is
    somebody else's (an earlier test may have left one behind): nothing is raised
    in it and nothing it does is counted."""
    outcome: dict = {}
    proceed, done = threading.Event(), threading.Event()

    def tries(name):
        try:
            _audited('subprocess.Popen')
            outcome[name] = 'not stopped'
        except LeftTheProcess:
            outcome[name] = 'stopped'

    def bystander():
        proceed.wait(30)
        tries('a thread that was already running')
        done.set()

    earlier = threading.Thread(target=bystander, daemon=True)
    earlier.start()
    with sealed() as attempts:
        proceed.set()
        assert done.wait(30)
        later = threading.Thread(target=tries, args=('a thread started inside',))
        later.start()
        later.join(30)
        asyncio.run(asyncio.to_thread(tries, 'a worker of the event loop'))
        tries('the thread that sealed')
    earlier.join(30)
    assert outcome == {'a thread that was already running': 'not stopped', 'a thread started inside': 'stopped',
                       'a worker of the event loop': 'stopped', 'the thread that sealed': 'stopped'}
    assert len(attempts) == 3


def _starting_docker(swallow: bool = False):
    def capability(*args, **kwargs):
        try:
            subprocess.run(DOCKER_ARGV, capture_output=True)
        except BaseException:
            if not swallow:
                raise
        return SuccessFail.success()
    return capability


@pytest.mark.parametrize('swallow', [False, True], ids=['the refusal propagates', 'the refusal is swallowed'])
def test_a_command_run_in_process_that_tries_to_start_one_fails_whoever_catches_what(swallow):
    """``run_mmr`` seals its own call - no fixture needed: a capability that starts a
    process is stopped, and the call raises even when the code on the way caught
    the refusal and reported success."""
    sdk = RecordingSdk(cancel_all=_starting_docker(swallow))
    with pytest.raises(LeftTheProcess) as refusal:
        run_mmr(['cancel-all'], sdk)
    assert Docker.BINARY in str(refusal.value)
    assert harness._seals == []                          # and the seal is gone with the call


def test_the_refusal_reaches_the_test_through_a_helper_and_its_worker_thread():
    sdk = RecordingSdk(cancel_all=_starting_docker())
    module, _ = load_helpers(respond=InProcessMmr(sdk))
    with pytest.raises(LeftTheProcess):
        asyncio.run(module.MMRHelpers.cancel_all())


def _past_its_recorder(module):
    """What a helper amounts to that starts its command some other way than through
    the ``subprocess`` name the harness replaces - a local import, an asyncio
    subprocess: it has the real module back. Its command prefix is aimed at a
    binary that cannot exist and its docker probe answers without asking, so that
    a seal that failed would end in FileNotFoundError - never in `uv run ... mmr`."""
    module.subprocess = subprocess
    module._py_prefix = lambda: [Docker.BINARY, 'run', '--project', '/nonexistent/wp29']
    module._container_running = lambda: False
    return module


def test_a_helper_that_reaches_past_its_recorder_is_stopped_like_the_cli():
    """The recorder under a helper holds only while the helper uses it. Whatever a
    helper starts some other way is stopped by the seal: through the text runner
    (in a worker thread), and where a helper starts its command itself."""
    module, fake = load_helpers()
    _past_its_recorder(module)
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess):
            asyncio.run(module.MMRHelpers.cancel_all())
        with pytest.raises(LeftTheProcess):
            asyncio.run(module.MMRHelpers.close_all_positions())
    assert fake.runs == [] and len(attempts) == 2
    assert 'cancel-all' in attempts[0] and 'close-all-positions' in attempts[1]


def test_calling_every_helper_is_sealed_although_it_runs_before_any_fixture(monkeypatch):
    """``call_every_helper`` is run while a test module is being IMPORTED (it
    parametrizes over the helpers): no fixture has sealed anything yet. It seals
    itself - the first helper that reaches past its recorder ends it."""
    real_loader = harness.load_helpers

    def loader(*args, **kwargs):
        module, fake = real_loader(*args, **kwargs)
        return _past_its_recorder(module), fake

    monkeypatch.setattr(harness, 'load_helpers', loader)
    with pytest.raises(LeftTheProcess) as refusal:
        harness.call_every_helper()
    assert Docker.BINARY in str(refusal.value) and harness._seals == []


def test_a_helper_module_that_starts_a_process_while_it_is_loaded_is_stopped(tmp_path, monkeypatch):
    """Loading the helper module runs its top-level code, and that is code under test
    like the rest: ``load_helpers`` seals it."""
    edited = tmp_path / 'mmr_helpers.py'
    edited.write_text(harness.HELPERS_PATH.read_text()
                      + f'\nsubprocess.run([{Docker.BINARY!r}, "inspect", "-f", "{{{{.State.Running}}}}", _CONTAINER])\n')
    monkeypatch.setattr(harness, 'HELPERS_PATH', edited)
    with pytest.raises(LeftTheProcess):
        load_helpers()
    assert harness._seals == []


def test_an_attempt_ends_the_session_with_the_status_of_a_failed_run():
    """What the autouse seal does with an attempt when the test is over (it cannot
    be shown by letting it happen): the session is flagged to stop and left, with
    the reason and exit status 1. Without an attempt, nothing."""
    session = SimpleNamespace(shouldfail=False)
    harness._end_the_session(session, [])
    assert session.shouldfail is False
    with pytest.raises(pytest.exit.Exception) as stop:
        harness._end_the_session(session, ['subprocess.Popen: /usr/local/bin/docker exec mmr-mmr-1 mmr approve 42'])
    assert stop.value.returncode == 1
    assert 'tried to start a process' in stop.value.msg and 'docker exec mmr-mmr-1 mmr approve 42' in stop.value.msg
    assert session.shouldfail == stop.value.msg


def test_the_autouse_fixture_seals_the_whole_test_and_ends_the_session_after_an_attempt():
    """The fixture every module of the package imports, driven by hand as pytest
    drives it - set up, the test, torn down: sealed from the first step to the
    second, and an attempt in between ends the session at teardown although the
    test itself caught the refusal (a strict xfail does exactly that)."""
    session = SimpleNamespace(shouldfail=False)
    one_test = harness._one_sealed_test(SimpleNamespace(session=session))
    assert not harness.is_sealed()
    next(one_test)                                       # set up
    assert harness.is_sealed()
    with pytest.raises(LeftTheProcess):                  # the test, catching what it was refused
        subprocess.run(DOCKER_ARGV)
    with pytest.raises(pytest.exit.Exception) as stop:   # torn down
        next(one_test)
    assert not harness.is_sealed() and harness._seals == []
    assert stop.value.returncode == 1 and Docker.BINARY in stop.value.msg and session.shouldfail == stop.value.msg

    quiet = harness._one_sealed_test(SimpleNamespace(session=SimpleNamespace(shouldfail=False)))
    next(quiet)
    assert harness.is_sealed()
    with pytest.raises(StopIteration):                   # a test that tried nothing just ends
        next(quiet)
    assert not harness.is_sealed()


# --------------------------------------------------------------------------- the configuration

def _reads_the_configuration(seen: list):
    def capability(*args, **kwargs):
        config = dict(container_module.Container.instance().config())
        seen.append((config, os.path.isdir(os.path.dirname(config['duckdb_path']))))
        return SuccessFail.success()
    return capability


def test_a_command_that_was_given_no_configuration_finds_one_in_a_temporary_directory():
    """Not the developer's ~/.config/mmr/trader.yaml: files in a directory of the
    command's own, which exists while it runs and is gone afterwards. (No marker
    beside that database either: a proxy that did run would find a host database.)"""
    seen: list = []
    run_mmr(['cancel-all'], RecordingSdk(cancel_all=_reads_the_configuration(seen)))
    run_mmr(['cancel-all'], RecordingSdk(cancel_all=_reads_the_configuration(seen)))
    (first, existed), (second, _) = seen
    paths = [first['duckdb_path'], first['history_duckdb_path'], first['strategy_config_file']]
    directory = os.path.dirname(paths[0])
    assert existed and not os.path.exists(directory)
    assert all(os.path.dirname(path) == directory for path in paths)
    assert os.path.realpath(directory).startswith(os.path.realpath(tempfile.gettempdir()) + os.sep)
    private = [str(Path.home() / '.config' / 'mmr'), str(Path.home() / '.local' / 'share' / 'mmr')]
    assert not any(os.path.realpath(path).startswith(root) for path in paths for root in private)
    assert os.path.dirname(second['duckdb_path']) != directory           # one per command
    assert container_module.Container.__dict__['instance'] is harness._THE_MACHINES_CONFIGURATION


def test_a_configuration_a_fixture_gave_the_test_is_the_one_the_command_finds(desk):
    seen: list = []
    run_mmr(['cancel-all'], RecordingSdk(cancel_all=_reads_the_configuration(seen)))
    (config, _), = seen
    assert config['strategy_config_file'] == str(desk.roster)
    assert config['duckdb_path'] == str(desk.roster.parent / 'mmr.duckdb')


# --------------------------------------------------------------------------- every module is sealed

def test_every_test_module_that_uses_the_harness_seals_each_of_its_tests():
    """``run_mmr`` seals itself; what a test does around it - a helper, the loop
    engine - is sealed by the autouse fixture, which pytest sees only in a module
    that imports it by name. Read from the sources: each module that imports
    anything from the harness imports both autouse fixtures. (This module is the
    one exception, for the reason its docstring gives.)"""
    tests = Path(__file__).resolve().parent
    using = {}
    for path in sorted(tests.rglob('test_*.py')):
        source = path.read_text()
        if 'agent_surface_harness' not in source:
            continue
        imported = [node for node in ast.walk(ast.parse(source))
                    if (isinstance(node, ast.ImportFrom) and node.module == 'agent_surface_harness')
                    or (isinstance(node, ast.Import) and any(a.name == 'agent_surface_harness' for a in node.names))]
        if imported:
            using[path.relative_to(tests).as_posix()] = {
                alias.name for node in imported if isinstance(node, ast.ImportFrom) for alias in node.names}
    assert len(using) >= 16 and 'invariants/test_helper_order_argv.py' in using
    unsealed = sorted(name for name, names in using.items()
                      if not {'no_role_from_the_shell', 'nothing_leaves_the_process'} <= names)
    assert unsealed == ['test_agent_surface_isolation.py']
