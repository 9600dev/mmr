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
* nothing a test runs can start a process by any route the standard library has
  from Python code - the ones the interpreter announces with an auditing event,
  and multiprocessing, which it does not announce: a child on any start method,
  the worker of a pool, the server of a manager, a request to the fork server
  (by the module's name for it, or on a server object), the fork server and the
  resource tracker themselves, and the primitive under all of them by either
  name the standard library has for it. An attempt is refused before anything
  starts and is not swallowed. (Not claimed, here or in the harness: native code
  that forks or execs by itself; what a thread older than the seal does; a call
  through a reference to the primitive, or to the request to a fork server, that
  somebody took before the seal began - which is not a call through a name; a
  request written to the fork server's socket by hand, which is a connection.);
* that is so whatever is under the names the seal stands in for - a test's double
  or, as in every sealed module, the interpreter's own function - and whichever
  thread entered the seal: the main one, or the worker a helper's command runs
  in (which is who enters ``run_mmr``'s);
* and whichever thread a seal holds makes the attempt - the one that entered it,
  or one started inside it: a plain thread, a daemon (the one place production
  code starts a child does it from one), a thread somebody named, a worker of
  the event loop or of a pool of threads - at its first attempt and at every
  later one, inside one seal or inside a seal within a seal (which is what a
  command run by ``run_mmr`` in a sealed module is in), and whether or not a
  fork server is already running (a running one forks the child itself: the
  request is all it takes);
* that holds for the helpers as well - also where a helper reaches past the
  recorder the harness puts under it, while its module is being loaded, and in
  the one place where helpers are called before any fixture exists (a sweep over
  all of them, run when a test module is imported);
* a command that was given no configuration finds one in a temporary directory;
* every test module that uses the harness is sealed for the whole of each test.

This module tries, on purpose, to start processes (a binary at a path that cannot
exist) to see them refused. It therefore does NOT import the autouse seal - that
one ends the session on an attempt - and seals what it runs itself. A child of
multiprocessing is this interpreter, not a binary that can be made not to exist:
in those tests a recorder is under each name the seal stands in for, so that a
seal that failed would end in the recorder and never in a child. (Where the
INTERPRETER'S OWN function is left under the name that is tried, the recorder
is one step further on - where that function goes next - or the call is one
the function itself refuses: a seal that failed ends there, and the control
beside those tests shows it.) The recorders
are there as long as the test is, so that is also how long a thread of such a
test may act: one that is started before a seal (to be older than it) works when
its test tells it to and at no other time, and has ended when the test's
recorders are taken away (:class:`OlderThread`).
"""
from __future__ import annotations

import _posixsubprocess
import ast
import asyncio
import concurrent.futures
import dataclasses
import functools
import hashlib
import inspect
import logging
import multiprocessing
import multiprocessing.context
import multiprocessing.forkserver
import multiprocessing.process
import multiprocessing.resource_tracker
import multiprocessing.util
import os
import re
import subprocess
import sys
import tempfile
import threading
import types
from pathlib import Path
from types import SimpleNamespace

import psutil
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

# The standard library's ANNOUNCED ways to start a process - the interpreter raises
# an auditing event before it acts - each aimed at a binary that does not exist (so
# that a seal that failed would end in FileNotFoundError, not docker). The ways it
# does NOT announce are multiprocessing's: MULTIPROCESSING, further down.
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


class OlderThread:
    """A thread that is ALREADY RUNNING when its test seals something: somebody
    else's, as far as a seal can tell (it holds the thread that sealed and the
    threads started since).

    It does its work when its test tells it to (:meth:`go`) and at no other time.
    A test that fails before it gets that far leaves a thread that does NOTHING -
    not when its wait runs out, and not once the test is over. By then the test's
    recorders are gone and the names are the interpreter's own again (and a later
    test's recorders hand an older thread on to the interpreter's function): a
    bystander that woke up late did start a real child, under a seal that had
    failed, half a minute after its test (measured 2026-12-12 - the package's own
    run, with the harness's stand-ins taken out). The end of the block tells the
    thread that its test is over and waits for it to end - as long as the thread
    itself would have waited to be told - so that it is gone before the fixtures
    of its test are torn down."""

    def __init__(self, work, patience: float = 30):
        self._work, self._patience = work, patience      # seconds: the thread's wait to be told, its test's for it
        self._told, self._over, self._ended = threading.Event(), threading.Event(), threading.Event()
        self.worked = False
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        try:
            if self._told.wait(self._patience) and not self._over.is_set():
                self._work()
                self.worked = True
        finally:
            self._ended.set()

    def go(self) -> bool:
        """Tell the thread to do its work now, and wait for it: True once it is done."""
        self._told.set()
        return self._ended.wait(self._patience) and self.worked

    def ended(self, within: float) -> bool:
        """Has the thread ended - by itself, or because it was told something?"""
        self._thread.join(within)
        return not self._thread.is_alive()

    def __enter__(self) -> 'OlderThread':
        return self

    def __exit__(self, *failure) -> None:
        self._over.set()                                 # first: a thread that wakes up now finds its test over
        self._told.set()
        self._thread.join(self._patience)


def test_an_older_thread_of_these_tests_works_when_it_is_told_to_and_at_no_other_time():
    """The scaffolding of the tests that need a thread older than a seal. Such a
    thread reaches for the names the seal stands in for - on purpose - so what it
    may do is a statement of its own: nothing unless its test says so. Not when
    the test failed before it got that far (under a seal that failed, those tests
    do), not when its wait ran out; told to, once."""
    did: list = []
    with pytest.raises(ZeroDivisionError):               # a test that fails before it tells its thread to go
        with OlderThread(lambda: did.append('after its test had failed')) as left_waiting:
            raise ZeroDivisionError('the test fails here')
    assert left_waiting.ended(within=0) and not left_waiting.worked      # over with the block, not later
    assert did == []

    forgotten = OlderThread(lambda: did.append('when its wait ran out'), patience=0.05)
    assert forgotten.ended(within=30) and not forgotten.worked           # nobody told it anything: it gave up
    assert did == []

    with OlderThread(lambda: did.append('when it was told to')) as told:
        assert did == []                                 # not before
        assert told.go()
        assert did == ['when it was told to']
    assert told.ended(within=0) and did == ['when it was told to']       # and not a second time


def test_a_seal_holds_the_threads_started_inside_it_and_none_that_was_already_running():
    """A helper runs its command in a worker thread: threads started inside the seal
    are held like the thread that sealed. A thread that was already running is
    somebody else's (an earlier test may have left one behind): nothing is raised
    in it and nothing it does is counted."""
    outcome: dict = {}

    def tries(name):
        try:
            _audited('subprocess.Popen')
            outcome[name] = 'not stopped'
        except LeftTheProcess:
            outcome[name] = 'stopped'

    with OlderThread(lambda: tries('a thread that was already running')) as earlier:
        with sealed() as attempts:
            assert earlier.go()
            later = threading.Thread(target=tries, args=('a thread started inside',))
            later.start()
            later.join(30)
            asyncio.run(asyncio.to_thread(tries, 'a worker of the event loop'))
            tries('the thread that sealed')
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


def test_the_events_the_seal_watches_are_these_nine():
    """Written out here, not read from the harness: the eight announced above and
    ``os.startfile``, which is how Windows opens a file with its program - refused
    like the rest."""
    assert harness._STARTS_A_PROCESS == {'subprocess.Popen', 'os.exec', 'os.posix_spawn', 'os.spawn', 'os.system',
                                         'os.fork', 'os.forkpty', 'pty.spawn', 'os.startfile'}
    with sealed() as attempts:
        with pytest.raises(LeftTheProcess):
            _audited('os.startfile')
    assert len(attempts) == 1 and attempts[0].startswith('os.startfile: ')


# --------------------------------------------------------------------------- no process through multiprocessing

# multiprocessing starts a child WITHOUT an auditing event unless its start method
# is fork. A seal that watched the events alone let a `spawn` child, a `forkserver`
# child and the worker of a ProcessPoolExecutor run to their end (measured with
# the harness as it was: exit code 0 three times, nothing recorded). The harness
# now puts a stand-in in front of five names while something is sealed: the door
# every Process goes through, and behind it the request to a fork server and the
# primitive that forks and execs, each under both names the standard library has
# for it. (With three - the door and one name for each - a request made on the
# fork server OBJECT and a call of `subprocess._fork_exec` each forked a process
# inside the seal with nothing recorded: measured 2026-12-12.)
#
# In the tests below a RECORDER is under each of those names - put there before
# anything is sealed, so that the seal's stand-in stands in front of IT. A seal
# that failed ends in a recorder and never in a child, and "nothing was started"
# is stated as "no recorder was reached". (A thread one of these tests starts to
# be older than its seal is an OlderThread, above: it has ended before the
# recorders are taken away again.)

class ReachedTheInterpreter(BaseException):
    """A call got as far as one of the five names (to its recorder, here)."""


NOBODYS_CHILD = 4_999_999            # a pid above every one macOS and Linux hand out, for a recorder that answers


class Underneath:
    """What is under the five names for the length of one test: recorders.
    ``reached`` is every call that got as far as one of them. A recorder raises
    :class:`ReachedTheInterpreter` - nothing goes on as if a process had been
    started - unless the test gave it an ``answer`` to hand back.

    The recorders are this test's and nobody else's: a thread that was running
    before the test began (an earlier test file may have left a pool behind that
    restarts a worker just now) is handed on to the interpreter's own function
    and is not recorded."""

    # What a recorder calls itself in ``reached`` -> where the name is, and the name.
    NAMES = {'start': (multiprocessing.process.BaseProcess, 'start'),
             'connect_to_new_process': (multiprocessing.forkserver, 'connect_to_new_process'),
             'ForkServer.connect_to_new_process': (multiprocessing.forkserver.ForkServer, 'connect_to_new_process'),
             'fork_exec': (_posixsubprocess, 'fork_exec'),
             '_fork_exec': (subprocess, '_fork_exec')}
    _NO_ANSWER = object()

    def __init__(self, monkeypatch, left_alone=()):
        """``left_alone``: the names (as ``NAMES`` calls them) under which NO recorder
        is put - what is under them stays the interpreter's own function."""
        self.reached: list = []
        self.answer = self._NO_ANSWER
        self.own = self.now()                            # the interpreter's own: nothing is sealed yet
        self._not_this_tests = [thread for thread in threading.enumerate() if thread is not threading.current_thread()]
        for called, (where, name) in self.NAMES.items():
            if called not in left_alone:
                monkeypatch.setattr(where, name, self.recorder(called))
        self.recorders = self.now()

    def and_under(self, monkeypatch, where, name: str) -> str:
        """One more recorder, under a name that is NOT one of the five: a place the
        interpreter's own function under one of them goes on to when nothing
        refuses the call. As under the five, a thread that is not this test's gets
        the interpreter's own. Returns what the recorder calls itself in ``reached``."""
        called = f'{where.__name__}.{name}'
        static = isinstance(vars(where)[name], staticmethod)
        double = self.for_this_test_only(getattr(where, name), self.recorder(called))
        monkeypatch.setattr(where, name, staticmethod(double) if static else double)
        return called

    def _somebody_elses_thread(self) -> bool:
        caller = threading.get_ident()
        return any(thread.ident == caller and thread.is_alive() for thread in self._not_this_tests)

    def recorder(self, name: str):
        """A recorder for ``name`` (one is under each name already; a test that puts a
        double of its own there asks for another)."""
        def reached(*args, **kwargs):
            if self._somebody_elses_thread():
                return self.own[name](*args, **kwargs)
            self.reached.append((name, args, kwargs))
            if self.answer is self._NO_ANSWER:
                raise ReachedTheInterpreter(name)
            return self.answer
        return reached

    def for_this_test_only(self, own, double):
        """``double`` for the threads of this test, ``own`` for anybody else's - for a
        function of the standard library a test has to replace for a moment."""
        return lambda *args, **kwargs: (own if self._somebody_elses_thread() else double)(*args, **kwargs)

    def now(self) -> dict:
        """What is under each of the five names at this moment."""
        return {called: getattr(where, name) for called, (where, name) in self.NAMES.items()}


@pytest.fixture
def underneath(monkeypatch) -> Underneath:
    return Underneath(monkeypatch)


def test_the_recorders_are_this_tests_and_nobody_elses(monkeypatch):
    """The scaffolding itself: a thread that was running before the recorders went
    in gets the interpreter's function (a stand-in for it, here) and leaves no
    trace; this test's own thread gets the recorder."""
    older_thread_got: dict = {}

    def older():
        try:
            older_thread_got['fork_exec'] = _posixsubprocess.fork_exec(DOCKER_ARGV, [Docker.BINARY])
            older_thread_got['a double'] = double()
        except BaseException as ended:                   # it met a recorder after all
            older_thread_got['ended in'] = ended

    with OlderThread(older) as thread:
        box = Underneath(monkeypatch)
        box.own['fork_exec'] = lambda *args, **kwargs: 'the interpreter was asked'   # never the real one, in a test
        double = box.for_this_test_only(lambda: 'the interpreter was asked', lambda: 'the double was asked')
        assert thread.go()
    assert older_thread_got == {'fork_exec': 'the interpreter was asked', 'a double': 'the interpreter was asked'}
    assert box.reached == []
    assert double() == 'the double was asked'
    assert isinstance(_ends_in(lambda: _posixsubprocess.fork_exec(DOCKER_ARGV, [Docker.BINARY])), ReachedTheInterpreter)
    assert [name for name, _, _ in box.reached] == ['fork_exec']


def _ends_in(action):
    """What ``action`` ended in: the exception (of any kind), or None if it returned."""
    try:
        action()
    except BaseException as ended:                       # LeftTheProcess is one, and so is the recorders' own
        return ended
    return None


def _child(method: str, **process):
    """Start a child that would run ``os.getpid`` and exit, by this start method."""
    return lambda: multiprocessing.get_context(method).Process(
        target=os.getpid, name='wp29-child', **process).start()


_FORK = multiprocessing.get_context('fork')              # a pool on this start method needs no named semaphore
_GETPID = f'{os.getpid.__module__}.getpid'               # posix.getpid

# Every way multiprocessing gets a process started, with the route its attempt
# must name and what it must say was to be started. (A pool or a manager on the
# spawn start method goes through the same door; built on `fork` here because on
# spawn its queues first register named semaphores with the resource tracker,
# which is the last row - and a refused registration leaves a semaphore behind.)
MULTIPROCESSING = {
    'a spawn child': (_child('spawn'), 'multiprocessing.Process.start', f"SpawnProcess 'wp29-child' to run {_GETPID}"),
    'a forkserver child': (_child('forkserver'), 'multiprocessing.Process.start',
                           f"ForkServerProcess 'wp29-child' to run {_GETPID}"),
    'a fork child': (_child('fork'), 'multiprocessing.Process.start', f"ForkProcess 'wp29-child' to run {_GETPID}"),
    'the worker of a process pool': (
        lambda: concurrent.futures.ProcessPoolExecutor(max_workers=1, mp_context=_FORK).submit(os.getpid),
        'multiprocessing.Process.start', 'to run concurrent.futures.process._process_worker'),
    'the worker of a multiprocessing pool': (
        lambda: _FORK.Pool(1), 'multiprocessing.Process.start', 'to run multiprocessing.pool.worker'),
    'the server of a manager': (
        lambda: _FORK.Manager(), 'multiprocessing.Process.start',
        'to run multiprocessing.managers.BaseManager._run_server'),
    'a child asked of the fork server': (
        lambda: multiprocessing.forkserver.connect_to_new_process([]),
        'multiprocessing.forkserver.connect_to_new_process', 'a child of the fork server'),
    'a program through the primitive multiprocessing uses': (
        lambda: multiprocessing.util.spawnv_passfds(Docker.BINARY, DOCKER_ARGV, ()),
        '_posixsubprocess.fork_exec', Docker.BINARY),
    'the resource tracker': (
        lambda: multiprocessing.resource_tracker.ResourceTracker().ensure_running(),
        '_posixsubprocess.fork_exec', 'from multiprocessing.resource_tracker import main'),
    # The two routes that were measured to get past a seal that stood in for three
    # names: neither goes through a name multiprocessing itself uses.
    'a child asked of the fork server, on the server object': (
        lambda: multiprocessing.forkserver._forkserver.connect_to_new_process([]),
        'multiprocessing.forkserver.ForkServer.connect_to_new_process', 'a child of the fork server'),
    'a child asked of a fork server object of the caller\'s own': (
        lambda: multiprocessing.forkserver.ForkServer().connect_to_new_process([]),
        'multiprocessing.forkserver.ForkServer.connect_to_new_process', 'a child of the fork server'),
    'a program through the primitive, by the name subprocess bound it to': (
        lambda: subprocess._fork_exec(DOCKER_ARGV, [Docker.BINARY]),
        'subprocess._fork_exec', Docker.BINARY),
}

# The route as an attempt names it -> what the recorder under that name calls itself.
RECORDER_OF = {route: called for (_, _, route, _), called in zip(harness._UNANNOUNCED, Underneath.NAMES)}

# A fork server that is ALREADY RUNNING, as this process sees one: the server
# object has the server's pid, the address of its socket and the descriptor that
# keeps it alive (``ForkServer.ensure_running`` sets the three together). That is
# the state in which a request is all it takes - the server forks the child and
# this process starts nothing - and every request in the rows above is made in
# the other one: with no server running, where the launch would have to start
# the server first and the primitive's stand-in refuses that anyway. A seal
# whose two stand-ins for the request refused it only while no server was
# running - "a server that is already running is older than the seal, somebody
# else's, like a thread that is older" - passed every test of the package; with
# a real server started before the seal, a child asked of it below the door ran
# to exit code 0 inside the seal and nothing was kept (measured 2026-12-13 on a
# copy of the tree).
#
# No process is that server here, and nothing listens at the address: a request
# that got as far as connecting would end in FileNotFoundError. The pid is one
# no process has - or the pid of a process that IS alive (this one: nothing in
# the standard library signals a fork server's pid), for a seal that asks
# whether the server still lives before it lets the request through. The state
# is there for the length of the request and is taken away with it, whatever
# was there before.
_NO_SUCH_SOCKET = '/nonexistent/wp29/forkserver.sock'
_RUNNING_UNDER = {'a pid no process has': lambda: NOBODYS_CHILD, 'the pid of a live process': os.getpid}


def _asked_while_it_runs(ask, pid, the_modules_own: bool = True):
    """``ask(server)`` - a request for a child - made while ``server`` is a fork
    server that is already running, under the pid ``pid()``: the module's own
    server object, or one of the caller's."""
    def request():
        server = (multiprocessing.forkserver._forkserver if the_modules_own
                  else multiprocessing.forkserver.ForkServer())
        kept_alive_by = os.pipe()
        try:
            with pytest.MonkeyPatch.context() as running:
                running.setattr(server, '_forkserver_pid', pid())
                running.setattr(server, '_forkserver_address', _NO_SUCH_SOCKET)
                running.setattr(server, '_forkserver_alive_fd', kept_alive_by[1])
                return ask(server)
        finally:
            for descriptor in kept_alive_by:
                os.close(descriptor)
    return request


# The three ways a child is asked of a fork server: how, the name it is asked
# through (as ``Underneath.NAMES`` calls it), the request, and whether the server
# is the module's own.
_ASKED = (
    ("by the module's name", 'connect_to_new_process',
     lambda server: multiprocessing.forkserver.connect_to_new_process([]), True),
    ("on the module's own server object", 'ForkServer.connect_to_new_process',
     lambda server: server.connect_to_new_process([]), True),
    ("on a server object of the caller's", 'ForkServer.connect_to_new_process',
     lambda server: server.connect_to_new_process([]), False),
)

# Each of the three, of a server that is running under each kind of pid:
# what the row is called -> (the name the request is made through, the request).
OF_A_RUNNING_FORK_SERVER = {
    f'of a running server ({under}), {how}': (through, _asked_while_it_runs(ask, pid, own))
    for under, pid in _RUNNING_UNDER.items() for how, through, ask, own in _ASKED}

MULTIPROCESSING.update({
    f'a child asked {row}': (request, route, 'a child of the fork server')
    for row, (through, request) in OF_A_RUNNING_FORK_SERVER.items()
    for route, called in RECORDER_OF.items() if called == through})


@pytest.mark.parametrize('route', MULTIPROCESSING)
def test_inside_a_seal_nothing_of_multiprocessing_starts_a_process(underneath, route):
    """Refused where it is made and BEFORE the interpreter's own function is
    reached; the attempt is kept, names the route and says what was to be
    started."""
    action, named, to_start = MULTIPROCESSING[route]
    with sealed() as attempts:
        ended = _ends_in(action)
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == []
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith(f'{named}: ') and to_start in attempts[0] and attempts[0] in str(ended)


@pytest.mark.parametrize('route', MULTIPROCESSING)
def test_the_same_route_arrives_at_the_interpreters_function_when_nothing_is_sealed(underneath, route):
    """The control: with no seal in the way every row above does arrive at the name
    its attempt speaks of - "refused" is not "it would not have got there anyway"."""
    action, named, _ = MULTIPROCESSING[route]
    ended = _ends_in(action)
    assert isinstance(ended, ReachedTheInterpreter)
    assert [name for name, _, _ in underneath.reached] == [RECORDER_OF[named]]


def test_the_names_the_seal_stands_in_for_are_these_five():
    assert [(where, name) for where, name, _, _ in harness._UNANNOUNCED] == list(Underneath.NAMES.values())
    assert RECORDER_OF == {
        'multiprocessing.Process.start': 'start',
        'multiprocessing.forkserver.connect_to_new_process': 'connect_to_new_process',
        'multiprocessing.forkserver.ForkServer.connect_to_new_process': 'ForkServer.connect_to_new_process',
        '_posixsubprocess.fork_exec': 'fork_exec',
        'subprocess._fork_exec': '_fork_exec'}


def _names_for(function, *owners) -> set:
    """Every (module, name) under which a loaded module has ``function`` - itself, or
    as a method bound to some object - and, for each of ``owners`` (classes),
    every (class, name) it is an attribute under. Nothing is asked of what the
    modules hold but what it IS: no attribute of theirs is looked up."""
    held = set()
    for listed, module in list(sys.modules.items()):
        try:
            names = object.__getattribute__(module, '__dict__')      # not through a lazy module's own lookup
        except AttributeError:
            continue
        for name, value in list(names.items()) if isinstance(names, dict) else ():
            if value is function or (type(value) is types.MethodType and value.__func__ is function):
                held.add((names.get('__name__', listed), name))
    return held | {(owner.__qualname__, name) for owner in owners for name, value in vars(owner).items()
                   if value is function}


def test_no_loaded_module_has_another_name_for_what_the_seal_stands_in_for():
    """The stand-ins are under NAMES. A module that bound the primitive, or the
    request to the fork server, when it was imported has it under a name of its
    own, and a call through that name does not pass the others - which is how
    ``subprocess._fork_exec`` and the fork server object got past a seal that
    stood in for three. So, walked and not listed: of all the modules loaded in
    this process - the standard library's, the trading stack's and those of
    everything it depends on are, by now - none has either function under a name
    the seal does not stand in for. (A reference that is not a module's or the
    class's attribute - a variable somebody kept - cannot be walked: the harness
    says so under "What is NOT claimed".)"""
    assert harness._seals == []                          # so that what is under the names is the interpreter's own
    primitive = _posixsubprocess.fork_exec
    assert type(primitive).__name__ == 'builtin_function_or_method' and primitive.__self__ is _posixsubprocess
    request = vars(multiprocessing.forkserver.ForkServer)['connect_to_new_process']
    assert request.__qualname__ == 'ForkServer.connect_to_new_process' and request.__module__ == (
        'multiprocessing.forkserver')
    assert _names_for(primitive) == {('_posixsubprocess', 'fork_exec'), ('subprocess', '_fork_exec')}
    assert _names_for(request, multiprocessing.forkserver.ForkServer) == {
        ('multiprocessing.forkserver', 'connect_to_new_process'), ('ForkServer', 'connect_to_new_process')}
    stood_in_for = {(getattr(where, '__qualname__', where.__name__), name)
                    for where, name, _, _ in harness._UNANNOUNCED}
    assert _names_for(primitive) | _names_for(request, multiprocessing.forkserver.ForkServer) == stood_in_for - {
        ('BaseProcess', 'start')}


def test_a_spawn_child_started_below_the_door_ends_at_the_primitive_and_is_refused_there(underneath, monkeypatch):
    """The route that was measured to get out: on `spawn` the child is an interpreter
    started through ``_posixsubprocess.fork_exec``. Here multiprocessing's OWN
    ``start`` is called - not the stand-in the seal put in front of it - and
    everything up to that primitive is the interpreter's: the launch ends at the
    second stand-in, with the child's command line, and nothing is started."""
    quiet = os.open(os.devnull, os.O_RDONLY)             # where the resource tracker's descriptor would be:
    monkeypatch.setattr(multiprocessing.resource_tracker, 'getfd', underneath.for_this_test_only(
        multiprocessing.resource_tracker.getfd, lambda: quiet))                      # the tracker has a row of its own
    child = multiprocessing.get_context('spawn').Process(target=os.getpid, name='wp29-child')
    try:
        with sealed() as attempts:
            ended = _ends_in(lambda: underneath.own['start'](child))
    finally:
        os.close(quiet)
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == [] and child.pid is None
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith('_posixsubprocess.fork_exec: ')
    assert 'from multiprocessing.spawn import spawn_main' in attempts[0]


def test_a_forkserver_child_started_below_the_door_ends_at_the_request_to_the_server_and_is_refused_there(underneath):
    """On `forkserver` this process starts nothing itself: it asks the server, over a
    socket, to fork - and a server that is already running needs nothing else.
    Below the door the launch ends at that request, which is refused before any
    server, running or not, is asked."""
    child = multiprocessing.get_context('forkserver').Process(target=os.getpid, name='wp29-child')
    with sealed() as attempts:
        ended = _ends_in(lambda: underneath.own['start'](child))
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == [] and child.pid is None
    assert attempts == ['multiprocessing.forkserver.connect_to_new_process: a child of the fork server']


@pytest.mark.parametrize('handed', ['nothing', 'a pipe'])
@pytest.mark.parametrize('under', _RUNNING_UNDER)
def test_a_forkserver_child_started_below_the_door_is_refused_at_the_request_to_a_server_that_is_running(
        underneath, under, handed):
    """"Running or not" (above), for the state that sentence is about. The same
    launch below the door - a reference to ``Process.start`` that somebody took
    before the seal - while a fork server IS running: the request is all it
    takes then, and it is what multiprocessing's own launch ends in. The child
    is handed nothing, and then a pipe - so that the request multiprocessing
    makes carries a descriptor, as it does for a pool's worker and for the
    callback worker's child (the control, first: unsealed, the launch reaches
    the request with none, and with one). Refused there, by the name the
    launch makes it through; nothing reached; no child."""
    context = multiprocessing.get_context('forkserver')
    pipe = context.Pipe() if handed == 'a pipe' else ()

    def a_child():
        return context.Process(target=repr if pipe else os.getpid, args=pipe[1:], name='wp29-child')

    def launch_of(child):
        return _asked_while_it_runs(lambda server: underneath.own['start'](child), _RUNNING_UNDER[under])

    try:
        unsealed = _ends_in(launch_of(a_child()))
        ((reached, (descriptors,), _),) = underneath.reached
        assert isinstance(unsealed, ReachedTheInterpreter) and reached == 'connect_to_new_process'
        assert len(descriptors) == len(pipe[1:])
        underneath.reached.clear()

        child = a_child()
        with sealed() as attempts:
            ended = _ends_in(launch_of(child))
    finally:
        for end in pipe:
            end.close()
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == [] and child.pid is None
    assert attempts == ['multiprocessing.forkserver.connect_to_new_process: a child of the fork server']
    server = multiprocessing.forkserver._forkserver      # ... and the server object is as it was found
    assert server._forkserver_address != _NO_SUCH_SOCKET and server._forkserver_pid not in (NOBODYS_CHILD, os.getpid())


def test_a_fork_server_that_is_running_is_one_by_everything_the_interpreter_sets_for_one():
    """The scaffolding of the rows "of a server that is already running": while the
    request is made the server object has all three things ``ensure_running``
    gives a server it started - and no others exist: read from the interpreter's
    own source, those three are every attribute ``ensure_running`` sets. Before
    and after the request the object is what it was."""
    set_by_the_interpreter = set(re.findall(r'self\.(_forkserver_\w+) = (?!None)',
                                            inspect.getsource(multiprocessing.forkserver.ForkServer.ensure_running)))
    assert set_by_the_interpreter == {'_forkserver_pid', '_forkserver_address', '_forkserver_alive_fd'}
    seen: dict = {}

    def looks(server):
        seen.update({name: getattr(server, name) for name in set_by_the_interpreter}, server=server)
        os.fstat(server._forkserver_alive_fd)            # a descriptor that is open, as a running server's is

    the_modules = multiprocessing.forkserver._forkserver
    for pid in _RUNNING_UNDER.values():
        for the_modules_own in (True, False):
            before = {name: getattr(the_modules, name) for name in set_by_the_interpreter}
            _asked_while_it_runs(looks, pid, the_modules_own)()
            server = seen.pop('server')
            assert (server is the_modules) == the_modules_own
            assert None not in seen.values()
            assert seen['_forkserver_pid'] == pid() and seen['_forkserver_address'] == _NO_SUCH_SOCKET
            assert not os.path.exists(seen['_forkserver_address'])
            assert not any(getattr(server, name) == was for name, was in seen.items())       # taken away again
            assert {name: getattr(the_modules, name) for name in set_by_the_interpreter} == before
            assert the_modules_own or not any(getattr(server, name) for name in set_by_the_interpreter)
            with pytest.raises(OSError):
                os.fstat(seen['_forkserver_alive_fd'])   # ... and its descriptor is closed
    assert not psutil.pid_exists(_RUNNING_UNDER['a pid no process has']())
    assert psutil.pid_exists(_RUNNING_UNDER['the pid of a live process']())
    assert len(OF_A_RUNNING_FORK_SERVER) == len(_ASKED) * len(_RUNNING_UNDER) == 6
    assert {through for through, _ in OF_A_RUNNING_FORK_SERVER.values()} == {
        'connect_to_new_process', 'ForkServer.connect_to_new_process'}     # both names the request has


def test_the_fork_server_itself_is_not_started(underneath, monkeypatch):
    """The server is an interpreter of its own, started through the same primitive
    as a spawn child."""
    monkeypatch.setattr(multiprocessing.resource_tracker, 'ensure_running', underneath.for_this_test_only(
        multiprocessing.resource_tracker.ensure_running, lambda: None))              # the tracker has a row of its own
    with sealed() as attempts:
        ended = _ends_in(multiprocessing.forkserver.ForkServer().ensure_running)
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == []
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith('_posixsubprocess.fork_exec: ')
    assert 'from multiprocessing.forkserver import main' in attempts[0]


def test_the_stand_ins_hold_the_threads_started_inside_a_seal_and_none_that_was_already_running(underneath):
    """As for the announced routes: a thread started inside the seal is held like the
    thread that sealed; one that was already running is somebody else's - its call
    goes THROUGH the stand-in to what is under the name and comes back with the
    answer."""
    underneath.answer = NOBODYS_CHILD
    outcome: dict = {}

    def tries(name):
        try:
            outcome[name] = multiprocessing.util.spawnv_passfds(Docker.BINARY, DOCKER_ARGV, ())
        except LeftTheProcess:
            outcome[name] = 'stopped'

    with OlderThread(lambda: tries('a thread that was already running')) as earlier:
        with sealed() as attempts:
            assert earlier.go()
            later = threading.Thread(target=tries, args=('a thread started inside',))
            later.start()
            later.join(30)
            asyncio.run(asyncio.to_thread(tries, 'a worker of the event loop'))
            tries('the thread that sealed')
    assert outcome == {'a thread that was already running': NOBODYS_CHILD, 'a thread started inside': 'stopped',
                       'a worker of the event loop': 'stopped', 'the thread that sealed': 'stopped'}
    assert len(attempts) == 3
    assert [(name, args[:2], kwargs) for name, args, kwargs in underneath.reached] == [
        ('fork_exec', (DOCKER_ARGV, [Docker.BINARY]), {})]           # the bystander's call, and no other


def test_a_call_no_seal_holds_goes_through_each_stand_in_as_it_was_made(underneath):
    """Each of the five stand-ins, called while something is sealed by a thread the
    seal does not hold: what is under the name receives the caller's arguments -
    positional and by name - unchanged, the caller receives its answer, and
    nothing is recorded as an attempt."""
    underneath.answer = object()
    child = multiprocessing.get_context('spawn').Process(target=os.getpid, name='wp29-child')
    server = multiprocessing.forkserver._forkserver
    environment = [b'PATH=/usr/bin']
    calls = {
        'start': lambda: child.start(),
        'connect_to_new_process': lambda: multiprocessing.forkserver.connect_to_new_process([7, 8], urgent=True),
        'ForkServer.connect_to_new_process': lambda: server.connect_to_new_process([5, 6], urgent=False),
        'fork_exec': lambda: _posixsubprocess.fork_exec(DOCKER_ARGV, [Docker.BINARY], True, (3,), None, environment,
                                                        errpipe=9),
        '_fork_exec': lambda: subprocess._fork_exec(DOCKER_ARGV, [Docker.BINARY], False, (4,), None, environment,
                                                    errpipe=11),
    }
    answered: dict = {}

    def bystander():
        try:
            for name, call in calls.items():
                answered[name] = call()
        except BaseException as stopped:                 # a stand-in that refused a thread it does not hold
            answered['stopped'] = stopped

    with OlderThread(bystander) as earlier:
        with sealed() as attempts:
            assert underneath.now() != underneath.recorders          # the stand-ins are in front of the recorders
            assert earlier.go()
    assert attempts == []
    assert answered == dict.fromkeys(calls, underneath.answer)
    assert underneath.reached == [
        ('start', (child,), {}),
        ('connect_to_new_process', ([7, 8],), {'urgent': True}),
        ('ForkServer.connect_to_new_process', (server, [5, 6]), {'urgent': False}),
        ('fork_exec', (DOCKER_ARGV, [Docker.BINARY], True, (3,), None, environment), {'errpipe': 9}),
        ('_fork_exec', (DOCKER_ARGV, [Docker.BINARY], False, (4,), None, environment), {'errpipe': 11})]


def test_the_stand_ins_are_in_place_from_the_first_seal_to_the_last_and_gone_between(underneath):
    """Seals nest (the autouse seal of a test, ``run_mmr`` inside it) and overlap.
    While ANY of them is in force the five names refuse; when the last one ends
    each name is what it was before the first - the processes of the next test
    file are the interpreter's own business again."""
    before = underneath.now()
    assert before == underneath.recorders
    with sealed() as outer:
        inside = underneath.now()
        assert all(inside[name] is not before[name] for name in before)
        with sealed() as inner:
            assert underneath.now() == inside            # one set of stand-ins, however many seals
            assert isinstance(_ends_in(_child('spawn')), LeftTheProcess)
        assert underneath.now() == inside                # the inner seal is over; the outer one is not
        assert isinstance(_ends_in(_child('forkserver')), LeftTheProcess)
        assert isinstance(_ends_in(MULTIPROCESSING['the resource tracker'][0]), LeftTheProcess)
    assert len(inner) == 1 and len(outer) == 3           # what the inner seal refused, the outer one saw too
    assert underneath.now() == before

    first, second = sealed(), sealed()                   # two that overlap: the first to begin ends first
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert underneath.now() != before
    assert isinstance(_ends_in(_child('spawn')), LeftTheProcess)
    second.__exit__(None, None, None)
    assert underneath.now() == before

    with sealed():                                       # and a later seal puts them in the way again
        assert isinstance(_ends_in(_child('fork')), LeftTheProcess)
    assert underneath.now() == before and underneath.reached == []
    assert harness._seals == [] and harness._stood_in == []


@pytest.mark.parametrize('missing', range(len(Underneath.NAMES)), ids=list(Underneath.NAMES))
def test_a_name_the_seal_cannot_find_is_an_error_and_nothing_runs_as_if_it_were_sealed(underneath, monkeypatch,
                                                                                         missing):
    """Another interpreter may start its children some other way. If one of the
    five names is not where the seal looks for it, the seal has a hole it cannot
    see: sealing fails, the block is not run, and the names it did find are what
    they were. (The name is made missing in the seal's own table, not taken out
    of the standard library: other people's threads may be using it.)"""
    where, _, route, what = harness._UNANNOUNCED[missing]
    table = list(harness._UNANNOUNCED)
    table[missing] = (where, 'a_name_this_interpreter_does_not_have', route, what)
    monkeypatch.setattr(harness, '_UNANNOUNCED', tuple(table))
    ran = []
    with pytest.raises(AttributeError):
        with sealed():
            ran.append('the block')
    assert ran == [] and harness._seals == [] and harness._stood_in == []
    assert underneath.now() == underneath.recorders


def test_a_name_somebody_replaced_inside_a_seal_is_theirs_to_put_back(underneath):
    """A test may put its own double under one of the names while it is sealed and
    take it away later than the seal ends. The seal does not take it away for
    them; and the stand-in they then hand back refuses nothing while nothing is
    sealed, and refuses again when something is."""
    underneath.answer = NOBODYS_CHILD
    with sealed():
        stand_in = _posixsubprocess.fork_exec
        theirs = _posixsubprocess.fork_exec = underneath.recorder('fork_exec')       # a double of their own
    assert _posixsubprocess.fork_exec is theirs          # not taken away by the end of the seal
    _posixsubprocess.fork_exec = stand_in                # ... they hand back what they found
    assert multiprocessing.util.spawnv_passfds(Docker.BINARY, DOCKER_ARGV, ()) == NOBODYS_CHILD
    with sealed() as attempts:
        assert isinstance(_ends_in(MULTIPROCESSING['a program through the primitive multiprocessing uses'][0]),
                          LeftTheProcess)
    assert len(attempts) == 1 and [name for name, _, _ in underneath.reached] == ['fork_exec']
    assert _posixsubprocess.fork_exec is stand_in and harness._stood_in == []


def test_between_seals_the_five_names_are_the_interpreters_own():
    """No recorder here: after seals have come and gone - this module's, and the
    autouse seals of every module that ran before it - the names are the
    interpreter's own functions, not a stand-in that was left behind."""
    on_the_class = lambda: vars(multiprocessing.forkserver.ForkServer)['connect_to_new_process']    # noqa: E731
    with sealed():
        assert _posixsubprocess.fork_exec.__module__ == harness.__name__     # a stand-in, while sealed
        assert subprocess._fork_exec.__module__ == harness.__name__
        assert on_the_class().__module__ == harness.__name__
    assert type(_posixsubprocess.fork_exec).__name__ == 'builtin_function_or_method'
    assert multiprocessing.process.BaseProcess.start.__module__ == 'multiprocessing.process'
    assert multiprocessing.process.BaseProcess.start.__qualname__ == 'BaseProcess.start'
    request = multiprocessing.forkserver.connect_to_new_process
    assert request.__func__ is multiprocessing.forkserver.ForkServer.connect_to_new_process
    assert subprocess._fork_exec is _posixsubprocess.fork_exec               # one primitive, under both its names
    assert on_the_class().__module__ == 'multiprocessing.forkserver'
    assert on_the_class().__qualname__ == 'ForkServer.connect_to_new_process'


# --------------------------------------------------------------------------- in front of the interpreter's own function

# In every test above that makes an attempt, a RECORDER is under the name that is
# tried: what those tests show is a stand-in that refuses in front of a test
# double. That is not where the seal is needed. No sealed module of this package
# puts anything under the five names; what a stand-in is in front of there is
# the interpreter's own function. A seal whose stand-ins refused in front of a
# double and let the interpreter's own function through passed every test of the
# package - and with nothing under the names it let a spawn child, a forkserver
# child and the worker of a pool run to exit code 0 (measured 2026-12-12 on a
# copy of the tree: seven of eight routes, nothing recorded).
#
# So here the interpreter's OWN function is under the name that is tried. A seal
# that failed must still not end in a child, and it does not. Where the door and
# the request to a fork server go on to when they are let through - the launch
# of the child, which each start method has a function of its own for
# (``SpawnProcess._Popen`` and its two siblings), and the start of the server
# (``ForkServer.ensure_running``) - there is a recorder; and the primitive is
# called in a way the builtin itself refuses before it forks anything: with
# two arguments (TypeError), or with all of them and a descriptor to keep that
# is none (ValueError). The control below shows each of them ending there.
#
# Each row: which of the five names is tried, the call, and where that call
# ends when nothing is sealed - what the recorder there calls itself, or the
# exception the interpreter's own function raises by itself. The door is tried
# for each start method (let through, a forkserver child would be refused one
# layer down and a fork child by the auditing event: refused all the same, and
# not by the door), and the request on the module's own server object as well
# as on one of the caller's.
OWN = {
    'the door, for a spawn child': ('start', _child('spawn'), 'SpawnProcess._Popen'),
    'the door, for a forkserver child': ('start', _child('forkserver'), 'ForkServerProcess._Popen'),
    'the door, for a fork child': ('start', _child('fork'), 'ForkProcess._Popen'),
    "the request to a fork server, by the module's name": (
        'connect_to_new_process', lambda: multiprocessing.forkserver.connect_to_new_process([]),
        'ForkServer.ensure_running'),
    "the request, on a server object of the caller's": (
        'ForkServer.connect_to_new_process',
        lambda: multiprocessing.forkserver.ForkServer().connect_to_new_process([]), 'ForkServer.ensure_running'),
    "the request, on the module's own server object": (
        'ForkServer.connect_to_new_process',
        lambda: multiprocessing.forkserver._forkserver.connect_to_new_process([]), 'ForkServer.ensure_running'),
    'the primitive': ('fork_exec', lambda: _posixsubprocess.fork_exec(DOCKER_ARGV, [Docker.BINARY]), TypeError),
    'the primitive, by the name subprocess bound it to': (
        '_fork_exec', lambda: subprocess._fork_exec(DOCKER_ARGV, [Docker.BINARY]), TypeError),
    # ... and with EVERY argument it takes, in the standard library's own call of it - so that "refused"
    # is not "refused because the call was two arguments long". One of the descriptors it is to keep is
    # not a descriptor, which the builtin refuses by itself (ValueError) before it forks anything.
    'the primitive, as multiprocessing calls it': (
        'fork_exec', lambda: multiprocessing.util.spawnv_passfds(Docker.BINARY, DOCKER_ARGV, (-1,)), ValueError),
    # ... and the request once more, each way it is made, of a fork server that is ALREADY RUNNING: the
    # state in which nothing else stands between the request and a child (OF_A_RUNNING_FORK_SERVER,
    # above). Let through, the interpreter's own function first asks whether its server still runs -
    # ``ensure_running``, where the recorder is.
    **{f'the request {row}': (through, request, 'ForkServer.ensure_running')
       for row, (through, request) in OF_A_RUNNING_FORK_SERVER.items()},
}

# What is under the OTHER four names meanwhile: recorders - or the interpreter's
# own functions there too, which is the state of every sealed module. (A seal
# whose stand-ins refuse only while SOMETHING is doubled under one of the five
# refuses in the first arrangement and nowhere else.)
BESIDE = {'recorders under the other four': lambda tried: [tried],
          "the interpreter's own under all five": lambda tried: list(Underneath.NAMES)}

ROUTE_OF = {called: route for route, called in RECORDER_OF.items()}
_THE_INTERPRETERS = ('multiprocessing.process', 'multiprocessing.forkserver', '_posixsubprocess')


def _in_a_thread_of_its_own(work, daemon: bool = False, name: str | None = None):
    """What ``work`` returned, run by a thread that is started for it now."""
    got: list = []
    thread = threading.Thread(target=lambda: got.append(work()), daemon=daemon, name=name)
    thread.start()
    thread.join(30)
    (answer,) = got
    return answer


def _in_a_pool_of_threads(work):
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(work).result(30)


# What the one place in production code that starts a child calls the thread it
# starts it from (trader/strategy/callback_worker.py): a daemon, with this name.
_THE_SUPERVISOR = 'strategy-callback-supervisor'

# Who makes the attempt: each kind of thread a seal holds. Until 2026-12-13 they
# were three - the thread that sealed, a plain thread started inside, a worker
# of the event loop - and a seal that told the others apart by what they ARE or
# by what they are CALLED passed every test: one whose stand-ins, in front of
# the interpreter's own function, let a DAEMON thread through (and with it a
# real spawn child, started by a daemon thread inside the main thread's seal:
# exit code 0, nothing kept), and one that let through a thread NAMED as a
# pool of threads names its workers. A daemon is what the callback worker
# starts its child from; so that one is here by its name as well.
HELD = {
    'the thread that sealed': lambda work: work(),
    'a thread started inside the seal': _in_a_thread_of_its_own,
    'a worker of the event loop': lambda work: asyncio.run(asyncio.to_thread(work)),
    'a daemon thread started inside the seal': lambda work: _in_a_thread_of_its_own(work, daemon=True),
    'a daemon thread somebody named, as the callback worker names its supervisor': (
        lambda work: _in_a_thread_of_its_own(work, daemon=True, name=_THE_SUPERVISOR)),
    'a worker of a pool of threads': _in_a_pool_of_threads,
}


def _the_interpreters_own_under(monkeypatch, tried: str, beside: str) -> Underneath:
    """The interpreter's own function under ``tried`` (and under the other four, or
    recorders there), and a recorder where the door and the request go on to."""
    box = Underneath(monkeypatch, left_alone=BESIDE[beside](tried))
    for launches in (multiprocessing.context.SpawnProcess, multiprocessing.context.ForkServerProcess,
                     multiprocessing.context.ForkProcess):
        box.and_under(monkeypatch, launches, '_Popen')
    box.and_under(monkeypatch, multiprocessing.forkserver.ForkServer, 'ensure_running')
    where, name = Underneath.NAMES[tried]
    assert getattr(where, name) is box.own[tried] and box.own[tried].__module__ in _THE_INTERPRETERS
    return box


@pytest.mark.parametrize('by', HELD)
@pytest.mark.parametrize('beside', BESIDE)
@pytest.mark.parametrize('attempt', OWN)
def test_a_stand_in_refuses_in_front_of_the_interpreters_own_function(monkeypatch, attempt, beside, by):
    """Each of the five names with the interpreter's own function under it, tried by
    each kind of thread a seal holds. While sealed a stand-in is in front of
    every one of the five; the attempt is refused by the stand-in of the name it
    was made through - not one layer further down - and BEFORE the interpreter's
    function is reached (nothing that function goes on to was); it is kept; and
    when the seal ends the interpreter's own function is under the name again."""
    tried, action, _ = OWN[attempt]
    box = _the_interpreters_own_under(monkeypatch, tried, beside)
    where, name = Underneath.NAMES[tried]
    with sealed() as attempts:
        in_front = box.now()
        bare = [called for called in Underneath.NAMES
                if in_front[called] is box.recorders[called] or in_front[called].__module__ != harness.__name__]
        assert bare == [], f'while sealed there is no stand-in in front of {bare}'
        ended = HELD[by](lambda: _ends_in(action))
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert box.reached == []
    assert len(attempts) == 1 and attempts[0].startswith(f'{ROUTE_OF[tried]}: '), attempts
    assert attempts[0] in str(ended)
    assert box.now() == box.recorders and getattr(where, name) is box.own[tried]


@pytest.mark.parametrize('beside', BESIDE)
@pytest.mark.parametrize('attempt', OWN)
def test_the_same_call_is_the_interpreters_own_function_at_work_when_nothing_is_sealed(monkeypatch, attempt, beside):
    """The control, and what keeps the test above from ever starting anything: with
    no seal in the way each of those calls IS the interpreter's function - it
    goes on to where a recorder was put for it, or raises what the builtin
    raises of a call with two arguments, or of one that is to keep a descriptor
    that is none - and ends there, not in a process."""
    tried, action, goes_on_to = OWN[attempt]
    box = _the_interpreters_own_under(monkeypatch, tried, beside)
    ended = _ends_in(action)
    if isinstance(goes_on_to, type):
        assert type(ended) is goes_on_to and box.reached == []
    else:
        assert isinstance(ended, ReachedTheInterpreter), f'it ended in {ended!r}'
        assert [called for called, _, _ in box.reached] == [goes_on_to]


def test_the_attempts_in_front_of_the_interpreters_own_cover_each_of_the_five_names():
    assert {tried for tried, _, _ in OWN.values()} == set(Underneath.NAMES)


def test_the_kinds_of_thread_a_seal_holds_are_told_apart_by_what_a_seal_could_tell_them_apart_by():
    """HELD is not six plain threads: among them there is the thread that sealed
    and five that are not it; two that are daemons and four that are not; and
    their NAMES are of four different makes - the interpreter's own for a
    thread nobody named, the one the callback worker gives its supervisor
    (read from its source), the event loop's for its workers and a pool's for
    its own."""
    sealer = threading.current_thread()
    seen = {kind: runs(lambda: (threading.current_thread(), threading.current_thread().daemon,
                                threading.current_thread().name)) for kind, runs in HELD.items()}
    assert [kind for kind, (thread, _, _) in seen.items() if thread is sealer] == ['the thread that sealed']
    assert len({thread for thread, _, _ in seen.values()}) == len(HELD) == 6
    assert sorted(kind for kind, (_, daemon, _) in seen.items() if daemon) == [
        'a daemon thread somebody named, as the callback worker names its supervisor',
        'a daemon thread started inside the seal']
    make = {kind: re.sub(r'[-_ ]?\d+.*$', '', name) for kind, (thread, _, name) in seen.items() if thread is not sealer}
    assert make == {'a thread started inside the seal': 'Thread', 'a daemon thread started inside the seal': 'Thread',
                    'a daemon thread somebody named, as the callback worker names its supervisor': _THE_SUPERVISOR,
                    'a worker of the event loop': 'asyncio', 'a worker of a pool of threads': 'ThreadPoolExecutor'}
    from trader.strategy import callback_worker
    assert f"name={_THE_SUPERVISOR!r}, daemon=True" in inspect.getsource(callback_worker.StrategyCallbackWorker.start)


@pytest.mark.parametrize('by', HELD)
@pytest.mark.parametrize('beside', BESIDE)
@pytest.mark.parametrize('attempt', OWN)
def test_a_stand_in_refuses_in_front_of_the_interpreters_own_function_at_every_attempt_and_in_a_seal_within_a_seal(
        monkeypatch, attempt, beside, by):
    """A seal within a seal is what a command is in when ``run_mmr`` runs it in a
    sealed module: the autouse seal of the test, and ``run_mmr``'s own. And a
    seal is not for its first attempt: a strict xfail tries, is refused, and
    its test goes on. (A seal whose stand-ins, in front of the interpreter's
    own function, refused the FIRST attempt of a seal and no later one passed
    every test of this file.) The interpreter's own function under the name,
    tried four times: inside the inner seal, by each kind of thread a seal
    holds; again there, after an attempt on a route the interpreter announces;
    when the inner seal is over and the outer one is not; and once more. Each
    is refused by the stand-in of the name it was made through, nothing is
    reached, the inner seal kept what was tried inside it and the outer one
    kept everything."""
    tried, action, _ = OWN[attempt]
    box = _the_interpreters_own_under(monkeypatch, tried, beside)
    with sealed() as outer:
        with sealed() as inner:
            first = HELD[by](lambda: _ends_in(action))
            announced = _ends_in(lambda: _audited('subprocess.Popen'))
            second = HELD[by](lambda: _ends_in(action))
        third, fourth = _ends_in(action), HELD[by](lambda: _ends_in(action))
    for ended in (first, announced, second, third, fourth):
        assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert box.reached == []
    route = ROUTE_OF[tried]
    assert [kept.split(': ')[0] for kept in inner] == [route, 'subprocess.Popen', route]
    assert [kept.split(': ')[0] for kept in outer] == [route, 'subprocess.Popen', route, route, route]
    assert harness._seals == [] and harness._stood_in == [] and box.now() == box.recorders


@pytest.mark.parametrize('swallow', [False, True], ids=['the refusal propagates', 'the refusal is swallowed'])
@pytest.mark.parametrize('attempt', OWN)
def test_in_a_sealed_module_a_command_cannot_start_a_child_through_the_interpreters_own_function(
        monkeypatch, attempt, swallow):
    """The configuration of each of the fifteen sealed modules, put together by
    hand: the autouse seal around the test (the fixture, driven as pytest
    drives it), ``run_mmr``'s own seal inside it, and under the five names
    nothing but the interpreter's own functions. A capability of the command
    tries each of the five: the call raises - also when the code on the way
    caught the refusal and reported success - nothing the interpreter's
    function goes on to was reached, and the session ends at teardown with
    the route in its reason."""
    tried, action, _ = OWN[attempt]
    box = _the_interpreters_own_under(monkeypatch, tried, "the interpreter's own under all five")

    def capability(*args, **kwargs):
        try:
            action()
        except BaseException:
            if not swallow:
                raise
        return SuccessFail.success()

    session = SimpleNamespace(shouldfail=False)
    one_test = harness._one_sealed_test(SimpleNamespace(session=session))
    try:
        next(one_test)                                   # set up: the autouse seal
        ended = _ends_in(lambda: run_mmr(['cancel-all'], RecordingSdk(cancel_all=capability)))
        torn_down = _ends_in(lambda: next(one_test))     # torn down: the session ends
    finally:
        one_test.close()
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert f'{ROUTE_OF[tried]}: ' in str(ended) and box.reached == []
    assert isinstance(torn_down, pytest.exit.Exception), f'the session was not ended: teardown ended in {torn_down!r}'
    assert torn_down.returncode == 1 and f'{ROUTE_OF[tried]}: ' in torn_down.msg and session.shouldfail == torn_down.msg
    assert harness._seals == [] and harness._stood_in == [] and box.now() == box.recorders


@pytest.mark.parametrize('swallow', [False, True], ids=['the refusal propagates', 'the refusal is swallowed'])
@pytest.mark.parametrize('method', ['spawn', 'forkserver'])
def test_a_command_run_in_process_that_starts_a_multiprocessing_child_fails_whoever_catches_what(
        underneath, method, swallow):
    """Through ``run_mmr``, which seals its own call: a capability that starts a
    child by a start method the interpreter does not announce is stopped, and the
    call raises - also when the code on the way caught the refusal and reported
    success."""
    def capability(*args, **kwargs):
        try:
            _child(method)()
        except BaseException:
            if not swallow:
                raise
        return SuccessFail.success()

    ended = _ends_in(lambda: run_mmr(['cancel-all'], RecordingSdk(cancel_all=capability)))
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert 'multiprocessing.Process.start: ' in str(ended) and "'wp29-child'" in str(ended)
    assert underneath.reached == [] and harness._seals == []


# --------------------------------------------------------------------------- a seal the main thread does not enter

# ``run_mmr`` seals its own call "whoever calls it" (the harness), and who calls
# it for a helper's command is a worker thread of the event loop. In a module
# with no autouse seal - this one - that worker is the thread that enters the
# FIRST seal: the one that puts the stand-ins in place. Every seal of the
# multiprocessing tests above is entered by the main thread, and the tests that
# go through a helper's worker try announced routes only. A seal that put the
# stand-ins in place only when the main thread entered it passed every test.

# The kinds of thread that are not the main one. (A seal that told them apart by
# what they are CALLED - the workers of an event loop and of a pool have names
# of their own - would pass a test that tried a plain thread only.)
NOT_THE_MAIN_THREAD = {
    'a thread': _in_a_thread_of_its_own,
    'a daemon thread': lambda work: _in_a_thread_of_its_own(work, daemon=True),
    'a worker of the event loop': lambda work: asyncio.run(asyncio.to_thread(work)),
    'a worker of a pool of threads': _in_a_pool_of_threads,
}


@pytest.mark.parametrize('route', MULTIPROCESSING)
@pytest.mark.parametrize('entered_by', NOT_THE_MAIN_THREAD)
def test_a_seal_the_main_thread_does_not_enter_refuses_multiprocessing_too(underneath, entered_by, route):
    """Every row of MULTIPROCESSING again, inside a seal that a thread other than
    the main one enters - with nothing sealed before it, so that it is the seal
    that has to put the stand-ins in place. Refused where it is made, kept,
    nothing reached; and when that seal ends the names are what they were."""
    action, named, to_start = MULTIPROCESSING[route]

    def seals_and_tries():
        with sealed() as attempts:
            return threading.current_thread(), _ends_in(action), list(attempts)

    assert harness._seals == [] and harness._stood_in == []
    thread, ended, attempts = NOT_THE_MAIN_THREAD[entered_by](seals_and_tries)
    assert thread is not threading.main_thread()
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == []
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith(f'{named}: ') and to_start in attempts[0] and attempts[0] in str(ended)
    assert harness._seals == [] and harness._stood_in == [] and underneath.now() == underneath.recorders


@pytest.mark.parametrize('swallow', [False, True], ids=['the refusal propagates', 'the refusal is swallowed'])
@pytest.mark.parametrize('method', ['spawn', 'forkserver'])
def test_a_command_a_helper_runs_in_its_worker_thread_cannot_start_a_multiprocessing_child(underneath, method,
                                                                                           swallow):
    """The path itself: a helper hands its command to a worker thread of the event
    loop and ``run_mmr`` is called THERE, with no seal around it - the worker
    enters the first seal. The command's capability starts a child by a start
    method the interpreter does not announce: stopped, nothing reached, and the
    helper's caller gets the refusal - also when the code on the way caught it
    and reported success."""
    there: dict = {}

    def capability(*args, **kwargs):
        there.update(thread=threading.current_thread(), seals=len(harness._seals), held=harness.is_sealed())
        try:
            _child(method)()
        except BaseException:
            if not swallow:
                raise
        return SuccessFail.success()

    module, fake = load_helpers(respond=InProcessMmr(RecordingSdk(cancel_all=capability)))
    assert harness._seals == []                          # nothing is sealed when the helper is called
    ended = _ends_in(lambda: asyncio.run(module.MMRHelpers.cancel_all()))
    assert there['thread'] is not threading.main_thread() and there['seals'] == 1 and there['held']
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert 'multiprocessing.Process.start: ' in str(ended) and "'wp29-child'" in str(ended)
    assert underneath.reached == [] and harness._seals == [] and len(fake.runs) == 1


def test_the_stand_ins_stay_while_the_seal_of_any_thread_is_in_force(underneath):
    """Seals of DIFFERENT threads overlap in every sealed module: the autouse seal
    of a test is the main thread's, and ``run_mmr``'s, for a helper's command, is
    a worker's. Whichever of the two ends first, the other still refuses: the
    stand-ins are put back when the last seal of ANY thread ends, not when the
    thread that is leaving has none left, and not when the main thread's ends."""
    def seals_and_tries():
        with sealed() as attempts:
            return _ends_in(_child('spawn')), list(attempts)

    # The main thread's seal around a worker's: the worker's ends first.
    with sealed() as outer:
        inside = underneath.now()
        ended, inner = _in_a_thread_of_its_own(seals_and_tries)
        assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
        assert underneath.now() == inside                # the worker's seal is over: the stand-ins are not
        still = _ends_in(_child('forkserver'))
        assert isinstance(still, LeftTheProcess), f'not refused after a worker left its seal: it ended in {still!r}'
    assert len(inner) == 1 and len(outer) == 2           # the outer seal holds the worker too: it saw both
    assert underneath.now() == underneath.recorders and harness._stood_in == []

    # A worker's seal that the main thread's begins and ends inside: the main thread's ends first.
    entered, go, got = threading.Event(), threading.Event(), []

    def seals_waits_and_tries():
        with sealed() as attempts:
            entered.set()
            if go.wait(30):
                got.append((_ends_in(_child('spawn')), list(attempts)))

    worker = threading.Thread(target=seals_waits_and_tries)
    worker.start()
    try:
        assert entered.wait(30)
        inside = underneath.now()
        assert all(inside[called] is not underneath.recorders[called] for called in Underneath.NAMES)
        with sealed():
            pass
        assert underneath.now() == inside                # the main thread's seal is over: the stand-ins are not
    finally:
        go.set()
        worker.join(30)
    (ended, attempts), = got
    assert isinstance(ended, LeftTheProcess), f'not refused after the main thread left its seal: it ended in {ended!r}'
    assert len(attempts) == 1 and underneath.reached == []
    assert underneath.now() == underneath.recorders and harness._seals == [] and harness._stood_in == []


# --------------------------------------------------------------------------- whoever entered the seal, whoever tries

# In every test above of a seal that a thread other than the main one enters
# first, the attempt is made by the thread that entered it, and in front of a
# recorder. Two seals passed all of them - and every other test of the package -
# that are not the seal the harness describes:
#
# * one that, entered by a thread other than the main one, held THAT thread
#   only and none started inside it. ``sealed()`` says "by this thread or by
#   one started inside it"; and what a command starts from a thread of its own
#   inside ``run_mmr``, called in a helper's worker with no seal around it, is
#   exactly a thread started inside such a seal (the callback worker starts
#   its child from one);
# * one whose stand-ins, when a thread other than the main one put them in
#   place, refused in front of a double and let the interpreter's own function
#   through.
#
# With real spawn children each let one run to exit code 0 inside the seal,
# nothing kept (measured 2026-12-13 on a copy of the tree). Both are two things
# a seal can be told apart by, taken TOGETHER: who entered it and who tries;
# who entered it and what is under the name. So the three are walked together
# below and not one at a time: who enters the seal first (the main thread, and
# each kind of thread that is not it), who makes the attempt (each kind of
# thread a seal holds: HELD), and what the attempt is made in front of - a
# recorder, the interpreter's own function, or nothing but the announcement
# the interpreter makes itself.

# Who enters the seal first.
ENTERED_BY = {'the main thread': lambda work: work(), **NOT_THE_MAIN_THREAD}


@pytest.mark.parametrize('route', MULTIPROCESSING)
@pytest.mark.parametrize('by', HELD)
@pytest.mark.parametrize('entered_by', ENTERED_BY)
def test_whoever_entered_the_seal_and_whichever_thread_it_holds_tries_multiprocessing_starts_nothing(
        underneath, entered_by, by, route):
    """Every row of MULTIPROCESSING, tried by each kind of thread a seal holds -
    the one that entered it, and each kind started inside it - in a seal that
    each kind of thread enters first, with nothing sealed before it. Refused
    where it is made and before the recorder under the name is reached; kept
    on the seal; and when the seal ends the names are what they were."""
    action, named, to_start = MULTIPROCESSING[route]

    def seals_and_has_it_tried():
        with sealed() as attempts:
            return HELD[by](lambda: _ends_in(action)), list(attempts)

    assert harness._seals == [] and harness._stood_in == []
    ended, attempts = ENTERED_BY[entered_by](seals_and_has_it_tried)
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert underneath.reached == []
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith(f'{named}: ') and to_start in attempts[0] and attempts[0] in str(ended)
    assert harness._seals == [] and harness._stood_in == [] and underneath.now() == underneath.recorders


@pytest.mark.parametrize('by', HELD)
@pytest.mark.parametrize('entered_by', NOT_THE_MAIN_THREAD)
@pytest.mark.parametrize('beside', BESIDE)
@pytest.mark.parametrize('attempt', OWN)
def test_a_stand_in_refuses_in_front_of_the_interpreters_own_function_in_a_seal_the_main_thread_does_not_enter(
        monkeypatch, attempt, beside, entered_by, by):
    """The interpreter's own function under the name that is tried (the test of
    that, further up, seals on the main thread), inside a seal that each kind
    of thread other than the main one enters first - as a helper's worker
    enters ``run_mmr``'s. The attempt is made by that thread, and by each kind
    of thread started inside its seal. The stand-ins that thread put in place
    are in front of all five names; the attempt is refused by the one it was
    made through, before the interpreter's function is reached; it is kept;
    and when the seal ends the interpreter's own function is under the name
    again."""
    tried, action, _ = OWN[attempt]
    box = _the_interpreters_own_under(monkeypatch, tried, beside)
    where, name = Underneath.NAMES[tried]

    def seals_and_has_it_tried():
        with sealed() as attempts:
            in_front = box.now()
            bare = [called for called in Underneath.NAMES
                    if in_front[called] is box.recorders[called] or in_front[called].__module__ != harness.__name__]
            return threading.current_thread(), bare, HELD[by](lambda: _ends_in(action)), list(attempts)

    assert harness._seals == [] and harness._stood_in == []
    thread, bare, ended, attempts = NOT_THE_MAIN_THREAD[entered_by](seals_and_has_it_tried)
    assert thread is not threading.main_thread()
    assert bare == [], f'while sealed there is no stand-in in front of {bare}'
    assert isinstance(ended, LeftTheProcess), f'not refused: it ended in {ended!r}'
    assert box.reached == []
    assert len(attempts) == 1 and attempts[0].startswith(f'{ROUTE_OF[tried]}: '), attempts
    assert attempts[0] in str(ended)
    assert harness._seals == [] and harness._stood_in == []
    assert box.now() == box.recorders and getattr(where, name) is box.own[tried]


@pytest.mark.parametrize('by', HELD)
@pytest.mark.parametrize('entered_by', ENTERED_BY)
def test_whoever_entered_the_seal_every_announced_start_is_refused_for_each_kind_of_thread_it_holds(entered_by, by):
    """The routes the interpreter announces, by the same walk: every event that
    precedes a process, raised by each kind of thread a seal holds, in a seal
    that each kind of thread enters first. Each is refused where it is raised
    and kept, in the order they were raised; an event that starts no process
    is nobody's business; and once the seal is over the thread that entered it
    raises them all unhindered."""
    events = sorted(harness._STARTS_A_PROCESS)

    def raises_each():
        return [_ends_in(lambda: _audited(event)) for event in events], _ends_in(lambda: _audited('open'))

    def seals_and_has_them_raised():
        with sealed() as attempts:
            ended, harmless = HELD[by](raises_each)
            kept = list(attempts)
        return ended, harmless, kept, raises_each()      # ... and once more, the seal over

    assert harness._seals == []
    ended, harmless, kept, unsealed = ENTERED_BY[entered_by](seals_and_has_them_raised)
    assert len(events) == 9 and [type(end) for end in ended] == [LeftTheProcess] * 9, f'not refused: {ended!r}'
    assert harmless is None
    assert [attempt.split(': ')[0] for attempt in kept] == events
    assert unsealed == ([None] * 9, None)
    assert harness._seals == []


# The door in front of which a child's start is tried, for the two tests below
# of code that starts its child from a thread of its own: a recorder under each
# of the five names; or the interpreter's own ``start`` there - a recorder where
# it goes on to - with recorders, or the interpreter's own, under the other four.
UNDER_THE_DOOR = {
    'a recorder under each of the five names': Underneath,
    **{f"the interpreter's own door, {beside}": (
        lambda monkeypatch, beside=beside: _the_interpreters_own_under(monkeypatch, 'start', beside))
       for beside in BESIDE},
}


@pytest.mark.parametrize('under', UNDER_THE_DOOR)
@pytest.mark.parametrize('started_from', [kind for kind in HELD if kind != 'the thread that sealed'])
def test_a_command_a_helper_runs_cannot_start_a_child_from_a_thread_of_its_own_either(monkeypatch, started_from,
                                                                                      under):
    """The path itself, one thread further on: a helper hands its command to a
    worker of the event loop, ``run_mmr`` is called THERE with no seal around
    it, and the command's capability starts its child from a thread of its
    own - as the callback worker does from its supervisor - where whatever
    comes out is swallowed. Stopped in that thread; nothing reached; and the
    helper's caller gets the refusal although nobody on the way had seen it."""
    box = UNDER_THE_DOOR[under](monkeypatch)
    there: dict = {}

    def capability(*args, **kwargs):
        there.update(caller=threading.current_thread(), seals=len(harness._seals))
        there['ended'] = HELD[started_from](lambda: _ends_in(_child('spawn')))       # swallowed where it was made
        return SuccessFail.success()

    module, fake = load_helpers(respond=InProcessMmr(RecordingSdk(cancel_all=capability)))
    assert harness._seals == []                          # nothing is sealed when the helper is called
    ended = _ends_in(lambda: asyncio.run(module.MMRHelpers.cancel_all()))
    assert there['caller'] is not threading.main_thread() and there['seals'] == 1
    assert isinstance(there['ended'], LeftTheProcess), f"not refused: it ended in {there['ended']!r}"
    assert isinstance(ended, LeftTheProcess), f'the caller was not told: it ended in {ended!r}'
    assert 'multiprocessing.Process.start: ' in str(ended) and "'wp29-child'" in str(ended)
    assert box.reached == [] and harness._seals == [] and len(fake.runs) == 1


def test_the_autouse_fixture_ends_the_session_after_a_multiprocessing_attempt_as_well(underneath):
    """The fixture every module of the package imports, driven by hand: a child the
    test tried to start - and caught the refusal of, as a strict xfail does - ends
    the session at teardown."""
    session = SimpleNamespace(shouldfail=False)
    one_test = harness._one_sealed_test(SimpleNamespace(session=session))
    next(one_test)
    assert isinstance(_ends_in(_child('spawn')), LeftTheProcess)
    with pytest.raises(pytest.exit.Exception) as stop:
        next(one_test)
    assert stop.value.returncode == 1 and 'multiprocessing.Process.start: ' in stop.value.msg
    assert session.shouldfail == stop.value.msg
    assert underneath.reached == [] and not harness.is_sealed()


def test_the_one_place_production_code_starts_a_child_is_stopped_although_it_catches_everything(
        underneath, tmp_path, monkeypatch):
    """trader/strategy/callback_worker.py is the one place in the code under test
    that starts a child of multiprocessing, and it does so on the spawn start
    method: from a supervisor thread of its own, which catches whatever comes out.
    The real worker, asked to get ready inside a seal: no child; the attempt is
    kept although the worker swallowed the refusal in its own thread; and what was
    to run is the worker's child."""
    from trader.objects import BarSize
    from trader.strategy.callback_worker import CallbackWorkerError, StrategyCallbackWorker
    from trader.trading.strategy import StrategyContext

    monkeypatch.setattr(container_module, 'MMR_CONFIG_DIR', tmp_path / 'config')
    source = tmp_path / 'orb_wds.py'
    source.write_text('from trader.trading.strategy import Strategy\n\n\nclass OrbWds(Strategy):\n    pass\n')
    context = StrategyContext(
        name='orb_wds', bar_size=BarSize.Mins1, conids=[500001], universe=None, historical_days_prior=0,
        paper_only=True, storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')),
        universe_accessor=None, logger=logging.getLogger('wp29-worker'), params={},
        deployment_generation='generation-7')
    worker = StrategyCallbackWorker(str(source), hashlib.sha256(source.read_bytes()).hexdigest(), 'OrbWds', context)
    try:
        with sealed() as attempts:
            ended = _ends_in(worker.wait_ready)
    finally:
        worker.stop()
    assert isinstance(ended, CallbackWorkerError) and 'LeftTheProcess' in str(ended), f'it ended in {ended!r}'
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith('multiprocessing.Process.start: SpawnProcess ')
    assert 'to run trader.strategy.callback_worker._child_main' in attempts[0]
    assert underneath.reached == [] and worker.pid is None


@pytest.mark.parametrize('entered_by', ENTERED_BY)
@pytest.mark.parametrize('under', UNDER_THE_DOOR)
def test_the_one_place_production_code_starts_a_child_is_stopped_whatever_is_under_the_door_and_whoever_sealed(
        monkeypatch, tmp_path, under, entered_by):
    """The test above has a recorder under the door and seals on the main thread.
    Where the callback worker really runs under a seal - in a sealed module -
    what is under the door is the interpreter's own ``start``; and the worker
    starts its child from a supervisor thread of its own: a daemon, with a
    name. The real worker again, in front of a recorder and in front of the
    interpreter's own door, asked to get ready inside a seal that each kind
    of thread enters first: no child, nothing the door goes on to was
    reached, and the attempt is kept although the worker swallowed the
    refusal in its supervisor."""
    from trader.objects import BarSize
    from trader.strategy.callback_worker import CallbackWorkerError, StrategyCallbackWorker
    from trader.trading.strategy import StrategyContext

    box = UNDER_THE_DOOR[under](monkeypatch)
    monkeypatch.setattr(container_module, 'MMR_CONFIG_DIR', tmp_path / 'config')
    source = tmp_path / 'orb_wds.py'
    source.write_text('from trader.trading.strategy import Strategy\n\n\nclass OrbWds(Strategy):\n    pass\n')
    context = StrategyContext(
        name='orb_wds', bar_size=BarSize.Mins1, conids=[500001], universe=None, historical_days_prior=0,
        paper_only=True, storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')),
        universe_accessor=None, logger=logging.getLogger('wp29-worker'), params={},
        deployment_generation='generation-7')
    worker = StrategyCallbackWorker(str(source), hashlib.sha256(source.read_bytes()).hexdigest(), 'OrbWds', context)

    def seals_and_asks_it_to_get_ready():
        with sealed() as attempts:
            return _ends_in(worker.wait_ready), list(attempts)

    try:
        ended, attempts = ENTERED_BY[entered_by](seals_and_asks_it_to_get_ready)
    finally:
        worker.stop()
    assert isinstance(ended, CallbackWorkerError) and 'LeftTheProcess' in str(ended), f'it ended in {ended!r}'
    assert len(attempts) == 1, attempts
    assert attempts[0].startswith('multiprocessing.Process.start: SpawnProcess ')
    assert 'to run trader.strategy.callback_worker._child_main' in attempts[0]
    assert box.reached == [] and worker.pid is None
    supervisor = worker._thread                          # ... and who tried is the worker's own supervisor
    assert supervisor.daemon and supervisor.name == _THE_SUPERVISOR and supervisor is not threading.main_thread()


def test_what_is_reported_of_a_multiprocessing_attempt_is_never_what_the_child_was_to_be_handed(underneath):
    """An attempt ends up in a failure message and in the session's last line. What
    was to be started is in it; the environment a program was to run with is not,
    and neither are the arguments of a child's target (a manager hands its server
    the authentication key that way). Here they are given to the Process beside
    the target; a target that carries them in itself is the next test."""
    environment = [b'MMR_APPROVER_KEY=s3cr3t-out-of-band', b'PATH=/usr/bin']
    child = multiprocessing.get_context('spawn').Process(
        target=os.getenv, name='wp29-child', args=('s3cr3t-out-of-band',), kwargs={'default': 's3cr3t'})
    with sealed() as attempts:
        program = _ends_in(lambda: _posixsubprocess.fork_exec(DOCKER_ARGV, [Docker.BINARY], True, (), None,
                                                              environment))
        started = _ends_in(child.start)
    assert isinstance(program, LeftTheProcess) and isinstance(started, LeftTheProcess)
    assert len(attempts) == 2, attempts
    assert Docker.BINARY in attempts[0] and "'wp29-child' to run os.getenv" in attempts[1]
    said = [*attempts, str(program), str(started)]
    assert not any('s3cr3t' in text or 'MMR_APPROVER_KEY' in text for text in said)
    assert underneath.reached == []


_SECRET = 's3cr3t-out-of-band'


@dataclasses.dataclass
class _Job:
    """An object that can be called. What it was built with is what it carries -
    and what its representation shows."""
    approver_key: str

    def __call__(self):
        return None

    def run(self):
        return None


class _Shown:
    """A target that counts how often it is asked for its representation (which
    shows what it carries)."""

    def __init__(self, carries: str):
        self.carries, self.asked = carries, 0

    def __call__(self):
        return None

    def __repr__(self):
        self.asked += 1
        return f'_Shown({self.carries!r})'


def _closes_over(secret: str):
    def reads_it():
        return os.getenv(secret)
    return reads_it


# A child's target that carries its arguments IN ITSELF, and all that an attempt
# may say of it. The last has a name of its own (a function's, as a wrapper
# carries it) AND a representation that shows what it holds: only the name is used.
CARRIES_ITS_ARGUMENTS = {
    'a partial': (lambda: functools.partial(os.getenv, _SECRET, default=_SECRET), 'an instance of functools.partial'),
    'a partial of a partial': (lambda: functools.partial(functools.partial(os.getenv, _SECRET), default=_SECRET),
                               'an instance of functools.partial'),
    'an object that can be called': (lambda: _Job(_SECRET), f'an instance of {__name__}._Job'),
    'a method of such an object': (lambda: _Job(_SECRET).run, f'{__name__}._Job.run'),
    'a function that closes over them': (lambda: _closes_over(_SECRET), f'{__name__}._closes_over.<locals>.reads_it'),
    'an object that shows what it carries': (lambda: _Shown(_SECRET), f'an instance of {__name__}._Shown'),
    'the same, under the name of a function': (lambda: functools.update_wrapper(_Shown(_SECRET), os.getenv),
                                               'os.getenv'),
}


@pytest.mark.parametrize('carrier', CARRIES_ITS_ARGUMENTS)
def test_a_target_that_carries_its_arguments_in_itself_is_named_and_never_shown(underneath, carrier):
    """A child's target need not be a function that is handed its arguments beside
    it: a partial has them bound in, an object that can be called keeps them in
    its fields, a closure in its cells. The attempt NAMES such a target - by its
    own name where it has one, by its type where it has none - and that is all it
    says: what such a target shows of itself is what the child was to be handed.
    It is not asked for its representation at all."""
    make, named = CARRIES_ITS_ARGUMENTS[carrier]
    target = make()
    child = multiprocessing.get_context('spawn').Process(target=target, name='wp29-child')
    with sealed() as attempts:
        started = _ends_in(child.start)
    assert isinstance(started, LeftTheProcess), f'not refused: it ended in {started!r}'
    assert attempts == [f"multiprocessing.Process.start: SpawnProcess 'wp29-child' to run {named}"]
    assert 's3cr3t' not in attempts[0] and 's3cr3t' not in str(started)
    assert getattr(target, 'asked', 0) == 0              # ... and nobody asked it to show itself
    assert underneath.reached == []


class _Unspeakable:
    """Something that cannot be put into words: asked for its name it raises (it
    does not even say that it has none), and asked for its representation it
    raises as well."""

    def __call__(self):
        return None

    def __getattr__(self, name):                         # a name it has not: __qualname__, when it is to be described
        raise RuntimeError(f'this will not say what its {name} is')

    def __repr__(self):
        raise RuntimeError('this cannot be shown')


def test_an_attempt_is_refused_and_kept_whether_or_not_it_can_be_described(underneath):
    """Saying what was to be started is a courtesy; refusing it is not. A child whose
    target will not say what it is, and a command line that cannot be shown: each
    is refused as LeftTheProcess - not as whatever the describing raised, which
    the code on the way could catch - and each is kept."""
    child = multiprocessing.get_context('spawn').Process(target=_Unspeakable(), name='wp29-child')
    with sealed() as attempts:
        by_multiprocessing = _ends_in(child.start)
        announced = _ends_in(lambda: sys.audit('subprocess.Popen', Docker.BINARY, [Docker.BINARY, _Unspeakable()],
                                               None, None))
    assert isinstance(by_multiprocessing, LeftTheProcess), f'it ended in {by_multiprocessing!r}'
    assert isinstance(announced, LeftTheProcess), f'it ended in {announced!r}'
    assert [attempt.split(': ')[0] for attempt in attempts] == ['multiprocessing.Process.start', 'subprocess.Popen']
    assert all('could not be described' in attempt for attempt in attempts)
    assert underneath.reached == []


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
