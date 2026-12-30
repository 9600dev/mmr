"""Harness for the agent-surface tests: the helpers an LLM agent calls
(skills/mmr-skill/scripts/mmr_helpers.py), the trading-loop skill
(skills/mmr-loop-skill/scripts/loop_engine.py) and the host-side CLI shell around
the role gate.

Nothing here starts docker, a container, a service or a child process:

* the helper module is loaded BY PATH (skills/ is not a package) and its
  ``subprocess`` is replaced by a recorder (:class:`FakeSubprocess`) that keeps the
  argv, the environment, the stdin and the budget of every command it is handed;
* "the mmr command" is the real ``trader.mmr_cli.main()`` - the real parser, the
  real dispatch, the real handlers - run in this process against the SDK object a
  test supplies in place of ``MMR()`` (:func:`run_mmr`, :class:`InProcessMmr`);
* the SDK, where a test wants it real, is a real ``trader.sdk.MMR`` whose only fake
  is the RPC client under it (:func:`sdk_over`, :class:`RecordingRpc`);
* where a call to trader_service is to go UNANSWERED, what the fake raises is
  what the real client raises: each ending is made by one call through that
  client over a scripted wire, on no socket (:data:`UNANSWERED`,
  :func:`far_side`); where it is to come back with something that is NOT an
  answer, what comes back is what that client hands on unread
  (:data:`NOT_AN_ANSWER`, :class:`Replied`);
* what trader_service SAYS and answers is its own, not written down for the
  occasion: its sentences for a link that broke under an order around what the
  operating system says of the failed call (:data:`OS_SAYS`), what its own
  cancel-all answers over a book of working orders
  (:data:`CANCEL_ALL_ANSWERS`) - and, for "whatever the words", words that
  answer for themselves whatever a retry asks of them
  (:class:`WordsThatAnswer`);
* and it says it in EVERY place the real client hands it on in: the answer's
  words and the exception the answer carries beside them, which is how the
  order entry answers a placement that failed
  (:func:`as_the_order_entry_answers`); the sentence of a failure the call
  ended in, and the name and the arguments the client kept of it
  (:func:`raised_on_the_far_side`, :func:`in_words_that_answer`) - under the
  name of every exception class there is to raise
  (:func:`every_exception_class_there_is`);
* the loop engine is imported with two stub modules standing in for its runtime
  (:func:`load_loop_engine`);
* where a command needs more than an SDK - a proposal to approve, a roster to
  deploy into - the :func:`desk` fixture gives it one under the test's temporary
  directory, and the CLI's configuration names nothing else for that test.

That it starts nothing does not rest on any line of the code under test. On a
Docker install ``main()`` hands every DB-backed command to ``docker exec ... mmr
<argv>`` (the container proxy), and the stack is usually up on the machine these
tests run on: on 2026-12-11 a wrong implementation of the proxy's opt-out, applied
to a copy of the tree, made an earlier version of this harness run 220 of the
tests' commands in the live paper container. So, by construction:

* :func:`run_mmr` REPLACES the proxy by a function that does nothing. The real one
  runs only for a test that hands in a :class:`Docker` - and then every call the
  proxy could make to docker is that stand-in's recorder;
* a command that is run in process and was given no configuration by a fixture
  finds one that names a temporary directory, never the developer's own
  (:func:`_a_configuration_of_its_own`);
* nothing a test does can start a process at all (:func:`sealed`,
  :func:`nothing_leaves_the_process`): the attempt is refused before anything
  starts, whichever function of the standard library was CALLED for it, and it
  ends the session. That is: every way the interpreter ANNOUNCES before it acts
  (subprocess, asyncio's subprocesses, os.exec* / posix_spawn / spawn* / system /
  fork / forkpty, pty.spawn), and multiprocessing, which it does not announce -
  a Process on any start method, a pool or a manager, the fork server and the
  resource tracker, and the two things under them by every name the standard
  library has for them: the primitive that forks and execs, and the request to
  a fork server (:data:`_STARTS_A_PROCESS`, :data:`_UNANNOUNCED`).

  What is NOT claimed: code that is not Python. A C extension, or libc called
  through ctypes, that forks or execs by itself raises no event and passes none
  of those functions: no seal inside the process can see it. Nor a thread that
  was already running when the seal began: it is somebody else's and is left
  alone (:class:`_Seal`), so work handed to a pool of threads that is older
  than the seal is not held. Nor a call that does not go through a NAME: the
  stand-ins for what is not announced are under names, so a reference to the
  primitive, or to the request to a fork server, that somebody took BEFORE the
  seal began - a module outside the standard library that bound the primitive
  when it was imported (``from _posixsubprocess import fork_exec``), a bound
  method of a server object somebody kept - is the interpreter's function, and
  a call through it inside the seal is not refused: the primitive forks, and
  the request reaches a fork server that is running, which forks (measured, as
  the two routes that led to this paragraph were). (The standard library's
  own two such bindings are names the seal stands in for:
  ``subprocess._fork_exec`` and the module-level
  ``multiprocessing.forkserver.connect_to_new_process``. And a reference to
  ``Process.start`` taken that early gets past the first stand-in only: the
  launch behind it ends at a fork the interpreter announces, at the primitive
  or at the request, and is refused there.) Nor a request that is WRITTEN to a
  running fork server's socket by hand instead of made through
  ``ForkServer.connect_to_new_process``: that is a connection, and connections
  are not sealed. (A ZeroMQ dial of the live ports is refused by the suite's own
  guard, ``RPCClient.connect`` under ``MMR_PYTEST``, which is a line of
  production code.)

tests/test_agent_surface_isolation.py holds the harness to all three.

Nothing of the machine it runs on is used either: the helper module's
container-volume marker is moved to a path that cannot exist
(:data:`NO_SUCH_MARKER`), and a role or an approver key the shell happens to carry
is absent for the length of each test (:func:`no_role_from_the_shell`, imported by
every test module of the package).

The docker semantics modelled in :func:`child_environment` are docker's documented
ones (``-e NAME`` copies the value from the client's environment); docker itself
was never run to confirm them.
"""
from __future__ import annotations

import argparse
import asyncio
import atexit
import contextlib
import datetime as dt
import errno
import hashlib
import importlib.util
import inspect
import io
import itertools
import logging
import multiprocessing.forkserver
import multiprocessing.process
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import types
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Optional
from unittest import mock

import pytest
import zmq

import trader.mmr_cli as cli
from trader import container as container_module
from trader.common.exceptions import TraderException
from trader.common.reactivex import SuccessFail
from trader.messaging import clientserver
from trader.sdk import MMR

REPO = Path(__file__).resolve().parents[1]
HELPERS_PATH = REPO / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'
ENGINE_PATH = REPO / 'skills' / 'mmr-loop-skill' / 'scripts' / 'loop_engine.py'

_serial = itertools.count()

# These tests are about what MMR_ROLE and its companions do, so none of them may
# come from the shell the suite happens to be started in (a developer who works as
# `MMR_ROLE=proposer` would otherwise see every in-process command refused).
AMBIENT = ('MMR_ROLE', 'MMR_APPROVER_KEY', 'MMR_SKILL_EXEC', 'MMR_CONTAINER', 'MMR_ALLOW_HOST_DB',
           'MMR_NO_CONTAINER_PROXY')


@pytest.fixture(autouse=True)
def no_role_from_the_shell():
    """For the length of ONE test, the six variables above are absent whatever the
    shell had; afterwards they are back. A test that wants one sets it with
    :func:`environment`.

    Autouse, but only where it is visible: every test module of this package imports
    it by name. (Removing the variables when this module is imported would do it for
    the whole session - every other test file included.)"""
    with environment(**dict.fromkeys(AMBIENT)):
        yield


# --------------------------------------------------------------------------- nothing leaves the process

class LeftTheProcess(BaseException):
    """Something a test of this package ran tried to start a process, and was stopped
    before anything started. A BaseException: an ``except Exception`` on the way
    (the container proxy has one around its docker probe) must not swallow it."""


# ANNOUNCED. Most of the ways the standard library starts a process raise one of
# these auditing events (PEP 578) BEFORE anything is started, whichever function
# was called and however it was imported: subprocess.run / Popen / check_output
# and asyncio's subprocesses ('subprocess.Popen'), os.execv* ('os.exec'),
# os.posix_spawn*, os.spawn*, os.system, os.fork / forkpty, pty.spawn.
_STARTS_A_PROCESS = frozenset({'subprocess.Popen', 'os.exec', 'os.posix_spawn', 'os.spawn', 'os.system', 'os.fork',
                               'os.forkpty', 'pty.spawn', 'os.startfile'})

# NOT ANNOUNCED. multiprocessing starts a child without any of those events unless
# its start method is `fork` (which is 'os.fork'). On `spawn` - the default on
# macOS, and what trader/strategy/callback_worker.py uses - the child, like the
# fork server and the resource tracker, is an interpreter started through
# `_posixsubprocess.fork_exec` called directly; and a fork server that is ALREADY
# running forks the child itself when it is asked to over a socket, so that this
# process starts nothing at all. Measured with a seal that watched the events
# alone: a `spawn` child, a `forkserver` child and the worker of a
# ProcessPoolExecutor each ran to its end inside it, and nothing was recorded.
#
# So, while something is sealed, five names of the standard library are
# stand-ins that refuse first (:func:`_stand_in`) - a door, and behind it the two
# things a launch ends in, each under both names the standard library has for
# it, so that a route which gets past one ends at another:
#
#   multiprocessing.process.BaseProcess.start           every Process, on any start method: a
#                                                       child, a pool's worker, a manager's server
#   multiprocessing.forkserver.connect_to_new_process   the request to a fork server for a child:
#   multiprocessing.forkserver.ForkServer               by the module-level name multiprocessing
#       .connect_to_new_process                         makes it through (a method bound when the
#                                                       module was imported), and on the class, for
#                                                       a request made on a server object itself
#   _posixsubprocess.fork_exec                          the primitive that forks and execs: by the
#   subprocess._fork_exec                               name multiprocessing.util.spawnv_passfds
#                                                       reaches for it under (and with it the
#                                                       resource tracker and the fork server
#                                                       itself), and by the name subprocess bound
#                                                       it to when it was imported
#
# multiprocessing looks each of its names up when it calls it, which is why
# replacing them is enough. `subprocess.Popen` is announced (above) before it gets
# as far as `_fork_exec`; the stand-in under that name is for a caller that goes
# to it directly.
#
# These five are every name the standard library has for the door and the two
# things behind it (for those two, tests/test_agent_surface_isolation.py walks
# the modules that are loaded for another). A reference that was TAKEN before the
# seal began is not a name, and is not stood in for: "What is NOT claimed", at
# the top.
#
# Each row: where the name lives, the name, the route as an attempt names it, and
# how to say what was to be started from the call's own arguments - never what it
# was to be handed (the environment; the target's arguments, whether they were
# given to the Process, bound into a partial or kept in the object that is
# called).
try:
    import _posixsubprocess
except ImportError:                                      # not a POSIX interpreter: no such primitive to stand in for
    _posixsubprocess = None


def _by_name(thing) -> Optional[str]:
    """``module.qualified_name`` of something that HAS a name of its own (a
    function, a method, a class), else None. Only its name is asked for."""
    name, module = getattr(thing, '__qualname__', None), getattr(thing, '__module__', None)
    return f'{module if isinstance(module, str) else "?"}.{name}' if isinstance(name, str) else None


def _the_process(process=None, *_, **__) -> str:
    """``BaseProcess.start(process)``: the kind of process, its name, and what it was
    to run - by NAME. A target that has no name of its own (a ``functools.partial``,
    an object that can be called) is named by its TYPE and no further: what such a
    target shows of itself is what it carries - a partial's bound arguments, an
    object's fields - and that is what the child was to be handed. Nothing is
    asked for its representation."""
    target = getattr(process, '_target', None)
    function = (f'{type(process).__qualname__}.run' if target is None else
                _by_name(target) or f'an instance of {_by_name(type(target))}')
    return f'{type(process).__name__} {getattr(process, "name", "?")!r} to run {function}'


def _the_fork_servers_child(*_, **__) -> str:
    """``connect_to_new_process(fds)`` - called on the module or on a server object:
    the request carries descriptors, not what the child is."""
    return 'a child of the fork server'


def _the_program(argv=None, executables=None, *_, **__) -> str:
    """``fork_exec(argv, executables, close_fds, pass_fds, cwd, env, ...)``: the first two."""
    return f'{argv!r} {executables!r}'


_UNANNOUNCED = tuple(row for row in (
    (multiprocessing.process.BaseProcess, 'start', 'multiprocessing.Process.start', _the_process),
    (multiprocessing.forkserver, 'connect_to_new_process', 'multiprocessing.forkserver.connect_to_new_process',
     _the_fork_servers_child),
    (multiprocessing.forkserver.ForkServer, 'connect_to_new_process',
     'multiprocessing.forkserver.ForkServer.connect_to_new_process', _the_fork_servers_child),
    (_posixsubprocess, 'fork_exec', '_posixsubprocess.fork_exec', _the_program),
    (subprocess if _posixsubprocess is not None else None, '_fork_exec', 'subprocess._fork_exec', _the_program),
) if row[0] is not None)


class _Seal:
    """One sealed stretch: whose it is, and what was tried inside it."""

    def __init__(self):
        mine = threading.get_ident()
        # A thread that is already running is somebody else's - an earlier test of
        # the session may have left a worker behind. It is not judged, and nothing
        # is raised inside it: the seal is for what THIS stretch runs.
        self._bystanders = [thread for thread in threading.enumerate() if thread.ident != mine]
        self.attempts: list = []

    def holds(self, thread: int) -> bool:
        """The thread that sealed, and every thread started since."""
        return not any(other.ident == thread and other.is_alive() for other in self._bystanders)


_seals: list = []
_hook_installed = False
_stood_in: list = []                 # (where, name, what was there, its stand-in), while something is sealed
_sealing = threading.RLock()         # the list of seals and the stand-ins change together


def _refuse(route: str, what: Callable[[], str]) -> None:
    """Called where a process is about to be started. If a seal holds the calling
    thread: keep the attempt on every such seal and raise. Otherwise nothing."""
    thread = threading.get_ident()
    holding = [seal for seal in list(_seals) if seal.holds(thread)]
    if not holding:
        return
    try:
        described = what()
    except Exception:                                    # an attempt is refused whether or not it can be described
        described = '(what was to be started could not be described)'
    attempt = f'{route}: {described}'[:400]
    for seal in holding:
        seal.attempts.append(attempt)
    raise LeftTheProcess(f'a test of the agent surface tried to start a process and was stopped - {attempt}')


def _refuse_to_start(event: str, args: tuple) -> None:
    """The auditing hook. It is installed once, the first time something is sealed,
    and does nothing while nothing is."""
    if not _seals or event not in _STARTS_A_PROCESS:
        return
    # What was to be started - never the environment it was to be started with.
    _refuse(event, lambda: ' '.join(repr(arg) for arg in args if isinstance(arg, (str, bytes, list, tuple, int))))


def _stand_in(route: str, what: Callable[..., str], real: Callable) -> Callable:
    """``real`` behind a refusal, for a function that starts a process without an
    auditing event. Called by a thread a seal holds, it keeps the attempt and
    raises BEFORE ``real`` is reached; called by anybody else it IS ``real``: the
    caller's arguments go in as they are and its answer comes back."""
    def unless_sealed(*args, **kwargs):
        _refuse(route, lambda: what(*args, **kwargs))
        return real(*args, **kwargs)
    return unless_sealed


def _stand_in_for_the_unannounced() -> None:
    """Put a stand-in in front of whatever is under each name NOW - the
    interpreter's own function, or what a test put there before it sealed."""
    for where, name, route, what in _UNANNOUNCED:
        real = getattr(where, name)
        stand_in = _stand_in(route, what, real)
        setattr(where, name, stand_in)
        _stood_in.append((where, name, real, stand_in))


def _put_back_the_unannounced() -> None:
    """What was under each name is back - unless somebody has since put something
    else there: that one is theirs to take away, and a stand-in they hand back
    later is harmless (it refuses nothing while nothing is sealed)."""
    while _stood_in:
        where, name, real, stand_in = _stood_in.pop()
        if getattr(where, name, None) is stand_in:
            setattr(where, name, real)


@contextlib.contextmanager
def sealed() -> Iterator[list]:
    """Nothing run inside the block - by this thread or by one started inside it -
    can start a process: the attempt raises :class:`LeftTheProcess` where it is
    made, before anything is started, and is kept in the list this yields (so that
    an attempt somebody swallowed is still known when the block ends).

    "Start a process" is every route the standard library has from Python code:
    the ones the interpreter announces (:data:`_STARTS_A_PROCESS`; the hook stays
    for the rest of the session and does nothing while nothing is sealed) and
    multiprocessing's, which it does not - down to the primitive and the request
    to a fork server, under each name the standard library has for them
    (:data:`_UNANNOUNCED`; the stand-ins are in place from the first seal that is
    entered to the last that is left, and outside a seal those names are what
    they were). It is not native code that forks or execs by itself - a C
    extension, libc through ctypes - and not a call through a reference to the
    primitive or to the request that was taken before the seal began: "What is
    NOT claimed" in the module docstring.

    It is what makes "no test starts docker" a property of the harness and not of
    the code under test: the container proxy, a helper that reaches past its fake
    subprocess layer and a handler that opens a file in a viewer all end here."""
    global _hook_installed
    seal = _Seal()
    with _sealing:
        if not _hook_installed:
            sys.addaudithook(_refuse_to_start)
            _hook_installed = True
        if not _seals:
            try:
                _stand_in_for_the_unannounced()
            except BaseException:                        # a name that is not there any more (another interpreter):
                _put_back_the_unannounced()              # nothing is sealed, and nothing runs as if it were
                raise
        _seals.append(seal)
    try:
        yield seal.attempts
    finally:
        with _sealing:
            _seals.remove(seal)
            if not _seals:
                _put_back_the_unannounced()


def is_sealed() -> bool:
    """Is the calling thread inside a seal?"""
    thread = threading.get_ident()
    return any(seal.holds(thread) for seal in list(_seals))


def _end_the_session(session, attempts: list) -> None:
    """A test tried to start a process: say so and stop the run, with the status of
    a failed one. (Both ways pytest has: the flag is honoured before the next test
    even where the exception is not let through.)"""
    if not attempts:
        return
    reason = ('a test of the agent surface tried to start a process (it was stopped before anything started): '
              + '; '.join(attempts))
    session.shouldfail = reason
    pytest.exit(reason, returncode=1)


def _one_sealed_test(request) -> Iterator[None]:
    """For the length of ONE test the process is sealed (:func:`sealed`): whatever
    the test runs - the CLI, a helper, the loop engine - cannot start a process.

    An attempt ends the SESSION, not only the test. A strict xfail would report
    the refusal as the failure it expects (four hundred tests of this package carry
    one), and a run that tried to start docker once is not one to carry on with.

    Autouse, and visible where it is imported by name - which is in every test
    module that uses this harness (tests/test_agent_surface_isolation.py checks
    that). :func:`run_mmr` seals its own call as well, whoever calls it."""
    with sealed() as attempts:
        yield
    _end_the_session(request.session, attempts)


# The fixture IS that function (which a test can therefore drive by hand): there
# is no second body in which the seal or the end of the session could go missing.
nothing_leaves_the_process = pytest.fixture(autouse=True)(_one_sealed_test)


class Docker:
    """docker as one ``mmr`` invocation on a host finds it, for the tests that are
    ABOUT the container proxy: installed, the container running (unless ``running``
    is False), the host not itself a container (unless ``inside_container``).

    Handing one to :func:`run_mmr` is the only way a test lets the real proxy run,
    and then everything the proxy can reach of docker is a recorder here: `docker
    ps` and the proxy's own housekeeping are answered and kept in :attr:`asked`;
    the two calls that WOULD start the command in the container
    (``subprocess.Popen`` in ``_run_proxied``, ``os.execvp`` on a terminal) are
    kept in :attr:`execs`, each with the MMR_ROLE the docker client would have had
    in its environment. The binary is a path that cannot exist."""

    BINARY = '/nonexistent/wp29/docker'            # never a real binary, whatever gets past the recorders

    def __init__(self, *, running: bool = True, inside_container: bool = False):
        self.running = running
        self.inside_container = inside_container
        self.exit_status = 0                       # what the command "returns" from inside the container
        self.asked: list = []
        self.execs: list = []

    @contextlib.contextmanager
    def installed(self) -> Iterator['Docker']:
        box = self

        def which(name, *args, **kwargs):
            return box.BINARY if name == 'docker' else None

        def client(argv, *args, **kwargs):
            box.asked.append(list(argv))
            return SimpleNamespace(stdout='abc123\n' if box.running else '', stderr='', returncode=0)

        class Exec:
            def __init__(self, argv, *args, **kwargs):
                handed = kwargs.get('env') if kwargs.get('env') is not None else os.environ
                box.execs.append((list(argv), handed.get('MMR_ROLE')))

            def wait(self, timeout=None):
                return box.exit_status

        def replace_process(file, argv):
            box.execs.append((list(argv), os.environ.get('MMR_ROLE')))
            raise SystemExit(0)                    # execvp does not return: the process IS docker now

        def exists(path, _real=os.path.exists):
            return box.inside_container if path == '/.dockerenv' else _real(path)

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(shutil, 'which', which))
            stack.enter_context(mock.patch.object(subprocess, 'run', client))
            stack.enter_context(mock.patch.object(subprocess, 'Popen', Exec))
            stack.enter_context(mock.patch.object(os, 'execvp', replace_process))
            stack.enter_context(mock.patch.object(os.path, 'exists', exists))
            yield self


# --------------------------------------------------------------------------- the CLI's command table

@dataclass(frozen=True)
class Row:
    """One (command, sub-action) of the real parser, with the shortest argv it accepts.

    An alias is a row of its own: `strat enable` and `strategies enable` are two
    ways to reach one handler and a gate has to hold for both."""
    command: str
    action: Optional[str]
    argv: tuple

    @property
    def label(self) -> str:
        return self.command if self.action is None else f'{self.command} {self.action}'


def _subparsers(parser: argparse.ArgumentParser):
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    return None


def takes_a_number(action: argparse.Action) -> bool:
    """int, float, and a converter of the CLI's own that refuses a word (`_count_arg`)."""
    if action.type is None:
        return False
    try:
        action.type('X')
    except (ValueError, argparse.ArgumentTypeError):
        return True
    return False


def _placeholder(action: argparse.Action) -> str:
    if action.choices:
        return str(next(iter(action.choices)))
    return '1' if takes_a_number(action) else 'X'


def _required_arguments(parser: argparse.ArgumentParser) -> list:
    argv: list = []
    for action in parser._actions:
        if isinstance(action, (argparse._SubParsersAction, argparse._HelpAction)):
            continue
        if action.option_strings:
            if not action.required:
                continue
            argv.append(action.option_strings[-1])
            if action.nargs == 0:
                continue
        elif action.nargs in ('?', '*'):
            continue
        argv.extend([_placeholder(action)] * (action.nargs if isinstance(action.nargs, int) else 1))
    return argv


PARSER = cli.build_parser()


def cli_rows() -> list:
    """Every (command, sub-action) the real parser knows, walked - not listed."""
    rows = []
    for name, parser in _subparsers(PARSER).choices.items():
        rows.append(Row(name, None, (name, *_required_arguments(parser))))
        nested = _subparsers(parser)
        if nested is not None:
            for action, action_parser in nested.choices.items():
                rows.append(Row(name, action, (name, *_required_arguments(parser),
                                               action, *_required_arguments(action_parser))))
    return rows


def command_of(argv) -> tuple:
    """(command, sub-action or None) of an `mmr` argv, as the real parser reads it."""
    args = PARSER.parse_args(list(argv))
    nested = _subparsers(_subparsers(PARSER).choices[args.command])
    return args.command, (getattr(args, nested.dest, None) if nested is not None else None)


# The CLI commands that change something at the broker, in the proposal store or
# in the strategy roster (aliases included). What a helper is - a read or a change
# - is decided by the command it starts.
STATE_CHANGING_COMMANDS = frozenset(
    {(command, None) for command in ('buy', 'sell', 'cancel', 'cancel-all', 'to-market', 'close', 'c', 'protect',
                                     'close-all-positions', 'resize-positions', 'resize', 'propose', 'approve',
                                     'reject', 'restore-ack')}
    | {(command, action) for command in ('strategies', 'strat')
       for action in ('enable', 'disable', 'reload', 'adopt', 'resolve-intent', 'deploy', 'undeploy')}
    | {(command, action) for command in ('options', 'opt') for action in ('buy', 'sell')}
    | {('proposals', 'expire'), ('reservations', 'settle')})


# --------------------------------------------------------------------------- the subprocess layer

@dataclass
class Run:
    """One command a helper handed to ``subprocess.run`` - or started with
    ``subprocess.Popen`` (:attr:`started_with` says which): then :attr:`kwargs` are
    ``Popen``'s, :attr:`waited` is every budget the helper gave ``wait``, and
    :attr:`signals` is everything it did to END the command (``kill``,
    ``terminate``, ``send_signal``)."""
    argv: list
    kwargs: dict
    started_with: str = 'run'
    waited: list = field(default_factory=list)
    signals: list = field(default_factory=list)
    # For a command started with ``Popen``: what it writes its output to (None:
    # nowhere), and the stand-in for the helper's copier behind a pipe.
    stream: Any = None
    copier: Any = None
    _said: int = 0

    def says(self, text: str) -> None:
        """The command prints ``text`` - now, while it "runs". Behind a pipe this
        returns when the copier has taken it out of the pipe (and written it to
        the output file, if the file took it): what a helper reads back a moment
        later is then what a real one reads after seconds."""
        if self.stream is None or not text:
            return
        self.stream.write(text)
        self.stream.flush()
        if self.copier is not None:
            self._said += len(text.encode())
            self.copier.has_taken(self._said)

    def ends(self) -> None:
        """The command's process is gone: its end of the pipe with it."""
        if self.copier is not None and self.stream is not None and not self.stream.closed:
            self.stream.close()

    @property
    def output_file(self) -> Optional[str]:
        """The file the command's output is kept in: the one its copier writes,
        or the one it was given itself."""
        sink = self.copier.run.kwargs.get('stdout') if self.copier is not None else self.kwargs.get('stdout')
        name = getattr(sink, 'name', None)
        return name if isinstance(name, str) else None

    @property
    def env(self) -> Optional[dict]:
        return self.kwargs.get('env')

    @property
    def input(self) -> Optional[str]:
        return self.kwargs.get('input')

    @property
    def timeout(self):
        """The budget the helper gave the command: ``run``'s ``timeout``, or the
        one it last gave ``wait`` for a command it started with ``Popen``."""
        if self.started_with == 'Popen':
            return self.waited[-1] if self.waited else None
        return self.kwargs.get('timeout')

    @property
    def in_container(self) -> bool:
        return self.argv[:2] == ['docker', 'exec']

    @property
    def cli_argv(self) -> list:
        """What follows `python -m trader.mmr_cli`."""
        return self.argv[self.argv.index('trader.mmr_cli') + 1:]

    @property
    def program(self) -> str:
        """What follows `python -c`."""
        return self.argv[self.argv.index('-c') + 1]

    @property
    def docker_env(self) -> list:
        """The `-e` arguments of a `docker exec` (names, or NAME=value): docker's own,
        i.e. the ones before the command it runs (`python ...`)."""
        options = self.argv[:self.argv.index('python')] if 'python' in self.argv else self.argv
        return [options[i + 1] for i, part in enumerate(options[:-1]) if part in ('-e', '--env')]


# The output files helpers gave to commands they started with ``Popen``. A helper
# LEAVES such a file when its command outlives the budget (the command goes on
# writing to it, and the agent is told to read it); under test nothing goes on,
# so what is left is removed when the interpreter ends. A test can still look at
# the file while it runs.
_OUTPUT_FILES_OF_FAKE_COMMANDS: list = []


def _remove_the_output_files_of_fake_commands() -> None:
    while _OUTPUT_FILES_OF_FAKE_COMMANDS:
        with contextlib.suppress(OSError):
            os.unlink(_OUTPUT_FILES_OF_FAKE_COMMANDS.pop())


atexit.register(_remove_the_output_files_of_fake_commands)

# The commands a ``respond`` left running behind a pipe (it raised
# ``TimeoutExpired``): their end of the pipe is open, as a running command's is,
# and a thread of the helper and one of the harness wait at the other.
_COMMANDS_LEFT_RUNNING: list = []


def end_the_commands_left_running() -> None:
    """Every stand-in command that outlived its helper's wait ends now: its end
    of the pipe is closed, and the threads that read the pipe end with it. Done
    whenever a helper module is loaded (:func:`load_helpers`: the commands of the
    module before it) and when the interpreter ends; a test may do it itself."""
    while _COMMANDS_LEFT_RUNNING:
        with contextlib.suppress(OSError, ValueError):
            _COMMANDS_LEFT_RUNNING.pop().ends()


atexit.register(end_the_commands_left_running)


class FakeCopier:
    """Stands in for the process a helper puts between a command it must not end
    and the file that command's output is kept in (``_COPIER`` in the helper
    module): a thread of this process that reads the pipe the helper passed it
    (``pass_fds``) and writes to the file the helper gave it as standard output.
    What the helper handed it on standard input - the program - is :attr:`program`.
    The rule is the program's: a write that FAILS ends the writing and nothing
    else - it says so on its standard error (a pipe of the helper's), reads on
    to the end of the pipe and "exits" with the status the helper named for a
    lost output (the first word of its command line after ``-``), 0 otherwise.
    (The program itself is run, as a process, by
    tests/test_helper_liquidation_outlives_its_budget.py.)"""

    def __init__(self, run: Run):
        self.run, self.args, self.pid, self.returncode = run, run.argv, 4243, None
        self._source = os.dup(run.kwargs['pass_fds'][0])     # as a child has its own
        with os.fdopen(os.dup(run.kwargs['stdin']), 'rb') as handed:
            self.program = handed.read().decode()            # to its end: the helper has closed its side
        self._sink = run.kwargs.get('stdout')
        says = run.kwargs.get('stderr')
        self._says = os.dup(says) if isinstance(says, int) and says >= 0 else None
        self._lost = int(run.argv[run.argv.index('-') + 1])
        self._taken = 0
        self._moved = threading.Condition()
        threading.Thread(target=self._copy, name='fake-copier', daemon=True).start()

    def _copy(self) -> None:
        status = 0
        try:
            while True:
                chunk = os.read(self._source, 65536)
                if not chunk:
                    break
                if not status:
                    try:
                        self._sink.write(chunk.decode('utf-8', 'replace'))
                        self._sink.flush()
                    except (OSError, ValueError):
                        status = self._lost
                        if self._says is not None:
                            with contextlib.suppress(OSError):
                                os.write(self._says, b'lost\n')
                with self._moved:
                    self._taken += len(chunk)
                    self._moved.notify_all()
        finally:
            os.close(self._source)
            if self._says is not None:
                os.close(self._says)
            with self._moved:
                self.returncode = status
                self._moved.notify_all()

    def has_taken(self, so_many: int, within: float = 10.0) -> None:
        with self._moved:
            assert self._moved.wait_for(lambda: self._taken >= so_many or self.returncode is not None, within), \
                'the stand-in copier did not read what the command printed'

    def wait(self, timeout=None):
        with self._moved:
            if not self._moved.wait_for(lambda: self.returncode is not None, timeout):
                raise subprocess.TimeoutExpired(self.run.argv, timeout)
        return self.returncode

    def poll(self):
        return self.returncode


class FakeProcess:
    """What :meth:`FakeSubprocess.Popen` hands back. The command "runs" when the
    helper waits for it: ``respond`` is asked then, once, with the budget of that
    wait on the :class:`Run`. What the command printed - stdout, then stderr - is
    written to what the helper gave it as its standard output, as a real child
    would have (:attr:`Run.stream`: a file, or a pipe with a :class:`FakeCopier`
    at its other end); a ``respond`` that raises ``TimeoutExpired`` is a command
    still running when the wait ends (``poll()`` stays None, its end of a pipe
    stays open), and what the helper then does to it is in :attr:`Run.signals`."""

    def __init__(self, run: Run, respond: Optional[Callable[[Run], Any]]):
        self.run, self.respond = run, respond
        self.args, self.pid, self.returncode = run.argv, 4242, None
        self._asked = False

    def wait(self, timeout=None):
        self.run.waited.append(timeout)
        if self.returncode is not None:
            return self.returncode
        if self._asked:                                  # it outlived one wait already: still running
            raise subprocess.TimeoutExpired(self.run.argv, timeout)
        self._asked = True
        try:
            result = (subprocess.CompletedProcess(self.run.argv, 0, stdout='', stderr='') if self.respond is None
                      else self.respond(self.run))
        except subprocess.TimeoutExpired:
            if self.run.copier is not None:
                _COMMANDS_LEFT_RUNNING.append(self.run)
            raise
        except BaseException:
            self.run.ends()
            raise
        self.run.says((result.stdout or '') + (result.stderr or ''))
        self.run.ends()
        self.returncode = result.returncode
        return self.returncode

    def poll(self):
        return self.returncode

    def kill(self):
        self.run.signals.append('kill')

    def terminate(self):
        self.run.signals.append('terminate')

    def send_signal(self, signal):
        self.run.signals.append(signal)


class FakeSubprocess:
    """Stands in for the ``subprocess`` module inside a helper module."""

    TimeoutExpired = subprocess.TimeoutExpired
    CompletedProcess = subprocess.CompletedProcess
    DEVNULL = subprocess.DEVNULL
    STDOUT = subprocess.STDOUT
    PIPE = subprocess.PIPE

    def __init__(self, respond: Optional[Callable[[Run], Any]] = None):
        self.runs: list = []
        self.copiers: list = []
        self.respond = respond
        self._copier = None

    def run(self, cmd, **kwargs):
        run = Run(list(cmd), dict(kwargs))
        self.runs.append(run)
        if self.respond is None:
            return subprocess.CompletedProcess(run.argv, 0, stdout='', stderr='')
        return self.respond(run)

    def Popen(self, cmd, **kwargs):
        """A command the helper starts and waits for itself (the liquidation and
        the resize that were told to act: they are never ended by the helper)."""
        run = Run(list(cmd), dict(kwargs), started_with='Popen')
        written_to = getattr(kwargs.get('stdout'), 'name', None)
        if isinstance(written_to, str):
            _OUTPUT_FILES_OF_FAKE_COMMANDS.append(written_to)
        if kwargs.get('pass_fds'):
            # It is passed a pipe: not a command, but the copier a helper starts for
            # the command it starts next. Kept in `copiers`, so that `runs` (and
            # `last`) stay the COMMANDS the helper ran.
            self.copiers.append(run)
            self._copier = FakeCopier(run)
            return self._copier
        self.runs.append(run)
        sink = kwargs.get('stdout')
        if isinstance(sink, int) and sink >= 0:              # the pipe to the copier started before it
            run.stream, run.copier = os.fdopen(os.dup(sink), 'w'), self._copier
        elif hasattr(sink, 'write'):
            run.stream = sink
        return FakeProcess(run, self.respond)

    @property
    def last(self) -> Run:
        return self.runs[-1]


def outlives_its_budget(run: Run):
    """A ``respond`` for :class:`FakeSubprocess`: the command is still running when
    the budget the helper gave it expires, which is what ``subprocess.run`` reports
    by killing the child and raising."""
    raise subprocess.TimeoutExpired(run.argv, run.timeout)


# Where the helper module looks for the container-volume marker while it is under
# test: a path that cannot exist. Its own constant is a file in the developer's
# ~/.local/share/mmr/data, and `MMRHelpers.exec_mode()` stats it whatever the mode.
NO_SUCH_MARKER = Path('/nonexistent/wp29/.db_in_container_volume')


def load_helpers(mode: str = 'host', respond: Optional[Callable[[Run], Any]] = None):
    """The helper module, loaded by path as the skill loader does, with its
    subprocess layer replaced. ``mode`` pins where commands "run" (host: `uv run`;
    container: `docker exec`) so nothing probes docker, and the DB marker is moved
    to :data:`NO_SUCH_MARKER` so nothing looks into the developer's data directory.

    Returns ``(module, FakeSubprocess)``. Set variables before calling this to
    model "set before the skill was loaded", and between this and the helper call
    to model "set after": a command gets the environment as it is at the call
    (until fix unit D81 the module kept a copy from its load - BUG-101)."""
    end_the_commands_left_running()                      # an earlier module's: their pipes and threads end here
    spec = importlib.util.spec_from_file_location(f'mmr_helpers_under_test_{next(_serial)}', HELPERS_PATH)
    module = importlib.util.module_from_spec(spec)
    with sealed():                                       # the module's own top-level code runs here
        spec.loader.exec_module(module)
    module._DB_MARKER = NO_SUCH_MARKER
    module._exec_mode_cache = mode
    module._exec_mode_host_fallback_at = None
    fake = FakeSubprocess(respond)
    module.subprocess = fake
    return module, fake


# A value for every REQUIRED parameter name a public helper has, so that each can
# be called once without knowing it: see :func:`call_every_helper`.
PLAUSIBLE_ARGUMENTS = {
    'symbol': 'BHP', 'symbols': ['BHP', 'RIO'], 'ticker': 'BHP', 'name': 'mining', 'order_id': 12,
    'proposal_id': 42, 'run_id': 7, 'run_ids': [7, 8], 'sweep_id': 3, 'expiration': '2027-01-15',
    'strike': 250.0, 'right': 'C', 'quantity': 5, 'action': 'BUY', 'option_ticker': 'O:AAPL270115C00250000',
    'url': 'https://example.com/a', 'query': 'bhp earnings', 'universe': 'portfolio',
    'csv_file': '/tmp/symbols.csv', 'pair': 'EURUSD', 'from_currency': 'EUR', 'to_currency': 'USD',
    'amount': 1000.0, 'command': 'universe list', 'strategy_path': 'strategies/orb.py',
    'class_name': 'OpeningRangeBreakout', 'conids': [265598], 'manifest_path': '/tmp/nightly.yaml',
    'param_grid': {'RANGE_MINUTES': [15, 30]},
    'jobs': [{'strategy_path': 'strategies/orb.py', 'class_name': 'OpeningRangeBreakout', 'conids': [265598],
              'params': {'RANGE_MINUTES': 30}}],
}


def call_every_helper() -> dict:
    """helper name -> the commands it started (as :class:`Run`), every public
    ``MMRHelpers`` method called once with its required arguments
    (:data:`PLAUSIBLE_ARGUMENTS`, by name) and its defaults.

    Sealed in itself (:func:`sealed`): a test module calls this while it is being
    IMPORTED, to parametrize over the helpers - before any fixture exists. A
    helper that reached past its recorder there would start its real command
    (`uv run ... mmr cancel-all`) on the developer's machine."""
    with sealed():
        module, fake = load_helpers()
        names = sorted(name for name, member in vars(module.MMRHelpers).items()
                       if isinstance(member, staticmethod) and not name.startswith('_'))
        started = {}
        for name in names:
            function = getattr(module.MMRHelpers, name)
            required = [parameter for parameter, spec in inspect.signature(function).parameters.items()
                        if spec.default is inspect.Parameter.empty]
            unknown = [parameter for parameter in required if parameter not in PLAUSIBLE_ARGUMENTS]
            assert not unknown, f'MMRHelpers.{name} needs {unknown}: add a plausible value to PLAUSIBLE_ARGUMENTS'
            already = len(fake.runs)
            asyncio.run(function(**{parameter: PLAUSIBLE_ARGUMENTS[parameter] for parameter in required}))
            started[name] = fake.runs[already:]
    return started


# Every MMRHelpers method that changes something at the broker, in the proposal
# store or in the strategy roster. (Reads are not here, and neither is `cli`, the
# escape hatch: it is whatever command it is given.) Written out once: a test that
# is stated "for every state-changing helper" checks its own table against this
# one, so that a helper cannot be in one table and missing from the next - and
# this list is itself checked against the command each helper really starts
# (STATE_CHANGING_COMMANDS; tests/test_helper_argv_contract.py).
STATE_CHANGING_HELPERS = frozenset({
    'buy', 'sell', 'buy_option', 'sell_option', 'cancel', 'cancel_all', 'close_all_positions', 'resize_positions',
    'propose', 'approve', 'reject', 'enable_strategy', 'disable_strategy', 'reload_strategies',
    'strategy_deploy', 'strategy_undeploy',
})


# --------------------------------------------------------------------------- the mmr command, in process

class ScriptedStdin(io.StringIO):
    """A pipe - or, with ``tty``, a terminal - whose reads are counted."""

    def __init__(self, text: str = '', tty: bool = False):
        super().__init__(text)
        self._tty = tty
        self.reads = 0

    def isatty(self) -> bool:
        return self._tty

    def readline(self, *args):
        self.reads += 1
        return super().readline(*args)


class _Stdout(io.StringIO):
    def __init__(self, tty: bool = False):
        super().__init__()
        self._tty = tty

    def isatty(self) -> bool:
        return self._tty


_ANSI = re.compile(r'\x1b\[[0-9;]*[a-zA-Z]')


@dataclass
class CliResult:
    returncode: int
    stdout: str
    stderr: str
    stdin_reads: int

    @property
    def text(self) -> str:
        """Everything the command printed, stdout then stderr, without a terminal's
        colour codes."""
        return _ANSI.sub('', self.stdout + self.stderr)

    @property
    def flat(self) -> str:
        """:attr:`text` with every run of whitespace collapsed, for looking up a
        sentence whatever line breaks the console put into it."""
        return ' '.join(self.text.split())


_MAIN = threading.Lock()


class _SdkFactory:
    """What ``main()`` finds under the name ``MMR``: calling it yields the test's SDK
    object, and everything else (the static helpers the handlers use) is the real
    class's."""

    def __init__(self, sdk):
        self._sdk = sdk

    def __call__(self, *args, **kwargs):
        return self._sdk

    def __getattr__(self, name: str):
        return getattr(MMR, name)


def _stays_in_this_process(cmd=None) -> None:
    """What :func:`run_mmr` puts in the place of ``_maybe_proxy_to_container``."""


# `Container.instance` as the code under test defines it: the developer's own
# ~/.config/mmr/trader.yaml. A fixture that gives a test a configuration (`desk`,
# the `host` of tests/test_role_gate_before_proxy.py) replaces it.
_THE_MACHINES_CONFIGURATION = container_module.Container.__dict__['instance']


@contextlib.contextmanager
def _a_configuration_of_its_own() -> Iterator[dict]:
    """For a command that is run in process and was given no configuration: one that
    names files in a temporary directory of its own - a database that does not
    exist yet (and has no container-volume marker beside it), an empty roster -
    and nothing of the developer's. The directory is gone when the command ends."""
    with tempfile.TemporaryDirectory(prefix='agent-surface-') as scratch:
        config = {'duckdb_path': os.path.join(scratch, 'mmr.duckdb'),
                  'history_duckdb_path': os.path.join(scratch, 'mmr_history.duckdb'),
                  'strategy_config_file': os.path.join(scratch, 'strategy_runtime.yaml')}
        nowhere = SimpleNamespace(config=lambda: config)
        with mock.patch.object(container_module.Container, 'instance', classmethod(lambda cls: nowhere)):
            yield config


def run_mmr(argv, sdk, *, stdin: str = '', tty: bool = False, environ: Optional[dict] = None,
            docker: Optional[Docker] = None) -> CliResult:
    """``mmr <argv>`` without a process: the real ``main()`` with ``sdk`` where it
    would construct ``MMR()``.

    ``stdin`` is what is on standard input and ``tty`` whether that is a terminal.
    ``environ`` sets (value) or removes (None) variables for the run.

    The command stays in this process, and that does not depend on the code under
    test (see the module docstring):

    * the container proxy is replaced by a function that does nothing - whatever
      the environment says, and whatever the proxy's own code has become. Only
      with ``docker`` (a :class:`Docker`) is the real proxy left in place, and then
      what it reaches of docker is that stand-in;
    * the opt-out variable is set as well unless ``environ`` says otherwise: this
      stands for the command where it finally runs (inside the container, or on a
      host whose database is its own);
    * a configuration that names a temporary directory is in place unless a
      fixture has given the test one;
    * the call is sealed (:func:`sealed`): an attempt to start a process raises
      :class:`LeftTheProcess` out of it, also when something on the way caught it."""
    out, err, source = _Stdout(tty), io.StringIO(), ScriptedStdin(stdin, tty)
    # COLUMNS: Rich wraps at the console width (80 off a terminal); a wide one keeps
    # every line the CLI prints on one line, so a test can look for a sentence.
    variables = {'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400', **(environ or {})}
    with _MAIN, contextlib.ExitStack() as stack:
        attempts = stack.enter_context(sealed())
        stack.enter_context(mock.patch.dict(os.environ, {k: v for k, v in variables.items() if v is not None}))
        for name in [k for k, v in variables.items() if v is None]:
            os.environ.pop(name, None)
        if docker is None:
            stack.enter_context(mock.patch.object(cli, '_maybe_proxy_to_container', _stays_in_this_process))
        else:
            stack.enter_context(docker.installed())
        if container_module.Container.__dict__.get('instance') is _THE_MACHINES_CONFIGURATION:
            stack.enter_context(_a_configuration_of_its_own())
        stack.enter_context(mock.patch.object(sys, 'argv', ['mmr', *argv]))
        stack.enter_context(mock.patch.object(sys, 'stdin', source))
        stack.enter_context(mock.patch.object(cli, 'MMR', _SdkFactory(sdk)))
        stack.enter_context(mock.patch.object(cli, 'build_parser', lambda: PARSER))
        stack.enter_context(mock.patch.object(cli, '_exit_code', 0))
        stack.enter_context(mock.patch.object(cli, '_json_mode', False))
        stack.enter_context(mock.patch.object(cli, '_interactive', False))
        # main() silences logging for the life of the process it believes it is.
        stack.enter_context(mock.patch.object(logging, 'disable', lambda *a, **k: None))
        stack.enter_context(contextlib.redirect_stdout(out))
        stack.enter_context(contextlib.redirect_stderr(err))
        try:
            cli.main()
            code = 0
        except SystemExit as ex:
            code = ex.code if isinstance(ex.code, int) else (0 if ex.code is None else 1)
        if attempts:
            raise LeftTheProcess(f'`mmr {" ".join(map(str, argv))}` tried to start a process and was stopped - '
                                 f'{"; ".join(attempts)}')
    return CliResult(code, out.getvalue(), err.getvalue(), source.reads)


@contextlib.contextmanager
def handlers_recorded() -> Iterator[list]:
    """Replace every ``_handle_*`` function of the CLI by a recorder for a block and
    yield the list of names entered. Dispatch reaches a command's work either through
    one of these or through the SDK object, so with both recorded "the command was
    acted on" is observable - and nothing a handler would do can happen."""
    entered: list = []
    with contextlib.ExitStack() as stack:
        for name in dir(cli):
            if name.startswith('_handle_') and callable(getattr(cli, name)):
                stack.enter_context(mock.patch.object(
                    cli, name, lambda *args, _name=name, **kwargs: entered.append(_name)))
        yield entered


def child_environment(run: Run) -> dict:
    """MMR_ROLE and MMR_APPROVER_KEY as the command will find them where it runs.

    Host mode: the environment handed to ``subprocess.run`` (the process's own when
    none is handed). Container mode: what ``docker exec -e`` delivers - a bare NAME
    is copied from the docker client's environment and is absent in the container
    when it is absent there; NAME=value is taken as written."""
    handed = run.env if run.env is not None else dict(os.environ)
    if run.in_container:
        delivered: dict = {}
        for item in run.docker_env:
            if '=' in item:
                name, value = item.split('=', 1)
                delivered[name] = value
            elif item in handed:
                delivered[item] = handed[item]
    else:
        delivered = handed
    return {name: delivered.get(name) for name in ('MMR_ROLE', 'MMR_APPROVER_KEY')}


class InProcessMmr:
    """A ``respond`` for :class:`FakeSubprocess`: every `python -m trader.mmr_cli ...`
    a helper starts is run by :func:`run_mmr` with the stdin and the role the helper
    really gave it, and comes back as the ``CompletedProcess`` the helper reads.
    ``environ`` sets (value) or removes (None) further variables for each run."""

    def __init__(self, sdk, *, tty: bool = False, environ: Optional[dict] = None):
        self.sdk = sdk
        self.tty = tty
        self.environ = dict(environ or {})
        self.results: list = []

    def __call__(self, run: Run):
        result = run_mmr(run.cli_argv, self.sdk, stdin=run.input or '', tty=self.tty,
                         environ={**child_environment(run), **self.environ})
        self.results.append(result)
        return subprocess.CompletedProcess(run.argv, result.returncode, stdout=result.stdout, stderr=result.stderr)


# --------------------------------------------------------------------------- SDK stand-ins

@dataclass
class Call:
    name: str
    args: tuple
    kwargs: dict
    options: dict = field(default_factory=dict)


class _Recorder:
    def __init__(self, **answers):
        self.calls: list = []
        self.answers = answers

    def _answer(self, call: Call):
        self.calls.append(call)
        if call.name not in self.answers:
            return SuccessFail.success()
        answer = self.answers[call.name]
        return answer(*call.args, **call.kwargs) if callable(answer) else answer

    def made(self, name: str) -> list:
        return [call for call in self.calls if call.name == name]

    @property
    def names(self) -> list:
        return [call.name for call in self.calls]


class RecordingSdk(_Recorder):
    """Stands in for ``trader.sdk.MMR`` where the SDK is not what is under test:
    every call is recorded and answered from ``answers`` (a value, or a callable
    given the call's arguments), by default with a plain success."""

    PLUMBING = ('connect', 'close', 'check_ib_upstream')

    def __init__(self, **answers):
        answers.setdefault('check_ib_upstream', None)
        answers.setdefault('refused_for_want_of_permission', [])         # a read of the stored proposals, and always a list
        super().__init__(**answers)
        self._position_map: dict = {}

    def connect(self, probe: bool = False):
        self.calls.append(Call('connect', (), {'probe': probe}))
        return self

    def close(self):
        self.calls.append(Call('close', (), {}))

    def __getattr__(self, name: str):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *args, **kwargs: self._answer(Call(name, args, kwargs))

    @property
    def acted(self) -> list:
        """Every call that is more than connecting, closing or asking for the link state."""
        return [call for call in self.calls if call.name not in self.PLUMBING]


# The endpoints of trader_service that only ANSWER a question: the portfolio, the
# link state, who holds what. Asking them changes nothing, so a test that says
# "nothing else was sent" does not count them (RecordingRpc.more_than_reads). Only
# the reads the commands under test make are listed: a call that is not here
# counts as more than a read, so one that is missing fails loudly instead of
# passing unseen - and each one that IS here is held to the service's own
# classification of its endpoints (tests/test_sdk_direct_order_unknown.py).
# (`get_trades`: the one read `close-all-positions` makes of the working orders,
# after its closes, when its cancel-all RAISED - the owner's decision 5b.)
# (`get_pairs_held`: which currency pairs it leaves held, asked after its last close.)
TRADER_READS = frozenset({'get_portfolio_summary', 'get_status', 'list_strategy_holdings', 'get_trades',
                          'get_pairs_held'})


class RecordingRpc(_Recorder):
    """The trader_service API as the SDK's client sees it. Each call also keeps the
    options the SDK asked the client for (``timeout=`` among them)."""

    def __init__(self, **answers):
        super().__init__(**answers)
        self._options: dict = {}

    def __getattr__(self, name: str):
        if name.startswith('__'):
            raise AttributeError(name)
        options = dict(self._options)
        return lambda *args, **kwargs: self._answer(Call(name, args, kwargs, options))

    @property
    def more_than_reads(self) -> list:
        """The NAMES of the calls that are not reads (:data:`TRADER_READS`), oldest
        first: everything trader_service was asked for that could change something
        - an order through ANY of its order entries, a cancel, a strategy switched
        on - whether or not the call was answered."""
        return [call.name for call in self.calls if call.name not in TRADER_READS]


def sdk_over(rpc: RecordingRpc) -> MMR:
    """A real ``trader.sdk.MMR`` whose only fake is the RPC client beneath it."""
    sdk = MMR.__new__(MMR)
    sdk._timeout = 30
    sdk._data_client = None
    sdk._subscriptions = []
    sdk._position_map = {}
    sdk._contract_map = {}
    sdk._contract_by_conid = {}
    sdk._ambiguous_symbols = set()

    def client(**options):
        rpc._options = options
        return rpc

    sdk._client = SimpleNamespace(is_setup=True, rpc=client)
    sdk.connect = lambda probe=False: sdk          # main() connects; there is nothing to connect to
    sdk.close = lambda: None
    return sdk


@dataclass(frozen=True)
class Holding:
    """One position as the account reports it. ``position`` is signed."""
    symbol: str
    con_id: int
    position: float
    currency: str = 'USD'
    exchange: str = 'SMART'
    primary: str = 'NASDAQ'
    price: float = 100.0
    daily_pnl: float = 0.0


@dataclass(frozen=True)
class SentOrder:
    con_id: int
    symbol: str
    action: str
    quantity: float
    market: bool
    limit_price: Optional[float]


@dataclass(frozen=True)
class Resting:
    """One order trader_service shows WORKING on the account, as ``get_trades``
    reports it. ``own_exit``: it is a working exit of whoever closes the
    instrument, so the service cancels it to make room when that close is placed
    (reduction coordination) - a resting order that is not (an opening order,
    another owner's) stays working through the close."""
    order_id: int
    con_id: int
    symbol: str
    action: str
    order_type: str = 'STP'
    quantity: float = 100.0
    status: str = 'Submitted'
    order_ref: str = ''
    own_exit: bool = True


class AccountRpc(RecordingRpc):
    """trader_service for an account that holds ``holdings``: the portfolio, the
    cancel-all and the order entry the liquidation paths use.

    ``working`` (:class:`Resting`) are the orders working on it. The fake's own
    cancel-all cancels all of them and answers with their ids; one a test hands
    it (``cancel_all=``) leaves :attr:`working` as that test left it - all of
    them, when the call only raised. ``get_trades`` answers with what is working
    when it is asked: a close that is PLACED has by then ended the ``own_exit``
    orders of its instrument, and with ``closes_rest`` (a market order held
    outside the session) the close itself is working too, under an order id its
    reply carries (:attr:`resting_closes`).

    A close of a conId in ``refuses`` is answered with a clean refusal; one in
    ``raises`` does not answer at all (the client's RPC timeout). Every order the
    SDK ATTEMPTED is in :attr:`orders`, whether or not it was answered, and every
    refusal that was given is in :attr:`refusals` (conId -> the server's words).

    ``raises`` may also be a mapping, conId -> the exception the call ends in, for
    the other ways a call goes unanswered (the socket dropped, a reply that
    cannot be read): what is raised then is that exception, as given. The
    exceptions the REAL client ends a call in are made by :data:`UNANSWERED`,
    below - ``raises={con_id: ending.of('place_order_simple')}``.

    :attr:`orders` are the orders that reached the DIRECT order entry
    (``place_order_simple``), which is the one the liquidation paths use. An order
    sent through any other entry of the service is not among them: it is in
    :attr:`more_than_reads`, by the name of the entry."""

    def __init__(self, holdings, *, refuses=(), raises=(), account: str = 'DU1234567', working=(),
                 closes_rest: bool = False, **answers):
        from ib_async import Contract
        from trader.data.data_access import PortfolioSummary
        self.holdings = list(holdings)
        self.working = list(working)
        self.closes_rest = closes_rest
        self.resting_closes: list = []           # the order ids of the closes that were placed and rest
        self.refuses = set(refuses)
        self.raises = (dict(raises) if isinstance(raises, dict) else
                       {con_id: TimeoutError('RPC place_order_simple timed out after 30s') for con_id in raises})
        self.refusals: dict = {}
        summaries = [PortfolioSummary(
            contract=Contract(conId=h.con_id, symbol=h.symbol, secType='STK', exchange=h.exchange,
                              primaryExchange=h.primary, currency=h.currency),
            position=h.position, marketPrice=h.price, marketValue=h.position * h.price,
            averageCost=h.price, unrealizedPNL=0.0, realizedPNL=0.0, account=account, dailyPNL=h.daily_pnl)
            for h in self.holdings]
        answers.setdefault('get_portfolio_summary', lambda: list(summaries))
        answers.setdefault('get_status', lambda: {'ib_upstream_connected': True})
        answers.setdefault('list_strategy_holdings', lambda conid=None: [])
        answers.setdefault('cancel_all', self._cancel_all)
        answers.setdefault('get_trades', self._trades)
        answers.setdefault('place_order_simple', self._place)
        super().__init__(**answers)

    def _cancel_all(self):
        cancelled = [order.order_id for order in self.working]
        self.working.clear()
        return SuccessFail.success(obj=cancelled)

    @staticmethod
    def _as_a_trade(resting: Resting):
        from ib_async import Contract, Order, OrderStatus, Trade
        return Trade(Contract(conId=resting.con_id, symbol=resting.symbol, secType='STK'),
                     Order(orderId=resting.order_id, clientId=7, action=resting.action, orderType=resting.order_type,
                           totalQuantity=resting.quantity, orderRef=resting.order_ref),
                     OrderStatus(orderId=resting.order_id, clientId=7, status=resting.status))

    def _trades(self) -> dict:
        return {order.order_id: [self._as_a_trade(order)] for order in self.working}

    def _place(self, **order):
        con_id = int(order['contract'].conId)
        if con_id in self.raises:
            raise self.raises[con_id]
        if con_id in self.refuses:
            # The conId is in the text so that every refusal reads differently: a
            # test can then ask whether THIS position's refusal reached the caller.
            self.refusals[con_id] = (f'DEFERRED: {order["action"]} {order["quantity"]:g} of conId {con_id} not '
                                     f'placed: all held are reserved by working reductions owned elsewhere')
            return SuccessFail.fail(error=self.refusals[con_id])
        # Placed: the caller's own working exits of the instrument made room for it.
        self.working[:] = [resting for resting in self.working
                           if not (resting.con_id == con_id and resting.own_exit)]
        if not self.closes_rest:
            return SuccessFail.success(obj=None)
        placed = Resting(9001 + len(self.resting_closes), con_id, order['contract'].symbol, order['action'],
                         order_type='MKT', quantity=float(order['quantity']), status='PreSubmitted', own_exit=False)
        self.resting_closes.append(placed.order_id)
        self.working.append(placed)
        return SuccessFail.success(obj=self._as_a_trade(placed))

    @property
    def orders(self) -> list:
        return [SentOrder(int(call.kwargs['contract'].conId), call.kwargs['contract'].symbol,
                          call.kwargs['action'], call.kwargs['quantity'], bool(call.kwargs['market_order']),
                          call.kwargs.get('limit_price'))
                for call in self.made('place_order_simple')]


# --------------------------------------------------------------------------- a call that gets no answer

# How a call to trader_service ends when it is NOT answered is not a list of
# exceptions somebody thought of. It was one, twice - `RuntimeError('RPC error
# (ZMQError): ...')` standing for the client's own `RPCError`, six classes
# standing for the nineteen the client rebuilds by name - and each time a
# `close_position` that sent the order again after an ending the list had left
# out passed every test. So the endings are MADE, by the client itself: one call
# through ``RPCClient.rpc()`` and ``_SyncMethodCall.__call__``, as they are, over
# a wire that is scripted (:class:`_Wire`). What comes out is what the SDK would
# be handed: the client's own sentences for a request that never left and for
# one that got no reply, every class it rebuilds from a failure on the far side,
# and its wrapper for one it does not know. (Two things under that call are not
# the client's own here: the lock, where a call is to find the client busy, and
# the opening and re-opening of a socket, which would dial.)
# tests/test_sdk_direct_order_unknown.py holds the list to the client's source -
# every `raise` of that call is the ending of some entry, but for the two that
# refuse a call that is written wrongly - and the scripted far side to what the
# real server sends when its handler raises.

class _Wire:
    """What the real RPC client finds where its ZeroMQ socket would be, for ONE
    call. Nothing is dialled and nothing leaves the process: a request that is
    "sent" is kept in :attr:`left`, and what "comes back" is what the script says.

    ``route``: is a peer there to take the request - or the exception the socket
    raises when it is asked; ``send``: what sending raises, if anything;
    ``reply``: given the request that left, the frames that come back (None:
    nothing does). Nothing arrives later, so no call waits, whatever its
    timeout."""

    def __init__(self, *, route=True, send=None, reply=None):
        self.route, self.send_raises, self.reply = route, send, reply
        self.left: list = []
        self._arrived: list = []

    def poll(self, timeout=None, flags=zmq.POLLIN) -> int:
        if flags == zmq.POLLOUT:
            if isinstance(self.route, BaseException):
                raise self.route
            return int(bool(self.route))
        return int(bool(self._arrived))

    def send(self, payload, flags=0) -> None:
        if self.send_raises is not None:
            raise self.send_raises
        request = clientserver.unpack(payload)
        self.left.append(request)
        frames = self.reply(request) if self.reply is not None else None
        if frames is not None:
            self._arrived.append(frames)

    def recv_multipart(self, flags=0) -> list:
        return self._arrived.pop(0)


class _HeldByAnotherCall:
    """The client's lock, as a call finds it when another call holds it until the
    deadline."""

    def acquire(self, timeout=None) -> bool:
        return False

    def release(self) -> None:
        pass


def _one_call(wire: Optional[_Wire], method: str, reads_as: Any = None, busy: bool = False, **arguments):
    """ONE call of ``method`` through the real client - ``RPCClient.rpc()`` and
    ``_SyncMethodCall.__call__``, as they are - over ``wire`` (None: there is no
    socket), with ``arguments`` if the far side is to be handed any. Returns
    what the client returns and raises what it raises."""
    client = clientserver.RPCClient.__new__(clientserver.RPCClient)          # no ZeroMQ context, no address
    client.timeout, client.error_table = 30, None
    client.socket, client.is_setup = wire, wire is not None
    client._lock = _HeldByAnotherCall() if busy else threading.Lock()
    client._reset_socket = lambda: None                  # the real one opens a new socket and connects it
    return getattr(client.rpc(return_type=reads_as), method)(**arguments)


@dataclass(frozen=True)
class Unanswered:
    """One way a call to trader_service ends in an exception instead of an answer,
    as the REAL client ends it."""
    how: str
    wire: Callable[[], Optional[_Wire]]                  # a new wire for each call; None: there is no socket
    busy: bool = False                                   # the client is in another call until the deadline
    reads_as: Any = None                                 # the type the caller asked the reply to be read as

    def _ends(self, method: str) -> tuple:
        wire = self.wire()
        try:
            answer = _one_call(wire, method, self.reads_as, self.busy)
        except Exception as raised:
            return raised, bool(wire is not None and wire.left)
        raise AssertionError(f'{self.how}: the call was answered with {answer!r} - not a way to go unanswered')

    def of(self, method: str = 'place_order_simple') -> Exception:
        """What a call of ``method`` raises when it ends this way - made by the
        client, a new exception each time."""
        return self._ends(method)[0]

    @property
    def left(self) -> bool:
        """Had the request left this process when the call ended? If it had, the far
        side may have acted on it - whatever the caller was told."""
        return self._ends('place_order_simple')[1]


def far_side(exc_type: str, *exc_args, how: Optional[str] = None) -> Unanswered:
    """trader_service's handler raised. Its reply carries the NAME of the exception's
    type and the exception's arguments (``RPCServer._handle_request``); the client
    makes of them what it can: a class it knows by that name, rebuilt from the
    arguments, or its own ``RPCError``."""
    def reply(request):
        return [clientserver.pack({'req_id': request['req_id'], 'error': True, 'exc_type': exc_type,
                                   'exc_args': exc_args})]
    return Unanswered(how or f'the far side failed: {exc_type}', lambda: _Wire(reply=reply))


def raised_on_the_far_side(failure: Exception, how: Optional[str] = None) -> Unanswered:
    """trader_service's handler raised ``failure`` ITSELF: the reply carries what the
    real server puts into it for that exception - the name of its class and its
    arguments. (``far_side`` takes a name and arguments somebody chose; this
    takes them from an exception, as the server does.)

    It matters which CLASS was raised. What a socket really raises is not
    ``OSError`` but a class of its own - BrokenPipeError, ConnectionResetError,
    BlockingIOError - and the client knows few of those by name: the caller is
    handed the client's RPCError, whose sentence has the errno alone and whose
    kept arguments (``exc_args``) have what the operating system said."""
    return far_side(type(failure).__name__, *failure.args, how=how)


# --------------------------------------------------------------------------- the far side's own words

# What the far side SAYS - in an answer, or in the failure a call ends in - is
# its own to choose, and "no second attempt, whatever the words" is not shown by
# words somebody thought of, nor by words drawn at random: a retry that looks
# for 'Broken pipe' never meets it in forty random characters. A
# ``close_position`` that sent the close again when the far side's words said
# 'Broken pipe' or 'temporarily unavailable', and a liquidation that sent it
# again when the answer named a reset connection or had a bracket in it, passed
# every test of the package. Three things stand for "any words" since:
#
# * the sentences trader_service really has for a link that broke under an
#   order, around what the OPERATING SYSTEM says of the failed call - every
#   sentence it has (:data:`OS_SAYS`), not the three anybody remembers;
# * words WITH brackets, which the console reads as markup (drawn, where a test
#   says so);
# * words that ANSWER FOR THEMSELVES (:class:`WordsThatAnswer`): whatever a
#   retry asks of them - do you contain this, do you start with that - the
#   answer is the test's and not the characters'.

def _os_says(code: int) -> str:
    """What an exception of the operating system says of a failed call, as it is
    printed: ``[Errno 54] Connection reset by peer``."""
    return str(OSError(code, os.strerror(code)))


# The name of every errno this platform has -> that sentence.
OS_SAYS = {name: _os_says(code) for code, name in sorted(errno.errorcode.items(), key=lambda item: item[1])}


def a_receipt_that_never_came(why: str) -> str:
    """trader_service's sentence for an order whose submission to the broker was
    started and did not return a receipt; ``why`` is what the broker link raised
    (trader/trading/executioner.py). It is raised inside the service: it reaches
    the client inside an ANSWER (:func:`the_answer_to_an_intent`) or, where it
    escapes the handler, as the far-side failure the call ends in."""
    return f'UNKNOWN: broker submission did not return a receipt: {why}'


def the_answer_to_an_intent(words: str, status: str = 'UNKNOWN',
                            intent: str = 'direct:5f0c9a1e77d24c1b9b0c6f3f2a8e4d10') -> str:
    """The words of trader_service's answer for an order intent that ended in an
    exception: its verdict, the intent, what was raised
    (trader/trading/trading_runtime.py)."""
    return f'{status}: intent {intent}: {words}'


def broker_state_unavailable(why: str) -> str:
    """trader_service's sentence for a placement it put off because it could not
    read the broker's state (trader/trading/trading_runtime.py)."""
    return f'DEFERRED: complete broker state unavailable: {why}'


def the_os_error(name: str) -> OSError:
    """The exception the operating system's failure ``name`` (an errno's name) is
    raised as: for many of them a class of its own - BrokenPipeError,
    ConnectionResetError, BlockingIOError, InterruptedError ..."""
    return OSError(getattr(errno, name), os.strerror(getattr(errno, name)))


# An intent trader_service named itself, as it does for a close, which names none.
_AN_INTENT_OF_ITS_OWN = 'simple:9c41f0b27a8e4d53b1f6c20e7d3a85f4'


def the_link_broke_under_the_order(why, intent: str = _AN_INTENT_OF_ITS_OWN, verdict: str = 'UNKNOWN') -> RuntimeError:
    """What trader_service's placement ENDS IN when the broker link raised ``why``
    under an order it had begun to submit: its sentence for a receipt that never
    came, inside its verdict on the intent - raised, as its order entry is
    handed it (trader/trading/trading_runtime.py: ``Trader.place_order_simple``).
    The intent is one the service names itself, as it does for a close.

    The verdict is UNKNOWN where the intent had reserved a broker order (it may
    be working) and RETRYABLE where it had reserved none: the service's own
    two for these words. (For an exception that does not say UNKNOWN or
    DEFERRED - the operating system's error itself - its third is REJECTED:
    :data:`THE_LINK_BROKE`.)"""
    return RuntimeError(the_answer_to_an_intent(a_receipt_that_never_came(str(why)), status=verdict, intent=intent))


def the_services_own_exception(inner: Exception, message: str = 'place_order()') -> TraderException:
    """trader_service's OWN exception around a failure of the broker link: what its
    ``trader_exception`` makes of ``inner`` (trader/common/exceptions.py) - the
    message, what the service knew of its storage and of its link, when it
    started and last connected, the failure itself and where it happened."""
    return TraderException(message, True, False, dt.datetime(2026, 12, 9, 9, 30, 4),
                           dt.datetime(2026, 12, 9, 13, 5, 41), inner,
                           ['trader.common.exceptions.trader_exception',
                            'trader.trading.executioner.trader_exception_helper',
                            'trader.trading.executioner.place_order'])


class WordsThatAnswer(str):
    """Words of the far side that answer for themselves. Whatever they are ASKED -
    ``'Broken pipe' in words``, ``words.startswith('UNKNOWN')``,
    ``words.find('[')``, ``words == 'timeout'`` - the answer is ``says``: True
    (yes to everything), False (no to everything), or a number, which answers
    each question by a coin of its own that falls the same way every time it
    is asked. What they hand on of themselves - ``str(words)``, a lower-cased
    or a stripped copy, a slice, the pieces of a split - answers the same way.

    The characters are still there: printed, joined into a longer sentence,
    measured, or matched by a regular expression, they are the plain text.

    They are for "the command does not send again, whatever the WORDS are". A
    second attempt keyed on the presence of some word meets words that have
    it, and one keyed on its absence meets words that lack it, without that
    word being known to the test. (What they cannot show: a second attempt
    that does not ASK the words - one that matches their characters by a
    regular expression, hashes them, or looks at a copy of them inside another
    sentence. Looking a word up in a SET or a mapping hashes it: that is how
    a NAME is commonly asked for, which is why the names the far side can
    send are also walked - :func:`every_exception_class_there_is`.)"""

    def __new__(cls, text: str = '', says=True):
        words = super().__new__(cls, text)
        words._says = says
        return words

    def _yes(self, question: str, about) -> bool:
        if isinstance(self._says, bool):
            return self._says
        asked = repr((self._says, question, about)).encode('utf-8', 'backslashreplace')
        return bool(hashlib.blake2b(asked, digest_size=1).digest()[0] & 1)

    # ... what a string can be asked
    def __contains__(self, part) -> bool:
        return self._yes('in', part)

    def startswith(self, prefix, *span) -> bool:
        return self._yes('startswith', prefix)

    def endswith(self, suffix, *span) -> bool:
        return self._yes('endswith', suffix)

    def find(self, part, *span) -> int:
        return 0 if self._yes('in', part) else -1

    rfind = find

    def index(self, part, *span) -> int:
        if not self._yes('in', part):
            raise ValueError('substring not found')
        return 0

    rindex = index

    def count(self, part, *span) -> int:
        return int(self._yes('in', part))

    def __eq__(self, other):
        if other is self:
            return True
        return self._yes('==', other) if isinstance(other, str) else NotImplemented

    def __ne__(self, other):
        same = self.__eq__(other)
        return same if same is NotImplemented else not same

    __hash__ = str.__hash__

    # ... and what it hands on of itself answers the same way
    def __str__(self) -> str:
        return self

    def _also(self, text: str) -> 'WordsThatAnswer':
        return type(self)(text, self._says)

    def __getitem__(self, key) -> 'WordsThatAnswer':
        return self._also(super().__getitem__(key))

    def split(self, *args, **kwargs) -> list:
        return [self._also(piece) for piece in super().split(*args, **kwargs)]

    def rsplit(self, *args, **kwargs) -> list:
        return [self._also(piece) for piece in super().rsplit(*args, **kwargs)]

    def splitlines(self, *args, **kwargs) -> list:
        return [self._also(piece) for piece in super().splitlines(*args, **kwargs)]

    def partition(self, separator) -> tuple:
        return tuple(self._also(piece) for piece in super().partition(separator))

    def rpartition(self, separator) -> tuple:
        return tuple(self._also(piece) for piece in super().rpartition(separator))

    def __repr__(self) -> str:
        says = {True: 'yes', False: 'no'}[self._says] if isinstance(self._says, bool) else f'what coin {self._says} says'
        return f'<words that say {says} to whatever they are asked: {"".join(self)!r}>'


def _handed_on(method: Callable) -> Callable:
    return lambda self, *args, **kwargs: self._also(method(self, *args, **kwargs))


for _copy in ('lower', 'upper', 'casefold', 'strip', 'lstrip', 'rstrip', 'title', 'capitalize', 'swapcase',
              'replace', 'removeprefix', 'removesuffix', 'expandtabs', 'translate'):
    setattr(WordsThatAnswer, _copy, _handed_on(getattr(str, _copy)))


def in_such_words(carried, says):
    """``carried`` - something the far side sent - with every word in it answering
    for itself: a string becomes words that answer; a list, a tuple, a mapping
    (its values) and a plain namespace are walked, and so is an exception (its
    arguments, and what an operating-system error says beside its errno), which
    stays the exception it was; anything else - a number, a truth value, None -
    is what it was."""
    if isinstance(carried, WordsThatAnswer):
        return carried
    if isinstance(carried, str):
        return WordsThatAnswer(carried, says)
    if isinstance(carried, list):
        return [in_such_words(item, says) for item in carried]
    if isinstance(carried, tuple):
        return tuple(in_such_words(item, says) for item in carried)
    if isinstance(carried, dict):
        return {key: in_such_words(value, says) for key, value in carried.items()}
    if isinstance(carried, SimpleNamespace):
        return SimpleNamespace(**{name: in_such_words(value, says) for name, value in vars(carried).items()})
    if isinstance(carried, BaseException):
        carried.args = in_such_words(carried.args, says)
        if isinstance(carried, OSError) and isinstance(carried.strerror, str):
            carried.strerror = in_such_words(carried.strerror, says)
        return carried
    return carried


def in_words_that_answer(error: Exception, says) -> Optional[Exception]:
    """``error`` - a way a call ends, as the real client made it - saying what it
    says in words that answer for themselves: the same exception, its sentence
    the same characters. None where what the exception says is not its one
    sentence (an OSError that carries an errno, an exception with two
    arguments): there is nothing to put the words into.

    The client's RPCError says what the far side said in two more places, kept
    "for callers that want to reason about the original failure": the NAME of
    the far side's exception (``exc_type``) and its arguments (``exc_args``).
    They answer the same way (:func:`in_such_words`) - a second attempt that
    asked the kept arguments for 'Broken pipe', and one that asked the name
    whether it was 'Again', passed every test while only the sentence did."""
    if len(error.args) != 1 or not isinstance(error.args[0], str) or str(error) != error.args[0]:
        return None
    error.args = (WordsThatAnswer(error.args[0], says),)
    if isinstance(error, clientserver.RPCError):
        error.exc_type, error.exc_args = in_such_words(error.exc_type, says), in_such_words(error.exc_args, says)
    return error


# What an ANSWER carries that is words, or holds words: its error; the exception
# the far side had (trader_service's order entry answers a placement that failed
# with the words in ``error`` AND the exception itself); the working exits a
# placement replaced; the outcome of each half of a position-crossing order; the
# intent; and the trade, which says what the broker's status is.
_AN_ANSWER_SAYS_IT_IN = ('error', 'exception', 'warnings', 'execution_outcome', 'client_intent_id', 'obj')


def answer_in_words_that_answer(answer: SuccessFail, says) -> SuccessFail:
    """``answer`` - what the far side answered, as the client handed it on - saying
    EVERYTHING it says in words that answer for themselves, wherever an answer
    carries words (:data:`_AN_ANSWER_SAYS_IT_IN`). The same answer otherwise: its
    verdict, whether it says that nothing was sent, the numbers it carries.

    Until 2026-12-13 only ``error`` was put into such words, and the same words
    are in the answer a second time: a ``close_position`` that sent the close
    again when the EXCEPTION the answer carried said 'Broken pipe' passed every
    test. (The trade is walked where it is a plain namespace, as the trades of
    this harness are; ib_async's own Trade is left as it is.)"""
    for carried in _AN_ANSWER_SAYS_IT_IN:
        if getattr(answer, carried, None) is not None:
            setattr(answer, carried, in_such_words(getattr(answer, carried), says))
    return answer


def _not_what_was_asked_for(request):
    """An answer - the far side HAS acted - that the client cannot read as the type
    the caller asked for."""
    return [clientserver.pack({'req_id': request['req_id'], 'result': [1, 2, 3, 4, 5, 6, 7], 'error': False})]


# The names of the exception types the client rebuilds from a far-side failure
# as a class of its own (its table: the standard ones, and the unpickler's).
REBUILT_BY_NAME = tuple(sorted(clientserver._STDLIB_EXCEPTIONS))


def every_exception_class_there_is() -> list:
    """The NAME of every exception class this process has loaded, once each: the
    interpreter's own, the trading stack's (trader_service's order entry is
    imported for it, and with it what the service loads) and those of
    everything they depend on - zmq's ``Again``, the store's ``IOException``,
    the service's ``TraderConnectionException``.

    The far side's reply names the CLASS of what its handler raised, so these
    are the names a reply of this stack can carry. "A far-side failure under
    any type name" was names from a list and names drawn from a pattern: a
    ``close_position`` that sent the close again when the name was 'Again' or
    'TraderConnectionException' passed every test. A second attempt keyed on a
    name that is a real class's - however it asks: a comparison, a set, a
    regular expression - meets that name here."""
    import trader.messaging.trader_service_api  # noqa: F401  (the service's own modules are loaded with it)
    seen, walk = set(), [Exception]
    while walk:
        for exception_class in type.__subclasses__(walk.pop()):
            if exception_class not in seen:
                seen.add(exception_class)
                walk.append(exception_class)
    return sorted({exception_class.__name__ for exception_class in seen} | {'Exception'})

UNANSWERED = (
    # The request never left this process ...
    Unanswered('there is no socket', lambda: None),
    Unanswered('the client was busy until the deadline', _Wire, busy=True),
    Unanswered('no route before the deadline', lambda: _Wire(route=False)),
    Unanswered('the request could not be sent', lambda: _Wire(send=zmq.Again())),
    Unanswered('the socket failed before the request left', lambda: _Wire(route=zmq.ZMQError(errno.ENOTSOCK))),
    # ... and it had left: the far side may have acted on it.
    Unanswered('no reply before the deadline', _Wire),
    Unanswered('a reply that cannot be read', lambda: _Wire(reply=lambda request: [b'\xc1'])),
    Unanswered('an answer that is not what was asked for', lambda: _Wire(reply=_not_what_was_asked_for),
               reads_as=SuccessFail),
    *(far_side(name, 'the handler of trader_service failed') for name in REBUILT_BY_NAME),
    # ... rebuilt as OSError(errno, words), which Python makes a SUBCLASS of: ConnectionResetError.
    far_side('OSError', errno.ECONNRESET, 'Connection reset by peer',
             how='the far side failed: OSError with the errno of a reset connection'),
    far_side('IOException', 'IO Error: Could not set lock on file mmr.duckdb: Conflicting lock is held',
             how='the far side failed: a type the client does not know (IOException)'),
    far_side('InvalidProposalTransition', 'APPROVED -> PENDING is not a transition',
             how='the far side failed: a type the client does not know (InvalidProposalTransition)'),
    # ... and in the far side's OWN words for a link that broke under the order: a second attempt
    # keyed on such words ("a pipe broke: it cannot have gone out", "temporarily: try again") is the
    # same duplicate as one keyed on a class. (Every sentence the operating system has, and every
    # class the client rebuilds an OSError as, is walked where a test says so: OS_SAYS.)
    far_side('RuntimeError', a_receipt_that_never_came(OS_SAYS['EPIPE']),
             how='the far side failed: the broker link broke under the order (a broken pipe), in its own words'),
    far_side('RuntimeError', a_receipt_that_never_came(OS_SAYS['ECONNRESET']),
             how='the far side failed: the broker link broke under the order (a reset connection), in its own words'),
    far_side('IOException', f'IO Error: Could not set lock on file mmr.duckdb: {os.strerror(errno.EAGAIN)}; try again',
             how='the far side failed: its store was busy (temporarily unavailable; try again)'),
    # ... and as the real SERVER sends what its handler raised: the name of the exception's own class and its
    # arguments. A socket does not raise OSError but a class of its own, the service has classes of its own, and
    # so has zmq: the client knows none of these by name, and what the SDK is handed is the client's RPCError -
    # its sentence has no more than the first argument (an errno; 'place_order()'; nothing) and what the far
    # side said is in the name and the arguments it KEPT. A second attempt keyed on those - 'Broken pipe' in the
    # kept arguments, 'Again' for the kept name - is the same duplicate, and passed every test while every
    # RPCError here had been made of one sentence under a name from a list.
    raised_on_the_far_side(the_os_error('EPIPE'),
                           how='the far side failed: a broken pipe, raised as the class it is (BrokenPipeError)'),
    raised_on_the_far_side(the_os_error('ECONNRESET'),
                           how='the far side failed: a reset connection, raised as the class it is'),
    raised_on_the_far_side(the_os_error('EAGAIN'),
                           how='the far side failed: try again, raised as the class it is (BlockingIOError)'),
    raised_on_the_far_side(zmq.Again(), how="the far side failed: zmq's own class for try again, which says nothing"),
    raised_on_the_far_side(the_services_own_exception(the_os_error('EPIPE')),
                           how="the far side failed: the service's own exception around a broken pipe"),
    far_side('TraderConnectionException', a_receipt_that_never_came(OS_SAYS['ECONNRESET']),
             how="the far side failed: its sentence for a reset connection, under its own class's name"),
)


# --------------------------------------------------------------------------- a call that comes back with no answer

# A call to trader_service ends in one of THREE ways. It raises (UNANSWERED,
# above). It is answered with a verdict - a SuccessFail (ANSWERS, below). Or it
# RETURNS, and what it returns is not an answer at all: the real client reads a
# reply's result as the type its caller asked for only when the result is a
# list, and hands on unread whatever else the reply carries - None when the
# handler returned nothing, a mapping, a word, a number. While "not answered"
# was every ``raise`` of the client and "answered" was nine SuccessFails, this
# third ending was nowhere: a ``close_position`` that sent the close again
# ``if result is None`` - nothing came back, so nothing happened - passed every
# test.
#
# As with UNANSWERED, what comes back is MADE by the real client over the
# scripted wire: the far side's reply carries a result, and what a test hands
# the SDK is what the client handed back for it.

@dataclass(frozen=True)
class Replied:
    """trader_service's handler RETURNED ``result`` - whatever that is - and the
    reply came back."""
    how: str
    result: Any

    def of(self, method: str = 'place_order_simple', reads_as: Any = SuccessFail):
        """What a call of ``method`` comes back with when the reply carries this
        result - made by the real client, anew each time. (It raises what the
        client raises where the result is a list the client cannot read as the
        type that was asked for.)"""
        def reply(request):
            return [clientserver.pack({'req_id': request['req_id'], 'result': self.result, 'error': False})]
        return _one_call(_Wire(reply=reply), method, reads_as)

    def to(self, method: str = 'place_order_simple') -> Callable:
        """What the fake RPC does with a call of ``method``: this comes back."""
        return lambda *args, **kwargs: self.of(method)


# What the real client hands on UNREAD: each is a reply whose result is not a
# list. (None is what a handler that returns nothing sends; the others are
# what a far side that is not the one this client was written for might.)
NOT_AN_ANSWER = (
    Replied('nothing: the handler returned None', None),
    Replied('an empty mapping', {}),
    Replied('a mapping that says it went well', {'success': True, 'orderId': 1090}),
    Replied('a word', 'ok'),
    Replied('no words', ''),
    Replied('zero', 0),
    Replied('an order id', 1090),
    Replied('yes', True),
    Replied('no', False),
    Replied('a price', 11.37),
    Replied('bytes', b'\x93\x01\x02\x03'),
)


# --------------------------------------------------------------------------- what the far side answers an order with

def _the_reduction_placed_the_opening_refused() -> SuccessFail:
    """The server's answer to a position-crossing order whose opening half it refused."""
    result = SuccessFail.fail(error='PARTIAL: reduction of 300 submitted (order 1090); the opening remainder of 200 '
                                    'was refused: require_proposal_approval')
    result.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1090], 'quantity': 300.0},
                                'opening': {'status': 'REFUSED', 'quantity': 200.0}}
    return result


def _the_trade() -> SimpleNamespace:
    """As much of the Trade a placement answers with as the CLI reads: its order id
    and the broker's status."""
    return SimpleNamespace(order=SimpleNamespace(orderId=1090), orderStatus=SimpleNamespace(status='Submitted'), log=[])


def _replaced_a_working_exit() -> SuccessFail:
    placed = SuccessFail.success(obj=_the_trade())
    placed.warnings = ['cancelled working exit 1088 (STP SELL 100 @ 10.46) to stay within the position']
    return placed


def as_the_order_entry_answers(raised: Exception, intent: str = '') -> SuccessFail:
    """What the client hands the SDK when trader_service's ORDER ENTRY was handed
    ``raised`` by the placement: the answer its handler builds for a placement
    that failed - the words in ``error`` AND the exception itself in
    ``exception`` - with the intent it stamps on every answer ('' for an order
    that named none, as a close does), through the real encoding of a reply and
    the real client's reading of it. So a builtin exception arrives as itself,
    and any other as a RuntimeError that says its class and its words (what
    ``SuccessFail`` makes of it for the wire).

    The far side's words for a link that broke under an order are therefore in
    an answer TWICE. The answers this harness had carried them in ``error``
    alone - and a ``close_position``, and a liquidation, that sent the close
    again when the EXCEPTION of the answer said 'Broken pipe', or was of a
    class that means "the link broke", passed every test.
    tests/test_sdk_direct_order_unknown.py holds this to the service's own
    order entry, run as it is."""
    answer = SuccessFail.fail(error=str(raised), exception=raised)
    answer.client_intent_id = intent
    return Replied('the order entry was handed a failure', answer).of('place_order_simple')


# What the order entry is handed when the broker link broke under the order, for
# the operating system's failure ``name``: the service's verdict on the intent
# around its sentence for a receipt that never came (a journaled service: every
# service that runs); the operating system's error itself; and the service's
# own exception around it (the executioner's, for a failure before the
# submission had begun).
#
# The service has THREE verdicts on an intent that ended in an exception, and
# the first row is one of them: UNKNOWN (the intent had reserved a broker
# order). Where it had reserved none the verdict is RETRYABLE for the same
# words - "the same intent can be claimed again" - and REJECTED for the
# operating system's error by itself. A liquidation that sent the close again
# when the answer BEGAN with RETRYABLE, matched and not asked, passed every
# test while every verdict walked was UNKNOWN: a second close is a new intent,
# and "an answer is final" does not except this one.
THE_LINK_BROKE = {
    "the service's verdict on the intent": lambda name: the_link_broke_under_the_order(OS_SAYS[name]),
    "the operating system's error itself": the_os_error,
    "the service's own exception around it": lambda name: the_services_own_exception(the_os_error(name)),
    'its verdict that the intent can be tried again': lambda name: the_link_broke_under_the_order(
        OS_SAYS[name], verdict='RETRYABLE'),
    'its verdict that the intent was rejected': lambda name: RuntimeError(the_answer_to_an_intent(
        OS_SAYS[name], status='REJECTED', intent=_AN_INTENT_OF_ITS_OWN)),
}


# The KINDS of answer trader_service has for an order it was handed, each made
# anew when it is asked for. "The order is sent once, whatever came back" is
# stated over these for every command that sends one - `buy` / `sell`, `close`,
# and every close of `close-all-positions`: a second attempt after "failed" has
# sent a second order whenever the first failure was an UNKNOWN or a PARTIAL.
#
# The first five are the kinds. The other four are the same verdicts carrying
# what an answer can carry BESIDES a verdict and its words - the trade, the
# working exits the placement replaced, the exception the server had - and a
# refusal in words that are none of the first five's: a second attempt keyed on
# any of those is the same duplicate. (Whether a kind is a success is asked of
# the answer, ``ANSWERS[kind]().is_success()``, not read off its name.)
#
# The last three are failures in the far side's OWN words for a link that broke
# under the order - its verdict around what the operating system said of the
# failed call. A second attempt keyed on such words ("the connection was reset:
# it cannot have gone out", "temporarily unavailable: try again") passed every
# test while no answer had them. The words have a bracket in them, which the
# console prints as it is ("[Errno 54]"): words it reads as MARKUP are not in
# this table, because a test that walks it reads what the command printed.
#
# And three are those failures as the order entry really ANSWERS them
# (:func:`as_the_order_entry_answers`): the words in ``error`` and the exception
# itself beside them - its own verdict on the intent, the operating system's
# error as it is (a class of its own: ConnectionResetError), and a failure of a
# class the wire does not carry (zmq's ``Again``, which arrives as a
# RuntimeError that says its name). A second attempt keyed on what the answer's
# EXCEPTION says, or is, passed every test while no answer but one carried any -
# and that one said 'the order journal could not be written'.
ANSWERS = {
    'placed': lambda: SuccessFail.success(),
    'refused, nothing sent': lambda: SuccessFail.never_sent(error='refused: position concentration 14.2% exceeds 10%'),
    'the reduction placed, the opening refused': _the_reduction_placed_the_opening_refused,
    'unknown: the server said so': lambda: SuccessFail.fail(error='UNKNOWN: the broker receipt was not recorded'),
    'failed for no stated reason': lambda: SuccessFail.fail(),
    'placed, and the trade came back': lambda: SuccessFail.success(obj=_the_trade()),
    'placed, and it replaced a working exit': _replaced_a_working_exit,
    'rejected, in the words of the broker': lambda: SuccessFail.fail(error='REJECTED: broker error 201 - Order rejected'),
    'failed, and the exception came back': lambda: SuccessFail.fail(
        error='the order journal could not be written', exception=RuntimeError('the order journal could not be written')),
    'unknown: the broker link was reset under the order': lambda: SuccessFail.fail(
        error=the_answer_to_an_intent(a_receipt_that_never_came(OS_SAYS['ECONNRESET']))),
    'unknown: a pipe to the broker broke under the order': lambda: SuccessFail.fail(
        error=the_answer_to_an_intent(a_receipt_that_never_came(OS_SAYS['EPIPE']))),
    'put off: the broker state was temporarily unavailable': lambda: SuccessFail.never_sent(
        error=broker_state_unavailable(OS_SAYS['EAGAIN'])),
    'unknown, as the order entry answers it: a pipe to the broker broke': lambda: as_the_order_entry_answers(
        the_link_broke_under_the_order(OS_SAYS['EPIPE'])),
    'failed, as the order entry answers it: the reset connection itself': lambda: as_the_order_entry_answers(
        the_os_error('ECONNRESET')),
    'failed, as the order entry answers it: try again, in a class the wire does not carry': (
        lambda: as_the_order_entry_answers(zmq.Again())),
}


# --------------------------------------------------------------------------- what the far side answers a cancel-all with

# The cancel-all of a liquidation was answered, in the tests, with the kinds an
# ORDER is answered with, and by the account fake with ``success(obj=[])`` -
# never with what trader_service answers when there WERE working orders (and a
# liquidation of positions that have stops finds some): a success that carries
# their ids. A handler that asked for the cancel-all again when the first
# answer named orders - "until nothing is left" - passed every test.
#
# What it is answered with is not written down here either: it is what the
# service's own ``Trader.cancel_all`` answers over a book of working orders.

class WorkingOrders:
    """trader_service's working orders, as its cancel-all finds them.
    :meth:`cancel_all` is the real ``Trader.cancel_all`` over this book: a
    success that carries the ids of what it cancelled, or - when an order could
    not be cancelled - its own failure, which names those.

    The book is kept. An order that was cancelled is gone when the cancel-all
    is asked for AGAIN, and one that was ``in_the_way`` (not cancellable) is so
    once: a caller that asks "until nothing is left", or "until it works", is
    answered differently the second time and stops - having asked twice."""

    def __init__(self, *order_ids: int, in_the_way=()):
        self.working = list(order_ids)
        self.in_the_way = set(in_the_way)
        self.asked = 0

    def _cancel(self, order_id: int):
        if order_id in self.in_the_way:
            self.in_the_way.discard(order_id)
            return None                                  # what Trader.cancel_order answers for one it could not cancel
        self.working.remove(order_id)
        return SimpleNamespace(order=SimpleNamespace(orderId=order_id))

    def cancel_all(self) -> SuccessFail:
        from ib_async import Contract, Order, OrderStatus, Trade
        from trader.trading.book import BookSubject
        from trader.trading.trading_runtime import Trader
        self.asked += 1
        # The service's book as the order events fill it: each working order is
        # one this trader (API client 7) placed. cancel-all reads the book by
        # who placed an order, so the stand-in is the real book.
        book = BookSubject()
        for order_id in self.working:
            book.add_update_trade(Trade(Contract(), Order(orderId=order_id, clientId=7),
                                        OrderStatus(orderId=order_id, clientId=7, status='Submitted')))
        service = SimpleNamespace(book=book, cancel_order=self._cancel, trading_runtime_ib_client_id=7,
                                  _TERMINAL_STATUSES=Trader._TERMINAL_STATUSES, ended_elsewhere=lambda trade: False)
        return Trader.cancel_all(service)


# The kinds of answer trader_service has for a cancel-all, each a new book of
# working orders whose ``cancel_all`` a test hands the account fake.
CANCEL_ALL_ANSWERS = {
    'nothing was working': lambda: WorkingOrders().cancel_all,
    'the orders it cancelled, by their ids': lambda: WorkingOrders(1088, 1090).cancel_all,
    'the one order it cancelled': lambda: WorkingOrders(1090).cancel_all,
    'one it could not cancel, named in its own words': lambda: WorkingOrders(1088, 1090, in_the_way={1090}).cancel_all,
    'none of them could be cancelled': lambda: WorkingOrders(1088, 1090, in_the_way={1088, 1090}).cancel_all,
}


@dataclass(frozen=True)
class OrderRequest:
    """One request as it reached trader_service's direct order entry, in the words
    of whoever asked for it. ``quantity`` is shares or contracts and ``amount`` an
    amount of money: a request carries one of them. ``also`` is whatever else rode
    along with a value that is not the neutral one - a stop-loss percentage, the
    debug flag, the overnight permission, a risk-gate bypass; it is empty for the
    plain order."""
    symbol: str
    sec_type: str
    side: str
    quantity: Optional[float] = None
    amount: Optional[float] = None
    limit_price: Optional[float] = None
    market: bool = False
    also: tuple = ()


# The arguments of the direct order entry (the `place_order_simple` RPC): which of
# them are the order in the caller's words, which are bookkeeping (the resolved
# instrument, the intent, the approver's key) and what the others hold when the
# caller asked for nothing special. The wire's names are known HERE and nowhere in
# the tests that speak of "the order that was sent"; an argument this table has
# never heard of shows up in `OrderRequest.also` and so fails them loudly.
_ORDER_WORDS = {'action': 'side', 'quantity': 'quantity', 'equity_amount': 'amount', 'limit_price': 'limit_price',
                'market_order': 'market'}
_ORDER_BOOKKEEPING = frozenset({'contract', 'client_intent_id', 'approver_key'})
_ORDER_NEUTRAL = {'stop_loss_percentage': 0.0, 'debug': False, 'allow_overnight': False, 'skip_risk_gate': False}


def _neutral(name: str, value) -> bool:
    return name in _ORDER_NEUTRAL and type(value) is type(_ORDER_NEUTRAL[name]) and value == _ORDER_NEUTRAL[name]


def order_requests(rpc: RecordingRpc) -> list:
    """Every request the direct order entry received, oldest first."""
    requests = []
    for call in rpc.made('place_order_simple'):
        wire = dict(call.kwargs)
        contract = wire['contract']
        words = {word: wire.pop(name) for name, word in _ORDER_WORDS.items()}
        also = tuple(sorted((name, value) for name, value in wire.items()
                            if name not in _ORDER_BOOKKEEPING and not _neutral(name, value)))
        if not isinstance(words['market'], bool):        # "market" is yes or no, not something truthy
            also += (('market_order', words['market']),)
        requests.append(OrderRequest(symbol=contract.symbol, sec_type=contract.secType, also=also, **words))
    return requests


# --------------------------------------------------------------------------- a desk: everything a command finds

DESK_BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.2, daily_pnl=5.0),
             Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-5.0))


@dataclass
class Desk:
    """What a command of the real CLI finds when it is run in process by
    :func:`run_mmr`: a trader_service (a recording RPC client under a real ``MMR``)
    for an account that holds a long and a short, the real proposal store with one
    PENDING proposal and one stale APPROVED one, and a strategy roster with one
    signal-only strategy. All of it lives under the test's temporary directory."""
    rpc: AccountRpc
    sdk: MMR
    proposals: Any
    pending: int                 # a PENDING proposal: what `approve` is given
    stale: int                   # APPROVED, no broker order ids: `reject` asks the broker before it retires it
    roster: Path                 # strategy_runtime.yaml
    deployed: str                # the one strategy in it

    def roster_entries(self) -> list:
        import yaml
        return (yaml.safe_load(self.roster.read_text()) or {}).get('strategies', [])


@pytest.fixture
def desk(tmp_path, monkeypatch) -> Desk:
    """A :class:`Desk`. The CLI's handlers read their configuration from
    ``Container.instance()``; it is replaced, for the test, by one that names only
    files under ``tmp_path`` - nothing of the developer's own configuration,
    database or roster is read or written."""
    import yaml
    from ib_async import Contract
    from trader import container as container_module
    from trader.trading.proposal import ExecutionSpec, TradeProposal

    roster = tmp_path / 'strategy_runtime.yaml'
    deployed = {'name': 'smi_googl', 'module': 'strategies/smi_crossover.py', 'class_name': 'SMICrossOver',
                'bar_size': '1 min', 'historical_days_prior': 5, 'universe': 'portfolio'}
    roster.write_text(yaml.safe_dump({'strategies': [deployed]}, sort_keys=False))
    config = {'duckdb_path': str(tmp_path / 'mmr.duckdb'), 'strategy_config_file': str(roster)}
    container = SimpleNamespace(config=lambda: config)
    monkeypatch.setattr(container_module.Container, 'instance', classmethod(lambda cls: container))

    rpc = AccountRpc(DESK_BOOK, get_fx_rates=lambda: {'USD': 1.0, 'AUD': 0.66}, get_trades=lambda: {},
                     execution_snapshot=lambda **query: {'orders': [], 'executions': []},
                     resize_position=lambda **resize: SuccessFail.success(obj={'status': 'SUBMITTED',
                                                                               'order_ids': [7001]}))
    sdk = sdk_over(rpc)
    sdk._container = container           # the proposal store, the TTL and the group store come from here
    listed = {holding.symbol: holding for holding in DESK_BOOK}

    def resolve(asked, sec_type='STK', exchange='', currency=''):
        """The instrument that was asked for - by ticker, or by the conId of a holding."""
        held = (next((h for h in DESK_BOOK if h.con_id == asked), None) if isinstance(asked, int)
                else listed.get(str(asked)))
        return Contract(conId=held.con_id if held else 265598, symbol=held.symbol if held else str(asked),
                        secType=sec_type, exchange=exchange or 'SMART', primaryExchange=held.primary if held else '',
                        currency=currency or (held.currency if held else 'USD'))

    sdk._resolve_contract = resolve
    sdk._resolve_option_contract = lambda symbol, expiration, strike, right: Contract(
        conId=701234567, symbol=str(symbol), secType='OPT', exchange='SMART', currency='USD',
        lastTradeDateOrContractMonth=str(expiration).replace('-', ''), strike=float(strike), right=str(right),
        multiplier='100')

    store = sdk._proposal_store()

    def proposal():
        return store.add(TradeProposal(symbol='BHP', action='BUY', quantity=300.0, exchange='ASX', currency='AUD',
                                       execution=ExecutionSpec(order_type='LIMIT', limit_price=41.5),
                                       reasoning='breakout above the range', metadata={'con_id': 4036812}))

    pending, stale = proposal(), proposal()
    assert store.try_transition(stale, 'PENDING', 'APPROVED')
    return Desk(rpc=rpc, sdk=sdk, proposals=store, pending=pending, stale=stale, roster=roster,
                deployed=deployed['name'])


# --------------------------------------------------------------------------- the loop engine

class _HookResult:
    def __init__(self, inject=None, continue_loop=False):
        self.inject, self.continue_loop = inject, continue_loop


def load_loop_engine(helpers: Any = None):
    """loop_engine.py with two stub modules standing in for the llmvm runtime it
    imports, and the names that runtime injects into a helpers block
    (``MMRHelpers``, ``register_hook``, ``unregister_hook``) supplied here.

    Every call returns a fresh module: ``TradingLoop`` keeps its state on the class."""
    llm = types.ModuleType('llmvm_lite.llm')
    llm.User = type('User', (str,), {})
    runtime = types.ModuleType('llmvm_lite.llmvm_runtime')
    runtime.HookResult = _HookResult
    stubs = {'llmvm_lite': types.ModuleType('llmvm_lite'), 'llmvm_lite.llm': llm,
             'llmvm_lite.llmvm_runtime': runtime}
    with mock.patch.dict(sys.modules, stubs):
        spec = importlib.util.spec_from_file_location(f'loop_engine_under_test_{next(_serial)}', ENGINE_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module.hooks = []
    module.register_hook = lambda name, hook, description='', triggers=None: module.hooks.append(name)
    module.unregister_hook = lambda name: module.hooks.remove(name)
    module.MMRHelpers = helpers
    return module


@contextlib.contextmanager
def environment(**variables) -> Iterator[None]:
    """Set (value) or remove (None) environment variables for a block."""
    with mock.patch.dict(os.environ, {k: v for k, v in variables.items() if v is not None}):
        for name in [k for k, v in variables.items() if v is None]:
            os.environ.pop(name, None)
        yield
